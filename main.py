import os
import io
import html
import json
import re
import copy
import secrets
import psycopg2
from psycopg2 import pool
import time
import threading
import telebot
from telebot import types

# ============================================================
# CONFIG
# ============================================================
API_TOKEN = os.getenv("BOT_TOKEN")
ADMIN_ID = int(os.getenv("ADMIN_ID", "0"))
DATABASE_URL = os.getenv("DATABASE_URL")

if not API_TOKEN or ":" not in API_TOKEN:
    raise RuntimeError("BOT_TOKEN is missing or invalid. Add the complete BotFather token in Railway Variables.")
if ADMIN_ID == 0:
    raise RuntimeError("ADMIN_ID is missing. Add your numeric Telegram user ID in Railway Variables.")
if not DATABASE_URL:
    raise RuntimeError("DATABASE_URL is not set. Add a Railway PostgreSQL service and connect its DATABASE_URL variable.")

bot = telebot.TeleBot(API_TOKEN, parse_mode="HTML")

# ============================================================
# DATABASE
# ============================================================
DB_LOCK = threading.Lock()

def db_connect():
    return psycopg2.connect(DATABASE_URL, connect_timeout=30)

def db_execute(query, params=(), fetchone=False, fetchall=False, commit=False):
    """Small PostgreSQL helper kept separate so existing bot features stay unchanged."""
    with DB_LOCK:
        conn = db_connect()
        try:
            cur = conn.cursor()
            cur.execute(query, params)
            result = cur.fetchone() if fetchone else (cur.fetchall() if fetchall else None)
            if commit:
                conn.commit()
            return result
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

def init_db():
    with DB_LOCK:
        conn = db_connect()
        c = conn.cursor()

        c.execute("""
            CREATE TABLE IF NOT EXISTS users (
                user_id BIGINT PRIMARY KEY,
                status TEXT DEFAULT 'active',
                first_name TEXT DEFAULT '',
                username TEXT DEFAULT ''
            )
        """)
        c.execute("ALTER TABLE users ADD COLUMN IF NOT EXISTS first_name TEXT DEFAULT ''")
        c.execute("ALTER TABLE users ADD COLUMN IF NOT EXISTS username TEXT DEFAULT ''")

        c.execute("""
            CREATE TABLE IF NOT EXISTS settings (
                key TEXT PRIMARY KEY,
                val TEXT
            )
        """)

        c.execute("""
            CREATE TABLE IF NOT EXISTS channels (
                id SERIAL PRIMARY KEY,
                channel_id TEXT UNIQUE,
                title TEXT,
                link TEXT
            )
        """)

        c.execute("""
            CREATE TABLE IF NOT EXISTS live_map (
                admin_message_id INTEGER PRIMARY KEY,
                user_id BIGINT
            )
        """)

        # Users who have submitted a Telegram join request to a configured
        # private channel are treated as having completed that channel's
        # Force-Join step. The bot does NOT approve the request.
        # Every controller user gets an owner row before a managed bot is
        # inserted.  Older deployments already have manager_users, so all
        # statements below are deliberately additive/backward-compatible.
        c.execute("""
            CREATE TABLE IF NOT EXISTS manager_users (
                user_id BIGINT PRIMARY KEY,
                username TEXT DEFAULT '',
                first_name TEXT DEFAULT '',
                last_name TEXT DEFAULT '',
                status TEXT DEFAULT 'active',
                created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,
                updated_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP
            )
        """)
        c.execute("ALTER TABLE manager_users ADD COLUMN IF NOT EXISTS username TEXT DEFAULT ''")
        c.execute("ALTER TABLE manager_users ADD COLUMN IF NOT EXISTS first_name TEXT DEFAULT ''")
        c.execute("ALTER TABLE manager_users ADD COLUMN IF NOT EXISTS last_name TEXT DEFAULT ''")
        c.execute("ALTER TABLE manager_users ADD COLUMN IF NOT EXISTS status TEXT DEFAULT 'active'")
        c.execute("ALTER TABLE manager_users ADD COLUMN IF NOT EXISTS created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP")
        c.execute("ALTER TABLE manager_users ADD COLUMN IF NOT EXISTS updated_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP")

        c.execute("""
            CREATE TABLE IF NOT EXISTS managed_bots (
                id SERIAL PRIMARY KEY,
                owner_user_id BIGINT NOT NULL,
                bot_token TEXT UNIQUE NOT NULL,
                bot_id BIGINT UNIQUE NOT NULL,
                bot_username TEXT DEFAULT '',
                bot_name TEXT DEFAULT '',
                status TEXT DEFAULT 'active',
                created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP
            )
        """)

        # Backward-compatible migration: existing Railway tables are not changed by CREATE TABLE IF NOT EXISTS.
        c.execute("ALTER TABLE managed_bots ADD COLUMN IF NOT EXISTS owner_id BIGINT")
        c.execute("ALTER TABLE managed_bots ADD COLUMN IF NOT EXISTS owner_user_id BIGINT")
        # Existing deployments may have owner_id NOT NULL while newer code used owner_user_id.
        # Keep both columns compatible and use owner_id as the canonical owner field.
        c.execute("UPDATE managed_bots SET owner_id=owner_user_id WHERE owner_id IS NULL AND owner_user_id IS NOT NULL")
        c.execute("UPDATE managed_bots SET owner_user_id=owner_id WHERE owner_user_id IS NULL AND owner_id IS NOT NULL")
        c.execute("ALTER TABLE managed_bots ADD COLUMN IF NOT EXISTS bot_token TEXT")
        c.execute("ALTER TABLE managed_bots ADD COLUMN IF NOT EXISTS bot_id BIGINT")
        # Older deployments may have a required token_ciphertext column.  The
        # controller now keeps bot_token as the runtime token, while retaining
        # the legacy column only for schema compatibility.
        c.execute("ALTER TABLE managed_bots ADD COLUMN IF NOT EXISTS token_ciphertext TEXT")
        c.execute("ALTER TABLE managed_bots ALTER COLUMN token_ciphertext DROP NOT NULL")
        # Recover legacy deployments where the old token_ciphertext column
        # actually contains a plain BotFather token. Only copy values that
        # match Telegram's token shape; never copy an encrypted/unknown blob.
        c.execute("""
            UPDATE managed_bots
               SET bot_token=token_ciphertext
             WHERE (bot_token IS NULL OR BTRIM(bot_token)='')
               AND token_ciphertext ~ '^[0-9]+:[A-Za-z0-9_-]+$'
        """)
        c.execute("ALTER TABLE managed_bots ADD COLUMN IF NOT EXISTS bot_username TEXT DEFAULT ''")
        c.execute("ALTER TABLE managed_bots ADD COLUMN IF NOT EXISTS bot_name TEXT DEFAULT ''")
        c.execute("ALTER TABLE managed_bots ADD COLUMN IF NOT EXISTS status TEXT DEFAULT 'active'")
        c.execute("ALTER TABLE managed_bots ADD COLUMN IF NOT EXISTS created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP")

        c.execute("""
            CREATE TABLE IF NOT EXISTS managed_settings (
                bot_id INTEGER NOT NULL REFERENCES managed_bots(id) ON DELETE CASCADE,
                key TEXT NOT NULL,
                val TEXT,
                PRIMARY KEY (bot_id, key)
            )
        """)

        c.execute("""
            CREATE TABLE IF NOT EXISTS managed_channels (
                id SERIAL PRIMARY KEY,
                bot_id INTEGER NOT NULL REFERENCES managed_bots(id) ON DELETE CASCADE,
                channel_id TEXT NOT NULL,
                title TEXT,
                link TEXT,
                UNIQUE(bot_id, channel_id)
            )
        """)

        # LeaveDM channels: completely separate from the Force-Join channel list.
        c.execute("""
            CREATE TABLE IF NOT EXISTS managed_leave_channels (
                id SERIAL PRIMARY KEY,
                bot_id INTEGER NOT NULL REFERENCES managed_bots(id) ON DELETE CASCADE,
                channel_id TEXT NOT NULL,
                title TEXT,
                link TEXT,
                UNIQUE(bot_id, channel_id)
            )
        """)

        # Per-connected-bot deep-link campaigns. These are BOT /start links,
        # not channel invite links. Attribution is first-touch per user and bot.
        c.execute("""
            CREATE TABLE IF NOT EXISTS managed_start_links (
                id SERIAL PRIMARY KEY,
                bot_id INTEGER NOT NULL REFERENCES managed_bots(id) ON DELETE CASCADE,
                name TEXT NOT NULL,
                payload TEXT NOT NULL,
                created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,
                UNIQUE(bot_id, payload)
            )
        """)
        c.execute("""
            CREATE TABLE IF NOT EXISTS managed_start_link_users (
                bot_id INTEGER NOT NULL REFERENCES managed_bots(id) ON DELETE CASCADE,
                user_id BIGINT NOT NULL,
                link_id INTEGER NOT NULL REFERENCES managed_start_links(id) ON DELETE CASCADE,
                first_seen_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,
                PRIMARY KEY(bot_id, user_id)
            )
        """)
        c.execute("CREATE INDEX IF NOT EXISTS idx_managed_start_link_users_link ON managed_start_link_users(link_id)")

        c.execute("""
            CREATE TABLE IF NOT EXISTS managed_users (
                bot_id INTEGER NOT NULL REFERENCES managed_bots(id) ON DELETE CASCADE,
                user_id BIGINT NOT NULL,
                first_name TEXT DEFAULT '',
                username TEXT DEFAULT '',
                status TEXT DEFAULT 'active',
                joined_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,
                last_seen_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,
                PRIMARY KEY (bot_id, user_id)
            )
        """)

        c.execute("""
            CREATE TABLE IF NOT EXISTS managed_join_requests (
                bot_id INTEGER NOT NULL REFERENCES managed_bots(id) ON DELETE CASCADE,
                user_id BIGINT NOT NULL,
                channel_id TEXT NOT NULL,
                requested_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,
                PRIMARY KEY (bot_id, user_id, channel_id)
            )
        """)

        c.execute("""
            CREATE TABLE IF NOT EXISTS managed_live_map (
                bot_id INTEGER NOT NULL REFERENCES managed_bots(id) ON DELETE CASCADE,
                admin_message_id INTEGER NOT NULL,
                user_id BIGINT NOT NULL,
                PRIMARY KEY (bot_id, admin_message_id)
            )
        """)

        # Controller Force-Join "join request" memory (used by handle_join_request).
        c.execute("""
            CREATE TABLE IF NOT EXISTS join_requests (
                user_id BIGINT NOT NULL,
                channel_id TEXT NOT NULL,
                requested_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,
                PRIMARY KEY (user_id, channel_id)
            )
        """)

        defaults = [
            ("fj_enabled", "NO"),
            ("fj_text", "नमस्ते <b>{first_name}</b>\n\nसभी चैनल जोड़ें!"),
            ("fj_media_id", "NONE"),
            ("fj_media_type", "NONE"),
            ("fj_verify_btn", "#g जाँच करें / Try Again"),
            ("start_text", "👋 Welcome <b>{first_name}</b>!\n\nHere you control your bot via premium features.\n\n🤖 Now connect your bot to get started."),
            ("start_media_id", "NONE"),
            ("start_media_type", "NONE"),
            ("start_buttons", "#p सहायता | https://t.me/\n#g मुख्य चैनल | https://t.me/"),
            ("start_pin", "NO"),

            ("bcast_text", "📢 <b>नई सूचना!</b>"),
            ("bcast_media_id", "NONE"),
            ("bcast_media_type", "NONE"),
            ("bcast_buttons", "#l विशेष ऑफर | https://t.me/"),
            ("bcast_pin", "NO")
        ]

        for k, v in defaults:
            c.execute(
                "INSERT INTO settings (key, val) VALUES (%s, %s) ON CONFLICT (key) DO NOTHING",
                (k, v)
            )

        # One-time safety migration: features start OFF after this release.
        # Existing custom content/settings are preserved; only enable switches
        # are reset so owners must explicitly turn each feature ON.
        c.execute("SELECT val FROM settings WHERE key='feature_switches_v2_migrated'")
        migration_done = c.fetchone()
        if not migration_done:
            c.execute("UPDATE settings SET val='NO' WHERE key='fj_enabled'")
            c.execute(
                "UPDATE managed_settings SET val='NO' "
                "WHERE key IN ('fj_enabled','autodm_enabled','dmleave_enabled')"
            )
            c.execute(
                "INSERT INTO settings (key,val) VALUES ('feature_switches_v2_migrated','YES') "
                "ON CONFLICT (key) DO UPDATE SET val='YES'"
            )

        conn.commit()
        conn.close()

init_db()

def get_set(key):
    with DB_LOCK:
        conn = db_connect()
        c = conn.cursor()
        c.execute("SELECT val FROM settings WHERE key=%s", (key,))
        row = c.fetchone()
        conn.close()
    return row[0] if row else "NONE"

def set_val(key, val):
    with DB_LOCK:
        conn = db_connect()
        c = conn.cursor()
        c.execute(
            "INSERT INTO settings (key, val) VALUES (%s, %s) ON CONFLICT (key) DO UPDATE SET val=EXCLUDED.val",
            (key, str(val))
        )
        conn.commit()
        conn.close()

def add_user(user_id, user=None):
    first_name=(getattr(user,'first_name','') or '') if user else ''
    username=(getattr(user,'username','') or '') if user else ''
    with DB_LOCK:
        conn=db_connect(); c=conn.cursor()
        c.execute("""INSERT INTO users (user_id,status,first_name,username)
                     VALUES (%s,'active',%s,%s)
                     ON CONFLICT (user_id) DO UPDATE SET
                       status='active', first_name=CASE WHEN EXCLUDED.first_name<>'' THEN EXCLUDED.first_name ELSE users.first_name END,
                       username=CASE WHEN EXCLUDED.username<>'' THEN EXCLUDED.username ELSE users.username END""",
                  (user_id,first_name,username))
        conn.commit(); conn.close()

def get_main_user(user_id):
    with DB_LOCK:
        conn=db_connect(); c=conn.cursor()
        try:
            c.execute("SELECT user_id,first_name,username FROM users WHERE user_id=%s",(user_id,))
            row=c.fetchone()
        except Exception:
            row=None
        conn.close()
    if not row: return None
    class U: pass
    u=U(); u.id=row[0]; u.first_name=row[1] or 'User'; u.username=row[2] or ''
    return u

def get_channels():
    with DB_LOCK:
        conn = db_connect()
        c = conn.cursor()
        c.execute("SELECT id, channel_id, title, link FROM channels ORDER BY id")
        rows = c.fetchall()
        conn.close()
    return rows

# ============================================================
# HELPERS
# ============================================================
# ============================================================
# BUTTON LABEL HELPERS  (colors + Premium/custom emoji icons)
# ============================================================
# Premium emoji inside a button label is stored as a marker:
#     {ce:<custom_emoji_id>:<fallback emoji>}
# The marker is created automatically when the owner sends a button text that
# contains Telegram Premium emoji.  At send time it becomes Telegram's native
# `icon_custom_emoji_id` (Bot API 9.4+).  If Telegram rejects the icon, the
# plain fallback emoji is shown instead, so buttons never disappear.
_CE_MARK = re.compile(r'\{ce:(\d+):([^{}]*)\}')

_STYLE_MAP = {
    "#r": "danger",
    "#g": "success",
    "#b": "primary",
    "#l": "primary",   # kept for compatibility
    "#p": "primary",   # kept for compatibility
}


class _Btn(types.InlineKeyboardButton):
    """InlineKeyboardButton that ALWAYS serialises `style` and
    `icon_custom_emoji_id`, whatever pyTelegramBotAPI version is installed."""

    def __init__(self, text, *args, icon_custom_emoji_id=None, style=None,
                 fallback_text=None, **kwargs):
        try:
            super().__init__(text, *args, style=style, **kwargs)
        except TypeError:
            super().__init__(text, *args, **kwargs)
        self._icon = icon_custom_emoji_id or None
        self._style = style or None
        self._fallback_text = fallback_text or text

    def to_dict(self):
        data = super().to_dict()
        if self._style and 'style' not in data:
            data['style'] = self._style
        if self._icon and 'icon_custom_emoji_id' not in data:
            data['icon_custom_emoji_id'] = self._icon
        return data

    def plain(self):
        """Same button without the Premium-emoji icon (used as fallback)."""
        twin = copy.copy(self)
        twin._icon = None
        twin.text = self._fallback_text
        return twin


def parse_button_label(raw):
    """Return (label, style, icon_custom_emoji_id, fallback_label)."""
    text = (raw or "").strip()
    style = None
    lower = text.lower()
    for code, st in _STYLE_MAP.items():
        if lower.startswith(code):
            text = text[len(code):].strip()
            style = st
            break

    fallback = _CE_MARK.sub(lambda m: m.group(2), text).strip()
    icon = None
    label = fallback
    first = _CE_MARK.search(text)
    if first:
        icon = first.group(1)
        before = text[:first.start()]
        after = _CE_MARK.sub(lambda m: m.group(2), text[first.end():])
        joiner = " " if before.strip() and after.strip() else ""
        label = (before.rstrip() + joiner + after.lstrip()).strip()
        if not label:            # icon-only label: keep the emoji character
            icon = None
            label = fallback
    return label, style, icon, fallback


def get_button_style_and_text(text):
    """
    Parse native Telegram button styles.

    #r = red (danger)   #g = green (success)   #b = blue (primary)
    #l and #p are kept for compatibility and map to blue.

    Backward compatible: returns (clean_text, style). Premium-emoji markers
    are turned back into their normal emoji characters here.
    """
    if not text:
        return "", None
    _, style, _, fallback = parse_button_label(text)
    return fallback, style


def parse_colors(text):
    """Backward-compatible helper: remove a color prefix from text."""
    clean_text, _ = get_button_style_and_text(text)
    return clean_text


def _new_markup(row_width=2):
    """InlineKeyboardMarkup that also keeps an icon-free twin for fallback."""
    markup = types.InlineKeyboardMarkup(row_width=row_width)
    markup._twin = types.InlineKeyboardMarkup(row_width=row_width)
    markup._has_icons = False
    return markup


def _markup_add(markup, *buttons):
    markup.add(*buttons)
    twin = getattr(markup, "_twin", None)
    if twin is not None:
        twin.add(*[b.plain() if hasattr(b, "plain") else b for b in buttons])
    if any(getattr(b, "_icon", None) for b in buttons):
        markup._has_icons = True
    return markup


def make_url_button(title, url):
    """Create a native Telegram styled inline URL button (Premium icon aware)."""
    label, style, icon, fallback = parse_button_label(title)
    return _Btn(label or fallback or "•", url=url.strip(), style=style,
                icon_custom_emoji_id=icon, fallback_text=fallback)


def make_callback_button(title, callback_data, default_style=None, empty_text=None):
    """Create a callback button; #r/#g/#b controls color, Premium emoji -> icon."""
    label, style, icon, fallback = parse_button_label(title)
    return _Btn(label or fallback or empty_text or "•", callback_data=callback_data,
                style=style or default_style, icon_custom_emoji_id=icon,
                fallback_text=fallback or empty_text)


def build_keyboard_from_string(btn_str):
    """
    Build configurable URL buttons from one button per line:

        #g 🟢 GREEN BUTTON | https://example.com
        #b 🔵 BLUE BUTTON  | https://example.com
        #r 🔴 RED BUTTON   | https://example.com

    The #r/#g/#b prefix changes the actual Telegram button background.
    A Premium emoji in the label becomes a real Telegram button icon.
    """
    markup = _new_markup(row_width=2)

    if not btn_str or btn_str == "NONE":
        return markup

    for line in btn_str.strip().splitlines():
        if "|" not in line:
            continue

        title, url = line.split("|", 1)
        title = title.strip()
        url = url.strip()

        if title and url:
            _markup_add(markup, make_url_button(title, url))

    return markup


def encode_custom_emoji_markers(text, entities):
    """Replace every Premium-emoji span of a message with {ce:ID:char}.

    Telegram entity offsets are UTF-16 based, so slicing is done on UTF-16.
    """
    text = text or ""
    ces = [e for e in (entities or [])
           if getattr(e, "type", None) == "custom_emoji"
           and getattr(e, "custom_emoji_id", None)]
    if not ces:
        return text
    raw = text.encode("utf-16-le")
    out, pos = [], 0
    for e in sorted(ces, key=lambda x: x.offset):
        start, end = e.offset * 2, (e.offset + e.length) * 2
        if start < pos or end > len(raw):
            continue
        out.append(raw[pos:start].decode("utf-16-le", "ignore"))
        char = raw[start:end].decode("utf-16-le", "ignore")
        out.append("{ce:%s:%s}" % (e.custom_emoji_id, char))
        pos = end
    out.append(raw[pos:].decode("utf-16-le", "ignore"))
    return "".join(out)


def message_button_text(message):
    """Text of an owner message with Premium emoji kept as markers."""
    return encode_custom_emoji_markers(
        getattr(message, "text", None) or "",
        getattr(message, "entities", None) or [],
    )


def count_custom_emoji(entities):
    return sum(1 for e in (entities or []) if getattr(e, "type", None) == "custom_emoji")


def premium_note(count):
    return f"\n💎 {count} Premium emoji save हुए." if count else ""


def is_admin(user_id):
    return user_id == ADMIN_ID

def get_unjoined_channels(user_id):
    # Force Join is enabled by default, but the owner can explicitly switch it off.
    if get_set("fj_enabled") != "YES":
        return []
    channels = get_channels()
    unjoined = []

    for ch in channels:
        channel_id = str(ch[1])

        # A pending Join Request is enough for this bot's Force-Join flow.
        # Telegram may still report the user as a non-member until an admin
        # approves the request, so check our recorded request before treating
        # the channel as unjoined. The bot never approves the request.
        try:
            requested = db_execute(
                "SELECT 1 FROM join_requests WHERE user_id=%s AND channel_id=%s",
                (user_id, channel_id),
                fetchone=True
            )
            if requested:
                continue
        except Exception:
            # If the request table cannot be checked, fall back to the real
            # Telegram membership check below.
            pass

        try:
            member = bot.get_chat_member(chat_id=ch[1], user_id=user_id)

            # These statuses count as joined.
            joined_statuses = ("member", "administrator", "creator")

            if member.status not in joined_statuses:
                unjoined.append(ch)

        except Exception:
            # If bot cannot check the channel, keep it in the
            # force-join list instead of incorrectly approving.
            unjoined.append(ch)

    return unjoined


# ============================================================
# TELEGRAM JOIN REQUEST DETECTION
# ============================================================
@bot.chat_join_request_handler()
def handle_join_request(join_request):
    """
    Detect a user's Join Request for a configured private channel.

    IMPORTANT: This handler intentionally DOES NOT approve the request.
    It only records the request so the Force-Join flow can treat that
    channel as satisfied and lets the user continue in the bot.
    """
    user = join_request.from_user
    channel_id = str(join_request.chat.id)

    # Only apply this special flow to channels configured in Force Join.
    configured = None
    for ch in get_channels():
        if str(ch[1]) == channel_id:
            configured = ch
            break

    if configured is None:
        return

    try:
        db_execute(
            """
            INSERT INTO join_requests (user_id, channel_id)
            VALUES (%s, %s)
            ON CONFLICT (user_id, channel_id)
            DO UPDATE SET requested_at=CURRENT_TIMESTAMP
            """,
            (user.id, channel_id),
            commit=True
        )

        # Never call approve_chat_join_request() here.
        # The pending request remains pending until the channel admin acts.
        add_user(user.id, user)

        # If all configured Force-Join channels are now either joined or
        # requested, continue straight to the normal Start page. Otherwise
        # show the remaining Force-Join buttons.
        unjoined = get_unjoined_channels(user.id)
        if not unjoined:
            send_start_page(user.id, user)
        else:
            send_force_join_page(user.id, user)

    except Exception as e:
        print("Join request handling error:", e)

# ============================================================
# USER PAGES
# ============================================================
def send_force_join_page(chat_id, user, warn=None):
    unjoined = get_unjoined_channels(user.id)
    txt,entities = _get_formatted_payload(get_set, 'fj_text', user)
    m_id = get_set('fj_media_id'); m_type = get_set('fj_media_type')
    verify_txt = get_set('fj_verify_btn')
    markup = _new_markup(row_width=2)
    btns=[]
    for ch in unjoined:
        if ch[2] and ch[3]: btns.append(make_url_button(ch[2],ch[3]))
    if btns: _markup_add(markup,*btns)
    _markup_add(markup, make_callback_button(verify_txt,'verify_force_join',default_style='primary',empty_text='Verify'))
    if m_type=='photo' and m_id!='NONE':
        return _send_media_formatted(bot,'photo',chat_id,m_id,txt,entities,markup,warn=warn)
    elif m_type=='video' and m_id!='NONE':
        return _send_media_formatted(bot,'video',chat_id,m_id,txt,entities,markup,warn=warn)
    else:
        return _send_formatted(bot,chat_id,txt,entities,markup,warn=warn)

def send_start_page(chat_id, user, warn=None):
    if warn is None:
        w = []
        try:
            return send_start_page(chat_id, user, warn=w)
        finally:
            _maybe_notify_owner('controller', ADMIN_ID, w)
    txt,entities = _get_formatted_payload(get_set, 'start_text', user)
    m_id=get_set('start_media_id'); m_type=get_set('start_media_type')
    markup=build_keyboard_from_string(get_set('start_buttons'))
    if m_type=='photo' and m_id!='NONE':
        return _send_media_formatted(bot,'photo',chat_id,m_id,txt,entities,markup,warn=warn)
    if m_type=='video' and m_id!='NONE':
        return _send_media_formatted(bot,'video',chat_id,m_id,txt,entities,markup,warn=warn)
    return _send_formatted(bot,chat_id,txt,entities,markup,warn=warn)

@bot.message_handler(commands=["start"])
def start_cmd(message):
    user_id = message.from_user.id
    add_user(user_id)

    # STRICT FLOW:
    # 1) Check Force Join FIRST.
    # 2) If even one configured channel is not joined, NEVER show welcome.
    # 3) Welcome/Start page is shown only after successful verification.
    unjoined = get_unjoined_channels(user_id)

    if len(unjoined) > 0:
        send_force_join_page(
            message.chat.id,
            message.from_user
        )
        return

    # Controller welcome. Every user can use the controller; only the
    # controller admin gets the global admin panel.
    send_start_page(message.chat.id, message.from_user)

    mk = types.InlineKeyboardMarkup(row_width=1)
    mk.add(types.InlineKeyboardButton("➕ Connect Bot", callback_data="connect_bot"))
    mk.add(types.InlineKeyboardButton("🤖 My Connected Bots", callback_data="my_bots"))
    if is_admin(user_id):
        mk.add(types.InlineKeyboardButton("👑 Controller Admin", callback_data="controller_admin"))
    bot.send_message(
        message.chat.id,
        "🤖 <b>Multi Control Bot</b>\n\nConnect your own Telegram bot and manage it from here.",
        reply_markup=mk
    )

@bot.message_handler(commands=["mybots", "connectbot"])
def mybots_cmd(message):
    show_managed_bots(message.chat.id)

@bot.message_handler(commands=["admin"])
def admin_cmd(message):
    if is_admin(message.from_user.id):
        show_admin_main(message.chat.id)

def show_admin_main(chat_id):
    markup = types.InlineKeyboardMarkup(row_width=2)
    markup.add(
        types.InlineKeyboardButton('⚙️ Start Page',callback_data='menu_start'),
        types.InlineKeyboardButton('🔐 Force Join',callback_data='menu_fj'),
        types.InlineKeyboardButton('📢 Broadcast',callback_data='menu_bc'),
        types.InlineKeyboardButton('📺 Channels',callback_data='menu_channels'),
        types.InlineKeyboardButton('📊 Statistics',callback_data='menu_stats'),
        types.InlineKeyboardButton('🤖 My Bots',callback_data='my_bots'),
        types.InlineKeyboardButton('👥 Controller Users',callback_data='controller_users'),
        types.InlineKeyboardButton('🤖 Connected Bots',callback_data='controller_bots'),
        types.InlineKeyboardButton('📈 Controller Analytics',callback_data='controller_stats'),
        types.InlineKeyboardButton('📊 Bot User Counts',callback_data='controller_bot_users'),
        types.InlineKeyboardButton('🌐 Global Broadcast',callback_data='global_bcast_start')
    )
    _send_or_edit_menu(
        chat_id,
        '╔══════════════════════╗\n'
        '       <b>👑 CONTROLLER COMMAND</b>\n'
        '╚══════════════════════╝\n\n'
        '⚡ <b>System Control Centre</b>\n'
        'Manage controller settings, connected bots, owners and platform activity from one place.',
        reply_markup=markup
    )

# ============================================================
# ADMIN KEYBOARDS
# ============================================================
def get_modular_keyboard(prefix, is_bcast=False):
    markup = types.InlineKeyboardMarkup(row_width=2)

    markup.add(
        types.InlineKeyboardButton(
            "🖼️ Media",
            callback_data=prefix + "_edit_media"
        ),
        types.InlineKeyboardButton(
            "👀 See",
            callback_data=prefix + "_see_media"
        )
    )

    markup.add(
        types.InlineKeyboardButton(
            "abc Text",
            callback_data=prefix + "_edit_text"
        ),
        types.InlineKeyboardButton(
            "👀 See",
            callback_data=prefix + "_see_text"
        )
    )

    markup.add(
        types.InlineKeyboardButton(
            "🔘 Buttons",
            callback_data=prefix + "_edit_btn"
        ),
        types.InlineKeyboardButton(
            "👀 See",
            callback_data=prefix + "_see_btn"
        )
    )

    pin_key = "bcast_pin" if is_bcast else "start_pin"
    pin_status = (
        "✅ YES"
        if get_set(pin_key) == "YES"
        else "❌ NO"
    )

    markup.add(
        types.InlineKeyboardButton(
            "📌 Pin",
            callback_data=prefix + "_toggle_pin"
        ),
        types.InlineKeyboardButton(
            pin_status,
            callback_data=prefix + "_toggle_pin"
        )
    )

    markup.add(
        types.InlineKeyboardButton(
            "👀 Full preview",
            callback_data=prefix + "_full_prev"
        )
    )

    if is_bcast:
        markup.add(
            types.InlineKeyboardButton("📨 Ready-made Post", callback_data="bc_edit_post"),
            types.InlineKeyboardButton("👀 See Saved Post", callback_data="bc_see_post")
        )
        markup.add(
            types.InlineKeyboardButton(
                "⬅️ Back",
                callback_data="adm_home"
            ),
            types.InlineKeyboardButton(
                "Next ➡️",
                callback_data="bc_next_send"
            )
        )
    else:
        markup.add(
            types.InlineKeyboardButton(
                "🏠 Menu",
                callback_data="adm_home"
            ),
            types.InlineKeyboardButton(
                "⬅️ Back",
                callback_data="adm_home"
            )
        )

    return markup

def get_fj_keyboard():
    markup = types.InlineKeyboardMarkup(row_width=2)
    fj_enabled = get_set("fj_enabled") == "YES"
    markup.add(
        types.InlineKeyboardButton(
            "🟢 Force Join: ON" if fj_enabled else "🔴 Force Join: OFF",
            callback_data="fj_toggle_enabled"
        )
    )

    markup.add(
        types.InlineKeyboardButton(
            "🖼️ Media",
            callback_data="fj_edit_media"
        ),
        types.InlineKeyboardButton(
            "👀 See",
            callback_data="fj_see_media"
        )
    )

    markup.add(
        types.InlineKeyboardButton(
            "📝 Text",
            callback_data="fj_edit_text"
        ),
        types.InlineKeyboardButton(
            "👀 See",
            callback_data="fj_see_text"
        )
    )

    markup.add(
        types.InlineKeyboardButton(
            "✏️ Verify Button Edit",
            callback_data="fj_edit_btn"
        ),
        types.InlineKeyboardButton(
            "👀 See",
            callback_data="fj_see_btn"
        )
    )

    markup.add(
        types.InlineKeyboardButton(
            "👀 Full preview",
            callback_data="fj_full_prev"
        )
    )

    markup.add(
        types.InlineKeyboardButton(
            "🏠 Menu",
            callback_data="adm_home"
        ),
        types.InlineKeyboardButton(
            "⬅️ Back",
            callback_data="adm_home"
        )
    )

    return markup



# ============================================================
# TELEGRAM FORMAT / TEMPLATE HELPERS
# ============================================================
def _message_html(message, caption=False):
    """Legacy HTML representation; kept as a fallback for old settings."""
    if caption:
        value=getattr(message,'html_caption',None)
        if value:
            return value
        value=getattr(message,'caption',None)
    else:
        value=getattr(message,'html_text',None)
        if value:
            return value
        value=getattr(message,'text',None)
    return value or ''

def _entity_dict(entity):
    """Serialize Telegram MessageEntity without losing custom emoji IDs."""
    keys=('type','offset','length','url','language','custom_emoji_id')
    out={}
    for k in keys:
        v=getattr(entity,k,None)
        if v is not None:
            out[k]=v
    # text_mention/user is uncommon but preserving it is useful.
    u=getattr(entity,'user',None)
    if u is not None:
        out['user']={
            'id':getattr(u,'id',0),
            'is_bot':getattr(u,'is_bot',False),
            'first_name':getattr(u,'first_name','') or '',
            'last_name':getattr(u,'last_name','') or '',
            'username':getattr(u,'username',None),
        }
    return out

def _entity_objects(raw):
    """Turn stored JSON entities back into pyTelegramBotAPI objects.

    Never silently downgrade a custom-emoji entity to a normal Unicode emoji.
    If the installed pyTelegramBotAPI is too old to construct it, fail clearly.
    """
    if not raw or raw in ('NONE','[]'):
        return []
    data=json.loads(raw) if isinstance(raw,str) else raw
    result=[]
    for d in data or []:
        if not isinstance(d,dict) or not d.get('type'):
            continue
        kw={k:v for k,v in d.items() if k in ('type','offset','length','url','language','custom_emoji_id')}
        try:
            result.append(types.MessageEntity(**kw))
        except Exception as e:
            if kw.get('type') == 'custom_emoji':
                raise RuntimeError(
                    'Installed pyTelegramBotAPI cannot create Telegram custom_emoji MessageEntity. '
                    'Upgrade pyTelegramBotAPI before using Premium/custom emoji formatting.'
                ) from e
            raise
    return result

def _utf16_len(text):
    return len(str(text).encode('utf-16-le')) // 2

def _replace_template_with_entities(text, entities, user=None):
    """Replace placeholders while shifting Telegram UTF-16 entity offsets.

    This is preferable to converting through HTML because custom-emoji entities
    contain an emoji document ID and Telegram can render them exactly as sent.
    """
    text=str(text or '')
    if user is None:
        class _U: pass
        user=_U(); user.first_name='User'; user.username=''; user.id=''
    replacements={
        '{first_name}':str(getattr(user,'first_name','') or 'User'),
        '{username}':('@'+str(getattr(user,'username','')) if getattr(user,'username','') else ''),
        '{user_id}':str(getattr(user,'id','') or ''),
    }
    # Build output plus mapping from every original UTF-16 boundary to output.
    out=[]
    boundary={0:0}
    pos=0
    out_u16=0
    while pos < len(text):
        matched=None
        for token,repl in replacements.items():
            if text.startswith(token,pos):
                matched=(token,repl); break
        if matched:
            token,repl=matched
            token_u16=_utf16_len(token); repl_u16=_utf16_len(repl)
            out.append(repl)
            # Map the whole placeholder to the replacement span.
            boundary[_utf16_len(text[:pos])] = out_u16
            boundary[_utf16_len(text[:pos])+token_u16] = out_u16+repl_u16
            out_u16 += repl_u16
            pos += len(token)
        else:
            ch=text[pos]
            ch_u16=_utf16_len(ch)
            out.append(ch)
            boundary[_utf16_len(text[:pos])] = out_u16
            out_u16 += ch_u16
            boundary[_utf16_len(text[:pos+1])] = out_u16
            pos += 1
    original_total=_utf16_len(text)
    boundary[original_total]=out_u16

    def mapped(offset):
        if offset in boundary: return boundary[offset]
        # Offsets normally land on UTF-16 boundaries. For safety, clamp to the
        # nearest known boundary instead of silently dropping an entity.
        keys=sorted(boundary)
        prev=0
        for k in keys:
            if k>offset: break
            prev=k
        return boundary[prev]

    new_entities=[]
    for ent in entities or []:
        try:
            d=_entity_dict(ent) if not isinstance(ent,dict) else dict(ent)
            a=int(d.get('offset',0)); b=a+int(d.get('length',0))
            na=mapped(a); nb=mapped(b)
            if nb<=na: continue
            d['offset']=na; d['length']=nb-na
            new_entities.append(d)
        except Exception:
            pass
    return ''.join(out), _entity_objects(new_entities)

def _safe_placeholder(value):
    return html.escape(str(value or 'User'), quote=False)

def _render_template(value, user=None):
    """Legacy HTML template replacement for old stored HTML settings."""
    if value is None:
        return ''
    if user is None:
        class _U: pass
        user=_U(); user.first_name='User'; user.username=''; user.id=''
    replacements={
        '{first_name}': _safe_placeholder(getattr(user,'first_name','') or 'User'),
        '{username}': _safe_placeholder('@'+getattr(user,'username','') if getattr(user,'username','') else ''),
        '{user_id}': html.escape(str(getattr(user,'id','') or ''),quote=False),
    }
    out=str(value)
    for k,v in replacements.items(): out=out.replace(k,v)
    return out

def _store_formatted_setting(setter, text_key, message):
    """Store raw text + Telegram entities + HTML fallback.

    Raw text and MessageEntity data are the canonical representation. This
    preserves bold/italic/quotes/spoilers/links/code AND custom emojis.
    """
    raw=getattr(message,'text',None)
    is_caption=False
    if raw is None:
        raw=getattr(message,'caption',None)
        is_caption=True
    raw=raw or ''
    setter(text_key, raw)
    entities=getattr(message,'caption_entities',None) if is_caption else getattr(message,'entities',None)
    if entities:
        setter(text_key+'_entities',json.dumps([_entity_dict(e) for e in entities],ensure_ascii=False))
    else:
        setter(text_key+'_entities','[]')
    rendered=_message_html(message,caption=is_caption)
    if rendered: setter(text_key+'_html',rendered)
    return count_custom_emoji(entities)

def _get_formatted_payload(getter,text_key,user=None):
    """Return (text, entities) for exact Telegram rendering."""
    raw=getter(text_key)
    ent_raw=getter(text_key+'_entities')
    if raw and raw!='NONE' and ent_raw and ent_raw not in ('NONE','[]'):
        try:
            data=json.loads(ent_raw)
            text, entities=_replace_template_with_entities(raw,data,user)
            return text,entities
        except Exception:
            pass
    # Backward compatibility for settings saved by older versions.
    html_value=getter(text_key+'_html')
    if html_value and html_value!='NONE':
        return _render_template(html_value,user),[]
    return _render_template(raw,user),[]

# ------------------------------------------------------------
# PREMIUM EMOJI SAFE SENDING
# ------------------------------------------------------------
# Telegram rule (Bot API 9.4+): custom/Premium emoji can be sent by a bot in
# private/group chats when the OWNER of the bot has Telegram Premium (or the
# bot owns a Fragment username).  The bot sends the exact entities that the
# owner typed, so the emoji arrives to every user exactly as the owner wrote it.
def _has_custom_emoji(entities):
    return any(getattr(e, 'type', None) == 'custom_emoji' for e in (entities or []))

def _without_custom_emoji(entities):
    return [e for e in (entities or []) if getattr(e, 'type', None) != 'custom_emoji']

_NOT_RETRYABLE = ('chat not found', 'peer_id_invalid', 'user is deactivated', 'blocked',
                  'forbidden', 'user not found', 'bot was kicked', 'not enough rights')

def _retryable(err):
    if getattr(err, 'error_code', None) != 400:
        return False
    low = str(err).lower()
    return not any(s in low for s in _NOT_RETRYABLE)

def _build_attempts(entities, reply_markup, plain=False):
    """Ordered send attempts: exact Premium formatting first, softer fallbacks after."""
    ents = list(entities or [])
    twin = getattr(reply_markup, '_twin', None) if getattr(reply_markup, '_has_icons', False) else None
    entity_mode = bool(ents) or plain
    pm = '' if entity_mode else None        # '' = no parse_mode, entities are used as-is
    attempts = [('full', ents, reply_markup, pm)]
    if twin is not None:
        attempts.append(('button_icons', ents, twin, pm))
    markup = twin if twin is not None else reply_markup
    if _has_custom_emoji(ents):
        attempts.append(('custom_emoji', _without_custom_emoji(ents), markup, ''))
    if ents:
        attempts.append(('entities', [], markup, ''))
    elif not entity_mode:
        attempts.append(('html', [], markup, ''))
    return attempts

_DROPPED_NOTE = 'SILENT_DROP: Telegram ne Premium emoji bina error ke hata diya.'

_FALLBACK_TEXT = {
    'button_icons': 'Button ka Premium emoji icon Telegram ne reject kiya - normal emoji dikhaya gaya.',
    'custom_emoji': 'Text ka Premium emoji Telegram ne reject kiya - normal emoji ke saath bheja gaya.',
    'entities': 'Formatting reject hui - plain text bheja gaya.',
    'html': 'HTML formatting reject hui - plain text bheja gaya.',
}

def _run_attempts(send_fn, attempts, warn=None):
    first_err = None
    for i, (label, ents, markup, pm) in enumerate(attempts):
        try:
            msg = send_fn(ents, markup, pm)
        except Exception as e:
            if first_err is None:
                first_err = e
            if not _retryable(e):
                raise
            if i == len(attempts) - 1:
                raise first_err
            continue
        if i > 0:
            note = _FALLBACK_TEXT.get(label, label) + ' | ' + str(first_err)[:200]
            print('Premium-emoji fallback used:', note)
            if warn is not None:
                warn.append(note)
        elif _has_custom_emoji(ents):
            # Telegram may accept the request but silently strip custom emoji when the
            # bot is not allowed to use them. The returned message shows the truth.
            got = getattr(msg, 'entities', None) or getattr(msg, 'caption_entities', None) or []
            if not _has_custom_emoji(got):
                print('Premium emoji SILENTLY dropped by Telegram for this bot.')
                if warn is not None:
                    warn.append(_DROPPED_NOTE)
        return msg

def _send_formatted(bot_obj, chat_id, text, entities=None, reply_markup=None,
                    warn=None, plain=False, **kwargs):
    """Send text with the owner's exact Telegram entities (bold, quote, Premium emoji...).

    plain=True sends the text literally (no HTML parsing) - used for replies.
    """
    def _send(ents, markup, pm):
        kw = dict(kwargs)
        if pm is not None:
            kw['parse_mode'] = pm
        return bot_obj.send_message(chat_id, text, entities=ents or None,
                                    reply_markup=markup, **kw)
    return _run_attempts(_send, _build_attempts(entities, reply_markup, plain), warn)

def _send_media_formatted(bot_obj, kind, chat_id, media_id, caption, entities=None,
                          reply_markup=None, warn=None, plain=False, **kwargs):
    method = bot_obj.send_photo if kind == 'photo' else bot_obj.send_video

    def _send(ents, markup, pm):
        kw = dict(kwargs)
        if pm is not None:
            kw['parse_mode'] = pm
        return method(chat_id, media_id, caption=caption,
                      caption_entities=(ents or None), reply_markup=markup, **kw)
    return _run_attempts(_send, _build_attempts(entities, reply_markup, plain), warn)

def _notify_emoji_warning(chat_id, warn, bot_obj=None):
    """Tell the owner when Telegram refused / silently removed Premium emoji."""
    if not warn:
        return
    try:
        if any(str(w).startswith('SILENT_DROP') for w in warn):
            text = (
                "❌ <b>Telegram is bot se Premium emoji hata raha hai</b> (koi error nahi deta, "
                "chupchaap normal emoji bana deta hai).\n\n"
                "Bot ka code sahi hai - problem <b>bot ki eligibility</b> ki hai. Telegram rule: "
                "custom emoji sirf wahi bot bhej sakta hai jiske <b>owner account</b> me "
                "Telegram Premium ho (ya bot ke paas Fragment username ho).\n\n"
                "✅ Check karein:\n"
                "1) Premium wale account se @BotFather → /mybots me ye bot dikhna chahiye "
                "(bot usi account se bana ho).\n"
                "2) Agar bot kisi aur account se bana hai, to us account me Premium chahiye.\n"
                "3) Controller bot aur har connected bot ka owner alag check hota hai."
            )
        else:
            text = (
                "⚠️ <b>Premium emoji normal emoji ki tarah gaya.</b>\n\n"
                f"<code>{html.escape(str(warn[0])[:350], quote=False)}</code>\n\n"
                "✅ Fix: bot ke <b>owner account</b> (jisne @BotFather se bot banaya) me "
                "<b>Telegram Premium</b> active hona chahiye (ya bot ke paas Fragment username ho)."
            )
        (bot_obj or bot).send_message(chat_id, text, parse_mode='HTML')
    except Exception as e:
        print('emoji warning send failed:', e)

_EMOJI_NOTIFIED = {}

def _maybe_notify_owner(key, chat_id, warn):
    """Real-user sends: warn the owner at most once per hour per bot."""
    if not warn:
        return
    now = time.time()
    if now - _EMOJI_NOTIFIED.get(key, 0) < 3600:
        return
    _EMOJI_NOTIFIED[key] = now
    _notify_emoji_warning(chat_id, warn)

def _probe_custom_emoji(bot_obj, chat_id, emoji_id, char, length):
    """Send ONE Premium emoji, check whether Telegram kept it, delete it.
    Returns (True|False|None, error_text)."""
    try:
        ent = types.MessageEntity('custom_emoji', 0, length, custom_emoji_id=emoji_id)
        sent = bot_obj.send_message(chat_id, char, entities=[ent], parse_mode='')
    except Exception as e:
        return None, str(e)
    kept = _has_custom_emoji(getattr(sent, 'entities', None))
    try:
        bot_obj.delete_message(chat_id, sent.message_id)
    except Exception:
        pass
    return kept, ''

def _probe_and_report(sender_bot, target_chat, message, report_chat, label):
    """After the owner saves Premium emoji, test right away whether this bot can send them."""
    try:
        all_ce = [e for e in (getattr(message, 'entities', None) or [])
                  if getattr(e, 'type', None) == 'custom_emoji']
        ent = next((e for e in all_ce if getattr(e, 'custom_emoji_id', None)), None)
        if all_ce and ent is None:
            bot.send_message(report_chat,
                '❌ Premium emoji ki ID library se nahi mil rahi - pyTelegramBotAPI purani hai.\n'
                'requirements.txt me <code>pyTelegramBotAPI</code> ko latest karein '
                '(<code>pip install -U pyTelegramBotAPI</code>) aur redeploy karein.', parse_mode='HTML')
            return
        if ent is None or sender_bot is None:
            return
        raw = (message.text or '').encode('utf-16-le')
        char = raw[ent.offset * 2:(ent.offset + ent.length) * 2].decode('utf-16-le', 'ignore') or '🙂'
        ok, err = _probe_custom_emoji(sender_bot, target_chat, ent.custom_emoji_id, char, ent.length)
        if ok is True:
            bot.send_message(report_chat, f'✅ Test pass: {label} Premium emoji bhej sakta hai.', parse_mode='')
        elif ok is False:
            _notify_emoji_warning(report_chat, [_DROPPED_NOTE])
        else:
            bot.send_message(report_chat,
                f'ℹ️ Premium-emoji test nahi ho saka ({label}): {err[:150]}\n'
                'Connected bot ko ek baar /start karke text dobara save karein.', parse_mode='')
    except Exception as e:
        print('premium probe failed:', e)

def _see_formatted_text(bot_obj, chat_id, title, getter, key, user=None):
    """Show a saved text exactly as users will see it (Premium emoji included)."""
    warn = []
    try:
        txt, entities = _get_formatted_payload(getter, key, user)
        bot_obj.send_message(chat_id, title, parse_mode='HTML')
        _send_formatted(bot_obj, chat_id, txt, entities, warn=warn)
        _notify_emoji_warning(chat_id, warn, bot_obj)
    except Exception as e:
        bot_obj.send_message(chat_id, '❌ Text show nahi ho saka: ' + str(e)[:300], parse_mode='')

def _relay_reply(bot_obj, to_chat, message, warn=None):
    """Deliver an owner reply. Text keeps every Telegram entity (Premium emoji included)."""
    if getattr(message, 'content_type', '') == 'text' and message.text:
        return _send_formatted(bot_obj, to_chat, message.text, list(message.entities or []),
                               warn=warn, plain=True)
    return bot_obj.copy_message(to_chat, message.chat.id, message.message_id)

def _check_custom_emoji_support():
    try:
        e = types.MessageEntity(type='custom_emoji', offset=0, length=2, custom_emoji_id='1')
        if e.to_dict().get('custom_emoji_id') != '1':
            raise RuntimeError('custom_emoji_id not serialised')
        print('Premium/custom emoji support: OK')
    except Exception as ex:
        print('WARNING: installed pyTelegramBotAPI cannot handle custom emoji:', ex,
              '- run: pip install -U pyTelegramBotAPI')

# ============================================================
# CONNECTED-BOT CONTROLLER
# ============================================================
MANAGED_BOTS = {}
MANAGED_STOPS = {}
MANAGED_LOCK = threading.Lock()
MANAGED_FLOW = {}

# Callback navigation edits the existing controller message instead of
# creating a new message on every tap. If Telegram cannot edit that message,
# the helper safely falls back to sending a fresh one.
_MENU_EDIT_CONTEXT = {}

def _send_or_edit_menu(chat_id, text, reply_markup=None, parse_mode='HTML'):
    context = _MENU_EDIT_CONTEXT.pop(chat_id, None)
    if context:
        message_id, content_type = context
        try:
            if content_type in ('photo', 'video', 'animation', 'document'):
                return bot.edit_message_caption(
                    chat_id, message_id, caption=text,
                    reply_markup=reply_markup, parse_mode=parse_mode
                )
            return bot.edit_message_text(
                text, chat_id, message_id,
                reply_markup=reply_markup, parse_mode=parse_mode,
                disable_web_page_preview=True
            )
        except Exception as edit_error:
            # "message is not modified" means the desired screen is already shown.
            if 'message is not modified' in str(edit_error).lower():
                return None
            print('Menu edit fallback:', str(edit_error)[:180])
    return bot.send_message(
        chat_id, text, reply_markup=reply_markup, parse_mode=parse_mode,
        disable_web_page_preview=True
    )


MANAGED_DEFAULTS = {
    "fj_enabled": "NO",
    "fj_text": "नमस्ते <b>{first_name}</b>\n\nकृपया सभी चैनल join करें।",
    "fj_media_id": "NONE", "fj_media_type": "NONE",
    "fj_verify_btn": "#g जाँच करें / Try Again",
    "start_text": "👋 स्वागत है <b>{first_name}</b>!",
    "start_media_id": "NONE", "start_media_type": "NONE",
    "start_buttons": "NONE", "start_pin": "NO",
    "bcast_text": "📢 <b>नई सूचना!</b>",
    "bcast_media_id": "NONE", "bcast_media_type": "NONE",
    "bcast_buttons": "NONE", "bcast_pin": "NO",
    "autodm_text": "👋 Welcome! धन्यवाद join करने के लिए।",
    "autodm_media_id": "NONE", "autodm_media_type": "NONE",
    "autodm_buttons": "NONE", "autodm_pin": "NO",
    "autodm_enabled": "NO",
    "dmleave_text": "👋 <b>{first_name}</b>, आप हमारे चैनल से leave हो गए हैं।",
    "dmleave_media_id": "NONE", "dmleave_media_type": "NONE",
    "dmleave_buttons": "NONE", "dmleave_pin": "NO",
    "dmleave_enabled": "NO",
}

def mdb(q, params=(), one=False, all_rows=False, commit=False):
    return db_execute(q, params, fetchone=one, fetchall=all_rows, commit=commit)

def mget(bot_db_id, key):
    row=mdb("SELECT val FROM managed_settings WHERE bot_id=%s AND key=%s",(bot_db_id,key),one=True)
    return row[0] if row else MANAGED_DEFAULTS.get(key,"NONE")

def mset(bot_db_id,key,val):
    mdb("""INSERT INTO managed_settings(bot_id,key,val) VALUES(%s,%s,%s)
           ON CONFLICT(bot_id,key) DO UPDATE SET val=EXCLUDED.val""",(bot_db_id,key,str(val)),commit=True)

def ensure_managed_defaults(bot_db_id):
    for k,v in MANAGED_DEFAULTS.items():
        mdb("INSERT INTO managed_settings(bot_id,key,val) VALUES(%s,%s,%s) ON CONFLICT(bot_id,key) DO NOTHING",(bot_db_id,k,v),commit=True)

def managed_info(bot_db_id):
    return mdb("SELECT id,owner_id,bot_token,bot_id,bot_username,bot_name,status FROM managed_bots WHERE id=%s",(bot_db_id,),one=True)

def managed_info_any(bot_db_id):
    return mdb("SELECT id,owner_id,bot_token,bot_id,bot_username,bot_name,status FROM managed_bots WHERE id=%s",
               (bot_db_id,),one=True)

def managed_is_owner_any_status(bot_db_id,user_id):
    row=managed_info_any(bot_db_id)
    return bool(row and int(row[1] or 0)==int(user_id))

def reconnect_existing_bot(message, bot_db_id):
    owner_id=message.from_user.id
    token=(message.text or '').strip()
    if ':' not in token:
        bot.send_message(message.chat.id,'❌ Invalid BotFather token.')
        return
    if not managed_is_owner_any_status(bot_db_id,owner_id):
        bot.send_message(message.chat.id,'❌ यह आपका bot नहीं है.')
        return
    try:
        ensure_manager_user(message.from_user)
        mb=telebot.TeleBot(token,parse_mode='HTML')
        me=mb.get_me()
        row=managed_info_any(bot_db_id)
        if not row or int(row[1] or 0)!=owner_id:
            raise ValueError('Bot ownership check failed.')
        if int(me.id) != int(row[3]):
            bot.send_message(message.chat.id,
                '❌ यह उसी bot का token नहीं है.\n'
                'उसी bot का current BotFather token भेजें.')
            return

        old=MANAGED_BOTS.pop(bot_db_id,None)
        MANAGED_STOPS.pop(bot_db_id,None)
        try:
            if old: old.stop_polling()
        except Exception:
            pass

        mdb("""UPDATE managed_bots
               SET bot_token=%s, token_ciphertext=%s,
                   bot_username=%s, bot_name=%s, status='active'
               WHERE id=%s AND owner_id=%s""",
            (token,token,me.username or '',me.first_name or '',bot_db_id,owner_id),
            commit=True)
        ensure_managed_defaults(bot_db_id)
        threading.Thread(target=run_managed_bot,args=(bot_db_id,token),daemon=True).start()

        bot.send_message(
            message.chat.id,
            f'✅ <b>@{me.username or me.first_name}</b> reconnected successfully! 🎉\n\n'
            '♻️ Your previous settings and data are still saved.',
            reply_markup=types.InlineKeyboardMarkup().add(
                types.InlineKeyboardButton('⚙️ Open Control Panel',callback_data=f'mbot_{bot_db_id}')
            )
        )
    except Exception as e:
        bot.send_message(message.chat.id,'❌ Reconnect failed: '+str(e)[:500])

def owner_bot_ids(owner_id):
    return mdb("SELECT id,bot_username,bot_name,status FROM managed_bots WHERE owner_id=%s ORDER BY id",(owner_id,),all_rows=True) or []

def managed_channels(bot_db_id):
    return mdb("SELECT id,channel_id,title,link FROM managed_channels WHERE bot_id=%s ORDER BY id",(bot_db_id,),all_rows=True) or []

def managed_leave_channels(bot_db_id):
    """Channels whose leave events trigger DMOnLeave (separate from Force-Join channels)."""
    return mdb("SELECT id,channel_id,title,link FROM managed_leave_channels WHERE bot_id=%s ORDER BY id",(bot_db_id,),all_rows=True) or []

def managed_is_owner(bot_db_id,user_id):
    row=mdb("SELECT 1 FROM managed_bots WHERE id=%s AND owner_id=%s AND status='active'",(bot_db_id,user_id),one=True)
    return bool(row)

def managed_add_user(bot_db_id,user):
    try:
        mdb("""INSERT INTO managed_users(bot_id,user_id,first_name,username,status,last_seen_at)
             VALUES(%s,%s,%s,%s,'active',CURRENT_TIMESTAMP)
             ON CONFLICT(bot_id,user_id) DO UPDATE SET first_name=EXCLUDED.first_name,username=EXCLUDED.username,last_seen_at=CURRENT_TIMESTAMP""",
            (bot_db_id,user.id,user.first_name or '',user.username or ''),commit=True)
    except Exception as e: print('managed user save:',e)

def managed_record_start_link(bot_db_id, user, payload):
    """Attribute a bot deep-link /start payload once per user (first-touch)."""
    payload = (payload or '').strip()
    if not payload or len(payload) > 64:
        return None
    try:
        link = mdb(
            "SELECT id FROM managed_start_links WHERE bot_id=%s AND payload=%s",
            (bot_db_id, payload), one=True
        )
        if not link:
            return None
        row = mdb("""
            INSERT INTO managed_start_link_users(bot_id,user_id,link_id)
            VALUES(%s,%s,%s)
            ON CONFLICT(bot_id,user_id) DO NOTHING
            RETURNING link_id
        """, (bot_db_id, user.id, link[0]), one=True, commit=True)
        return row[0] if row else None
    except Exception as e:
        print('managed start-link attribution:', e)
        return None


def managed_start_links_menu(chat_id, bot_db_id):
    rows = mdb("""
        SELECT l.id,l.name,l.payload,l.created_at,
               COUNT(u.user_id) AS total,
               COUNT(u.user_id) FILTER (WHERE (u.first_seen_at AT TIME ZONE 'Asia/Kolkata')::date=(CURRENT_TIMESTAMP AT TIME ZONE 'Asia/Kolkata')::date) AS today
        FROM managed_start_links l
        LEFT JOIN managed_start_link_users u ON u.link_id=l.id
        WHERE l.bot_id=%s
        GROUP BY l.id,l.name,l.payload,l.created_at
        ORDER BY l.id DESC
    """, (bot_db_id,), all_rows=True) or []
    info = managed_info(bot_db_id)
    username = (info[4] or '').lstrip('@') if info else ''
    body = ["🔗 <b>Bot Tracking Links</b>",
            "हर link आपके connected BOT के /start पर खुलेगा।",
            "एक user को केवल उसके पहले tracking link में count किया जाएगा।", ""]
    if not username:
        body.append("❌ Bot username उपलब्ध नहीं है। पहले bot connect/reconnect करें।")
    for lid,name,payload,created,total,today in rows[:30]:
        url=f"https://t.me/{username}?start={payload}" if username else "(username unavailable)"
        body.append(f"🏷️ <b>{html.escape(name,quote=False)}</b> — Today: <b>{today}</b> | Total: <b>{total}</b>\n<code>{html.escape(url,quote=False)}</code>")
    if len(rows)>30:
        body.append(f"\nपहले 30 links दिखाए गए हैं; कुल {len(rows)} links.")
    mk=types.InlineKeyboardMarkup(row_width=1)
    mk.add(types.InlineKeyboardButton("➕ Create Tracking Link",callback_data=f"mlinkcreate_{bot_db_id}"))
    mk.add(types.InlineKeyboardButton("🔄 Refresh Stats",callback_data=f"mlinkrefresh_{bot_db_id}"))
    mk.add(types.InlineKeyboardButton("⬅️ Back to Bot Panel",callback_data=f"mbot_{bot_db_id}"))
    _send_or_edit_menu(chat_id,"\n".join(body),reply_markup=mk)


def managed_create_start_link_prompt(chat_id, bot_db_id):
    prompt=bot.send_message(
        chat_id,
        "🏷️ इस BOT tracking link का नाम भेजें।\n"
        "उदाहरण: Facebook Ads December / Instagram / YouTube\n\n"
        "Cancel करने के लिए CANCEL लिखें."
    )
    bot.register_next_step_handler(prompt, managed_save_start_link, bot_db_id)


def managed_save_start_link(message, bot_db_id):
    if not managed_is_owner(bot_db_id, message.from_user.id):
        return
    name=(message.text or '').strip()
    if not name or name.upper()=='CANCEL':
        bot.send_message(message.chat.id,'❎ Link creation cancelled.')
        return
    name=name[:80]
    info=managed_info(bot_db_id)
    username=(info[4] or '').lstrip('@') if info else ''
    if not username:
        bot.send_message(message.chat.id,'❌ Connected bot का username नहीं मिला। Bot को reconnect करें.')
        return
    payload='src_'+secrets.token_urlsafe(9).replace('-','').replace('_','')[:20]
    try:
        mdb("INSERT INTO managed_start_links(bot_id,name,payload) VALUES(%s,%s,%s)",
            (bot_db_id,name,payload),commit=True)
        url=f"https://t.me/{username}?start={payload}"
        bot.send_message(
            message.chat.id,
            "✅ <b>Bot tracking link created!</b>\n\n"
            f"🏷️ Name: <b>{html.escape(name,quote=False)}</b>\n"
            f"🔗 <code>{html.escape(url,quote=False)}</code>\n\n"
            "इस link से जो नया user bot पर Start करेगा, वह इसी source में count होगा।",
            reply_markup=types.InlineKeyboardMarkup().add(
                types.InlineKeyboardButton("📊 View Tracking Stats",callback_data=f"mlinkstats_{bot_db_id}")
            )
        )
    except Exception as e:
        bot.send_message(message.chat.id,'❌ Link create नहीं हुआ: '+str(e)[:250])


def managed_blocked(bot_db_id,user_id):
    row=mdb("SELECT status FROM managed_users WHERE bot_id=%s AND user_id=%s",(bot_db_id,user_id),one=True)
    return bool(row and row[0]=='blocked')

def managed_button_markup(bot_db_id,key):
    return build_keyboard_from_string(mget(bot_db_id,key))

def managed_user_for_chat(bot_db_id, chat_id):
    row=mdb("SELECT user_id,first_name,username FROM managed_users WHERE bot_id=%s AND user_id=%s",(bot_db_id,chat_id),one=True)
    if not row: return None
    class U: pass
    u=U(); u.id=row[0]; u.first_name=row[1] or 'User'; u.username=row[2] or ''
    return u

def managed_send_payload(mbot, chat_id, bot_db_id, prefix, pin=False, user=None, warn=None):
    if warn is None:
        w = []
        try:
            return managed_send_payload(mbot, chat_id, bot_db_id, prefix, pin, user, warn=w)
        finally:
            _maybe_notify_owner('m%s' % bot_db_id, OWNER_ID_FOR_BOT(bot_db_id), w)
    if user is None:
        user=managed_user_for_chat(bot_db_id,chat_id)
    txt,entities=_get_formatted_payload(lambda key: mget(bot_db_id,key),prefix+'_text',user)
    mid=mget(bot_db_id,prefix+'_media_id')
    mt=mget(bot_db_id,prefix+'_media_type')
    markup=managed_button_markup(bot_db_id,prefix+'_buttons')
    if mt=='photo' and mid!='NONE':
        msg=_send_media_formatted(mbot,'photo',chat_id,mid,txt,entities,markup,warn=warn)
    elif mt=='video' and mid!='NONE':
        msg=_send_media_formatted(mbot,'video',chat_id,mid,txt,entities,markup,warn=warn)
    else:
        msg=_send_formatted(mbot,chat_id,txt,entities,markup,warn=warn)
    if pin and msg:
        try: mbot.pin_chat_message(chat_id,msg.message_id)
        except Exception: pass
    return msg

def managed_unjoined(bot_db_id,user_id,mbot):
    out=[]
    for ch in managed_channels(bot_db_id):
        cid=str(ch[1])
        requested=mdb("SELECT 1 FROM managed_join_requests WHERE bot_id=%s AND user_id=%s AND channel_id=%s",(bot_db_id,user_id,cid),one=True)
        if requested: continue
        try:
            cm=mbot.get_chat_member(cid,user_id)
            if cm.status in ('member','administrator','creator') or (cm.status=='restricted' and getattr(cm,'is_member',False)):
                continue
        except Exception:
            # If Telegram cannot verify a channel, keep it in the list so the owner can fix it.
            pass
        out.append(ch)
    return out

def managed_start_page(mbot,bot_db_id,user,warn=None):
    if managed_blocked(bot_db_id,user.id): return
    # Per-connected-bot Force Join switch; starts OFF until the owner enables it.
    missing = managed_unjoined(bot_db_id,user.id,mbot) if mget(bot_db_id,'fj_enabled') == 'YES' else []
    if missing:
        mk=_new_markup(row_width=2)
        for ch in missing:
            if ch[2] and ch[3]: _markup_add(mk,make_url_button(ch[2],ch[3]))
        _markup_add(mk,make_callback_button(mget(bot_db_id,'fj_verify_btn'),f'mverify_{bot_db_id}',default_style='primary',empty_text='Verify'))
        txt,entities=_get_formatted_payload(lambda key: mget(bot_db_id,key),'fj_text',user)
        mid=mget(bot_db_id,'fj_media_id'); mt=mget(bot_db_id,'fj_media_type')
        if mt=='photo' and mid!='NONE':
            _send_media_formatted(mbot,'photo',user.id,mid,txt,entities,mk,warn=warn)
        elif mt=='video' and mid!='NONE':
            _send_media_formatted(mbot,'video',user.id,mid,txt,entities,mk,warn=warn)
        else:
            _send_formatted(mbot,user.id,txt,entities,mk,warn=warn)
        return
    managed_send_payload(mbot,user.id,bot_db_id,'start',mget(bot_db_id,'start_pin')=='YES',user,warn=warn)

def managed_autodm(mbot,bot_db_id,user_id,user=None):
    if mget(bot_db_id,'autodm_enabled')!='YES' or managed_blocked(bot_db_id,user_id): return
    try:
        managed_send_payload(mbot,user_id,bot_db_id,'autodm',mget(bot_db_id,'autodm_pin')=='YES',user)
    except Exception as e: print('AutoDM error:',e)

# Last join/leave event seen per connected bot (in memory) - shown by "Check DMOnLeave".
LEAVE_DIAG = {}
_LEAVE_NOTIFIED = {}

def _leave_diag(bot_db_id, **kw):
    d = LEAVE_DIAG.setdefault(bot_db_id, {})
    if 'chat' in kw:                # a brand-new event
        d.clear(); d['ts'] = time.time()
    d.update(kw)

def _channel_matches(stored, chat):
    """Stored channel id may be -100123..., 123..., or @username - match all of them."""
    raw = str(stored or '').strip()
    real = str(getattr(chat, 'id', ''))
    if not raw:
        return False
    if raw == real:
        return True
    uname = (getattr(chat, 'username', None) or '').lower()
    if uname and raw.lower().lstrip('@') == uname:
        return True
    return raw.lstrip('-') == real.replace('-100', '', 1).lstrip('-')

def _leave_channel_configured(bot_db_id, chat):
    """True if leaving this chat should trigger DMOnLeave.

    Uses the LeaveDM Channels list. Backward compatible: while that list is still
    empty, the old behaviour (Force-Join channels) keeps working.
    """
    rows = managed_leave_channels(bot_db_id)
    if not rows:
        rows = managed_channels(bot_db_id)
    return any(_channel_matches(r[1], chat) for r in rows)

def _leave_fail_reason(err):
    low = str(err).lower()
    if "can't initiate" in low or 'cant initiate' in low:
        return "is user ne connected bot ko /start nahi kiya (Telegram bot ko pehla message nahi bhejne deta)"
    if 'blocked' in low:
        return 'is user ne bot ko block kar rakha hai'
    if 'deactivated' in low:
        return 'is user ka Telegram account delete ho chuka hai'
    if 'chat not found' in low:
        return 'chat nahi mili (user ne kabhi bot start nahi kiya)'
    return 'Telegram error: ' + str(err)[:200]

def _notify_leave_problem(bot_db_id, user_id, reason):
    """Owner ko batao ki DMOnLeave kyon nahi gaya (20 minute me ek baar)."""
    now = time.time()
    if now - _LEAVE_NOTIFIED.get(bot_db_id, 0) < 1200:
        return
    _LEAVE_NOTIFIED[bot_db_id] = now
    try:
        bot.send_message(
            OWNER_ID_FOR_BOT(bot_db_id),
            '⚠️ <b>DMOnLeave nahi gaya</b>\n\n'
            f'User: <code>{user_id}</code>\n'
            f'Kaaran: {html.escape(reason, quote=False)}\n\n'
            '<i>Isi tarah ke aur failures ki khabar 20 minute tak nahi dunga. '
            'Poori jaanch: DMOnLeave settings → 🔎 Check DMOnLeave.</i>',
            parse_mode='HTML'
        )
    except Exception as e:
        print('leave notify failed:', e)

def managed_dm_on_leave(mbot,bot_db_id,user_id,user):
    """Send configured DMOnLeave payload after a channel/supergroup leave event.

    Telegram only allows the private DM if the user is reachable by the bot
    (for example, the user has started the bot before). A channel leave event
    itself does not provide a special private-chat permission.
    """
    if mget(bot_db_id,'dmleave_enabled') != 'YES':
        print(f'DMOnLeave disabled for bot {bot_db_id}')
        _leave_diag(bot_db_id, result='❌ DMOnLeave OFF hai - DMOnLeave Settings me switch ON karein')
        _notify_leave_problem(bot_db_id, user_id, 'DMOnLeave OFF hai (owner ko Settings me switch ON karna hoga)')
        return False
    if managed_blocked(bot_db_id,user_id):
        print(f'DMOnLeave blocked user {user_id} for bot {bot_db_id}')
        _leave_diag(bot_db_id, result='⏭️ Skip: ye user bot me "blocked" hai (pehle channel se kick/ban hua tha)')
        return False
    try:
        managed_add_user(bot_db_id,user)
        msg=managed_send_payload(
            mbot,user_id,bot_db_id,'dmleave',
            mget(bot_db_id,'dmleave_pin')=='YES',user
        )
        try:
            mdb("UPDATE managed_users SET status='left',last_seen_at=CURRENT_TIMESTAMP WHERE bot_id=%s AND user_id=%s",
                (bot_db_id,user_id),commit=True)
        except Exception:
            pass
        print(f'DMOnLeave sent: bot={bot_db_id} user={user_id} message={getattr(msg,"message_id",None)}')
        _leave_diag(bot_db_id, result='✅ DM bhej diya gaya')
        return bool(msg)
    except Exception as e:
        print(f'DMOnLeave send failed: bot={bot_db_id} user={user_id} error={e}')
        reason = _leave_fail_reason(e)
        _leave_diag(bot_db_id, result='❌ DM fail: ' + reason)
        _notify_leave_problem(bot_db_id, user_id, reason)
        return False

def _ago(ts):
    sec = int(time.time() - ts)
    if sec < 60: return f'{sec} sec pehle'
    if sec < 3600: return f'{sec // 60} min pehle'
    return f'{sec // 3600} ghante pehle'

def managed_leave_diag(chat_id, bid):
    """One-tap health check for DMOnLeave (no Railway logs needed)."""
    row = managed_info(bid)
    if not row:
        return
    mbot = MANAGED_BOTS.get(bid)
    enabled = mget(bid, 'dmleave_enabled') == 'YES'
    lines = [f'🔎 <b>DMOnLeave check</b> - @{html.escape(str(row[4] or row[5] or ""))}', '']
    lines.append('• DMOnLeave: ' + ('✅ ON' if enabled else '❌ OFF (Settings me switch ON karein)'))
    lines.append('• Bot chal raha hai: ' + ('✅ haan' if mbot else '❌ nahi - Reconnect karein'))
    chans = managed_leave_channels(bid)
    if chans:
        lines.append('• 📺 LeaveDM Channels:')
    else:
        chans = managed_channels(bid)
        if chans:
            lines.append('• 📺 LeaveDM list khali hai, isliye abhi Force Join channels use ho rahe hain:')
        else:
            lines.append('• Channels: ❌ koi channel add nahi hai - 📺 LeaveDM Channels me add karein')
    for ch in chans:
        status = '?'
        try:
            me = mbot.get_me()
            status = mbot.get_chat_member(ch[1], me.id).status
        except Exception as e:
            status = 'error: ' + str(e)[:80]
        ok = status in ('administrator', 'creator')
        name = html.escape(parse_colors(ch[2]) or str(ch[1]), quote=False)
        lines.append(f'• {name} <code>{html.escape(str(ch[1]))}</code>: bot ' +
                     ('✅ admin hai' if ok else '❌ admin nahi (' + html.escape(str(status)) + ')'))
    d = LEAVE_DIAG.get(bid)
    if d:
        lines.append('')
        lines.append(f'📨 <b>Last event</b> ({_ago(d["ts"])})')
        lines.append(f'{html.escape(str(d.get("chat","")))} | user <code>{d.get("user")}</code> | '
                     f'{d.get("old")} → {d.get("new")}')
        lines.append(html.escape(str(d.get('result', '...')), quote=False))
    else:
        lines.append('')
        lines.append('ℹ️ Restart ke baad Telegram ne abhi tak koi join/leave event bheja hi nahi.\n'
                     'Test: kisi account se (jisne bot /start kiya ho) channel join karke leave karein, '
                     'phir ye check dobara dabayein. Agar event tab bhi na dikhe to Telegram event bhej hi '
                     'nahi raha - bot ko channel me admin banakar dobara add karein.')
    mk = types.InlineKeyboardMarkup(row_width=1)
    if not enabled:
        mk.add(types.InlineKeyboardButton('✅ DMOnLeave ON karo', callback_data=f'mleaveon_{bid}'))
    mk.add(types.InlineKeyboardButton('🔄 Dobara check', callback_data=f'mdiag_{bid}'),
           types.InlineKeyboardButton('⬅️ Back', callback_data=f'mbot_{bid}'))
    bot.send_message(chat_id, '\n'.join(lines), reply_markup=mk)

def _safe_delete(mbot,chat_id,message_id):
    try: mbot.delete_message(chat_id,message_id)
    except Exception: pass

def managed_register_handlers(mbot,bot_db_id):
    @mbot.message_handler(commands=['start'])
    def _mstart(message):
        if message.chat.type!='private': return
        managed_add_user(bot_db_id,message.from_user)
        # Telegram bot deep-link payload: /start <payload>
        parts=(message.text or '').split(maxsplit=1)
        payload=parts[1].strip() if len(parts)>1 else ''
        managed_record_start_link(bot_db_id,message.from_user,payload)
        managed_start_page(mbot,bot_db_id,message.from_user)

    @mbot.callback_query_handler(func=lambda call: call.data==f'mverify_{bot_db_id}')
    def _verify(call):
        if call.message.chat.type!='private': return
        missing=managed_unjoined(bot_db_id,call.from_user.id,mbot)
        if missing:
            mbot.answer_callback_query(call.id,'❌ सभी चैनल join करें!',show_alert=True)
            managed_start_page(mbot,bot_db_id,call.from_user)
        else:
            mbot.answer_callback_query(call.id,'✅ Verified!',show_alert=True)
            managed_start_page(mbot,bot_db_id,call.from_user)

    # IMPORTANT: Reply buttons on Live Chat messages are sent by the
    # connected bot, so their callback_query MUST be handled by that same
    # connected bot (not by the Controller Bot).
    @mbot.callback_query_handler(func=lambda call: (call.data or '').startswith(f'mreply_{bot_db_id}_'))
    def _managed_reply(call):
        try:
            if call.message.chat.type != 'private':
                return
            parts=(call.data or '').split('_',2)
            if len(parts) != 3:
                return
            uid=int(parts[2])
            if call.from_user.id != OWNER_ID_FOR_BOT(bot_db_id):
                mbot.answer_callback_query(call.id,'❌ Owner only.',show_alert=True)
                return
            mbot.answer_callback_query(call.id)
            prompt=mbot.send_message(
                call.message.chat.id,
                '↩️ <b>Reply to User</b>\n\nText, photo, video, document, sticker, audio या कोई supported message भेजें.'
            )
            mbot.register_next_step_handler(prompt, managed_send_reply_text_connected, bot_db_id, uid)
        except Exception as e:
            print('managed reply callback:', e)

    @mbot.chat_join_request_handler()
    def _join_request(req):
        try:
            if req.chat.type not in ('channel','supergroup'): return
            if not any(_channel_matches(ch[1], req.chat) for ch in managed_channels(bot_db_id)):
                return
            mdb("""INSERT INTO managed_join_requests(bot_id,user_id,channel_id) VALUES(%s,%s,%s)
                 ON CONFLICT DO NOTHING""",(bot_db_id,req.from_user.id,str(req.chat.id)),commit=True)
            managed_add_user(bot_db_id,req.from_user)
            managed_autodm(mbot,bot_db_id,req.from_user.id,req.from_user)
        except Exception as e: print('managed join request:',e)

    @mbot.chat_member_handler()
    def _member_update(update):
        try:
            chat=update.chat
            chat_type=getattr(chat,'type','')
            if chat_type not in ('channel','supergroup'): return
            cid=str(chat.id)
            old=getattr(update.old_chat_member,'status','')
            new=getattr(update.new_chat_member,'status','')
            user=getattr(update.new_chat_member,'user',None)
            if not user: return

            print(f'DMOnLeave event: bot={bot_db_id} chat={cid} type={chat_type} user={user.id} old={old} new={new}')
            _leave_diag(bot_db_id, chat=getattr(chat,'title','') or cid, user=user.id, old=old, new=new,
                        result='event mila, process ho raha hai...')

            in_fj=any(_channel_matches(ch[1],chat) for ch in managed_channels(bot_db_id))
            in_leave=_leave_channel_configured(bot_db_id,chat)
            if not (in_fj or in_leave):
                _leave_diag(bot_db_id, result=f'⏭️ Ignore: channel {cid} na Force Join list me hai na 📺 LeaveDM Channels list me')
                return

            if new in ('member','administrator','creator') and old in ('left','kicked','restricted',''):
                if not in_fj:
                    _leave_diag(bot_db_id, result='ℹ️ Join event - ye LeaveDM channel hai (AutoDM sirf Force Join channels par chalta hai)')
                    return
                managed_add_user(bot_db_id,user)
                try:
                    mdb("UPDATE managed_users SET status='active' WHERE bot_id=%s AND user_id=%s AND status IN ('left','blocked')",
                        (bot_db_id,user.id),commit=True)
                except Exception:
                    pass
                _leave_diag(bot_db_id, result='➡️ Join event - AutoDM process hua')
                managed_autodm(mbot,bot_db_id,user.id,user)
                return

            if new == 'left' and old in ('member','administrator','creator','restricted'):
                if not in_leave:
                    _leave_diag(bot_db_id, result='⏭️ Ye Force Join channel hai, 📺 LeaveDM Channels list me nahi - DM nahi gaya')
                    return
                managed_dm_on_leave(mbot,bot_db_id,user.id,user)
                return

            if new == 'kicked':
                _leave_diag(bot_db_id, result='⏭️ User kick/ban hua - DMOnLeave sirf "left" par jaata hai')
                try:
                    mdb("UPDATE managed_users SET status='blocked',last_seen_at=CURRENT_TIMESTAMP WHERE bot_id=%s AND user_id=%s",
                        (bot_db_id,user.id),commit=True)
                except Exception:
                    pass
                return

            _leave_diag(bot_db_id, result=f'⏭️ Ignore: status change {old} → {new}')
        except Exception as e:
            print('managed member update error:',e)

    # Fallback for supergroups: Telegram may also deliver a service message.
    @mbot.message_handler(content_types=['new_chat_members','left_chat_member'])
    def _member_service(message):
        try:
            if getattr(message.chat,'type','') != 'supergroup': return
            cid=str(message.chat.id)
            if not _leave_channel_configured(bot_db_id,message.chat): return
            user=getattr(message,'left_chat_member',None)
            if not user: return
            print(f'DMOnLeave service event: bot={bot_db_id} chat={cid} user={user.id}')
            _leave_diag(bot_db_id, chat=getattr(message.chat,'title','') or cid, user=user.id, old='member', new='left(service msg)', result='service message mila')
            managed_dm_on_leave(mbot,bot_db_id,user.id,user)
        except Exception as e:
            print('managed left service update error:',e)

    @mbot.message_handler(func=lambda m: m.chat.type=='private' and not (m.text or '').startswith('/'), content_types=['text','photo','video','video_note','document','sticker','voice','audio','animation','contact','location','venue','poll','dice'])
    def _live(message):
        managed_add_user(bot_db_id,message.from_user)
        if message.from_user.id == OWNER_ID_FOR_BOT(bot_db_id): return
        if managed_blocked(bot_db_id,message.from_user.id): return
        try:
            copied=mbot.copy_message(OWNER_ID_FOR_BOT(bot_db_id),message.chat.id,message.message_id)
            mdb("INSERT INTO managed_live_map(bot_id,admin_message_id,user_id) VALUES(%s,%s,%s) ON CONFLICT DO NOTHING",(bot_db_id,copied.message_id,message.from_user.id),commit=True)
            try:
                owner=OWNER_ID_FOR_BOT(bot_db_id)
                rm=types.InlineKeyboardMarkup()
                rm.add(types.InlineKeyboardButton('↩️ Reply to User',callback_data=f'mreply_{bot_db_id}_{message.from_user.id}'))
                mbot.send_message(owner,f'🤖 <b>{mbot.get_me().first_name}</b>\n👤 <b>{message.from_user.first_name or "User"}</b>\n🆔 <code>{message.from_user.id}</code>',reply_to_message_id=copied.message_id,reply_markup=rm,parse_mode='HTML')
            except Exception: pass
            # Confirm delivery to the connected-bot user, then remove it automatically.
            try:
                ok=mbot.send_message(message.chat.id,'✉️ <b>MESSAGE SENT SUCCESSFULLY</b>',parse_mode='HTML')
                threading.Timer(3.0,lambda: _safe_delete(mbot,message.chat.id,ok.message_id)).start()
            except Exception as e: print('managed user success notice:',e)
        except Exception as e: print('managed live chat:',e)

def OWNER_ID_FOR_BOT(bot_db_id):
    row=managed_info(bot_db_id)
    return int(row[1]) if row else ADMIN_ID

def run_managed_bot(bot_db_id, token):
    try:
        mbot=telebot.TeleBot(token,parse_mode='HTML')
        me=mbot.get_me()
        mdb("""UPDATE managed_bots
               SET bot_id=%s,bot_username=%s,bot_name=%s,status='active'
               WHERE id=%s""",
            (me.id,me.username or '',me.first_name or '',bot_db_id),commit=True)
        ensure_managed_defaults(bot_db_id)
        MANAGED_BOTS[bot_db_id]=mbot
        MANAGED_STOPS[bot_db_id]=threading.Event()
        managed_register_handlers(mbot,bot_db_id)
        print(f'Managed bot @{me.username or me.first_name} started (id={bot_db_id})')

        try:
            mbot.infinity_polling(
                timeout=30,
                long_polling_timeout=30,
                skip_pending=True,
                allowed_updates=['message','callback_query','chat_join_request','chat_member','my_chat_member']
            )
        except Exception as e:
            # 401/Unauthorized or invalid-token errors mean the BotFather token
            # is no longer usable. Mark it disconnected, but keep all DB data.
            msg=str(e)
            lower=msg.lower()
            if ('401' in msg or 'unauthorized' in lower or 'token is invalid' in lower
                    or 'bot token is invalid' in lower):
                mdb("UPDATE managed_bots SET status='disconnected' WHERE id=%s",(bot_db_id,),commit=True)
                print(f'Managed bot {bot_db_id} disconnected: invalid/revoked token')
            else:
                mdb("UPDATE managed_bots SET status='error' WHERE id=%s",(bot_db_id,),commit=True)
                print(f'Managed bot {bot_db_id} polling error:',e)
        finally:
            MANAGED_BOTS.pop(bot_db_id,None)
            MANAGED_STOPS.pop(bot_db_id,None)
            try: mbot.stop_polling()
            except Exception: pass

    except Exception as e:
        print(f'Managed bot {bot_db_id} failed:',e)
        msg=str(e).lower()
        try:
            status='disconnected' if ('401' in msg or 'unauthorized' in msg or 'invalid' in msg) else 'error'
            mdb("UPDATE managed_bots SET status=%s WHERE id=%s",(status,bot_db_id),commit=True)
        except Exception:
            pass

def ensure_manager_user(user):
    """Ensure the Telegram controller user exists before managed_bots FK insert.

    This fixes managed_bots_owner_id_fkey failures while preserving the
    existing manager_users/managed_bots relationship.
    """
    uid = int(user.id if hasattr(user, "id") else user)
    username = getattr(user, "username", "") or ""
    first_name = getattr(user, "first_name", "") or ""
    last_name = getattr(user, "last_name", "") or ""
    mdb("""
        INSERT INTO manager_users
            (user_id, username, first_name, last_name, status, updated_at)
        VALUES (%s, %s, %s, %s, 'active', CURRENT_TIMESTAMP)
        ON CONFLICT (user_id) DO UPDATE SET
            username=EXCLUDED.username,
            first_name=EXCLUDED.first_name,
            last_name=EXCLUDED.last_name,
            status='active',
            updated_at=CURRENT_TIMESTAMP
    """, (uid, username, first_name, last_name), commit=True)
    # Keep the controller's original users table synchronized as well.
    add_user(uid)


def connect_bot_prompt(chat_id):
    m=bot.send_message(chat_id,'🔗 <b>Connect Your Telegram Bot</b>\n\nBotFather से मिला पूरा token भेजें.\n\nExample:\n<code>123456789:AAxxxxxxxx</code>\n\n⚠️ Token किसी दूसरे व्यक्ति को share मत करें.')
    bot.register_next_step_handler(m,connect_bot_save)

def connect_bot_save(message):
    token=(message.text or '').strip()
    if ':' not in token:
        bot.send_message(message.chat.id,'❌ Invalid BotFather token.'); return

    owner_id=message.from_user.id
    try:
        # IMPORTANT: managed_bots.owner_id references manager_users.user_id.
        # Create/update that owner row before touching managed_bots.
        ensure_manager_user(message.from_user)
    except Exception as e:
        bot.send_message(message.chat.id, '❌ Controller user setup failed: '+str(e)[:500])
        return

    try:
        mb=telebot.TeleBot(token, parse_mode='HTML')
        me=mb.get_me()
        if not me.is_bot:
            raise ValueError('Token does not belong to a bot.')
    except Exception as e:
        bot.send_message(message.chat.id,'❌ Bot connect नहीं हुआ. Token check करें.\n<code>'+str(e)[:500]+'</code>')
        return

    try:
        # IMPORTANT: Reconnecting the same bot must reuse the existing row.
        # That preserves Start/Force Join/Broadcast/Channels/AutoDM/DMOnLeave,
        # users and live-chat data.
        existing=mdb(
            "SELECT id,owner_id,status FROM managed_bots WHERE bot_id=%s LIMIT 1",
            (me.id,), one=True
        )

        if existing:
            bid, old_owner, old_status = existing
            if int(old_owner or 0) != int(owner_id):
                bot.send_message(message.chat.id,
                    '❌ यह bot पहले किसी दूसरे controller user से connected है.')
                return

            mdb("""UPDATE managed_bots
                   SET bot_token=%s, token_ciphertext=%s,
                       bot_username=%s, bot_name=%s, status='active'
                   WHERE id=%s AND owner_id=%s""",
                (token, token, me.username or '', me.first_name or '', bid, owner_id),
                commit=True)
            ensure_managed_defaults(bid)

            # Stop any stale runtime, then start the same bot again.
            old=MANAGED_BOTS.pop(bid, None)
            MANAGED_STOPS.pop(bid, None)
            try:
                if old:
                    old.stop_polling()
            except Exception:
                pass
            threading.Thread(target=run_managed_bot,args=(bid,token),daemon=True).start()

            bot.send_message(
                message.chat.id,
                f'♻️ <b>@{me.username or me.first_name}</b> reconnected successfully! 🎉\n\n'
                'Your previous settings and data have been restored automatically.\n'
                'Nothing was reset.',
                reply_markup=types.InlineKeyboardMarkup().add(
                    types.InlineKeyboardButton('🤖 Open Control Panel',callback_data=f'mbot_{bid}'),
                    types.InlineKeyboardButton('🤖 My Connected Bots',callback_data='my_bots')
                )
            )
            return

        # New bot.
        row=mdb("""INSERT INTO managed_bots
                   (owner_id,owner_user_id,bot_token,token_ciphertext,bot_id,
                    bot_username,bot_name,status)
                   VALUES(%s,%s,%s,%s,%s,%s,%s,'active')
                   RETURNING id""",
                (owner_id,owner_id,token,token,me.id,
                 me.username or '',me.first_name or ''),one=True,commit=True)
        bid=row[0]
        ensure_managed_defaults(bid)
        threading.Thread(target=run_managed_bot,args=(bid,token),daemon=True).start()

        bot.send_message(
            message.chat.id,
            f'✅ <b>@{me.username or me.first_name}</b> connected successfully! 🎉\n\n'
            'Your bot is now ready to control.\n'
            'All settings and data will be stored separately for this bot.',
            reply_markup=types.InlineKeyboardMarkup().add(
                types.InlineKeyboardButton('🤖 Open Control Panel',callback_data=f'mbot_{bid}'),
                types.InlineKeyboardButton('🤖 My Connected Bots',callback_data='my_bots')
            )
        )
    except Exception as e:
        bot.send_message(message.chat.id,'❌ Connect failed: '+str(e)[:500])

def show_managed_bots(chat_id):
    rows=owner_bot_ids(chat_id)
    mk=types.InlineKeyboardMarkup(row_width=1)
    if rows:
        for rid,username,name,status in rows:
            live=(status=='active' and rid in MANAGED_BOTS)
            if live:
                state='🟢 Connected'
            elif status=='disconnected':
                state='🔴 Disconnected'
            else:
                state='🟠 Error / Reconnect'
            label='🤖 @'+(username or name or str(rid))+' • '+state
            mk.add(types.InlineKeyboardButton(label,callback_data=f'mbot_{rid}'))
    mk.add(types.InlineKeyboardButton('➕ Connect Bot',callback_data='connect_bot'))
    mk.add(types.InlineKeyboardButton('🔄 Refresh List',callback_data='my_bots'))
    mk.add(types.InlineKeyboardButton('⬅️ Back',callback_data='controller_back'))
    _send_or_edit_menu(chat_id,'🤖 <b>MY CONNECTED BOTS</b>\n━━━━━━━━━━━━━━━━━━\nSelect a bot to open its control centre.',reply_markup=mk)

def managed_home(chat_id,bot_db_id):
    row=managed_info(bot_db_id)
    if not row or int(row[1] or 0)!=chat_id:
        return

    status=(row[6] or 'disconnected')
    live = status == 'active' and bot_db_id in MANAGED_BOTS
    status_text='🟢 ONLINE • RUNNING' if live else '🔴 OFFLINE • RECONNECT NEEDED'
    username=(row[4] or row[5] or 'Telegram Bot').lstrip('@')

    mk=types.InlineKeyboardMarkup(row_width=2)
    sections=[
        ('⚙️ Start Page',f'ms_{bot_db_id}_start'),
        ('🔐 Force Join',f'ms_{bot_db_id}_fj'),
        ('📢 Broadcast',f'ms_{bot_db_id}_bc'),
        ('📺 Channels',f'ms_{bot_db_id}_ch'),
        ('🤖 AutoDM',f'ms_{bot_db_id}_dm'),
        ('👋 DMOnLeave',f'ms_{bot_db_id}_leave'),
        ('📺 Leave Channels',f'ms_{bot_db_id}_lch'),
        ('📊 Analytics',f'ms_{bot_db_id}_stats'),
        ('💬 Live Chat',f'ms_{bot_db_id}_live'),
        ('👥 Users',f'ms_{bot_db_id}_users'),
        ('🔗 Tracking Links',f'ms_{bot_db_id}_links')
    ]
    for title,data in sections:
        mk.add(types.InlineKeyboardButton(title,callback_data=data))

    if live:
        mk.add(types.InlineKeyboardButton('🔴 Disconnect Bot',callback_data=f'mdisconnect_{bot_db_id}'))
    else:
        mk.add(types.InlineKeyboardButton('♻️ Reconnect Bot',callback_data=f'mreconnect_{bot_db_id}'))
    mk.add(types.InlineKeyboardButton('🔄 Refresh',callback_data=f'mbot_{bot_db_id}'),
           types.InlineKeyboardButton('⬅️ My Bots',callback_data='my_bots'))

    text=(
        '╔════════════════════╗\n'
        '       <b>BOT CONTROL CENTRE</b>\n'
        '╚════════════════════╝\n\n'
        f'🤖 <b>@{html.escape(username,quote=False)}</b>\n'
        f'📡 Status: <b>{status_text}</b>\n'
        f'🆔 Bot Record: <code>#{bot_db_id}</code>\n\n'
        'Choose a module below. Each bot has its own independent settings and audience.'
    )
    _send_or_edit_menu(chat_id,text,reply_markup=mk)

def managed_settings_keyboard(bot_db_id,prefix,next_cb):
    mk=types.InlineKeyboardMarkup(row_width=2)
    if prefix == 'fj':
        fj_enabled = mget(bot_db_id,'fj_enabled') == 'YES'
        mk.add(types.InlineKeyboardButton(
            '🟢 Force Join: ON' if fj_enabled else '🔴 Force Join: OFF',
            callback_data=f'mfjtoggle_{bot_db_id}'
        ))
        mk.add(types.InlineKeyboardButton('✅ Approve Join Requests',callback_data=f'mapprove_{bot_db_id}'))
        mk.add(types.InlineKeyboardButton('✏️ Verify Button Edit',callback_data=f'medit_{bot_db_id}_fj_verify'))
        mk.add(types.InlineKeyboardButton('👀 See Verify Button',callback_data=f'msee_{bot_db_id}_fj_verify'))
    elif prefix in ('autodm','dmleave'):
        feature_key = 'autodm_enabled' if prefix == 'autodm' else 'dmleave_enabled'
        feature_enabled = mget(bot_db_id,feature_key) == 'YES'
        feature_label = 'AutoDM' if prefix == 'autodm' else 'DMOnLeave'
        mk.add(types.InlineKeyboardButton(
            f'🟢 {feature_label}: ON' if feature_enabled else f'🔴 {feature_label}: OFF',
            callback_data=f'mfeaturetoggle_{bot_db_id}_{prefix}'
        ))
    mk.add(types.InlineKeyboardButton('🖼️ Media',callback_data=f'medit_{bot_db_id}_{prefix}_media'),types.InlineKeyboardButton('👀 See',callback_data=f'msee_{bot_db_id}_{prefix}_media'))
    mk.add(types.InlineKeyboardButton('📝 Text',callback_data=f'medit_{bot_db_id}_{prefix}_text'),types.InlineKeyboardButton('👀 See',callback_data=f'msee_{bot_db_id}_{prefix}_text'))
    mk.add(types.InlineKeyboardButton('🔘 Buttons',callback_data=f'medit_{bot_db_id}_{prefix}_buttons'),types.InlineKeyboardButton('👀 See',callback_data=f'msee_{bot_db_id}_{prefix}_buttons'))
    pin=mget(bot_db_id,prefix+'_pin')=='YES'
    mk.add(types.InlineKeyboardButton('📌 Pin',callback_data=f'mpin_{bot_db_id}_{prefix}'),types.InlineKeyboardButton('✅ YES' if pin else '❌ NO',callback_data=f'mpin_{bot_db_id}_{prefix}'))
    mk.add(types.InlineKeyboardButton('👀 Full Preview',callback_data=f'mpreview_{bot_db_id}_{prefix}'))
    if prefix == 'bcast':
        mk.add(types.InlineKeyboardButton('📨 Ready-made Post',callback_data=f'medit_{bot_db_id}_bcast_post'),
               types.InlineKeyboardButton('👀 See Saved Post',callback_data=f'msee_{bot_db_id}_bcast_post'))
    if prefix=='dmleave':
        mk.add(types.InlineKeyboardButton('📺 LeaveDM Channels',callback_data=f'ms_{bot_db_id}_lch'))
        mk.add(types.InlineKeyboardButton('🔎 Check DMOnLeave',callback_data=f'mdiag_{bot_db_id}'))
    mk.add(types.InlineKeyboardButton('⬅️ Back',callback_data=f'mbot_{bot_db_id}'),types.InlineKeyboardButton('Next ➡️',callback_data=next_cb))
    return mk

def managed_settings_menu(chat_id,bot_db_id,prefix,title,next_cb):
    body=(f'{title}\n━━━━━━━━━━━━━━━━━━\n\n🖼️ Media → photo/video\n📝 Text → formatted message\n🔘 Buttons → one per line: <code>#g Join | https://t.me/example</code>\n\nChanges are saved to this bot only.')
    _send_or_edit_menu(chat_id,body,reply_markup=managed_settings_keyboard(bot_db_id,prefix,next_cb))


def managed_send_controller_message(mbot, target_chat_id, message, source_bot=None, reply_markup=None):
    """Re-send a message through a managed bot, preserving supported Telegram content."""
    source_bot = source_bot or bot
    ctype = getattr(message, 'content_type', '')
    if ctype == 'text':
        return _send_formatted(
            mbot, target_chat_id, message.text or '',
            list(getattr(message, 'entities', None) or []), reply_markup=reply_markup, plain=True
        )

    media_map = {
        'photo': ('photo', 'photo'),
        'video': ('video', 'video'),
        'document': ('document', 'document'),
        'animation': ('animation', 'animation'),
        'audio': ('audio', 'audio'),
        'voice': ('voice', 'voice'),
        'video_note': ('video_note', 'video_note'),
        'sticker': ('sticker', 'sticker'),
    }
    if ctype in media_map:
        attr, method_name = media_map[ctype]
        item = getattr(message, attr, None)
        if ctype == 'photo':
            file_id = item[-1].file_id if item else None
        else:
            file_id = getattr(item, 'file_id', None) if item else None
        if not file_id:
            raise ValueError('इस media का Telegram file_id नहीं मिला.')
        file_info = source_bot.get_file(file_id)
        raw = source_bot.download_file(file_info.file_path)
        bio = io.BytesIO(raw)
        fallback_ext = {
            'photo': '.jpg', 'video': '.mp4', 'document': '.bin',
            'animation': '.mp4', 'audio': '.mp3', 'voice': '.ogg',
            'video_note': '.mp4', 'sticker': '.webp'
        }.get(ctype, '.bin')
        original_name = getattr(item, 'file_name', None)
        stored_name = os.path.basename(file_info.file_path or '')
        bio.name = original_name or stored_name or ('telegram_upload' + fallback_ext)
        caption = getattr(message, 'caption', None) or ''
        caption_entities = list(getattr(message, 'caption_entities', None) or [])
        send_method = getattr(mbot, 'send_' + method_name)
        kwargs = {}
        if reply_markup is not None:
            kwargs['reply_markup'] = reply_markup
        if ctype not in ('video_note', 'sticker'):
            kwargs['caption'] = caption
            if caption_entities:
                kwargs['caption_entities'] = caption_entities
                kwargs['parse_mode'] = ''
        try:
            return send_method(target_chat_id, bio, **kwargs)
        except Exception:
            # Compatibility fallback if the destination bot rejects a caption
            # entity/custom emoji while accepting the actual media.
            if kwargs.get('caption_entities'):
                try: bio.seek(0)
                except Exception: pass
                kwargs.pop('caption_entities', None)
                kwargs.pop('parse_mode', None)
                return send_method(target_chat_id, bio, **kwargs)
            raise

    if ctype == 'contact':
        x = message.contact
        return mbot.send_contact(target_chat_id, x.phone_number, x.first_name,
                                 last_name=x.last_name, vcard=x.vcard,
                                 reply_markup=reply_markup)
    if ctype == 'location':
        x = message.location
        return mbot.send_location(target_chat_id, x.latitude, x.longitude, reply_markup=reply_markup)
    if ctype == 'venue':
        x = message.venue
        return mbot.send_venue(target_chat_id, x.latitude, x.longitude,
                               x.title, x.address, foursquare_id=x.foursquare_id,
                               foursquare_type=x.foursquare_type, google_place_id=x.google_place_id,
                               google_place_type=x.google_place_type)
    if ctype == 'poll':
        x = message.poll
        return mbot.send_poll(target_chat_id, x.question,
                              [o.text for o in x.options],
                              is_anonymous=x.is_anonymous,
                              type=x.type, allows_multiple_answers=x.allows_multiple_answers)
    if ctype == 'dice':
        return mbot.send_dice(target_chat_id, emoji=message.dice.emoji, reply_markup=reply_markup)
    raise ValueError('यह message type अभी supported नहीं है: ' + str(ctype))


def managed_save_broadcast_post(message, bot_db_id):
    """Store a ready-made post inside the managed bot's owner chat for exact copy_message broadcasts."""
    if message.text and message.text.strip().upper() == 'NONE':
        mset(bot_db_id, 'bcast_template_chat_id', 'NONE')
        mset(bot_db_id, 'bcast_template_message_id', 'NONE')
        mset(bot_db_id, 'bcast_template_type', 'NONE')
        return 'cleared'
    mbot = MANAGED_BOTS.get(bot_db_id)
    if not mbot:
        raise RuntimeError('Connected bot is not running. पहले reconnect करें.')
    owner_id = OWNER_ID_FOR_BOT(bot_db_id)
    saved = managed_send_controller_message(mbot, owner_id, message)
    mset(bot_db_id, 'bcast_template_chat_id', str(owner_id))
    mset(bot_db_id, 'bcast_template_message_id', str(saved.message_id))
    mset(bot_db_id, 'bcast_template_type', str(getattr(message, 'content_type', 'unknown')))
    return saved


def managed_save_input(message,bot_db_id,prefix,kind):
    if not managed_is_owner(bot_db_id,message.from_user.id):
        bot.send_message(message.chat.id,'❌ यह आपका connected bot नहीं है.')
        return
    saved_ce=0
    if kind=='text':
        if not message.text: bot.send_message(message.chat.id,'❌ Text भेजें.'); return
        saved_ce=_store_formatted_setting(lambda k,v: mset(bot_db_id,k,v), prefix+'_text', message)
    elif kind=='buttons':
        if not message.text: bot.send_message(message.chat.id,'❌ Buttons text भेजें.'); return
        mset(bot_db_id,prefix+'_buttons',message_button_text(message))
        saved_ce=count_custom_emoji(message.entities)
    elif kind=='verify':
        if not message.text: bot.send_message(message.chat.id,'❌ Verify button का text भेजें.'); return
        mset(bot_db_id,'fj_verify_btn',message_button_text(message))
        saved_ce=count_custom_emoji(message.entities)
    elif kind=='post':
        if prefix != 'bcast':
            bot.send_message(message.chat.id,'❌ Ready-made post केवल Broadcast में उपलब्ध है.'); return
        try:
            saved_post = managed_save_broadcast_post(message,bot_db_id)
            if saved_post == 'cleared':
                bot.send_message(message.chat.id,'🗑️ Saved broadcast post हटाया गया.')
            else:
                bot.send_message(message.chat.id,'✅ Ready-made post connected bot में save हो गया. अब Buttons में Withdrawal सहित buttons जोड़ें और Next दबाएँ.')
        except Exception as e:
            bot.send_message(message.chat.id,'❌ Post save नहीं हुआ: '+str(e)[:350],parse_mode='')
            return
        managed_settings_menu(message.chat.id,bot_db_id,prefix,'📢 <b>Broadcast</b>',f'mnext_{bot_db_id}_{prefix}')
        return
    elif kind=='media':
        if message.text and message.text.strip().upper()=='NONE':
            mset(bot_db_id,prefix+'_media_id','NONE'); mset(bot_db_id,prefix+'_media_type','NONE')
        elif message.photo or message.video:
            mbot=MANAGED_BOTS.get(bot_db_id)
            if not mbot:
                bot.send_message(message.chat.id,'❌ Connected bot running नहीं है.'); return
            try:
                owner=OWNER_ID_FOR_BOT(bot_db_id)
                src_id=message.photo[-1].file_id if message.photo else message.video.file_id
                f=bot.get_file(src_id)
                data=bot.download_file(f.file_path)
                bio=io.BytesIO(data); bio.name='upload.bin'
                if message.photo:
                    uploaded=mbot.send_photo(owner,bio)
                    managed_id=uploaded.photo[-1].file_id; managed_type='photo'
                else:
                    uploaded=mbot.send_video(owner,bio)
                    managed_id=uploaded.video.file_id; managed_type='video'
                try: mbot.delete_message(owner,uploaded.message_id)
                except Exception: pass
                mset(bot_db_id,prefix+'_media_id',managed_id); mset(bot_db_id,prefix+'_media_type',managed_type)
            except Exception as e:
                bot.send_message(message.chat.id,'❌ Media upload failed. पहले connected bot को /start करें, फिर media दोबारा भेजें.\n'+str(e)[:250]); return
        else:
            bot.send_message(message.chat.id,'❌ Photo, video या NONE भेजें.'); return
    bot.send_message(message.chat.id,'✅ Setting saved.'+premium_note(saved_ce))
    if saved_ce:
        _probe_and_report(MANAGED_BOTS.get(bot_db_id),OWNER_ID_FOR_BOT(bot_db_id),message,message.chat.id,'ye connected bot')
    managed_settings_menu(message.chat.id,bot_db_id,prefix,{'start':'⚙️ Start Message','fj':'🔐 Force Join','bcast':'📢 Broadcast','autodm':'🤖 AutoDM','dmleave':'👋 DMOnLeave Settings'}[prefix],f'mnext_{bot_db_id}_{prefix}')

def managed_preview(chat_id,bot_db_id,prefix):
    mbot=MANAGED_BOTS.get(bot_db_id)
    if not mbot: bot.send_message(chat_id,'❌ Connected bot is not running.'); return
    warn=[]
    try:
        if prefix == 'bcast':
            template_chat=mget(bot_db_id,'bcast_template_chat_id')
            template_mid=mget(bot_db_id,'bcast_template_message_id')
            if template_chat not in ('NONE','') and template_mid not in ('NONE',''):
                mbot.copy_message(chat_id,int(template_chat),int(template_mid),
                                  reply_markup=(build_keyboard_from_string(mget(bot_db_id,'bcast_buttons')) if mget(bot_db_id,'bcast_buttons') not in ('NONE','') else None))
                return
        # Preview uses the connected bot itself, so the real Telegram entity
        # rendering is exercised instead of a controller-side approximation.
        managed_send_payload(mbot,chat_id,bot_db_id,prefix,False,managed_user_for_chat(bot_db_id,chat_id),warn=warn)
        _notify_emoji_warning(chat_id,warn)
    except Exception as e:
        bot.send_message(chat_id,'❌ Preview failed: '+str(e)[:500],parse_mode='')

def _broadcast_progress_bar(done,total,width=14):
    if total <= 0:
        return '░' * width
    filled=max(0,min(width,int(width*done/total)))
    return '█' * filled + '░' * (width-filled)

def managed_broadcast(bot_db_id,owner_chat_id):
    mbot=MANAGED_BOTS.get(bot_db_id)
    if not mbot:
        bot.send_message(owner_chat_id,'❌ Bot is not running.'); return
    rows=mdb("SELECT user_id FROM managed_users WHERE bot_id=%s AND status='active' ORDER BY user_id",(bot_db_id,),all_rows=True) or []
    total=len(rows)
    sent=failed=processed=0
    warn=[]
    pin=mget(bot_db_id,'bcast_pin')=='YES'
    template_chat=mget(bot_db_id,'bcast_template_chat_id')
    template_mid=mget(bot_db_id,'bcast_template_message_id')
    markup=build_keyboard_from_string(mget(bot_db_id,'bcast_buttons'))
    progress_msg=bot.send_message(
        owner_chat_id,
        '🚀 <b>BROADCAST IN PROGRESS</b>\n━━━━━━━━━━━━━━━━━━\n'
        f'👥 Audience: <b>{total}</b>\n'
        f'📤 Processed: <b>0/{total}</b>\n'
        f'📊 Progress: <code>{_broadcast_progress_bar(0,total)}</code>  <b>0%</b>\n\n'
        '✅ Sent: <b>0</b>   ❌ Failed: <b>0</b>'
    )
    update_every=max(1,min(25,total//20 if total else 1))
    for (uid,) in rows:
        try:
            if template_chat not in ('NONE','') and template_mid not in ('NONE',''):
                copied=mbot.copy_message(int(uid),int(template_chat),int(template_mid),reply_markup=(markup if getattr(markup,'keyboard',None) else None))
                if pin:
                    try: mbot.pin_chat_message(int(uid),copied.message_id)
                    except Exception: pass
            else:
                managed_send_payload(mbot,uid,bot_db_id,'bcast',pin,warn=warn)
            sent+=1
        except Exception as e:
            failed+=1
            print('managed broadcast delivery failed:',uid,str(e)[:180])
        processed+=1
        if processed % update_every == 0 or processed == total:
            pct=int((processed/total)*100) if total else 100
            status=(
                '🚀 <b>BROADCAST IN PROGRESS</b>\n━━━━━━━━━━━━━━━━━━\n'
                f'👥 Audience: <b>{total}</b>\n'
                f'📤 Processed: <b>{processed}/{total}</b>\n'
                f'📊 Progress: <code>{_broadcast_progress_bar(processed,total)}</code>  <b>{pct}%</b>\n\n'
                f'✅ Sent: <b>{sent}</b>   ❌ Failed: <b>{failed}</b>'
            )
            try:
                bot.edit_message_text(status,owner_chat_id,progress_msg.message_id,parse_mode='HTML')
            except Exception as edit_error:
                if 'message is not modified' not in str(edit_error).lower():
                    print('Broadcast progress update warning:',str(edit_error)[:120])
        time.sleep(0.03)
    final_text=(
        '✅ <b>BROADCAST COMPLETED</b>\n━━━━━━━━━━━━━━━━━━\n'
        f'📤 Processed: <b>{processed}/{total}</b>\n'
        f'📊 Progress: <code>{_broadcast_progress_bar(total,total)}</code>  <b>100%</b>\n\n'
        f'✅ Successfully sent: <b>{sent}</b>\n'
        f'❌ Failed: <b>{failed}</b>'
    )
    try:
        bot.edit_message_text(final_text,owner_chat_id,progress_msg.message_id,parse_mode='HTML')
    except Exception:
        bot.send_message(owner_chat_id,final_text)
    _notify_emoji_warning(owner_chat_id,warn)

def managed_send_reply_text_connected(message,bot_db_id,user_id):
    """Send text or media reply through the connected bot, retaining original message content."""
    mbot=MANAGED_BOTS.get(bot_db_id)
    if not mbot:
        return
    try:
        managed_send_controller_message(mbot,user_id,message,source_bot=mbot)
        mbot.send_message(message.chat.id,'✅ Reply sent.')
    except Exception as e:
        try: mbot.send_message(message.chat.id,'❌ Reply failed: '+str(e)[:300],parse_mode='')
        except Exception: pass

def managed_send_reply_text(message,bot_db_id,user_id):
    mbot=MANAGED_BOTS.get(bot_db_id)
    if not mbot:
        bot.send_message(message.chat.id,'❌ Connected bot unavailable.')
        return
    try:
        managed_send_controller_message(mbot,user_id,message)
        bot.send_message(message.chat.id,'✅ Reply sent.')
    except Exception as e:
        bot.send_message(message.chat.id,'❌ Reply failed: '+str(e)[:300],parse_mode='')

def managed_add_channel_prompt(chat_id,bot_db_id):
    m=bot.send_message(chat_id,'➕ Channel जोड़ें:\n\n<code>-1001234567890 | #g Channel Name | https://t.me/example</code>\n\nConnected bot उस channel का admin होना चाहिए.')
    bot.register_next_step_handler(m,managed_add_channel,bot_db_id)

def managed_add_channel(message,bot_db_id):
    try:
        parts=[x.strip() for x in message_button_text(message).split('|')]
        if len(parts)!=3: raise ValueError()
        cid,title,link=parts
        mbot=MANAGED_BOTS.get(bot_db_id)
        if not mbot: raise ValueError('Bot is not running')
        chat_obj=mbot.get_chat(cid)
        me=mbot.get_me()
        bot_member=mbot.get_chat_member(cid,me.id)
        if getattr(bot_member,'status','') not in ('administrator','creator'):
            raise ValueError('Connected bot must be an administrator in this channel/group for DMOnLeave updates.')
        # Always store the real numeric chat id (so leave/join events always match), and
        # drop an older @username / duplicate entry of the same channel.
        real_cid=str(chat_obj.id)
        if cid!=real_cid:
            mdb("DELETE FROM managed_channels WHERE bot_id=%s AND channel_id=%s",(bot_db_id,cid),commit=True)
        mdb("INSERT INTO managed_channels(bot_id,channel_id,title,link) VALUES(%s,%s,%s,%s) ON CONFLICT(bot_id,channel_id) DO UPDATE SET title=EXCLUDED.title,link=EXCLUDED.link",(bot_db_id,real_cid,title,link),commit=True)
        bot.send_message(message.chat.id,'✅ Channel added. Bot admin rights verified.'); managed_channels_menu(message.chat.id,bot_db_id)
    except Exception as e: bot.send_message(message.chat.id,'❌ Channel add failed. Bot admin rights और format check करें.\n'+str(e)[:300])


def managed_approve_requests_menu(chat_id, bot_db_id):
    rows = managed_channels(bot_db_id)
    mk = types.InlineKeyboardMarkup(row_width=1)
    for rid, cid, title, link in rows:
        pending = mdb("SELECT COUNT(*) FROM managed_join_requests WHERE bot_id=%s AND channel_id=%s",
                      (bot_db_id, str(cid)), one=True)
        count = pending[0] if pending else 0
        mk.add(types.InlineKeyboardButton(
            f'📺 {title or cid} • Pending: {count}',
            callback_data=f'mapproveselect_{bot_db_id}_{rid}'
        ))
    mk.add(types.InlineKeyboardButton('⬅️ Force Join Settings',callback_data=f'ms_{bot_db_id}_fj'))
    bot.send_message(chat_id,
        '✅ <b>Approve Join Requests</b>\n\nपहले Force Join में जोड़ा हुआ channel चुनें। '
        'उसके बाद केवल उसी channel के pending requests approve होंगे.',
        reply_markup=mk)


def managed_approve_channel_confirm(chat_id, bot_db_id, channel_row_id):
    row = mdb("SELECT channel_id,title FROM managed_channels WHERE id=%s AND bot_id=%s",
              (channel_row_id, bot_db_id), one=True)
    if not row:
        bot.send_message(chat_id,'❌ यह channel Force Join list में नहीं मिला.')
        return
    cid, title = row
    pending = mdb("SELECT COUNT(*) FROM managed_join_requests WHERE bot_id=%s AND channel_id=%s",
                  (bot_db_id, str(cid)), one=True)
    count = pending[0] if pending else 0
    mk = types.InlineKeyboardMarkup(row_width=1)
    mk.add(types.InlineKeyboardButton(
        f'✅ Approve All Requests ({count})',
        callback_data=f'mapproveall_{bot_db_id}_{channel_row_id}'
    ))
    mk.add(types.InlineKeyboardButton('⬅️ Select Another Channel',callback_data=f'mapprove_{bot_db_id}'))
    bot.send_message(chat_id,
        f'📺 <b>{html.escape(str(title or cid),quote=False)}</b>\n'
        f'🆔 <code>{html.escape(str(cid),quote=False)}</code>\n'
        f'⏳ Pending requests: <b>{count}</b>\n\n'
        'नीचे दबाने पर इसी channel के pending join requests approve होंगे.',
        reply_markup=mk)


def managed_approve_all_for_channel(chat_id, bot_db_id, channel_row_id):
    mbot = MANAGED_BOTS.get(bot_db_id)
    if not mbot:
        bot.send_message(chat_id,'❌ Connected bot running नहीं है. पहले reconnect करें.')
        return
    row = mdb("SELECT channel_id,title FROM managed_channels WHERE id=%s AND bot_id=%s",
              (channel_row_id, bot_db_id), one=True)
    if not row:
        bot.send_message(chat_id,'❌ Selected channel नहीं मिला.')
        return
    channel_id, title = row
    pending = mdb("SELECT user_id FROM managed_join_requests WHERE bot_id=%s AND channel_id=%s ORDER BY requested_at",
                  (bot_db_id, str(channel_id)), all_rows=True) or []
    approved = failed = 0
    for (uid,) in pending:
        try:
            mbot.approve_chat_join_request(int(channel_id), int(uid))
            mdb("DELETE FROM managed_join_requests WHERE bot_id=%s AND user_id=%s AND channel_id=%s",
                (bot_db_id, int(uid), str(channel_id)), commit=True)
            approved += 1
        except Exception as e:
            failed += 1
            print('Approve join request failed:',bot_db_id,channel_id,uid,str(e)[:180])
        time.sleep(0.05)
    bot.send_message(chat_id,
        f'✅ <b>Approval completed</b>\n\n'
        f'📺 Channel: {html.escape(str(title or channel_id),quote=False)}\n'
        f'✅ Approved: <b>{approved}</b>\n'
        f'❌ Failed / still pending: <b>{failed}</b>\n\n'
        'ध्यान दें: connected bot के पास इस channel में join requests approve करने की admin permission होनी चाहिए.')
    managed_approve_requests_menu(chat_id,bot_db_id)


def managed_channels_menu(chat_id,bot_db_id):
    rows=managed_channels(bot_db_id); mk=types.InlineKeyboardMarkup(row_width=1)
    for rid,cid,title,link in rows: mk.add(types.InlineKeyboardButton('🗑️ '+(parse_colors(title) or cid),callback_data=f'mchdel_{bot_db_id}_{rid}'))
    mk.add(types.InlineKeyboardButton('➕ Add Channel',callback_data=f'mchadd_{bot_db_id}'),types.InlineKeyboardButton('⬅️ Back',callback_data=f'mbot_{bot_db_id}'))
    _send_or_edit_menu(chat_id,'📺 <b>MANAGED CHANNELS</b>\n━━━━━━━━━━━━━━━━━━\nइन channels पर Force Join और AutoDM events काम करेंगे.',reply_markup=mk)

def managed_leave_channels_menu(chat_id,bot_db_id):
    rows=managed_leave_channels(bot_db_id); mk=types.InlineKeyboardMarkup(row_width=1)
    lines=[]
    for rid,cid,title,link in rows:
        name=(title or cid)
        mk.add(types.InlineKeyboardButton('🗑️ '+name,callback_data=f'mlchdel_{bot_db_id}_{rid}'))
        lines.append(f'• {html.escape(str(name),quote=False)} <code>{html.escape(str(cid))}</code>')
    mk.add(types.InlineKeyboardButton('➕ Add LeaveDM Channel',callback_data=f'mlchadd_{bot_db_id}'))
    mk.add(types.InlineKeyboardButton('👋 DMOnLeave Settings',callback_data=f'ms_{bot_db_id}_leave'),
           types.InlineKeyboardButton('🔎 Check',callback_data=f'mdiag_{bot_db_id}'))
    mk.add(types.InlineKeyboardButton('⬅️ Back',callback_data=f'mbot_{bot_db_id}'))
    body=('\n'.join(lines) if lines else '<i>अभी कोई channel नहीं है.</i>')
    note=('' if rows else '\n\nℹ️ जब तक यहाँ channel add नहीं करते, पुराना तरीका (Force Join channels) चलता रहेगा.')
    _send_or_edit_menu(chat_id,
        '👋 <b>LEAVEDM CHANNELS</b>\n\n'
        'इन channels से कोई user <b>leave</b> करेगा तो उसे DMOnLeave वाला DM जाएगा.\n'
        'यह list <b>Force Join channels से बिल्कुल अलग</b> है.\n\n'
        +body+note+
        '\n\n⚠️ Connected bot इन channels का <b>admin</b> होना चाहिए और user ने bot /start किया होना चाहिए.',
        reply_markup=mk)

def managed_leave_channel_prompt(chat_id,bot_db_id):
    m=bot.send_message(chat_id,
        '➕ <b>LeaveDM Channel जोड़ें</b>\n\n'
        'Channel ID या @username भेजें (एक से ज़्यादा हों तो हर line में एक):\n\n'
        '<code>-1001234567890</code>\n<code>@mychannel</code>\n'
        '<code>-1001234567890 | Channel Name</code>\n\n'
        'Connected bot उस channel का admin होना चाहिए.')
    bot.register_next_step_handler(m,managed_add_leave_channel,bot_db_id)

def managed_add_leave_channel(message,bot_db_id):
    mbot=MANAGED_BOTS.get(bot_db_id)
    if not mbot:
        bot.send_message(message.chat.id,'❌ Connected bot is not running. Reconnect करें.'); return
    if not message.text:
        bot.send_message(message.chat.id,'❌ Channel ID या @username text में भेजें.'); return
    results=[]
    for line in message.text.splitlines():
        line=line.strip()
        if not line: continue
        parts=[x.strip() for x in line.split('|')]
        cid=parts[0]
        if cid.lower().startswith(('https://t.me/','http://t.me/','t.me/')):
            tail=cid.rstrip('/').split('/')[-1]
            if tail and not tail.startswith('+'): cid='@'+tail
        try:
            chat_obj=mbot.get_chat(cid)
            me=mbot.get_me()
            st=getattr(mbot.get_chat_member(chat_obj.id,me.id),'status','')
            if st not in ('administrator','creator'):
                raise ValueError('Connected bot इस channel में admin नहीं है')
            real_cid=str(chat_obj.id)
            title=(parts[1] if len(parts)>1 and parts[1] else '') or getattr(chat_obj,'title','') or real_cid
            uname=getattr(chat_obj,'username',None)
            link=(parts[2] if len(parts)>2 and parts[2] else '') or (f'https://t.me/{uname}' if uname else '')
            if cid!=real_cid:
                mdb("DELETE FROM managed_leave_channels WHERE bot_id=%s AND channel_id=%s",(bot_db_id,cid),commit=True)
            mdb("INSERT INTO managed_leave_channels(bot_id,channel_id,title,link) VALUES(%s,%s,%s,%s) "
                "ON CONFLICT(bot_id,channel_id) DO UPDATE SET title=EXCLUDED.title,link=EXCLUDED.link",
                (bot_db_id,real_cid,title,link),commit=True)
            results.append(f'✅ {html.escape(str(title),quote=False)} <code>{real_cid}</code>')
        except Exception as e:
            results.append(f'❌ <code>{html.escape(cid,quote=False)}</code> - {html.escape(str(e)[:150],quote=False)}')
    if not results:
        bot.send_message(message.chat.id,'❌ कोई channel नहीं मिला.'); return
    bot.send_message(message.chat.id,'\n'.join(results))
    managed_leave_channels_menu(message.chat.id,bot_db_id)

def managed_stats(chat_id,bot_db_id):
    row=mdb("SELECT COUNT(*),COUNT(*) FILTER(WHERE status='active'),COUNT(*) FILTER(WHERE status='blocked') FROM managed_users WHERE bot_id=%s",(bot_db_id,),one=True) or (0,0,0)
    ch=len(managed_channels(bot_db_id))
    _send_or_edit_menu(chat_id,f'📊 <b>BOT ANALYTICS</b>\n━━━━━━━━━━━━━━━━━━\n\n👥 Total users: <b>{row[0]}</b>\n🟢 Active: <b>{row[1]}</b>\n🔴 Blocked: <b>{row[2]}</b>\n📺 Channels: <b>{ch}</b>',reply_markup=types.InlineKeyboardMarkup().add(types.InlineKeyboardButton('🔄 Refresh',callback_data=f'ms_{bot_db_id}_stats'),types.InlineKeyboardButton('⬅️ Back',callback_data=f'mbot_{bot_db_id}')))

def managed_users_menu(chat_id,bot_db_id):
    rows=mdb("SELECT user_id,first_name,username,status FROM managed_users WHERE bot_id=%s ORDER BY last_seen_at DESC LIMIT 50",(bot_db_id,),all_rows=True) or []
    text='👥 <b>Recent Users</b>\n\n'+('\n'.join(f'<code>{r[0]}</code> • {r[1] or "User"} • {r[3]}' for r in rows) if rows else 'No users yet.')
    _send_or_edit_menu(chat_id,text,reply_markup=types.InlineKeyboardMarkup().add(types.InlineKeyboardButton('🔄 Refresh',callback_data=f'ms_{bot_db_id}_users'),types.InlineKeyboardButton('⬅️ Back',callback_data=f'mbot_{bot_db_id}')))

def managed_live_menu(chat_id,bot_db_id):
    _send_or_edit_menu(chat_id,'💬 <b>LIVE CHAT</b>\n━━━━━━━━━━━━━━━━━━\nUsers who message this connected bot are copied here. Reply to a copied message to answer them.',reply_markup=types.InlineKeyboardMarkup().add(types.InlineKeyboardButton('⬅️ Back',callback_data=f'mbot_{bot_db_id}')))


# ============================================================
# MULTI-CONTROLLER ADMIN: GLOBAL BROADCAST
# ============================================================
# Drafts live only while the controller process is running. The actual send
# uses each connected bot token and that bot's own managed_users audience.
GLOBAL_BROADCAST_DRAFTS = {}
GLOBAL_BROADCAST_LOCK = threading.Lock()


def global_broadcast_capture_post(message):
    if not is_admin(message.from_user.id):
        return
    if (message.text or '').strip().upper() in ('CANCEL', '/CANCEL'):
        bot.send_message(message.chat.id, '❎ Global Broadcast cancel कर दिया गया.')
        return
    with GLOBAL_BROADCAST_LOCK:
        GLOBAL_BROADCAST_DRAFTS[message.from_user.id] = {
            'message': message,
            'buttons': 'NONE'
        }
    prompt = bot.send_message(
        message.chat.id,
        '🔘 Inline buttons भेजें (हर लाइन: <code>#g Button Name | https://example.com</code>)\n'
        'बिना buttons भेजने के लिए <code>NONE</code> लिखें.'
    )
    bot.register_next_step_handler(prompt, global_broadcast_capture_buttons)


def global_broadcast_capture_buttons(message):
    if not is_admin(message.from_user.id):
        return
    raw = (message.text or '').strip()
    if not raw:
        bot.send_message(message.chat.id, '❌ Buttons का text या NONE भेजें.')
        return
    if raw.upper() in ('CANCEL', '/CANCEL'):
        with GLOBAL_BROADCAST_LOCK:
            GLOBAL_BROADCAST_DRAFTS.pop(message.from_user.id, None)
        bot.send_message(message.chat.id, '❎ Global Broadcast cancel कर दिया गया.')
        return
    if raw.upper() != 'NONE':
        for line in raw.splitlines():
            if '|' not in line:
                bot.send_message(message.chat.id, '❌ Button format गलत है. हर line में Button Name | URL होना चाहिए.')
                return
            label, url = line.split('|', 1)
            if not label.strip() or not url.strip().startswith(('https://', 'http://', 'tg://')):
                bot.send_message(message.chat.id, '❌ Button label या URL गलत है.')
                return
    with GLOBAL_BROADCAST_LOCK:
        draft = GLOBAL_BROADCAST_DRAFTS.get(message.from_user.id)
        if not draft:
            bot.send_message(message.chat.id, '❌ Draft नहीं मिला. Global Broadcast फिर से शुरू करें.')
            return
        draft['buttons'] = raw if raw.upper() != 'NONE' else 'NONE'
    preview_markup = build_keyboard_from_string(draft['buttons'])
    preview_markup.add(
        types.InlineKeyboardButton('🚀 सभी Connected Bots पर भेजें', callback_data='global_bcast_confirm'),
        types.InlineKeyboardButton('❌ Cancel', callback_data='global_bcast_cancel')
    )
    bot.send_message(
        message.chat.id,
        '👀 <b>Global Broadcast Preview</b>\nनीचे वाला पोस्ट सभी currently running connected bots के active users को भेजा जाएगा:'
    )
    try:
        _relay_reply(bot, message.chat.id, draft['message'])
        # Attach the configured URL buttons to a preview copy as well.
        # Preview copy is separate so the original post remains untouched.
        if getattr(preview_markup, 'keyboard', None):
            bot.send_message(message.chat.id, '🔘 Buttons preview:', reply_markup=build_keyboard_from_string(draft['buttons']))
    except Exception as e:
        bot.send_message(message.chat.id, '⚠️ Preview नहीं दिखा सका: ' + str(e)[:250])
    confirm = types.InlineKeyboardMarkup(row_width=1)
    confirm.add(types.InlineKeyboardButton('🚀 सभी Connected Bots पर भेजें', callback_data='global_bcast_confirm'))
    confirm.add(types.InlineKeyboardButton('❌ Cancel', callback_data='global_bcast_cancel'))
    bot.send_message(message.chat.id, 'क्या इस पोस्ट को सभी connected bots के users को भेजना है?', reply_markup=confirm)


def run_global_broadcast(admin_chat_id, admin_user_id):
    with GLOBAL_BROADCAST_LOCK:
        draft = GLOBAL_BROADCAST_DRAFTS.pop(admin_user_id, None)
    if not draft:
        bot.send_message(admin_chat_id, '❌ Global Broadcast draft नहीं मिला. दोबारा शुरू करें.')
        return

    source_message = draft['message']
    markup = build_keyboard_from_string(draft.get('buttons', 'NONE'))
    rows = mdb(
        "SELECT id,bot_username,bot_name,status FROM managed_bots ORDER BY id",
        all_rows=True
    ) or []
    total_sent = total_failed = offline_bots = bots_used = 0
    details = []

    for bot_db_id, username, name, status in rows:
        mbot = MANAGED_BOTS.get(bot_db_id)
        if not mbot:
            offline_bots += 1
            details.append(f"🔴 @{username or name or bot_db_id}: bot running नहीं है (skip)")
            continue
        users = mdb(
            "SELECT user_id FROM managed_users WHERE bot_id=%s AND status='active' ORDER BY user_id",
            (bot_db_id,), all_rows=True
        ) or []
        sent = failed = 0
        if users:
            bots_used += 1
        for (target_uid,) in users:
            try:
                managed_send_controller_message(
                    mbot, int(target_uid), source_message,
                    source_bot=bot, reply_markup=(markup if getattr(markup, 'keyboard', None) else None)
                )
                sent += 1
            except Exception as e:
                failed += 1
                print(f'Global broadcast failed: managed_bot={bot_db_id}, user={target_uid}: {e}')
            time.sleep(0.05)
        total_sent += sent
        total_failed += failed
        details.append(
            f"🟢 @{username or name or bot_db_id}: ✅ {sent} | ❌ {failed} | 👥 {len(users)}"
        )

    report = (
        "🌐 <b>Global Broadcast Complete</b>\n\n"
        f"🤖 Bots with recipients: <b>{bots_used}</b>\n"
        f"👥 Total sent: <b>{total_sent}</b>\n"
        f"❌ Total failed: <b>{total_failed}</b>\n"
        f"⏸️ Offline bots skipped: <b>{offline_bots}</b>\n\n"
        + ("\n".join(details[:35]) if details else "कोई connected bot नहीं मिला.")
    )
    bot.send_message(admin_chat_id, report)


# ============================================================
# CALLBACKS
# ============================================================
@bot.callback_query_handler(func=lambda call: True)
def handle_callbacks(call):
    chat_id = call.message.chat.id
    user_id = call.from_user.id
    # Only callbacks that immediately render a controller screen get an edit context.
    data = call.data or ''
    edit_screen = (
        data in ('my_bots','controller_admin')
        or data.startswith(('mbot_','ms_','mlinkstats_','mlinkrefresh_','mpin_',
                            'mfjtoggle_','mfeaturetoggle_','mchdel_','mlchdel_',
                            'mdisconnect_'))
        or (data.startswith('mnext_') and not data.endswith('_bcast'))
    )
    if edit_screen:
        _MENU_EDIT_CONTEXT[chat_id] = (call.message.message_id, getattr(call.message,'content_type','text'))

    # --------------------------------------------------------
    # Hidden Global Broadcast: Multi Controller Admin only
    # --------------------------------------------------------
    if call.data == "global_bcast_start":
        if not is_admin(user_id):
            bot.answer_callback_query(call.id, "❌ Admin only", show_alert=True)
            return
        bot.answer_callback_query(call.id)
        prompt = bot.send_message(
            chat_id,
            "🌐 <b>Global Broadcast</b>\n\n"
            "वह post भेजें जो सभी connected bots के users को भेजना है.\n"
            "Text, photo, video, document, sticker, audio आदि भेज सकते हैं.\n"
            "Cancel करने के लिए CANCEL लिखें."
        )
        bot.register_next_step_handler(prompt, global_broadcast_capture_post)
        return

    if call.data == "global_bcast_confirm":
        if not is_admin(user_id):
            bot.answer_callback_query(call.id, "❌ Admin only", show_alert=True)
            return
        bot.answer_callback_query(call.id, "Global broadcast शुरू हो रहा है.")
        threading.Thread(
            target=run_global_broadcast,
            args=(chat_id, user_id),
            daemon=True,
            name='global-broadcast'
        ).start()
        return

    if call.data == "global_bcast_cancel":
        if not is_admin(user_id):
            bot.answer_callback_query(call.id, "❌ Admin only", show_alert=True)
            return
        with GLOBAL_BROADCAST_LOCK:
            GLOBAL_BROADCAST_DRAFTS.pop(user_id, None)
        bot.answer_callback_query(call.id, "Cancelled")
        bot.send_message(chat_id, "❎ Global Broadcast cancel कर दिया गया.")
        return

    # --------------------------------------------------------
    # Force Join Verification
    # --------------------------------------------------------
    # CONTROLLER ADMIN GLOBAL VIEW
    # Only ADMIN_ID can see global controller users/bots/statistics.
    # Regular users never reach these handlers.
    # --------------------------------------------------------
    if call.data == "controller_admin":
        if not is_admin(user_id):
            bot.answer_callback_query(call.id, "❌ Admin only", show_alert=True); return
        bot.answer_callback_query(call.id)
        show_admin_main(chat_id)
        return

    if call.data == "controller_stats":
        if not is_admin(user_id):
            bot.answer_callback_query(call.id, "❌ Admin only", show_alert=True); return
        bot.answer_callback_query(call.id)
        with DB_LOCK:
            conn=db_connect(); c=conn.cursor()
            c.execute("SELECT COUNT(*) FROM users"); total_users=c.fetchone()[0]
            c.execute("SELECT COUNT(*) FROM users WHERE status='active'"); active_users=c.fetchone()[0]
            c.execute("SELECT COUNT(*) FROM users WHERE status='blocked'"); blocked_users=c.fetchone()[0]
            c.execute("SELECT COUNT(*) FROM managed_bots WHERE status='active'"); active_bots=c.fetchone()[0]
            c.execute("SELECT COUNT(*) FROM managed_bots"); total_bots=c.fetchone()[0]
            c.execute("SELECT COUNT(DISTINCT owner_id) FROM managed_bots"); bot_owners=c.fetchone()[0]
            conn.close()
        bot.send_message(chat_id,
            "📈 <b>Controller Statistics</b>\n\n"
            f"👥 Total users: <b>{total_users}</b>\n"
            f"🟢 Active users: <b>{active_users}</b>\n"
            f"🔴 Blocked users: <b>{blocked_users}</b>\n\n"
            f"🤖 Total connected bots: <b>{total_bots}</b>\n"
            f"🟢 Active connected bots: <b>{active_bots}</b>\n"
            f"👤 Users with connected bots: <b>{bot_owners}</b>")
        return


    if call.data == "controller_bot_users":
        if not is_admin(user_id):
            bot.answer_callback_query(call.id, "❌ Admin only", show_alert=True); return
        bot.answer_callback_query(call.id)
        rows = db_execute("""
            SELECT mb.id, mb.bot_username, mb.bot_name, mb.owner_id, mb.status,
                   COUNT(mu.user_id) AS total_users,
                   COUNT(mu.user_id) FILTER (WHERE mu.status='active') AS active_users,
                   COUNT(mu.user_id) FILTER (WHERE mu.status='blocked') AS blocked_users
            FROM managed_bots mb
            LEFT JOIN managed_users mu ON mu.bot_id=mb.id
            GROUP BY mb.id, mb.bot_username, mb.bot_name, mb.owner_id, mb.status
            ORDER BY mb.id DESC
        """, fetchall=True) or []
        if not rows:
            bot.send_message(chat_id,"📊 <b>Connected Bot User Counts</b>\n\nअभी कोई connected bot नहीं है.")
            return
        total_all = sum(int(r[5] or 0) for r in rows)
        body = ["📊 <b>Connected Bot User Counts</b>",
                f"🤖 Bots: <b>{len(rows)}</b> | 👥 Total bot-user records: <b>{total_all}</b>", ""]
        for bid, uname, name, owner, status, total, active, blocked in rows[:25]:
            label='@'+(uname or name or str(bid))
            state='🟢' if status=='active' else '🔴'
            body.append(
                f"{state} <b>{html.escape(label,quote=False)}</b> (ID: <code>{bid}</code>)\n"
                f"👥 Users: <b>{total}</b> | Active: {active} | Blocked: {blocked}\n"
                f"👤 Owner: <code>{owner}</code>"
            )
        if len(rows) > 25:
            body.append(f"\n…और {len(rows)-25} bots भी हैं. अभी पहले 25 दिखाए गए हैं.")
        bot.send_message(chat_id,"\n".join(body),
                         reply_markup=types.InlineKeyboardMarkup().add(
                             types.InlineKeyboardButton("⬅️ Admin Panel",callback_data="controller_admin")))
        return

    if call.data == "controller_users":
        if not is_admin(user_id):
            bot.answer_callback_query(call.id, "❌ Admin only", show_alert=True); return
        bot.answer_callback_query(call.id)
        rows=db_execute("SELECT user_id,status FROM users ORDER BY user_id DESC LIMIT 100",fetchall=True) or []
        if not rows:
            bot.send_message(chat_id,"👥 <b>Controller Users</b>\n\nNo users yet."); return
        lines=["👥 <b>Controller Users</b>", ""]
        for uid,st in rows:
            count=db_execute("SELECT COUNT(*) FROM managed_bots WHERE owner_id=%s",(uid,),fetchone=True)[0]
            lines.append(f"• <code>{uid}</code> — {('🟢' if st=='active' else '🔴')} — 🤖 {count} bot(s)")
        bot.send_message(chat_id,"\n".join(lines))
        return

    if call.data == "controller_bots":
        if not is_admin(user_id):
            bot.answer_callback_query(call.id, "❌ Admin only", show_alert=True); return
        bot.answer_callback_query(call.id)
        rows=db_execute("""SELECT id,owner_id,bot_username,bot_name,status FROM managed_bots ORDER BY id DESC LIMIT 100""",fetchall=True) or []
        if not rows:
            bot.send_message(chat_id,"🤖 <b>All Connected Bots</b>\n\nNo connected bots yet."); return
        lines=["🤖 <b>All Connected Bots</b>", ""]
        for bid,owner,uname,name,st in rows:
            label='@'+(uname or name or str(bid))
            lines.append(f"• <b>{label}</b> | Owner: <code>{owner}</code> | {('🟢' if st=='active' else '🔴')}")
        bot.send_message(chat_id,"\n".join(lines))
        return

    # --------------------------------------------------------
    if call.data == "verify_force_join":
        unjoined = get_unjoined_channels(user_id)

        if not unjoined:
            bot.answer_callback_query(
                call.id,
                "✅ सभी चैनल ज्वाइन हैं! Welcome!",
                show_alert=True
            )

            try:
                bot.delete_message(
                    chat_id,
                    call.message.message_id
                )
            except Exception:
                pass

            # Welcome is allowed ONLY after the fresh Force-Join check above.
            send_start_page(
                chat_id,
                call.from_user
            )

        else:
            bot.answer_callback_query(
                call.id,
                "❌ सभी चैनल ज्वाइन करें!",
                show_alert=True
            )

            send_force_join_page(
                chat_id,
                call.from_user
            )

        return

    # --------------------------------------------------------
    # Connected Bot Controller
    # IMPORTANT: My Bots / Connect Bot are NOT admin-only.
    # Every user of this controller can connect and manage only their own bots.
    # --------------------------------------------------------
    if call.data == 'my_bots':
        bot.answer_callback_query(call.id)
        show_managed_bots(chat_id)
        return
    if call.data == 'connect_bot':
        bot.answer_callback_query(call.id)
        connect_bot_prompt(chat_id)
        return
    if call.data == 'controller_back':
        bot.answer_callback_query(call.id)
        bot.send_message(chat_id, '🤖 <b>Multi-Bot Controller</b>\nUse <b>My Bots</b> to manage your connected bots.', reply_markup=types.InlineKeyboardMarkup().add(types.InlineKeyboardButton('🤖 My Bots', callback_data='my_bots')))
        return
    if call.data.startswith('mbot_'):
        bid=int(call.data.split('_',1)[1])
        if not managed_is_owner(bid,user_id):
            bot.answer_callback_query(call.id,'❌ यह आपका connected bot नहीं है.',show_alert=True); return
        bot.answer_callback_query(call.id)
        managed_home(chat_id,bid); return
    if call.data.startswith('mdisconnect_'):
        bid=int(call.data.split('_',1)[1])
        if managed_is_owner(bid,user_id):
            mbot=MANAGED_BOTS.pop(bid,None)
            MANAGED_STOPS.pop(bid,None)
            try:
                if mbot:
                    mbot.stop_polling()
            except Exception:
                pass
            # Keep the row and every setting/data row. Only the runtime status changes.
            # Distinguish an owner's intentional disconnect from a temporary
            # runtime disconnect. Only intentional disconnects stay stopped
            # across controller redeployments.
            mdb("UPDATE managed_bots SET status='manual_disconnected' WHERE id=%s AND owner_id=%s",
                (bid,user_id),commit=True)
            bot.answer_callback_query(call.id,'Bot disconnected')
            show_managed_bots(chat_id)
        else:
            bot.answer_callback_query(call.id,'❌ यह आपका bot नहीं है.',show_alert=True)
        return

    if call.data.startswith('mreconnect_'):
        bid=int(call.data.split('_',1)[1])
        if not managed_is_owner_any_status(bid,user_id):
            bot.answer_callback_query(call.id,'❌ यह आपका connected bot नहीं है.',show_alert=True)
            return
        bot.answer_callback_query(call.id)
        mrow=managed_info_any(bid)
        if not mrow:
            return
        prompt=bot.send_message(
            chat_id,
            '♻️ <b>Reconnect Your Bot</b>\n\n'
            'इस bot का नया/current BotFather token भेजें.\n'
            'पुराना Start, Broadcast, Channels, AutoDM, DMOnLeave और बाकी data सुरक्षित रहेगा।'
        )
        bot.register_next_step_handler(prompt, lambda msg: reconnect_existing_bot(msg,bid))
        return

    # The connected-bot panel is a user-owned area, not controller-admin-only.
    # Ownership is checked for every connected-bot operation below.
    # Only the original controller bot's own admin settings are protected by
    # the admin gate that appears after this block.

    # --------------------------------------------------------
    # Connected Bot Controller (owner-only operations)
    # --------------------------------------------------------
    if call.data.startswith('ms_'):
        _,bid_s,action=call.data.split('_',2); bid=int(bid_s)
        if not managed_is_owner(bid,user_id): return
        bot.answer_callback_query(call.id)
        if action=='start': managed_settings_menu(chat_id,bid,'start','⚙️ <b>Start Message</b>',f'mnext_{bid}_start')
        elif action=='fj': managed_settings_menu(chat_id,bid,'fj','🔐 <b>Force Join</b>',f'mnext_{bid}_fj')
        elif action=='bc': managed_settings_menu(chat_id,bid,'bcast','📢 <b>Broadcast</b>',f'mnext_{bid}_bcast')
        elif action=='dm': managed_settings_menu(chat_id,bid,'autodm','🤖 <b>AutoDM</b>',f'mnext_{bid}_autodm')
        elif action=='leave': managed_settings_menu(chat_id,bid,'dmleave','👋 <b>DMOnLeave Settings</b>',f'mnext_{bid}_dmleave')
        elif action=='ch': managed_channels_menu(chat_id,bid)
        elif action=='lch': managed_leave_channels_menu(chat_id,bid)
        elif action=='stats': managed_stats(chat_id,bid)
        elif action=='users': managed_users_menu(chat_id,bid)
        elif action=='live': managed_live_menu(chat_id,bid)
        elif action=='links': managed_start_links_menu(chat_id,bid)
        return
    if call.data.startswith('mlinkcreate_'):
        bid=int(call.data.split('_',1)[1])
        if not managed_is_owner(bid,user_id):
            bot.answer_callback_query(call.id,'❌ यह आपका connected bot नहीं है.',show_alert=True)
            return
        bot.answer_callback_query(call.id)
        managed_create_start_link_prompt(chat_id,bid)
        return
    if call.data.startswith('mlinkstats_'):
        bid=int(call.data.split('_',1)[1])
        if not managed_is_owner(bid,user_id):
            bot.answer_callback_query(call.id,'❌ यह आपका connected bot नहीं है.',show_alert=True)
            return
        bot.answer_callback_query(call.id)
        managed_start_links_menu(chat_id,bid)
        return
    if call.data.startswith('mlinkrefresh_'):
        bid=int(call.data.split('_',1)[1])
        if not managed_is_owner(bid,user_id):
            bot.answer_callback_query(call.id,'❌ यह आपका connected bot नहीं है.',show_alert=True)
            return
        bot.answer_callback_query(call.id,'🔄 Tracking stats refreshed')
        managed_start_links_menu(chat_id,bid)
        return

    if call.data.startswith('medit_'):
        _,bid_s,prefix,kind=call.data.split('_',3); bid=int(bid_s)
        if not managed_is_owner(bid,user_id): return
        prompt={
            'media':'🖼️ Photo/video भेजें या NONE',
            'post':'📨 अपना ready-made post भेजें (text/photo/video/document/animation/audio/sticker आदि). हटाने के लिए NONE भेजें.',
            'text':'📝 Text भेजें',
            'buttons':'🔘 Buttons भेजें (हर line: #g Title | https://example.com)',
            'verify':'✏️ Verify Button का नया नाम भेजें (उदाहरण: #g ✅ Verify)'
        }[kind]
        m=bot.send_message(chat_id,prompt); bot.register_next_step_handler(m,managed_save_input,bid,prefix,kind); return
    if call.data.startswith('msee_'):
        _,bid_s,prefix,kind=call.data.split('_',3); bid=int(bid_s)
        if not managed_is_owner(bid,user_id): return
        if kind=='text':
            _see_formatted_text(bot,chat_id,f'👀 <b>{prefix} {kind}</b>',lambda key: mget(bid,key),prefix+'_text',managed_user_for_chat(bid,chat_id)); return
        if kind=='post' and prefix=='bcast':
            val=('Saved: '+str(mget(bid,'bcast_template_type'))+' | message_id: '+str(mget(bid,'bcast_template_message_id')))
            if mget(bid,'bcast_template_message_id') == 'NONE': val='No ready-made post saved.'
        elif kind=='media': val=mget(bid,prefix+'_media_type')
        elif prefix=='fj' and kind=='verify': val=mget(bid,'fj_verify_btn')
        else: val=mget(bid,prefix+'_'+kind)
        bot.send_message(chat_id,f'👀 <b>{prefix} {kind}</b>\n\n{val}',parse_mode='HTML'); return
    if call.data.startswith('mpin_'):
        _,bid_s,prefix=call.data.split('_',2); bid=int(bid_s)
        if not managed_is_owner(bid,user_id): return
        key=prefix+'_pin'; mset(bid,key,'NO' if mget(bid,key)=='YES' else 'YES'); bot.answer_callback_query(call.id,'Pin setting updated'); managed_settings_menu(chat_id,bid,prefix,{'start':'⚙️ <b>Start Message</b>','fj':'🔐 <b>Force Join</b>','bcast':'📢 <b>Broadcast</b>','autodm':'🤖 <b>AutoDM</b>','dmleave':'👋 <b>DMOnLeave Settings</b>'}[prefix],f'mnext_{bid}_{prefix}'); return
    if call.data.startswith('mpreview_'):
        _,bid_s,prefix=call.data.split('_',2); bid=int(bid_s)
        if not managed_is_owner(bid,user_id): return
        managed_preview(chat_id,bid,prefix); return
    if call.data.startswith('mreply_'):
        _,bid_s,uid_s=call.data.split('_',2); bid=int(bid_s); uid=int(uid_s)
        if not managed_is_owner(bid,user_id): return
        m=bot.send_message(chat_id,'↩️ Reply में text, photo, video, document, sticker, audio या supported message भेजें. भेजते ही connected bot user को deliver करेगा.')
        bot.register_next_step_handler(m,managed_send_reply_text,bid,uid)
        return
    if call.data.startswith('mlchadd_'):
        bid=int(call.data.split('_',1)[1])
        if not managed_is_owner(bid,user_id):
            bot.answer_callback_query(call.id,'❌ यह आपका connected bot नहीं है.',show_alert=True); return
        bot.answer_callback_query(call.id)
        managed_leave_channel_prompt(chat_id,bid); return
    if call.data.startswith('mlchdel_'):
        _,bid_s,rid_s=call.data.split('_',2); bid=int(bid_s); rid=int(rid_s)
        if managed_is_owner(bid,user_id):
            bot.answer_callback_query(call.id,'🗑️ Removed')
            mdb('DELETE FROM managed_leave_channels WHERE id=%s AND bot_id=%s',(rid,bid),commit=True)
            managed_leave_channels_menu(chat_id,bid)
        return
    if call.data.startswith('mdiag_'):
        bid=int(call.data.split('_',1)[1])
        if not managed_is_owner(bid,user_id):
            bot.answer_callback_query(call.id,'❌ यह आपका connected bot नहीं है.',show_alert=True); return
        bot.answer_callback_query(call.id,'Check ho raha hai...')
        managed_leave_diag(chat_id,bid); return
    if call.data.startswith('mleaveon_'):
        bid=int(call.data.split('_',1)[1])
        if not managed_is_owner(bid,user_id):
            bot.answer_callback_query(call.id,'❌ यह आपका connected bot नहीं है.',show_alert=True); return
        mset(bid,'dmleave_enabled','YES')
        bot.answer_callback_query(call.id,'✅ DMOnLeave ON')
        managed_leave_diag(chat_id,bid); return
    if call.data.startswith('mapprove_'):
        bid=int(call.data.split('_',1)[1])
        if not managed_is_owner(bid,user_id):
            bot.answer_callback_query(call.id,'❌ यह आपका connected bot नहीं है.',show_alert=True); return
        bot.answer_callback_query(call.id)
        managed_approve_requests_menu(chat_id,bid); return
    if call.data.startswith('mapproveselect_'):
        _,bid_s,rid_s=call.data.split('_',2); bid=int(bid_s); rid=int(rid_s)
        if not managed_is_owner(bid,user_id):
            bot.answer_callback_query(call.id,'❌ यह आपका connected bot नहीं है.',show_alert=True); return
        bot.answer_callback_query(call.id)
        managed_approve_channel_confirm(chat_id,bid,rid); return
    if call.data.startswith('mapproveall_'):
        _,bid_s,rid_s=call.data.split('_',2); bid=int(bid_s); rid=int(rid_s)
        if not managed_is_owner(bid,user_id):
            bot.answer_callback_query(call.id,'❌ यह आपका connected bot नहीं है.',show_alert=True); return
        bot.answer_callback_query(call.id,'Requests approve किए जा रहे हैं...')
        threading.Thread(target=managed_approve_all_for_channel,args=(chat_id,bid,rid),daemon=True).start()
        return
    if call.data.startswith('mfjtoggle_'):
        bid=int(call.data.split('_',1)[1])
        if not managed_is_owner(bid,user_id):
            bot.answer_callback_query(call.id,'❌ यह आपका connected bot नहीं है.',show_alert=True)
            return
        new_value = 'NO' if mget(bid,'fj_enabled') == 'YES' else 'YES'
        mset(bid,'fj_enabled',new_value)
        bot.answer_callback_query(call.id,'Force Join ' + ('ON' if new_value == 'YES' else 'OFF'))
        managed_settings_menu(chat_id,bid,'fj','🔐 <b>Force Join</b>',f'mnext_{bid}_fj')
        return
    if call.data.startswith('mfeaturetoggle_'):
        _,bid_s,prefix=call.data.split('_',2); bid=int(bid_s)
        if prefix not in ('autodm','dmleave') or not managed_is_owner(bid,user_id):
            bot.answer_callback_query(call.id,'❌ यह आपका connected bot नहीं है.',show_alert=True)
            return
        key = 'autodm_enabled' if prefix == 'autodm' else 'dmleave_enabled'
        new_value = 'NO' if mget(bid,key) == 'YES' else 'YES'
        mset(bid,key,new_value)
        feature_label = 'AutoDM' if prefix == 'autodm' else 'DMOnLeave'
        bot.answer_callback_query(call.id,feature_label + ' ' + ('ON' if new_value == 'YES' else 'OFF'))
        title = '🤖 <b>AutoDM</b>' if prefix == 'autodm' else '👋 <b>DMOnLeave Settings</b>'
        managed_settings_menu(chat_id,bid,prefix,title,f'mnext_{bid}_{prefix}')
        return
    if call.data.startswith('mnext_'):
        _,bid_s,prefix=call.data.split('_',2); bid=int(bid_s)
        if not managed_is_owner(bid,user_id): return
        if prefix=='bcast':
            bot.answer_callback_query(call.id,'Broadcast started')
            threading.Thread(target=managed_broadcast,args=(bid,chat_id),daemon=True).start()
        elif prefix=='autodm':
            bot.answer_callback_query(call.id,'AutoDM settings saved; switch ON to activate')
            managed_settings_menu(chat_id,bid,'autodm','🤖 <b>AutoDM</b>',f'mnext_{bid}_autodm')
        elif prefix=='dmleave':
            bot.answer_callback_query(call.id,'DMOnLeave settings saved; switch ON to activate')
            managed_settings_menu(chat_id,bid,'dmleave','👋 <b>DMOnLeave Settings</b>',f'mnext_{bid}_dmleave')
        else:
            bot.answer_callback_query(call.id,'Settings saved'); managed_home(chat_id,bid)
        return
    if call.data.startswith('mchadd_'):
        bid=int(call.data.split('_',1)[1])
        if not managed_is_owner(bid,user_id):
            bot.answer_callback_query(call.id,'❌ यह आपका connected bot नहीं है.',show_alert=True)
            return
        bot.answer_callback_query(call.id)
        managed_add_channel_prompt(chat_id,bid)
        return
    if call.data.startswith('mchdel_'):
        _,bid_s,rid_s=call.data.split('_',2); bid=int(bid_s); rid=int(rid_s)
        if managed_is_owner(bid,user_id):
            mdb('DELETE FROM managed_channels WHERE id=%s AND bot_id=%s',(rid,bid),commit=True); managed_channels_menu(chat_id,bid)
        return

    # --------------------------------------------------------
    # Controller admin-only area starts here
    # --------------------------------------------------------
    if not is_admin(user_id):
        bot.answer_callback_query(call.id,"❌ Admin only")
        return

    # --------------------------------------------------------
    # Admin Home
    # --------------------------------------------------------
    if call.data == "adm_home":
        bot.answer_callback_query(call.id)
        show_admin_main(chat_id)

    # --------------------------------------------------------
    # Stats
    # --------------------------------------------------------
    elif call.data == "menu_stats":
        with DB_LOCK:
            conn = db_connect()
            c = conn.cursor()

            c.execute("SELECT COUNT(*) FROM users")
            tot = c.fetchone()[0]

            c.execute(
                "SELECT COUNT(*) FROM users WHERE status='active'"
            )
            act = c.fetchone()[0]

            c.execute(
                "SELECT COUNT(*) FROM users WHERE status='blocked'"
            )
            blk = c.fetchone()[0]

            conn.close()

        txt = (
            "📊 <b>बोट आंकड़े:</b>\n\n"
            f"👥 कुल यूज़र्स: {tot}\n"
            f"🟢 सक्रिय: {act}\n"
            f"🔴 ब्लॉक: {blk}"
        )

        bot.send_message(chat_id, txt)

    # --------------------------------------------------------
    # START SETTINGS
    # --------------------------------------------------------
    elif call.data == "menu_start":
        bot.send_message(
            chat_id,
            "⚙️ <b>Start Settings</b>",
            reply_markup=get_modular_keyboard("st")
        )

    elif call.data == "st_edit_media":
        m = bot.send_message(
            chat_id,
            "🖼️ फोटो/वीडियो भेजें (या NONE लिखें):"
        )
        bot.register_next_step_handler(
            m,
            save_media,
            "start"
        )

    elif call.data == "st_see_media":
        bot.send_message(
            chat_id,
            "🖼️ Media Type: " +
            str(get_set("start_media_type"))
        )

    elif call.data == "st_edit_text":
        m = bot.send_message(
            chat_id,
            "✏️ Start Text लिखें:"
        )
        bot.register_next_step_handler(
            m,
            save_start_text
        )

    elif call.data == "st_see_text":
        _see_formatted_text(bot, chat_id, "📝 टेक्स्ट:", get_set, "start_text", get_main_user(chat_id))

    elif call.data == "st_edit_btn":
        guide = (
            "🔘 बटन लिखें (हर बटन नई लाइन में):\n\n"
            "<code>#r Join | https://t.me/example</code>\n"
            "<code>#g Main Channel | https://t.me/example</code>"
        )

        m = bot.send_message(
            chat_id,
            guide
        )

        bot.register_next_step_handler(
            m,
            save_start_buttons
        )

    elif call.data == "st_see_btn":
        bot.send_message(
            chat_id,
            "🔘 बटन:\n\n" +
            str(get_set("start_buttons"))
        )

    elif call.data == "st_toggle_pin":
        cur = get_set("start_pin")
        set_val(
            "start_pin",
            "NO" if cur == "YES" else "YES"
        )

        bot.send_message(
            chat_id,
            "📌 पिन: " +
            str(get_set("start_pin"))
        )

    elif call.data == "st_full_prev":
        _w = []
        try:
            send_start_page(chat_id, call.from_user, warn=_w)
        except Exception as e:
            bot.send_message(chat_id, "❌ Preview failed: " + str(e)[:400], parse_mode="")
        _notify_emoji_warning(chat_id, _w)

    # --------------------------------------------------------
    # FORCE JOIN SETTINGS
    # --------------------------------------------------------
    elif call.data == "fj_toggle_enabled":
        new_value = "NO" if get_set("fj_enabled") == "YES" else "YES"
        set_val("fj_enabled", new_value)
        bot.answer_callback_query(call.id, "Force Join " + ("ON" if new_value == "YES" else "OFF"))
        bot.send_message(
            chat_id,
            "🔐 <b>Force Join Settings</b>",
            reply_markup=get_fj_keyboard()
        )

    elif call.data == "menu_fj":
        bot.send_message(
            chat_id,
            "🔐 <b>Force Join Settings</b>",
            reply_markup=get_fj_keyboard()
        )

    elif call.data == "fj_edit_media":
        m = bot.send_message(
            chat_id,
            "🖼️ FJ मीडिया भेजें:"
        )
        bot.register_next_step_handler(
            m,
            save_media,
            "fj"
        )

    elif call.data == "fj_see_media":
        bot.send_message(
            chat_id,
            "🖼️ FJ Media Type: " +
            str(get_set("fj_media_type"))
        )

    elif call.data == "fj_edit_text":
        m = bot.send_message(
            chat_id,
            "✏️ FJ Text लिखें:"
        )
        bot.register_next_step_handler(
            m,
            save_fj_text
        )

    elif call.data == "fj_see_text":
        _see_formatted_text(bot, chat_id, "📝 FJ Text:", get_set, "fj_text", get_main_user(chat_id))

    elif call.data == "fj_edit_btn":
        guide = (
            "🔘 Verify Button नाम लिखें:\n"
            "<code>#g जाँच करें / Try Again</code>"
        )

        m = bot.send_message(
            chat_id,
            guide
        )

        bot.register_next_step_handler(
            m,
            save_fj_button
        )

    elif call.data == "fj_see_btn":
        bot.send_message(
            chat_id,
            "🔘 Verify Button:\n" +
            str(get_set("fj_verify_btn"))
        )

    elif call.data == "fj_full_prev":
        _w = []
        try:
            send_force_join_page(chat_id, call.from_user, warn=_w)
        except Exception as e:
            bot.send_message(chat_id, "❌ Preview failed: " + str(e)[:400], parse_mode="")
        _notify_emoji_warning(chat_id, _w)

    # --------------------------------------------------------
    # BROADCAST SETTINGS
    # --------------------------------------------------------
    elif call.data == "menu_bc":
        bot.send_message(
            chat_id,
            "📢 <b>Broadcast Settings</b>",
            reply_markup=get_modular_keyboard(
                "bc",
                is_bcast=True
            )
        )

    elif call.data == "bc_edit_post":
        m = bot.send_message(chat_id,
            "📨 अपना तैयार पोस्ट भेजें: text, photo, video, document, sticker, audio, animation आदि.\n"
            "पुराना saved post हटाने के लिए NONE भेजें.")
        bot.register_next_step_handler(m, save_bcast_post)

    elif call.data == "bc_see_post":
        mid=get_set("bcast_template_message_id")
        if mid in ("NONE", ""):
            bot.send_message(chat_id,"📭 अभी कोई ready-made broadcast post save नहीं है.")
        else:
            bot.send_message(chat_id,f"✅ Ready-made post saved. Message ID: <code>{mid}</code>")
            send_broadcast_preview(chat_id)

    elif call.data == "bc_edit_media":
        m = bot.send_message(
            chat_id,
            "🖼️ प्रसारण मीडिया भेजें:"
        )
        bot.register_next_step_handler(
            m,
            save_media,
            "bcast"
        )

    elif call.data == "bc_see_media":
        bot.send_message(
            chat_id,
            "🖼️ Broadcast Media Type: " +
            str(get_set("bcast_media_type"))
        )

    elif call.data == "bc_edit_text":
        m = bot.send_message(
            chat_id,
            "✏️ Broadcast Text लिखें:"
        )
        bot.register_next_step_handler(
            m,
            save_bcast_text
        )

    elif call.data == "bc_see_text":
        _see_formatted_text(bot, chat_id, "📝 Broadcast Text:", get_set, "bcast_text", get_main_user(chat_id))

    elif call.data == "bc_edit_btn":
        m = bot.send_message(
            chat_id,
            "🔘 Broadcast Buttons लिखें:"
        )
        bot.register_next_step_handler(
            m,
            save_bcast_buttons
        )

    elif call.data == "bc_see_btn":
        bot.send_message(
            chat_id,
            "🔘 Broadcast Buttons:\n\n" +
            str(get_set("bcast_buttons"))
        )

    elif call.data == "bc_toggle_pin":
        cur = get_set("bcast_pin")
        set_val(
            "bcast_pin",
            "NO" if cur == "YES" else "YES"
        )

        bot.send_message(
            chat_id,
            "📌 पिन: " +
            str(get_set("bcast_pin"))
        )

    elif call.data == "bc_full_prev":
        send_broadcast_preview(chat_id)

    elif call.data == "bc_next_send":
        # Run broadcast in a separate thread so the bot
        # continues receiving updates.
        bot.answer_callback_query(
            call.id,
            "🚀 Broadcast शुरू हो रहा है..."
        )

        threading.Thread(
            target=execute_broadcast,
            args=(chat_id,),
            daemon=True
        ).start()

    # --------------------------------------------------------
    # CHANNELS
    # --------------------------------------------------------
    elif call.data == "menu_channels":
        show_channels(chat_id)

    elif call.data == "add_ch_prompt":
        msg = (
            "➕ चैनल इस प्रारूप में भेजें:\n\n"
            "<code>-1001234567890 | #g चैनल नाम | https://t.me/example</code>\n\n"
            "Bot को उस channel का admin बनाना जरूरी है।"
        )

        m = bot.send_message(chat_id, msg)

        bot.register_next_step_handler(
            m,
            process_add_ch
        )

    elif call.data.startswith("del_ch_"):
        ch_db_id = call.data.replace(
            "del_ch_", ""
        )

        with DB_LOCK:
            conn = db_connect()
            c = conn.cursor()
            c.execute(
                "DELETE FROM channels WHERE id=%s",
                (ch_db_id,)
            )
            conn.commit()
            conn.close()

        bot.send_message(
            chat_id,
            "✅ चैनल हटा दिया गया!"
        )

        show_channels(chat_id)

# ============================================================
# ADMIN INPUT SAVE FUNCTIONS
# ============================================================
def save_media(message, prefix):
    if message.photo:
        set_val(
            prefix + "_media_id",
            message.photo[-1].file_id
        )
        set_val(
            prefix + "_media_type",
            "photo"
        )
        bot.send_message(
            ADMIN_ID,
            "✅ फोटो सुरक्षित!"
        )

    elif message.video:
        set_val(
            prefix + "_media_id",
            message.video.file_id
        )
        set_val(
            prefix + "_media_type",
            "video"
        )
        bot.send_message(
            ADMIN_ID,
            "✅ वीडियो सुरक्षित!"
        )

    elif message.text and message.text.strip().upper() == "NONE":
        set_val(
            prefix + "_media_id",
            "NONE"
        )
        set_val(
            prefix + "_media_type",
            "NONE"
        )
        bot.send_message(
            ADMIN_ID,
            "✅ मीडिया हटा दिया गया!"
        )

    else:
        bot.send_message(
            ADMIN_ID,
            "❌ कृपया photo, video या NONE भेजें।"
        )

def save_start_text(message):
    if not message.text:
        bot.send_message(
            ADMIN_ID,
            "❌ केवल text भेजें।"
        )
        return

    n = _store_formatted_setting(set_val, "start_text", message)
    bot.send_message(
        ADMIN_ID,
        "✅ Start Text अपडेट!" + premium_note(n)
    )
    if n:
        _probe_and_report(bot, ADMIN_ID, message, ADMIN_ID, "controller bot")

def save_fj_text(message):
    if not message.text:
        bot.send_message(
            ADMIN_ID,
            "❌ केवल text भेजें।"
        )
        return

    n = _store_formatted_setting(set_val, "fj_text", message)
    bot.send_message(
        ADMIN_ID,
        "✅ Force Join Text अपडेट!" + premium_note(n)
    )
    if n:
        _probe_and_report(bot, ADMIN_ID, message, ADMIN_ID, "controller bot")

def save_fj_button(message):
    if not message.text:
        bot.send_message(
            ADMIN_ID,
            "❌ केवल text भेजें।"
        )
        return

    set_val(
        "fj_verify_btn",
        message_button_text(message)
    )

    bot.send_message(
        ADMIN_ID,
        "✅ Verify Button अपडेट!" + premium_note(count_custom_emoji(message.entities))
    )

def save_start_buttons(message):
    if not message.text:
        bot.send_message(
            ADMIN_ID,
            "❌ Buttons text भेजें।"
        )
        return

    set_val(
        "start_buttons",
        message_button_text(message)
    )

    bot.send_message(
        ADMIN_ID,
        "✅ Start Buttons अपडेट!" + premium_note(count_custom_emoji(message.entities))
    )

def save_bcast_post(message):
    if message.text and message.text.strip().upper() == "NONE":
        set_val("bcast_template_chat_id", "NONE")
        set_val("bcast_template_message_id", "NONE")
        set_val("bcast_template_type", "NONE")
        bot.send_message(ADMIN_ID, "🗑️ Ready-made broadcast post हटा दिया गया.")
        return
    try:
        saved = bot.copy_message(ADMIN_ID, message.chat.id, message.message_id)
        set_val("bcast_template_chat_id", str(ADMIN_ID))
        set_val("bcast_template_message_id", str(saved.message_id))
        set_val("bcast_template_type", str(getattr(message, "content_type", "unknown")))
        bot.send_message(ADMIN_ID,
            "✅ Ready-made post saved. अब Buttons में Withdrawal सहित buttons जोड़ें, "
            "Full Preview देखें और Next दबाकर broadcast करें.")
    except Exception as e:
        bot.send_message(ADMIN_ID, "❌ Post save नहीं हुआ: " + str(e)[:300], parse_mode="")


def save_bcast_text(message):
    if not message.text:
        bot.send_message(
            ADMIN_ID,
            "❌ केवल text भेजें।"
        )
        return

    n = _store_formatted_setting(set_val, "bcast_text", message)

    bot.send_message(
        ADMIN_ID,
        "✅ Broadcast Text अपडेट!" + premium_note(n)
    )
    if n:
        _probe_and_report(bot, ADMIN_ID, message, ADMIN_ID, "controller bot")

def save_bcast_buttons(message):
    if not message.text:
        bot.send_message(
            ADMIN_ID,
            "❌ Buttons text भेजें।"
        )
        return

    set_val(
        "bcast_buttons",
        message_button_text(message)
    )

    bot.send_message(
        ADMIN_ID,
        "✅ Broadcast Buttons अपडेट!" + premium_note(count_custom_emoji(message.entities))
    )

# ============================================================
# CHANNEL MANAGEMENT
# ============================================================
def process_add_ch(message):
    try:
        if not message.text:
            raise ValueError()

        parts = [
            x.strip()
            for x in message_button_text(message).split("|")
        ]

        if len(parts) != 3:
            raise ValueError()

        cid, title, link = parts

        if not cid or not title or not link:
            raise ValueError()

        # Validate that Telegram can access the channel.
        try:
            bot.get_chat(cid)
        except Exception:
            bot.send_message(
                ADMIN_ID,
                "⚠️ Channel ID check नहीं हो सका। "
                "सुनिश्चित करें कि Bot channel में admin है।"
            )

        with DB_LOCK:
            conn = db_connect()
            c = conn.cursor()

            c.execute(
                """
                INSERT INTO channels
                (channel_id, title, link)
                VALUES (%s, %s, %s)
                ON CONFLICT (channel_id) DO UPDATE
                SET title=EXCLUDED.title, link=EXCLUDED.link
                """,
                (cid, title, link)
            )

            conn.commit()
            conn.close()

        bot.send_message(
            ADMIN_ID,
            "✅ चैनल जुड़ गया: " +
            parse_colors(title)
        )

        show_channels(ADMIN_ID)

    except Exception:
        bot.send_message(
            ADMIN_ID,
            "❌ गलत फॉर्मेट!\n\n"
            "सही:\n"
            "<code>ID | Title | Link</code>"
        )

def show_channels(chat_id):
    channels = get_channels()

    txt = "📢 <b>चैनल सूची:</b>\n\n"
    markup = types.InlineKeyboardMarkup(row_width=1)

    if channels:
        for ch in channels:
            title = parse_colors(ch[2])

            txt += (
                f"• <b>{title}</b>\n"
                f"ID: <code>{ch[1]}</code>\n"
                f"🔗 {ch[3]}\n\n"
            )

            markup.add(
                types.InlineKeyboardButton(
                    "❌ हटाएँ " + title,
                    callback_data="del_ch_" + str(ch[0])
                )
            )

    else:
        txt += "कोई चैनल नहीं है।"

    markup.add(
        types.InlineKeyboardButton(
            "➕ नया चैनल जोड़ें",
            callback_data="add_ch_prompt"
        )
    )

    markup.add(
        types.InlineKeyboardButton(
            "🏠 Menu",
            callback_data="adm_home"
        )
    )

    bot.send_message(
        chat_id,
        txt,
        reply_markup=markup
    )

# ============================================================
# BROADCAST
# ============================================================
def send_broadcast_preview(chat_id):
    template_chat=get_set("bcast_template_chat_id")
    template_mid=get_set("bcast_template_message_id")
    if template_chat not in ("NONE", "") and template_mid not in ("NONE", ""):
        try:
            return bot.copy_message(chat_id, int(template_chat), int(template_mid),
                                     reply_markup=(build_keyboard_from_string(get_set("bcast_buttons")) if get_set("bcast_buttons") not in ("NONE", "") else None))
        except Exception as e:
            bot.send_message(chat_id, "❌ Saved post preview failed: " + str(e)[:300], parse_mode="")
            return
    txt,entities=_get_formatted_payload(get_set,'bcast_text',get_main_user(chat_id))
    m_id=get_set('bcast_media_id'); m_type=get_set('bcast_media_type')
    markup=build_keyboard_from_string(get_set('bcast_buttons'))
    warn=[]
    try:
        if m_type=='photo' and m_id!='NONE':
            msg=_send_media_formatted(bot,'photo',chat_id,m_id,txt,entities,markup,warn=warn)
        elif m_type=='video' and m_id!='NONE':
            msg=_send_media_formatted(bot,'video',chat_id,m_id,txt,entities,markup,warn=warn)
        else:
            msg=_send_formatted(bot,chat_id,txt,entities,markup,warn=warn)
        _notify_emoji_warning(chat_id,warn)
        return msg
    except Exception as e:
        bot.send_message(chat_id,'❌ Preview error: '+str(e)[:500],parse_mode='')

def execute_broadcast(admin_chat_id):
    rows = db_execute("SELECT user_id FROM users", fetchall=True) or []
    users = [r[0] for r in rows]

    m_id = get_set("bcast_media_id")
    m_type = get_set("bcast_media_type")

    markup = build_keyboard_from_string(
        get_set("bcast_buttons")
    )

    do_pin = get_set("bcast_pin")

    succ = 0
    fail = 0
    warn = []
    start_t = time.time()

    bot.send_message(
        admin_chat_id,
        "🚀 <b>प्रसारण शुरू...</b>\n"
        f"कुल यूज़र्स: {len(users)}"
    )

    template_chat=get_set("bcast_template_chat_id")
    template_mid=get_set("bcast_template_message_id")

    for u in users:
        try:
            if template_chat not in ("NONE", "") and template_mid not in ("NONE", ""):
                m = bot.copy_message(
                    u, int(template_chat), int(template_mid),
                    reply_markup=(markup if getattr(markup, "keyboard", None) else None)
                )
            else:
                txt,entities=_get_formatted_payload(get_set,'bcast_text',get_main_user(u))
                if m_type == "photo" and m_id != "NONE":
                    m = _send_media_formatted(bot,'photo',u,m_id,txt,entities,markup,warn=warn)
                elif m_type == "video" and m_id != "NONE":
                    m = _send_media_formatted(bot,'video',u,m_id,txt,entities,markup,warn=warn)
                else:
                    m = _send_formatted(bot,u,txt,entities,markup,warn=warn)

            if do_pin == "YES":
                try:
                    bot.pin_chat_message(
                        u,
                        m.message_id
                    )
                except Exception:
                    pass

            try:
                db_execute(
                    "UPDATE users SET status='active' WHERE user_id=%s",
                    (u,),
                    commit=True
                )
            except Exception as db_err:
                print("Broadcast status update warning:", db_err)

            succ += 1

        except Exception as e:
            fail += 1

            # Only a real "user blocked / chat gone" error marks a user as blocked.
            low = str(e).lower()
            if (getattr(e, "error_code", None) == 403
                    or "chat not found" in low
                    or "user is deactivated" in low):
                try:
                    db_execute(
                        "UPDATE users SET status='blocked' WHERE user_id=%s",
                        (u,),
                        commit=True
                    )
                except Exception as db_err:
                    print("Broadcast status update warning:", db_err)

        # Telegram flood-control safety.
        time.sleep(0.05)

    elapsed = round(
        time.time() - start_t,
        2
    )

    rep = (
        "📢 <b>प्रसारण पूरा!</b>\n\n"
        f"🟢 सफल: {succ}\n"
        f"🔴 विफल: {fail}\n"
        f"⏱️ समय: {elapsed} सेकंड"
    )

    bot.send_message(
        admin_chat_id,
        rep
    )
    _notify_emoji_warning(admin_chat_id, warn)

# ============================================================
# LIVE USER CHAT
# ============================================================
def check_user_msg(message):
    if message.chat.type != "private":
        return False

    if is_admin(message.from_user.id):
        return False

    if message.text and message.text.startswith("/"):
        return False

    return True

def send_temporary_success(chat_id):
    """Show a temporary success message and remove it after 3 seconds."""
    try:
        sent = bot.send_message(
            chat_id,
            "✉️ <b>MESSAGE SENT SUCCESSFULLY</b>"
        )

        def delete_after_3_seconds():
            try:
                bot.delete_message(chat_id, sent.message_id)
            except Exception:
                pass

        threading.Timer(3.0, delete_after_3_seconds).start()
    except Exception:
        pass


# In-memory fallback keeps live-chat replies working even if PostgreSQL
# has a temporary connection/write problem. Database mapping remains the
# persistent source whenever it is available.
LIVE_MAP_MEMORY = {}


def copy_user_message_to_admin(message):
    """Deliver a user message to admin and confirm success only after delivery."""
    # IMPORTANT: Only failure of the actual Telegram copy is a delivery failure.
    # Auxiliary operations (DB mapping, profile button, admin info) must never
    # make the user see a false "MESSAGE COULD NOT BE SENT" message.
    try:
        # Copy without reply_markup first. This is the most compatible
        # copy_message call across pyTelegramBotAPI / Bot API versions.
        admin_msg = bot.copy_message(
            ADMIN_ID,
            message.chat.id,
            message.message_id
        )
    except Exception as e:
        # The message was not copied to admin: this is a genuine delivery
        # failure, so show the failure message to the user.
        try:
            bot.send_message(
                message.chat.id,
                "❌ <b>MESSAGE COULD NOT BE SENT</b>\nPlease try again."
            )
        except Exception:
            pass

        try:
            bot.send_message(
                ADMIN_ID,
                "📩 <b>User message delivery failed.</b>\n"
                f"User ID: <code>{message.from_user.id}</code>\n"
                f"Error: <code>{str(e)[:500]}</code>"
            )
        except Exception:
            pass
        return

    # From this point the message is already in the admin chat.
    # Never turn later auxiliary errors into a false user-facing failure.
    LIVE_MAP_MEMORY[admin_msg.message_id] = message.from_user.id

    # Persistent reply mapping. If PostgreSQL is temporarily unavailable,
    # the in-memory mapping above still allows the admin to reply.
    try:
        db_execute(
            """
            INSERT INTO live_map
            (admin_message_id, user_id)
            VALUES (%s, %s)
            ON CONFLICT (admin_message_id) DO UPDATE
            SET user_id=EXCLUDED.user_id
            """,
            (admin_msg.message_id, message.from_user.id),
            commit=True
        )
    except Exception as e:
        print("Live-map DB save warning:", e)

    # Add the existing profile button after the copy succeeds. If this
    # optional UI operation fails, the delivered message is still valid.
    try:
        profile_markup = types.InlineKeyboardMarkup(row_width=1)
        profile_markup.add(
            types.InlineKeyboardButton(
                "👤 Open User Profile",
                url=f"tg://user?id={message.from_user.id}"
            )
        )
        bot.edit_message_reply_markup(
            ADMIN_ID,
            admin_msg.message_id,
            reply_markup=profile_markup
        )
    except Exception as e:
        print("Profile button warning:", e)

    # Admin info is auxiliary and must not affect delivery status.
    try:
        info = (
            f"👤 <b>User:</b> "
            f"{message.from_user.first_name or 'User'}\n"
            f"🆔 <code>{message.from_user.id}</code>"
        )
        bot.send_message(
            ADMIN_ID,
            info,
            reply_to_message_id=admin_msg.message_id
        )
    except Exception as e:
        print("Admin user-info warning:", e)

    # The actual Telegram copy succeeded, so show the temporary success message.
    send_temporary_success(message.chat.id)

@bot.message_handler(
    func=check_user_msg,
    content_types=[
        "text",
        "photo",
        "video",
        "document",
        "sticker",
        "voice",
        "audio",
        "animation",
        "video_note",
        "contact",
        "location",
        "venue",
        "poll",
        "dice"
    ]
)
def user_live_chat(message):
    add_user(message.from_user.id, message.from_user)
    copy_user_message_to_admin(message)

# ============================================================
# ADMIN LIVE CHAT REPLY
# ============================================================
@bot.message_handler(
    func=lambda m: (
        m.chat.type == "private"
        and is_admin(m.from_user.id)
        and m.reply_to_message is not None
    ),
    content_types=[
        "text",
        "photo",
        "video",
        "document",
        "sticker",
        "voice",
        "audio",
        "animation",
        "video_note",
        "contact",
        "location",
        "venue",
        "poll",
        "dice"
    ]
)
def admin_reply_to_user(message):
    replied_id = message.reply_to_message.message_id

    # First try connected-bot live chat mappings.
    try:
        mrow = mdb("SELECT bot_id,user_id FROM managed_live_map WHERE admin_message_id=%s", (replied_id,), one=True)
        if mrow:
            mbot = MANAGED_BOTS.get(int(mrow[0]))
            if mbot:
                managed_send_controller_message(mbot, int(mrow[1]), message, source_bot=bot)
                bot.send_message(ADMIN_ID, "✅ Reply connected bot user को भेज दिया गया।")
                return
    except Exception as e:
        print("Managed live-map warning:", e)

    # Persistent DB mapping is preferred. In-memory mapping is the fallback
    # for a temporary PostgreSQL issue after the message was already delivered.
    row = None
    try:
        with DB_LOCK:
            conn = db_connect()
            c = conn.cursor()
            c.execute(
                "SELECT user_id FROM live_map WHERE admin_message_id=%s",
                (replied_id,)
            )
            row = c.fetchone()
            conn.close()
    except Exception as e:
        print("Live-map DB read warning:", e)

    user_id = row[0] if row else LIVE_MAP_MEMORY.get(replied_id)

    if not user_id:
        bot.send_message(
            ADMIN_ID,
            "❌ इस reply का user mapping नहीं मिला।"
        )
        return

    try:
        warn = []
        _relay_reply(bot, user_id, message, warn=warn)

        bot.send_message(
            ADMIN_ID,
            "✅ Reply user को भेज दिया गया।"
        )
        _notify_emoji_warning(ADMIN_ID, warn)

    except Exception as e:
        bot.send_message(
            ADMIN_ID,
            "❌ User को reply नहीं भेज सका:\n" +
            str(e)
        )

# ============================================================
# ERROR / POLLING
# ============================================================
def start_saved_managed_bots():
    """Restore previously connected bots after every controller deployment.

    Tokens and settings live in PostgreSQL, not in process memory. A temporary
    runtime failure may leave a row as 'error' or 'disconnected'; retry those
    automatically on the next boot. 'manual_disconnected' is reserved for an
    explicit owner action and is intentionally not auto-started.
    """
    rows=mdb(
        """SELECT id,bot_token,status FROM managed_bots
           WHERE status IN ('active','error','disconnected')
             AND bot_token IS NOT NULL AND BTRIM(bot_token) <> ''
           ORDER BY id""",
        all_rows=True
    ) or []

    print(f'♻️ Restoring {len(rows)} saved connected bot(s) from PostgreSQL...')
    for bid,token,status in rows:
        try:
            # Mark as starting/active before launching so the controller UI
            # does not mistake a saved bot for a permanently disconnected bot.
            mdb("UPDATE managed_bots SET status='active' WHERE id=%s",(bid,),commit=True)
            threading.Thread(
                target=run_managed_bot,
                args=(bid,token),
                daemon=True,
                name=f'managed-bot-{bid}'
            ).start()
            print(f'♻️ Auto-reconnect scheduled for managed bot id={bid} (previous status={status})')
        except Exception as e:
            print(f'❌ Could not schedule managed bot id={bid}:',e)
        time.sleep(0.5)

def run_bot():
    print("========================================")
    print("Telegram bot is starting...")
    print("========================================")

    while True:
        try:
            bot.infinity_polling(
                timeout=30,
                long_polling_timeout=30,
                skip_pending=True
            )

        except Exception as e:
            print("Polling error:", e)
            time.sleep(5)

if __name__ == "__main__":
    _check_custom_emoji_support()
    start_saved_managed_bots()
    run_bot()
