"""
Anicore Stream Bot
------------------
A Kurigram (Pyrogram fork) Telegram bot + aiohttp web server in one process,
made for Render's free Web Service tier.

Send the bot a video/document -> it copies the file to your BIN channel and
replies with a signed Watch link (custom Anicore player) and an embed code.
The stream endpoint supports HTTP Range requests, so seeking works.

Playback is website-only by default (EMBED_ONLY=1): the player and stream
only load when embedded in / opened from an allowed website host
(ALLOWED_EMBED_HOSTS), not when the link is opened directly or hotlinked
from another site. Set EMBED_ONLY=0 in Render to allow direct links.

Required env vars:  API_ID, API_HASH, BOT_TOKEN, SECRET_KEY
Recommended:        BIN_CHANNEL_ID  (private channel, bot must be admin)
Optional:           BASE_URL (defaults to RENDER_EXTERNAL_URL on Render),
                    WEBSITE_URL (your Anicore website, shown on the
                    "watch on Anicore" page and by the /website command),
                    ALLOWED_EMBED_HOSTS (comma separated hostnames),
                    EMBED_ONLY (1 = website-only playback, 0 = direct links),
                    ALLOWED_USER_IDS (comma separated; empty = everyone),
                    LINK_TTL_DAYS (0 = links never expire),
                    MAX_STREAMS (parallel streams, default 8),
                    PORT (set automatically by Render)
"""

import asyncio
import base64
import hashlib
import hmac
import html
import logging
import mimetypes
import os
import re
import signal
import time
from urllib.parse import quote, urlparse

from aiohttp import web
from pyrogram import Client, filters
from pyrogram.errors import FloodWait
from pyrogram.types import (
    BotCommand,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    LinkPreviewOptions,
    Message,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
log = logging.getLogger("anicore-stream")

CHUNK = 1024 * 1024  # Kurigram streams media in 1 MiB chunks
PREFETCH_CHUNKS = 6  # chunks fetched ahead of the client while streaming


def env(name: str, default: str = "") -> str:
    return os.environ.get(name, default).strip()


API_ID = env("API_ID")
API_HASH = env("API_HASH")
BOT_TOKEN = env("BOT_TOKEN")
SECRET_KEY = env("SECRET_KEY")
BIN_CHANNEL_ID = int(env("BIN_CHANNEL_ID", "0") or 0)
BASE_URL = (env("BASE_URL") or env("RENDER_EXTERNAL_URL")
            or (f"https://{env('RAILWAY_PUBLIC_DOMAIN')}"
                if env("RAILWAY_PUBLIC_DOMAIN") else "")).rstrip("/")
WEBSITE_URL = (env("WEBSITE_URL") or "https://anicoreanimes.online").rstrip("/")
ADMIN_PASSWORD = env("ADMIN_PASSWORD")
SESSION_STRING = env("SESSION_STRING")
ADMIN_USER_IDS = {int(x) for x in env("ADMIN_USER_IDS").replace(" ","").split(",") if x.isdigit()}
EMBED_ONLY = env("EMBED_ONLY", "1") not in ("0", "false", "False", "")
ALLOWED_EMBED_HOSTS = {
    h.strip().lower()
    for h in env(
        "ALLOWED_EMBED_HOSTS",
        "anicoreanimes.online,www.anicoreanimes.online",
    ).split(",")
    if h.strip()
}
PORT = int(env("PORT", "10000"))
LINK_TTL_DAYS = int(env("LINK_TTL_DAYS", "0") or 0)
MAX_STREAMS = max(1, int(env("MAX_STREAMS", "8") or 8))
ALLOWED_USER_IDS = {
    int(x) for x in env("ALLOWED_USER_IDS").replace(" ", "").split(",") if x.isdigit()
}

missing = [n for n, v in
           [("API_ID", API_ID), ("API_HASH", API_HASH),
            ("BOT_TOKEN", BOT_TOKEN), ("SECRET_KEY", SECRET_KEY)] if not v]
if missing:
    raise SystemExit(f"Missing required environment variables: {', '.join(missing)}")

bot = Client(
    "anicore-stream",
    api_id=int(API_ID),
    api_hash=API_HASH,
    bot_token=BOT_TOKEN,
    session_string=SESSION_STRING or None,
    in_memory=not SESSION_STRING,  # saved session avoids re-login flood waits
    skip_updates=False,      # don't drop messages sent while the service slept
    sleep_threshold=60,
    max_concurrent_transmissions=8,
    workers=8,
)

stream_slots = asyncio.Semaphore(MAX_STREAMS)
bot_ready = asyncio.Event()

# Browsers fire many Range requests per video; caching the Telegram message
# lookup keeps each of those requests from paying a Telegram API round-trip.
_message_cache: dict[str, tuple[float, Message]] = {}
_thumb_cache: dict[str, bytes] = {}


# ---------------------------------------------------------------- signed links
def make_token(chat_id: int, message_id: int) -> str:
    exp = int(time.time()) + LINK_TTL_DAYS * 86400 if LINK_TTL_DAYS else 0
    payload = f"{chat_id}:{message_id}:{exp}"
    sig = hmac.new(SECRET_KEY.encode(), payload.encode(), hashlib.sha256).hexdigest()[:32]
    raw = f"{payload}:{sig}".encode()
    return base64.urlsafe_b64encode(raw).decode().rstrip("=")


def parse_token(token: str) -> tuple[int, int] | None:
    try:
        raw = base64.urlsafe_b64decode(token + "=" * (-len(token) % 4)).decode()
        chat_id, message_id, exp, sig = raw.rsplit(":", 3)
        payload = f"{chat_id}:{message_id}:{exp}"
        good = hmac.new(SECRET_KEY.encode(), payload.encode(), hashlib.sha256).hexdigest()[:32]
        if not hmac.compare_digest(sig, good):
            return None
        if int(exp) and int(exp) < time.time():
            return None
        return int(chat_id), int(message_id)
    except Exception:
        return None


def links_for(chat_id: int, message_id: int) -> tuple[str, str]:
    token = make_token(chat_id, message_id)
    return f"{BASE_URL}/watch/{token}", f"{BASE_URL}/stream/{token}"


# ------------------------------------------------------------- website-only
def _referer_host(request: web.Request) -> str:
    referer = request.headers.get("Referer", "")
    try:
        return (urlparse(referer).hostname or "").lower()
    except ValueError:
        return ""


def embed_allowed(request: web.Request, *, allow_same_origin: bool = False,
                  media: bool = False) -> bool:
    """True when playback may proceed: embedded in an allowed website, or
    (for the stream/thumb/download) requested by our own player page.
    Direct link opens and hotlinks from other sites are refused.

    Sandboxed site frames (e.g. the Anicore Space in the Muse app) have an
    opaque origin and may send no Referer, or a runtime Referer host that
    is not stable enough to allowlist. Media-element requests
    (Sec-Fetch-Dest: video/audio/image) are therefore allowed regardless of
    Referer; the HMAC-signed token still gates the file. A direct browser
    navigation to the stream link sends Sec-Fetch-Dest: document and stays
    blocked, and the watch page itself remains referer-restricted."""
    if not EMBED_ONLY:
        return True
    host = _referer_host(request)
    if host and (host in ALLOWED_EMBED_HOSTS
                 or any(host.endswith("." + h) for h in ALLOWED_EMBED_HOSTS)):
        return True
    if allow_same_origin and host and host == (request.host or "").split(":")[0].lower():
        return True
    if media:
        dest = request.headers.get("Sec-Fetch-Dest", "").lower()
        if dest in ("video", "audio", "image"):
            return True
    return False


def _refuse(request: web.Request) -> web.HTTPForbidden:
    log.info("refused %s referer=%r sec-fetch-dest=%r origin=%r",
             request.path, request.headers.get("Referer", ""),
             request.headers.get("Sec-Fetch-Dest", ""),
             request.headers.get("Origin", ""))
    return web.HTTPForbidden(
        text="Playback is only available on the Anicore website")


def frame_ancestors() -> str:
    hosts = " ".join(f"https://{h} https://*.{h}" for h in sorted(ALLOWED_EMBED_HOSTS))
    return f"frame-ancestors 'self' {hosts}"


# ------------------------------------------------------------------- telegram
def get_media(message: Message):
    for kind in ("video", "document", "animation", "audio"):
        media = getattr(message, kind, None)
        if media is not None:
            return media
    return None


def media_name(message: Message, media) -> str:
    name = getattr(media, "file_name", None)
    if name:
        return name
    ext = mimetypes.guess_extension(getattr(media, "mime_type", "") or "") or ".mp4"
    return f"anicore-{message.id}{ext}"


def clean_title(name: str) -> str:
    title = re.sub(r"\.[A-Za-z0-9]{2,4}$", "", name)
    title = title.replace("_", " ").replace(".", " ")
    return re.sub(r"\s+", " ", title).strip() or name


def human_size(size: int) -> str:
    for unit in ("B", "KB", "MB", "GB"):
        if size < 1024 or unit == "GB":
            return f"{size:.1f} {unit}" if unit != "B" else f"{size} B"
        size /= 1024
    return f"{size} B"


def allowed(message: Message) -> bool:
    return not ALLOWED_USER_IDS or (
        message.from_user is not None and message.from_user.id in ALLOWED_USER_IDS
    )


BOT_COMMANDS = [
    BotCommand("start", "Start the bot and see how it works"),
    BotCommand("help", "How to get a watch / embed link"),
    BotCommand("website", "Open the Anicore website"),
    BotCommand("ping", "Check if the bot is alive"),
    BotCommand("id", "Show your user ID and this chat ID"),
    BotCommand("admin", "Admin panel: add titles/episodes to website"),
    BotCommand("titles", "List website titles"),
    BotCommand("search", "Search AniList: /search one piece"),
    BotCommand("manage", "Hindi Dub + Schedule manage"),
    BotCommand("schedule", "Manage schedule day/time"),
    BotCommand("hindi", "Manage Hindi Dub on/off"),
    BotCommand("hindidub", "Manage Hindi Dub on/off"),
    BotCommand("trending", "Browse Trending posters"),
    BotCommand("popular", "Browse Popular posters"),
    BotCommand("toprated", "Browse Top Rated posters"),
    BotCommand("episode", "How to add episode / quality"),
    BotCommand("skip", "Set Skip Intro/Outro times"),
    BotCommand("sections", "Manage Trending/Popular/Top sections"),
    BotCommand("upcoming", "Manage Upcoming Animes section"),
    BotCommand("hide", "Hide a title from homepage"),
    BotCommand("cancel", "Cancel current action"),
    BotCommand("browse", "Manage existing homepage posters"),
    BotCommand("session", "Get saved session string (admin)"),
]


async def register_commands() -> None:
    """Publish the command list so Telegram shows it automatically in the
    chat menu (the '/' button) without any BotFather setup."""
    try:
        await bot.set_bot_commands(BOT_COMMANDS)
        log.info("bot commands registered: %s",
                 ", ".join("/" + c.command for c in BOT_COMMANDS))
    except Exception:  # noqa: BLE001 - commands are cosmetic, never fatal
        log.exception("could not register bot commands")


# ------------------------------------------------------------- clean UI
# Every bot screen: short title + status visible first, long details in a
# blockquote. More than a few lines -> expandable (collapsed) blockquote,
# tap to open. Keeps the PM clean and easy to understand.
def bq(text: str) -> str:
    return f"<blockquote>{text}</blockquote>" if text else ""

def bqx(text: str) -> str:
    return f"<blockquote expandable>{text}</blockquote>" if text else ""

def details(text: str) -> str:
    """Blockquote for detail text; expandable when it is long."""
    if not text:
        return ""
    return bqx(text) if text.count("\n") >= 4 or len(text) > 280 else bq(text)

def ui(title: str, body: str = "", more: str = "") -> str:
    parts = [title]
    if body:
        parts.append(body)
    if more:
        parts.append(details(more))
    return "\n".join(parts)

def esc(text) -> str:
    return html.escape(str(text or ""))

COMMANDS_TEXT = (
    "<b>Commands</b> (tap to copy)\n"
    "`/admin` Admin panel\n"
    "`/browse` Posters — add episode / quality\n"
    "`/titles` My titles\n"
    "`/schedule` Hindi Dub + schedule\n"
    "`/sections` Homepage sections\n"
    "`/upcoming` Upcoming animes\n"
    "`/trending` `/popular` `/toprated` Posters\n"
    "`/search PSYREN` Add new anime\n"
    "`/episode` Add episode help\n"
    "`/skip` Skip Intro/Outro times\n"
    "`/hide` Hide title\n"
    "`/cancel` Cancel")

# /start is a short welcome. /help is the full guide. Not the same message.
START_TEXT = ui(
    "👋 <b>Welcome to Anicore</b>",
    "Forward episodes here — I add them to your website.\n"
    "Video auto-deletes from PM after adding.\n\n"
    "Tap a button below, or send /help.")
START_BUTTONS = [
    [InlineKeyboardButton("🛠 Admin Panel", callback_data="adm:panel"),
     InlineKeyboardButton("🖼 Browse Posters",
                          callback_data="adm:browse:trending")],
    [InlineKeyboardButton("📺 My Titles", callback_data="adm:titles"),
     InlineKeyboardButton("❓ Help", callback_data="adm:help")],
]

HELP_TEXT = ui(
    "❓ <b>Help — How to Use</b>",
    "Forward episodes in bulk. Filename S01E10 auto-adds.",
    "<b>Add episodes (easy)</b>\n"
    "1. Forward episodes here, bulk is ok\n"
    "2. I read anime, episode, quality from filename\n"
    "3. ✅ Added message comes, video deletes from PM\n"
    "No match? I show buttons — tap correct anime.\n\n"
    "<b>One video</b>\n"
    "Send video → tap ➕ Add to Website → pick anime.\n\n"
    "<b>Extra quality</b>\n"
    "Forward same episode in 480p / 720p / 1080p.\n"
    "Or /browse → poster → Add Quality.\n\n"
    "<b>Good to know</b>\n"
    "🔒 Playback only inside your website.\n"
    "⏭ Skip Intro/Outro: /skip, set time one time.\n"
    "🇮🇳 Hindi Dub + schedule: /schedule\n\n"
    + COMMANDS_TEXT)
HELP_BUTTONS = [
    [InlineKeyboardButton("🛠 Admin Panel", callback_data="adm:panel"),
     InlineKeyboardButton("🖼 Browse Posters",
                          callback_data="adm:browse:trending")],
    [InlineKeyboardButton("⬅️ Back", callback_data="adm:start")],
]

@bot.on_message(filters.command("start") & filters.private)
async def start_cmd(_, message: Message):
    await message.reply_text(
        START_TEXT, reply_markup=InlineKeyboardMarkup(START_BUTTONS))

@bot.on_message(filters.command("help") & filters.private)
async def help_cmd(_, message: Message):
    await message.reply_text(
        HELP_TEXT, reply_markup=InlineKeyboardMarkup(HELP_BUTTONS))


@bot.on_message(filters.command("website") & filters.private)
async def website_cmd(_, message: Message):
    if WEBSITE_URL:
        await message.reply_text(
            f"🌐 **Anicore**\n{WEBSITE_URL}",
            reply_markup=InlineKeyboardMarkup(
                [[InlineKeyboardButton("▶️ Open Anicore", url=WEBSITE_URL)]]),
            link_preview_options=LinkPreviewOptions(is_disabled=True),
        )
    else:
        await message.reply_text(
            "⚠️ WEBSITE_URL is not set yet. Add it in Render → Environment."
        )


@bot.on_message(filters.command("ping") & filters.private)
async def ping_cmd(_, message: Message):
    await message.reply_text("🏓 Pong! Bot and stream server are alive.")


@bot.on_message(filters.command("id") & filters.private)
async def id_cmd(_, message: Message):
    await message.reply_text(
        f"Your user ID: `{message.from_user.id}`\nThis chat ID: `{message.chat.id}`",
    )



# ------------------------------------------------------------- admin panel
CANCEL_BTN = [InlineKeyboardButton("❌ Cancel", callback_data="adm:cancel")]
def nav_row(back="adm:panel", label="⬅️ Back"):
    return [InlineKeyboardButton(label, callback_data=back),
            InlineKeyboardButton("❌ Cancel", callback_data="adm:cancel")]
BACK_BTN = nav_row()
DEFAULT_UPCOMING = [{'id': 166910, 'title': 'The Fable', 'image': 'https://s4.anilist.co/file/anilistcdn/media/anime/cover/large/bx166910-wI4LacRXICtI.png', 'score': 78}, {'id': 151801, 'title': 'MASHLE: MAGIC AND MUSCLES', 'image': 'https://s4.anilist.co/file/anilistcdn/media/anime/cover/large/bx151801-XxVf22Le6C8o.png', 'score': 76}, {'id': 151970, 'title': 'Shangri-La Frontier Season 3', 'image': 'https://s4.anilist.co/file/anilistcdn/media/anime/cover/large/bx151970-xtIx3VqEk02X.jpg', 'score': 80}, {'id': 199547, 'title': 'MARRIAGETOXIN Season 2', 'image': 'https://s4.anilist.co/file/anilistcdn/media/anime/cover/large/bx199547-LAaG3cmKCGhr.jpg', 'score': 76}, {'id': 197620, 'title': 'Sekiro: No Defeat', 'image': 'https://s4.anilist.co/file/anilistcdn/media/anime/cover/large/bx197620-COEsbB1otIdR.png', 'score': 0}, {'id': 21087, 'title': 'One-Punch Man Season 3 Part 2', 'image': 'https://s4.anilist.co/file/anilistcdn/media/anime/cover/large/bx21087-B5DHjqZ3kW4b.jpg', 'score': 82}, {'id': 186822, 'title': "The Guy She Was Interested In Wasn't a Guy At All", 'image': 'https://s4.anilist.co/file/anilistcdn/media/anime/cover/large/bx186822-B2zr3LYps5Zh.png', 'score': 0}, {'id': 216624, 'title': 'SSS-Class Revival Hunter', 'image': 'https://s4.anilist.co/file/anilistcdn/media/anime/cover/large/bx216624-ZgSowlLTtu3G.png', 'score': 0}, {'id': 209661, 'title': 'Magical Buffs: The Support Caster', 'image': 'https://s4.anilist.co/file/anilistcdn/media/anime/cover/large/bx209661-zEjpDrMrMWw7.png', 'score': 0}, {'id': 153845, 'title': 'I Got a Cheat Skill in Another World Season 2', 'image': 'https://s4.anilist.co/file/anilistcdn/media/anime/cover/large/bx153845-C47aoKy7wf19.jpg', 'score': 63}, {'id': 137667, 'title': 'Lord of Mysteries Season 2', 'image': 'https://s4.anilist.co/file/anilistcdn/media/anime/cover/large/bx137667-xQxzQRAerw53.jpg', 'score': 85}, {'id': 213131, 'title': 'Fall in Love, You False Angels', 'image': 'https://s4.anilist.co/file/anilistcdn/media/anime/cover/large/bx213131-8Kksqofy66fL.jpg', 'score': 0}, {'id': 197619, 'title': 'Bride of the Barrier Master', 'image': 'https://s4.anilist.co/file/anilistcdn/media/anime/cover/large/bx197619-MS9mvIPyFC0j.png', 'score': 0}, {'id': 171630, 'title': 'THE ONE PIECE', 'image': 'https://s4.anilist.co/file/anilistcdn/media/anime/cover/large/bx171630-JDUHqR6V2prg.jpg', 'score': 0}, {'id': 207251, 'title': 'Welcome to Demon School! Iruma-kun: IruMafia Edition', 'image': 'https://s4.anilist.co/file/anilistcdn/media/anime/cover/large/bx207251-1opGPW7xVHQ8.jpg', 'score': 0}, {'id': 204363, 'title': 'SAKAMOTO DAYS Season 2', 'image': 'https://s4.anilist.co/file/anilistcdn/media/anime/cover/large/bx204363-MtBgHE8uhEpJ.jpg', 'score': 0}]

async def edit_or_reply(message, text, buttons=None):
    markup = InlineKeyboardMarkup(buttons) if buttons else None
    try:
        await message.edit_text(text, reply_markup=markup,
                                link_preview_options=LinkPreviewOptions(is_disabled=True))
    except Exception as e:  # noqa: BLE001
        if "MESSAGE_NOT_MODIFIED" in str(e) or "not modified" in str(e).lower():
            return
        await message.reply_text(text, reply_markup=markup,
                                 link_preview_options=LinkPreviewOptions(is_disabled=True))

_pending: dict[int, dict] = {}   # user_id -> {step, stream_url, title_id}

def prompt_ref(message) -> dict:
    """Remember the bot prompt message so a text-input flow can edit that
    same message on save instead of sending a new one."""
    return {"prompt_chat_id": message.chat.id,
            "prompt_message_id": message.id}

async def prompt_message(pending: dict):
    chat_id = pending.get("prompt_chat_id")
    message_id = pending.get("prompt_message_id")
    if not chat_id or not message_id:
        return None
    try:
        msg = await bot.get_messages(chat_id, message_id)
        return msg if msg and not getattr(msg, "empty", False) else None
    except Exception:  # noqa: BLE001
        return None

async def delete_user_message(message):
    try:
        await message.delete()
        return True
    except Exception as e:  # noqa: BLE001
        log.warning("could not delete user message %s: %s",
                    getattr(message, "id", None), e)
        return False

def source_ref(message, stored_in_bin: bool) -> dict:
    """Remember the forwarded video so it can be removed from the PM once
    its link is made and saved."""
    return {"source_chat_id": message.chat.id,
            "source_message_id": message.id,
            "source_stored": bool(stored_in_bin)}

async def delete_source_video(chat_id, message_id, stored_in_bin) -> bool:
    """Delete the forwarded video from the private chat, keeping the PM
    clean. Only when a copy is safely in the bin channel: without a bin
    copy the stream link points at this PM video itself, so deleting it
    would break playback. Private chats only (positive chat id) — bots
    may delete incoming PM messages; a group video is not ours to remove."""
    if not stored_in_bin or not chat_id or chat_id < 0 or not message_id:
        return False
    try:
        await bot.delete_messages(chat_id, message_id)
        return True
    except Exception as e:  # noqa: BLE001
        log.warning("could not delete source video %s/%s: %s",
                    chat_id, message_id, e)
        return False

async def delete_source_or_warn(chat_id, message_id, stored_in_bin) -> bool:
    if chat_id and chat_id < 0:
        return False  # group chat: leave the video, no warning
    if await delete_source_video(chat_id, message_id, stored_in_bin):
        return True
    text = ("⚠️ Video kept in PM: BIN_CHANNEL_ID is not set, so the link "
            "needs this video." if not stored_in_bin else
            "⚠️ Link saved, but Telegram did not delete the video from PM. "
            "You can delete it manually.")
    try:
        await bot.send_message(chat_id, text)
    except Exception:  # noqa: BLE001
        pass
    return False

async def delete_pending_source(pending: dict) -> bool:
    if pending and pending.get("source_message_id"):
        return await delete_source_or_warn(
            pending.get("source_chat_id"), pending.get("source_message_id"),
            pending.get("source_stored"))
    return False

async def edit_prompt(pending: dict, fallback, text, buttons=None):
    """Edit the original bot prompt; only reply new if it is gone."""
    pm = await prompt_message(pending)
    if pm:
        await edit_or_reply(pm, text, buttons)
        return pm
    await fallback.reply_text(
        text, reply_markup=InlineKeyboardMarkup(buttons) if buttons else None)
    return None

def is_admin(message: Message) -> bool:
    uid = message.from_user.id if message.from_user else 0
    ids = ADMIN_USER_IDS or ALLOWED_USER_IDS
    return bool(ADMIN_PASSWORD) and (not ids or uid in ids)

async def site_api(method: str, path: str, data: dict | None = None):
    import aiohttp as _aio
    async with _aio.ClientSession() as session:
        async with session.request(method, WEBSITE_URL + path, json=data,
                headers={"x-admin-password": ADMIN_PASSWORD},
                timeout=_aio.ClientTimeout(total=30)) as resp:
            return resp.status, await resp.json(content_type=None)

async def admin_guard(message: Message) -> bool:
    if not ADMIN_PASSWORD:
        await message.reply_text(
            "⚠️ Set ADMIN_PASSWORD in Render → Environment (same password as "
            "Cloudflare secret), then redeploy.")
        return False
    if not is_admin(message):
        await message.reply_text(
            "⛔ Admin only. Add your user ID to ADMIN_USER_IDS in Render "
            f"(your ID: `{message.from_user.id}`).")
        return False
    return True

@bot.on_message(filters.command("session") & filters.private)
async def session_cmd(_, message: Message):
    if not await admin_guard(message):
        return
    if SESSION_STRING:
        await message.reply_text("✅ SESSION_STRING already set in Render. "
                                 "Restarts reuse it, no re-login.")
        return
    try:
        exported = await bot.export_session_string()
    except Exception as e:  # noqa: BLE001
        await message.reply_text(f"❌ Session export failed: `{e}`")
        return
    await message.reply_text(
        "🔐 Add in Render → Environment:\n"
        "`SESSION_STRING` = below string, save + redeploy once.\n\n"
        f"`{exported}`\n\n⚠️ Keep secret, like a password.")

ADMIN_PANEL_TEXT = ui(
    "🛠 <b>Anicore Admin</b>",
    "Forward episodes in bulk — filename S01E10 auto-adds.\n"
    "Video auto-deletes from PM after adding.",
    "<b>How to add</b>\n"
    "1. Forward episodes here (bulk is ok)\n"
    "2. I read anime name, episode, quality from filename\n"
    "3. ✅ Added — check on website\n"
    "No match? I show buttons, tap correct anime.\n\n"
    "<b>Buttons below</b>\n"
    "🖼 Browse Posters — episode, quality, Hindi Dub, schedule, pin, hide\n"
    "📺 My Titles — edit, delete, duplicates\n"
    "🇮🇳 Manage Hindi Dub — dub on/off + schedule\n"
    "📌 Home Sections — pin / hide\n"
    "🔜 Upcoming Animes — edit, delete, add\n\n"
    + COMMANDS_TEXT)
ADMIN_PANEL_BUTTONS = [
            [InlineKeyboardButton("🖼 Browse Posters", callback_data="adm:browse:trending"),
             InlineKeyboardButton("📺 My Titles", callback_data="adm:titles")],
            [InlineKeyboardButton("🇮🇳 Manage Hindi Dub", callback_data="adm:manage"),
             InlineKeyboardButton("📌 Home Sections", callback_data="adm:sections")],
            [InlineKeyboardButton("🔜 Upcoming Animes", callback_data="adm:upcoming")],
            CANCEL_BTN,
        ]

@bot.on_message(filters.command("admin") & filters.private)
async def admin_cmd(_, message: Message):
    if not await admin_guard(message):
        return
    await message.reply_text(ADMIN_PANEL_TEXT,
        reply_markup=InlineKeyboardMarkup(ADMIN_PANEL_BUTTONS))

@bot.on_message(filters.command("cancel") & filters.private)
async def cancel_cmd(_, message: Message):
    _pending.pop(message.from_user.id, None)
    await message.reply_text("❌ Cancelled.\n\n" + ADMIN_PANEL_TEXT,
        reply_markup=InlineKeyboardMarkup(ADMIN_PANEL_BUTTONS))

@bot.on_message(filters.command("titles") & filters.private)
async def titles_cmd(_, message: Message):
    if not await admin_guard(message):
        return
    await send_titles(message)

async def send_titles(message: Message, edit: bool = False, note: str = ""):
    try:
        status, data = await site_api("GET", "/api/admin/titles")
    except Exception as e:  # noqa: BLE001
        text = f"❌ Website API error: `{e}`"
        await edit_or_reply(message, text, [BACK_BTN]) if edit else \
            await message.reply_text(text)
        return
    if status != 200:
        text = ("❌ Admin login failed. ADMIN_PASSWORD in Render "
                "must match the Cloudflare secret.")
        await edit_or_reply(message, text, [BACK_BTN]) if edit else \
            await message.reply_text(text)
        return
    results = data.get("results", [])
    if not results:
        text = ("No titles yet. Send a video, then tap **➕ Add to Website**, "
                "or /search <name>.")
        if edit:
            await edit_or_reply(message, text, [BACK_BTN])
        else:
            await message.reply_text(text,
                reply_markup=InlineKeyboardMarkup([BACK_BTN]))
        return
    import json as _json
    lines, buttons = [], []
    for t in results[:12]:
        try:
            eps = len(_json.loads(t.get("episodes") or "[]"))
        except Exception:  # noqa: BLE001
            eps = 0
        dub = " 🇮🇳" if t.get("hindi_dub") else ""
        lines.append(f"• <b>{esc(t['title'])}</b> — {eps} ep{dub}")
        buttons.append([
            InlineKeyboardButton(f"➕ Ep · {t['title'][:18]}",
                                 callback_data=f"adm:addep:{t['id']}"),
            InlineKeyboardButton("✏️ Edit", callback_data=f"adm:edit:{t['id']}"),
            InlineKeyboardButton("🗑", callback_data=f"adm:del:{t['id']}"),
        ])
        buttons.append([InlineKeyboardButton(
            f"⏭ Skip Intro/Outro · {t['title'][:20]}",
            callback_data=f"adm:skip:{t['id']}")])
    buttons.append([InlineKeyboardButton("🖼 Browse Existing Posters",
                                         callback_data="adm:browse:trending"),
                    InlineKeyboardButton("🧹 Remove Duplicates",
                                         callback_data="adm:dedupe")])
    buttons.append(BACK_BTN)
    text = ((note + "\n") if note else "") + ui(
        f"📺 <b>My Titles</b> · {len(results)} title(s)",
        "Tap a button below. Posters: tap Browse.",
        "\n".join(lines))
    if edit:
        await edit_or_reply(message, text, buttons)
    else:
        await message.reply_text(text, reply_markup=InlineKeyboardMarkup(buttons))

@bot.on_message(filters.command("search") & filters.private)
async def search_cmd(_, message: Message):
    if not await admin_guard(message):
        return
    query = " ".join(message.command[1:]).strip()
    if not query:
        sent = await message.reply_text("🔎 Send the anime name to search AniList:",
            reply_markup=InlineKeyboardMarkup([BACK_BTN]))
        _pending[message.from_user.id] = {"step": "search", **prompt_ref(sent)}
        return
    await do_search(message, query)

async def do_search(message: Message, query: str, edit_message=None):
    import aiohttp as _aio
    from urllib.parse import quote as _q
    url = ("https://consumet-api.onrender.com/meta/anilist/advanced-search"
           f"?query={_q(query)}&type=ANIME&page=1&perPage=8")
    try:
        async with _aio.ClientSession() as session:
            async with session.get(url, timeout=_aio.ClientTimeout(total=30)) as r:
                data = await r.json(content_type=None)
    except Exception as e:  # noqa: BLE001
        text = f"❌ AniList search failed: `{e}`"
        if edit_message:
            await edit_or_reply(edit_message, text, [BACK_BTN])
        else:
            await message.reply_text(text)
        return
    results = data.get("results", [])
    if not results:
        text = "No AniList results. Try another name."
        if edit_message:
            await edit_or_reply(edit_message, text, [BACK_BTN])
        else:
            await message.reply_text(text,
                reply_markup=InlineKeyboardMarkup([BACK_BTN]))
        return
    _pending.setdefault(message.from_user.id, {})["search"] = results
    buttons = []
    for i, m in enumerate(results):
        name = (m.get("title") or {}).get("english") or \
               (m.get("title") or {}).get("romaji") or "Untitled"
        prefix = "sec:ani" if _pending.get(message.from_user.id, {}).get("section") else "adm:ani"
        buttons.append([InlineKeyboardButton(
            f"{name[:36]} ({m.get('releaseDate') or ''})",
            callback_data=f"{prefix}:{m.get('id')}")])
    _sec = _pending.get(message.from_user.id, {}).get("section")
    buttons.append(nav_row("adm:upcoming" if _sec in ("upcoming", "upcoming_list")
                           else "adm:sections" if _sec else "adm:panel"))
    if edit_message:
        await edit_or_reply(edit_message,
                            ui("🔎 <b>AniList Results</b>",
                               "Tap correct anime to add."),
                            buttons)
    else:
        await message.reply_text(ui("🔎 <b>AniList Results</b>",
                                    "Tap correct anime to add."),
                                 reply_markup=InlineKeyboardMarkup(buttons))

async def fetch_anilist(anilist_id: str):
    import aiohttp as _aio
    url = f"https://consumet-api.onrender.com/meta/anilist/data/{anilist_id}"
    async with _aio.ClientSession() as session:
        async with session.get(url, timeout=_aio.ClientTimeout(total=30)) as r:
            return await r.json(content_type=None)

async def add_episode(message: Message, title_row: dict,
                      stream_url: str) -> bool:
    import json as _json
    try:
        eps = _json.loads(title_row.get("episodes") or "[]")
    except Exception:  # noqa: BLE001
        eps = []
    next_n = max([e.get("n", 0) for e in eps], default=0) + 1
    eps.append({"n": next_n, "url": stream_url})
    payload = {"title": title_row["title"], "image": title_row.get("image", ""),
               "description": title_row.get("description", ""),
               "anilist_id": title_row.get("anilist_id", 0), "episodes": eps,
               "hindi_dub": bool(title_row.get("hindi_dub")),
               "schedule_day": title_row.get("schedule_day", ""),
               "schedule_time": title_row.get("schedule_time", ""),
               **skip_fields(title_row)}
    status, _ = await site_api("PUT", f"/api/admin/titles/{title_row['id']}", payload)
    if status == 200:
        # Plain message, not a reply: the video is deleted next, and a
        # quoted reply would keep its thumbnail/filename in the PM.
        await bot.send_message(
            message.chat.id,
            f"✅ Added **Episode {next_n}** to **{title_row['title']}**\n"
            f"▶️ {WEBSITE_URL}/watch/{title_row['id']}",
            link_preview_options=LinkPreviewOptions(is_disabled=True))
        return True
    await bot.send_message(message.chat.id,
                           "❌ Failed to save episode on website.")
    return False


async def send_manage(message: Message, edit: bool = False, note: str = ""):
    status, data = await site_api("GET", "/api/admin/titles")
    if status != 200:
        text = "❌ Admin login failed. Check ADMIN_PASSWORD."
        await edit_or_reply(message, text, [BACK_BTN]) if edit else \
            await message.reply_text(text)
        return
    results = data.get("results", [])
    if not results:
        text = "No titles yet. /search <name> to add one."
        await edit_or_reply(message, text, [BACK_BTN]) if edit else \
            await message.reply_text(text,
                reply_markup=InlineKeyboardMarkup([BACK_BTN]))
        return
    lines, buttons = [], []
    for t in results[:12]:
        dub = "🇮🇳 ON" if t.get("hindi_dub") else "OFF"
        sched = f"{t.get('schedule_day') or 'No day'} {t.get('schedule_time') or ''}".strip()
        lines.append(f"• <b>{esc(t['title'])}</b> — Hindi Dub {dub} · 🗓 {sched}")
        buttons.append([
            InlineKeyboardButton(f"🇮🇳 {t['title'][:16]}",
                                 callback_data=f"adm:dub:{t['id']}"),
            InlineKeyboardButton("🗓 Schedule",
                                 callback_data=f"adm:sched:{t['id']}"),
            InlineKeyboardButton("✏️", callback_data=f"adm:edit:{t['id']}"),
            InlineKeyboardButton("🗑", callback_data=f"adm:del:{t['id']}"),
        ])
    buttons.append(BACK_BTN)
    text = ((note + "\n") if note else "") + ui(
        f"🇮🇳 <b>Hindi Dub + Schedule</b> · {len(results)} title(s)",
        "Tap 🇮🇳 for dub on/off, 🗓 for schedule day/time.",
        "\n".join(lines))
    if edit:
        await edit_or_reply(message, text, buttons)
    else:
        await message.reply_text(text, reply_markup=InlineKeyboardMarkup(buttons))

def parse_skip_range(text: str, allow_end: bool = False):
    """'0:00-1:30' / '1:02:03-1:03:30' / outro '21:20-end' / 'clear'.
    Returns (start,end) seconds, (-1,-1) clear, outro end -2 = video end,
    or None if invalid."""
    t = (text or "").strip().lower()
    if t in ("clear", "none", "off", "remove", "no"):
        return (-1, -1)
    def secs(x):
        parts = x.split(":")
        if len(parts) == 2:
            m, s = parts; h = 0
        elif len(parts) == 3:
            h, m, s = parts
        else:
            return None
        if not (h.isdigit() if isinstance(h, str) else True) or \
                not m.isdigit() or not s.isdigit() or int(s) > 59 or int(m) > 59:
            return None
        return int(h) * 3600 + int(m) * 60 + int(s)
    m = re.fullmatch(r"([0-9:]+)\s*-\s*([0-9:]+|end)", t)
    if not m:
        return None
    start = secs(m.group(1))
    if start is None:
        return None
    if m.group(2) == "end":
        return (start, -2) if allow_end else None
    end = secs(m.group(2))
    if end is None or end <= start:
        return None
    return (start, end)

def fmt_skip(start, end) -> str:
    try:
        start, end = int(start), int(end)
    except (TypeError, ValueError):
        return "not set"
    if start < 0:
        return "not set"
    f = lambda x: f"{x // 60}:{x % 60:02d}"
    return f"{f(start)}-{'end' if end == -2 else f(end)}"

def skip_fields(row: dict) -> dict:
    d = {k: int(row.get(k) if row.get(k) is not None else -1)
         for k in ("intro_start", "intro_end", "outro_start", "outro_end")}
    d["skip_seasons"] = row.get("skip_seasons") or "{}"
    return d

def skip_season_map(row: dict) -> dict:
    import json as _j
    try:
        o = _j.loads(row.get("skip_seasons") or "{}")
        return o if isinstance(o, dict) else {}
    except Exception:
        return {}

def season_skip(row: dict, season: int) -> dict:
    x = skip_season_map(row).get(str(season))
    if isinstance(x, dict):
        return x
    if season == 1:
        return {k: row.get(k) for k in ("intro_start","intro_end","outro_start","outro_end")}
    return {}

def title_seasons(row: dict) -> list:
    import json as _j
    try:
        eps = _j.loads(row.get("episodes") or "[]")
    except Exception:
        eps = []
    ss = sorted({int(e.get("season") or 1) for e in eps if isinstance(e, dict)})
    return ss or [1]

async def send_skip_menu(message, row: dict, edit: bool = True, back="adm:skip", note: str = "", season: int = 1):
    seasons = title_seasons(row)
    if season not in seasons:
        season = seasons[0]
    x = season_skip(row, season)
    text = ((note + "\n") if note else "") + ui(
        f"⏭ <b>Skip Intro/Outro</b>\n<b>{esc(row['title'])}</b> · Season {season}",
        "",
        f"🎬 Intro: {fmt_skip(x.get('intro_start'), x.get('intro_end'))}\n"
        f"🏁 Outro: {fmt_skip(x.get('outro_start'), x.get('outro_end'))}\n\n"
        "Different time for each season.\nNo time set = no skip button.")
    srow = [InlineKeyboardButton(("✅ " if sn == season else "") + f"S{sn}",
            callback_data=f"adm:skip:{row['id']}:{sn}") for sn in seasons[:8]]
    buttons = [srow,
        [InlineKeyboardButton("🎬 Set Intro", callback_data=f"adm:skipintro:{row['id']}:{season}"),
         InlineKeyboardButton("🏁 Set Outro", callback_data=f"adm:skipoutro:{row['id']}:{season}")],
        [InlineKeyboardButton("🧹 Clear Season", callback_data=f"adm:skipclear:{row['id']}:{season}")],
        nav_row(back)]
    if edit:
        await edit_or_reply(message, text, buttons)
    else:
        await message.reply_text(text, reply_markup=InlineKeyboardMarkup(buttons))

async def send_skip_list(message: Message, edit: bool = False):
    status, data = await site_api("GET", "/api/admin/titles")
    if status != 200:
        text = "❌ Admin login failed. Check ADMIN_PASSWORD."
        await edit_or_reply(message, text, [BACK_BTN]) if edit else \
            await message.reply_text(text)
        return
    results = data.get("results", [])
    if not results:
        text = "No titles yet. Upload an episode first, then /skip."
        await edit_or_reply(message, text, [BACK_BTN]) if edit else \
            await message.reply_text(text,
                reply_markup=InlineKeyboardMarkup([BACK_BTN]))
        return
    lines, buttons = [], []
    for t in results[:12]:
        lines.append(f"• <b>{esc(t['title'])}</b> — Intro {fmt_skip(t.get('intro_start'), t.get('intro_end'))}"
                     f" · Outro {fmt_skip(t.get('outro_start'), t.get('outro_end'))}")
        buttons.append([InlineKeyboardButton(f"⏭ {t['title'][:30]}",
                                             callback_data=f"adm:skip:{t['id']}")])
    buttons.append(BACK_BTN)
    text = ui("⏭ <b>Skip Intro/Outro</b>",
              "Tap anime, then set intro / outro time.",
              "\n".join(lines))
    if edit:
        await edit_or_reply(message, text, buttons)
    else:
        await message.reply_text(text, reply_markup=InlineKeyboardMarkup(buttons))

async def update_title_fields(message: Message, title_id: int, **changes):
    _, data = await site_api("GET", "/api/admin/titles")
    row = next((t for t in data.get("results", []) if t["id"] == title_id), None)
    if not row:
        await edit_or_reply(message, "Title not found.", [BACK_BTN])
        return None
    import json as _json
    try:
        eps = _json.loads(row.get("episodes") or "[]")
    except Exception:  # noqa: BLE001
        eps = []
    payload = {"title": row["title"], "image": row.get("image", ""),
               "description": row.get("description", ""),
               "anilist_id": row.get("anilist_id", 0), "episodes": eps,
               "hindi_dub": bool(row.get("hindi_dub")),
               "schedule_day": row.get("schedule_day", ""),
               "schedule_time": row.get("schedule_time", ""),
               **skip_fields(row)}
    payload.update(changes)
    status, _ = await site_api("PUT", f"/api/admin/titles/{title_id}", payload)
    return row if status == 200 else None


SECTIONS = {"trending": "🔥 Trending", "popular": "⭐ Popular", "top": "🏆 Top Rated", "upcoming": "🔜 Upcoming Animes"}

async def get_settings():
    import aiohttp as _aio
    async with _aio.ClientSession() as session:
        async with session.get(WEBSITE_URL + "/api/settings",
                timeout=_aio.ClientTimeout(total=30)) as r:
            return await r.json(content_type=None)

def upcoming_list_from(cfg):
    """Website Upcoming list: settings upcoming_list, else seed static list
    (with any legacy pinned upcoming first, as the site showed them)."""
    if isinstance(cfg.get("upcoming_list"), list):
        return [dict(x) for x in cfg["upcoming_list"] if x.get("id")]
    items, seen = [], set()
    for x in (cfg.get("upcoming") or []) + DEFAULT_UPCOMING:
        if x.get("id") and int(x["id"]) not in seen:
            seen.add(int(x["id"])); items.append(dict(x))
    return items

async def save_upcoming(cfg, items):
    cfg = dict(cfg or {})
    cfg["upcoming_list"] = items
    cfg["upcoming"] = []  # legacy pins now live inside upcoming_list
    status, _ = await site_api("PUT", "/api/admin/settings", cfg)
    return status == 200

async def send_upcoming(message, edit=False, note: str = ""):
    cfg = await get_settings()
    items = upcoming_list_from(cfg)
    if not isinstance(cfg.get("upcoming_list"), list):
        if not await save_upcoming(cfg, items):
            note = ((note + "\n") if note else "") + \
                "⚠️ Could not save list to website. Check ADMIN_PASSWORD match."
    lines = [f"{i+1}. <b>{esc(x.get('title','Untitled'))}</b>" +
             (f" — {x['date']}" if x.get("date") else "")
             for i, x in enumerate(items)]
    buttons = [[InlineKeyboardButton(f"✏️ {str(x.get('title',''))[:26]}",
                                     callback_data=f"adm:upedit:{x['id']}"),
                InlineKeyboardButton("🗑", callback_data=f"adm:updel:{x['id']}")]
               for x in items]
    buttons.append([InlineKeyboardButton("➕ Add Upcoming Anime",
                                         callback_data="adm:upadd")])
    buttons.append([InlineKeyboardButton("↩️ Reset Default List",
                                         callback_data="adm:upreset")])
    buttons.append(BACK_BTN)
    text = ((note + "\n") if note else "") + ui(
        f"🔜 <b>Upcoming Animes</b> · {len(items)} title(s)",
        "Website list. Tap ✏️ edit title/date, 🗑 delete.",
        "\n".join(lines) or "No upcoming anime. Add one below.")
    if edit:
        await edit_or_reply(message, text, buttons)
    else:
        await message.reply_text(text, reply_markup=InlineKeyboardMarkup(buttons))

@bot.on_message(filters.command("sections") & filters.private)
async def sections_cmd(_, message: Message):
    if not await admin_guard(message):
        return
    cfg = await get_settings()
    lines = []
    for key, label in SECTIONS.items():
        pins = cfg.get(key, [])
        lines.append(f"{label}: " + (", ".join(x["title"] for x in pins) or "auto"))
    lines.append(f"🚫 Hidden: {len(cfg.get('hidden', []))} title(s)")
    await message.reply_text(ui(
        "📌 <b>Homepage Sections</b>",
        "Pin = title shows first. Rest is auto.",
        "\n".join(esc(line) for line in lines)),
        reply_markup=InlineKeyboardMarkup(
            [[InlineKeyboardButton(f"📌 Pin to {label}",
                                   callback_data=f"sec:pin:{key}")]
             for key, label in SECTIONS.items()] +
            [[InlineKeyboardButton("🚫 Hide a Title", callback_data="sec:pin:hidden")],
             [InlineKeyboardButton("🧹 Clear All Pins", callback_data="sec:clear")],
             [InlineKeyboardButton("🚫 Unhide All", callback_data="sec:unhide")],
             BACK_BTN]))

@bot.on_message(filters.command("upcoming") & filters.private)
async def upcoming_cmd(_, message: Message):
    if not await admin_guard(message):
        return
    await send_upcoming(message)


@bot.on_message(filters.command(["schedule", "hindi", "hindidub", "manage"]) & filters.private)
async def schedule_hindi_cmd(_, message: Message):
    if not await admin_guard(message):
        return
    await send_manage(message)

@bot.on_message(filters.command("trending") & filters.private)
async def trending_cmd(_, message: Message):
    if not await admin_guard(message):
        return
    await send_browse(message, "trending")

@bot.on_message(filters.command("popular") & filters.private)
async def popular_cmd(_, message: Message):
    if not await admin_guard(message):
        return
    await send_browse(message, "popular")

@bot.on_message(filters.command(["toprated", "top"]) & filters.private)
async def toprated_cmd(_, message: Message):
    if not await admin_guard(message):
        return
    await send_browse(message, "top")

@bot.on_message(filters.command(["episode", "quality", "addepisode"]) & filters.private)
async def episode_cmd(_, message: Message):
    if not await admin_guard(message):
        return
    await message.reply_text(ui(
        "▶️ <b>Add Episode</b>",
        "Easiest: forward episodes in bulk. Filename S01E10 auto-adds.",
        "<b>One video</b>\n"
        "1. Send video file here\n"
        "2. Tap ➕ Add to Website\n"
        "3. Pick anime / search name\n\n"
        "<b>Extra quality</b>\n"
        "`/browse` → poster → Add Quality\n"
        "Or forward same episode in other quality (480p/1080p)."),
        reply_markup=InlineKeyboardMarkup([
            [InlineKeyboardButton("🖼 Browse Posters", callback_data="adm:browse:trending")],
            BACK_BTN]))

@bot.on_message(filters.command("skip") & filters.private)
async def skip_cmd(_, message: Message):
    if not await admin_guard(message):
        return
    await send_skip_list(message)

@bot.on_message(filters.command("hide") & filters.private)
async def hide_cmd(_, message: Message):
    if not await admin_guard(message):
        return
    query = " ".join(message.command[1:]).strip()
    if query:
        _pending[message.from_user.id] = {"step": "sec_search", "section": "hidden"}
        await do_search(message, query)
    else:
        sent = await message.reply_text("🚫 Send anime name to hide from homepage:",
            reply_markup=InlineKeyboardMarkup([nav_row("adm:sections")]))
        _pending[message.from_user.id] = {"step": "sec_search",
            "section": "hidden", **prompt_ref(sent)}


async def ensure_title(anilist_id: int):
    """Find custom title row for AniList id, or create it from AniList data."""
    _, data = await site_api("GET", "/api/admin/titles")
    row = next((t for t in data.get("results", [])
                if int(t.get("anilist_id") or 0) == anilist_id), None)
    if row:
        return row
    m = await fetch_anilist(str(anilist_id))
    title = (m.get("title") or {}).get("english") or \
            (m.get("title") or {}).get("romaji") or "Untitled"
    desc = re.sub(r"<[^>]+>", " ", m.get("description") or "").strip()
    status, created = await site_api("POST", "/api/admin/titles", {
        "title": title, "image": m.get("image", ""), "description": desc,
        "anilist_id": anilist_id, "episodes": []})
    if status != 200:
        return None
    _, data = await site_api("GET", "/api/admin/titles")
    return next((t for t in data.get("results", [])
                 if t["id"] == created.get("id")), None)


# ------------------------------------------------------------- bulk auto-fetch
# Site catalog (HINDI_DUB + UPCOMING from anicoreanimes.online) for filename
# matching when no custom title row exists yet.
SITE_CATALOG = [(161645, 'The Apothecary Diaries'), (206814, 'Dragon Ball Super: Beerus'), (202269, 'Love Unseen Beneath the Clear Night Sky'), (128712, 'The Detective Is Already Dead'), (148116, 'The Iceblade Sorcerer Shall Rule the World'), (205909, 'Firefly Wedding'), (185736, 'My Hero Academia: Vigilantes'), (196187, 'Smoking Behind the Supermarket with You'), (178869, 'Clevatess'), (170942, 'Blue Box'), (174576, 'Wistoria: Wand and Sword'), (153360, 'Reborn as a Vending Machine, I Now Wander the Dungeon'), (147105, 'Witch Hat Atelier'), (195600, 'Daemons of the Shadow Realm'), (11771, "Kuroko's Basketball"), (146850, 'Farming Life in Another World'), (183161, 'The Beginning After the End'), (196144, 'SNOWBALL EARTH'), (197754, 'LIAR GAME'), (180523, 'A Wild Last Boss Appeared!'), (204011, 'PSYREN'), (167152, 'Sentenced to Be a Hero'), (156092, 'To Be Hero X'), (105310, 'Fire Force'), (163144, 'TRIGUN STARGAZE'), (142770, 'Suzume'), (124080, 'Horimiya'), (105333, 'Dr. STONE'), (151807, 'Solo Leveling'), (101922, 'Demon Slayer: Kimetsu no Yaiba'), (113415, 'JUJUTSU KAISEN'), (20, 'Naruto'), (1735, 'Naruto: Shippuden'), (21, 'ONE PIECE'), (16498, 'Attack on Titan'), (127230, 'Chainsaw Man'), (140960, 'SPY x FAMILY'), (97940, 'Black Clover'), (154587, 'Frieren: Beyond Journey’s End'), (171018, 'DAN DA DAN'), (153288, 'Kaiju No. 8'), (20464, 'HAIKYU!!'), (5114, 'Fullmetal Alchemist: Brotherhood'), (150672, 'OSHI NO KO'), (99263, 'The Rising of the Shield Hero'), (20605, 'Tokyo Ghoul'), (21459, 'My Hero Academia'), (21087, 'One-Punch Man'), (11061, 'Hunter x Hunter (2011)'), (21507, 'Mob Psycho 100'), (21355, 'Re:ZERO -Starting Life in Another World-'), (6702, 'Fairy Tail'), (101280, 'That Time I Got Reincarnated as a Slime'), (14719, "JoJo's Bizarre Adventure (TV)"), (120120, 'Tokyo Revengers'), (108465, 'Mushoku Tensei: Jobless Reincarnation'), (1535, 'Death Note'), (177709, 'SAKAMOTO DAYS'), (124195, 'Baki Hanma'), (158539, 'Lookism'), (116674, 'BLEACH: Thousand-Year Blood War'), (20832, 'Overlord'), (137822, 'BLUE LOCK'), (20755, 'Assassination Classroom'), (98659, 'Classroom of the Elite'), (107693, 'Welcome to Demon School! Iruma-kun'), (159831, 'Zom 100: Bucket List of the Dead'), (100977, 'Cells at Work!'), (116006, 'The God of High School'), (199, 'Spirited Away'), (431, 'Howl‘s Moving Castle'), (164, 'Princess Mononoke'), (523, 'My Neighbor Totoro'), (512, "Kiki's Delivery Service"), (21519, 'Your Name.'), (20954, 'A Silent Voice'), (20661, 'Terror in Resonance'), (178533, 'Ranma1/2 (2024)'), (101348, 'Vinland Saga'), (106479, "BOFURI: I Don't Want to Get Hurt, so I'll Max Out My Defense."), (21175, 'Dragon Ball Super'), (97938, 'Boruto: Naruto Next Generations'), (181447, 'May I Ask for One Final Thing?'), (166910, 'The Fable'), (151801, 'MASHLE: MAGIC AND MUSCLES'), (151970, 'Shangri-La Frontier Season 3'), (199547, 'MARRIAGETOXIN Season 2'), (197620, 'Sekiro: No Defeat'), (21087, 'One-Punch Man Season 3 Part 2'), (186822, "The Guy She Was Interested In Wasn't a Guy At All"), (216624, 'SSS-Class Revival Hunter'), (209661, 'Magical Buffs: The Support Caster'), (153845, 'I Got a Cheat Skill in Another World Season 2'), (137667, 'Lord of Mysteries Season 2'), (213131, 'Fall in Love, You False Angels'), (197619, 'Bride of the Barrier Master'), (171630, 'THE ONE PIECE'), (207251, 'Welcome to Demon School! Iruma-kun: IruMafia Edition'), (204363, 'SAKAMOTO DAYS Season 2')]
_bulk_lock = asyncio.Lock()  # serialize bulk writes: many forwards, no dupes
_bulk_pending: dict[str, dict] = {}  # token -> parsed file awaiting AniList pick
_link_pending: dict[str, dict] = {}  # token -> one file awaiting manual Add
# Per-file token, not one shared pending slot: bulk forwards overwrite a
# shared slot, so an old Add button would add the wrong (latest) episode.

def normalize_title(text: str) -> str:
    text = (text or "").lower().replace("&", " and ")
    text = re.sub(r"[^a-z0-9]+", " ", text)
    return re.sub(r"\s+", " ", text).strip()

def parse_episode_filename(name: str) -> dict | None:
    """Parse '[Myanicore]The_Apothecary_Diaries-S01E10-720p-HEVC-[HIN].mkv'
    -> {title, season, episode, quality}. None if no episode marker."""
    raw = re.sub(r"\.(mkv|mp4|avi|mov|webm|m4v|ts)$", "", (name or "").strip(), flags=re.I)
    if not raw:
        return None
    season, episode, marker = 1, None, None
    # Separators may be - _ . or space, also glued: _S02E10_720p, S02EP10.
    # \b fails next to underscores, so do not use it here.
    m = re.search(r"(?i)(?<![A-Za-z])S(\d{1,2})[-._ ]?EP?(\d{1,4})(?!\d)", raw)
    if m:
        season, episode, marker = int(m.group(1)), int(m.group(2)), m
    if episode is None:
        m = re.search(r"(?i)(?<![A-Za-z])season[-._ ]*(\d{1,2})(?!\d)"
                      r".*?(?<![A-Za-z])(?:episode|ep)[-._ ]*(\d{1,4})(?!\d)", raw)
        if m:
            season, episode, marker = int(m.group(1)), int(m.group(2)), m
    if episode is None:
        m = re.search(r"(?i)(?<![A-Za-z])(?:episode|ep)[-._ ]*(\d{1,4})(?!\d)", raw)
        if m:
            episode, marker = int(m.group(1)), m
    if episode is None:
        m = re.search(r"(?i)(?:^|[-._ ])EP?(\d{1,4})(?:[-._ ]|$)", raw)
        if m:
            episode, marker = int(m.group(1)), m
    if episode is None or episode <= 0:
        return None
    q = re.search(r"(?i)(?<!\d)(2160|1440|1080|720|576|480|360|240)p(?!\d)", raw)
    quality = q.group(1) if q else ""
    title = raw[:marker.start()]
    title = re.sub(r"\[[^\]]*\]|\([^)]*\)", " ", title)  # [Myanicore] etc
    title = title.replace("_", " ").replace(".", " ")
    title = re.sub(r"(?i)\b(19|20)\d{2}\b", " ", title)
    title = re.sub(r"[-–—]+\s*$", "", title)
    title = re.sub(r"\s+", " ", title).strip(" -–—")
    # Glued brand prefix: MyanicoreThe ... / AnicoreThe ...
    title = re.sub(r"(?i)^(myanicore|anicore)\s*", "", title).strip(" -–—")
    if not title:
        return None
    return {"title": title, "season": season, "episode": episode,
            "quality": quality}

def match_catalog(title: str):
    """Best unique catalog (anilist_id, title) for a parsed title, or None."""
    import difflib
    want = normalize_title(title)
    if not want:
        return None
    scored = []
    for aid, name in SITE_CATALOG:
        have = normalize_title(name)
        if have == want:
            return aid, name
        score = difflib.SequenceMatcher(None, want, have).ratio()
        if want in have or have in want:
            score = max(score, 0.92)
        scored.append((score, aid, name))
    scored.sort(reverse=True)
    if scored and scored[0][0] >= 0.86 and \
            (len(scored) == 1 or scored[0][0] - scored[1][0] >= 0.04):
        return scored[0][1], scored[0][2]
    return None

def _episodes_of(row: dict) -> list:
    import json as _json
    try:
        eps = _json.loads(row.get("episodes") or "[]")
        return eps if isinstance(eps, list) else []
    except Exception:  # noqa: BLE001
        return []

async def attach_parsed_episode(row: dict, parsed: dict, stream_url: str) -> str:
    """Add episode/quality to a title row. Returns added/quality/skipped/failed.
    Caller must hold _bulk_lock and pass a freshly fetched row."""
    eps = _episodes_of(row)
    season, ep_n, quality = parsed["season"], parsed["episode"], parsed["quality"]
    ep = next((e for e in eps if int(e.get("n") or 0) == ep_n
               and int(e.get("season") or 1) == season), None)
    if ep is None:
        ep = {"n": ep_n, "season": season, "url": stream_url}
        if quality:
            ep["qualities"] = {quality: stream_url}
        eps.append(ep)
        result = "added"
    else:
        qualities = ep.setdefault("qualities", {})
        if quality and quality not in qualities:
            qualities[quality] = stream_url
            result = "quality"
        elif not ep.get("url"):
            ep["url"] = stream_url
            if quality:
                qualities.setdefault(quality, stream_url)
            result = "added"
        else:
            return "skipped"  # same episode (+quality) already there
    eps.sort(key=lambda e: (int(e.get("season") or 1), int(e.get("n") or 0)))
    payload = {"title": row["title"], "image": row.get("image", ""),
               "description": row.get("description", ""),
               "anilist_id": row.get("anilist_id", 0), "episodes": eps,
               "hindi_dub": bool(row.get("hindi_dub")),
               "schedule_day": row.get("schedule_day", ""),
               "schedule_time": row.get("schedule_time", ""),
               **skip_fields(row)}
    status, _ = await site_api("PUT", f"/api/admin/titles/{row['id']}", payload)
    return result if status == 200 else "failed"

async def fresh_row(anilist_id: int = 0, title_id: int = 0, title: str = ""):
    _, data = await site_api("GET", "/api/admin/titles")
    rows = data.get("results", [])
    if title_id:
        return next((t for t in rows if t["id"] == title_id), None)
    if anilist_id:
        row = next((t for t in rows
                    if int(t.get("anilist_id") or 0) == anilist_id), None)
        if row:
            return row
    if title:
        want = normalize_title(title)
        return next((t for t in rows
                     if normalize_title(t.get("title", "")) == want), None)
    return None

async def bulk_auto_add(message: Message, parsed: dict, stream_url: str,
                        stored_in_bin: bool = False) -> bool:
    """Try automatic attach. True if handled (added/skipped/buttons sent)."""
    async with _bulk_lock:
        row = await fresh_row(title=parsed["title"])
        catalog = match_catalog(parsed["title"])
        if row is None and catalog:
            row = await ensure_title(catalog[0])
            if row:
                row = await fresh_row(title_id=row["id"]) or row
        if row is not None:
            result = await attach_parsed_episode(row, parsed, stream_url)
            label = (f"**{row['title']}** S{parsed['season']:02d}"
                     f"E{parsed['episode']:02d}"
                     + (f" {parsed['quality']}p" if parsed["quality"] else ""))
            text = {
                "added": f"✅ Added {label}",
                "quality": f"🎚 Quality added {label}",
                "skipped": f"⏭ Skipped duplicate {label}",
                "failed": f"❌ Failed to save {label}. Check ADMIN_PASSWORD.",
            }[result]
            await bot.send_message(
                message.chat.id, text,
                link_preview_options=LinkPreviewOptions(is_disabled=True))
            if result != "failed":
                # Link made and saved: remove the video, PM stays clean.
                # On failure the video stays so it can be forwarded again.
                await delete_source_or_warn(
                    message.chat.id, message.id, stored_in_bin)
            return True
    # No match: offer AniList search results as buttons for this file.
    token = hashlib.sha256(
        f"{message.chat.id}:{message.id}:{stream_url}".encode()).hexdigest()[:12]
    _bulk_pending[token] = {**parsed, "stream_url": stream_url,
                            **source_ref(message, stored_in_bin)}
    buttons = []
    try:
        import aiohttp as _aio
        url = ("https://consumet-api.onrender.com/meta/anilist/advanced-search"
               f"?query={quote(parsed['title'])}&type=ANIME&page=1&perPage=5")
        async with _aio.ClientSession() as session:
            async with session.get(url, timeout=_aio.ClientTimeout(total=30)) as r:
                results = (await r.json(content_type=None)).get("results", [])
    except Exception:  # noqa: BLE001
        results = []
    for m in results[:5]:
        name = (m.get("title") or {}).get("english") or \
               (m.get("title") or {}).get("romaji") or "Untitled"
        buttons.append([InlineKeyboardButton(
            f"{name[:36]} ({m.get('releaseDate') or ''})",
            callback_data=f"bulk:ani:{token}:{m.get('id')}")])
    buttons.append([InlineKeyboardButton(
        "➕ Add to Website (manual)", callback_data=f"adm:add:{token}")])
    await bot.send_message(
        message.chat.id,
        f"🔎 No match for **{parsed['title']}** "
        f"S{parsed['season']:02d}E{parsed['episode']:02d}. "
        "Tap correct anime, episode adds automatically:",
        reply_markup=InlineKeyboardMarkup(buttons))
    return True

@bot.on_message(filters.command("browse") & filters.private)
async def browse_cmd(_, message: Message):
    if not await admin_guard(message):
        return
    await send_browse(message, "trending")

async def send_browse(message: Message, section: str, edit: bool = False):
    import aiohttp as _aio
    routes = {"trending": "trending", "popular": "popular"}
    if section in routes:
        url = (f"https://consumet-api.onrender.com/meta/anilist/{routes[section]}"
               "?page=1&perPage=12")
    else:
        from urllib.parse import quote as _q
        url = ("https://consumet-api.onrender.com/meta/anilist/advanced-search"
               f"?type=ANIME&sort={_q('[\"SCORE_DESC\"]')}&page=1&perPage=12")
    try:
        async with _aio.ClientSession() as session:
            async with session.get(url, timeout=_aio.ClientTimeout(total=30)) as r:
                data = await r.json(content_type=None)
    except Exception as e:  # noqa: BLE001
        await message.reply_text(f"❌ Fetch failed: `{e}`")
        return
    results = data.get("results", [])
    _, mine = await site_api("GET", "/api/admin/titles")
    my_ids = {int(t.get("anilist_id") or 0): t for t in mine.get("results", [])}
    import json as _json
    buttons = [[
        InlineKeyboardButton("🔥 Trending", callback_data="adm:browse:trending"),
        InlineKeyboardButton("⭐ Popular", callback_data="adm:browse:popular"),
        InlineKeyboardButton("🏆 Top", callback_data="adm:browse:top"),
    ]]
    for m in results:
        name = (m.get("title") or {}).get("english") or \
               (m.get("title") or {}).get("romaji") or "Untitled"
        row = my_ids.get(int(m["id"]))
        eps = 0
        if row:
            try:
                eps = len(_json.loads(row.get("episodes") or "[]"))
            except Exception:  # noqa: BLE001
                eps = 0
        mark = f" · {eps} ep" if eps else ""
        dub = " 🇮🇳" if row and row.get("hindi_dub") else ""
        buttons.append([InlineKeyboardButton(
            f"{name[:34]}{mark}{dub}", callback_data=f"adm:poster:{m['id']}")])
    buttons.append(BACK_BTN)
    text = ui(f"🖼 <b>Posters — {SECTIONS[section]}</b>",
              "Tap a poster: add episode, quality, Hindi Dub, schedule.")
    if edit:
        await edit_or_reply(message, text, buttons)
    else:
        await message.reply_text(text, reply_markup=InlineKeyboardMarkup(buttons))

@bot.on_callback_query(filters.regex(r"^(adm|sec|bulk):"))
async def admin_callback(_, cq):
    uid = cq.from_user.id
    data = cq.data
    if data == "adm:help":
        await cq.answer()
        await edit_or_reply(cq.message, HELP_TEXT, HELP_BUTTONS)
        return
    if data == "adm:start":
        await cq.answer()
        await edit_or_reply(cq.message, START_TEXT, START_BUTTONS)
        return
    if not ADMIN_PASSWORD or (ADMIN_USER_IDS or ALLOWED_USER_IDS) and \
            uid not in (ADMIN_USER_IDS or ALLOWED_USER_IDS):
        await cq.answer("Admin only", show_alert=True)
        return
    await cq.answer()
    if data.startswith("bulk:ani:"):
        _, _, token, aid = data.split(":", 3)
        parsed = _bulk_pending.pop(token, None)
        if not parsed:
            await edit_or_reply(cq.message, "⏳ That file expired. Forward it again.", [BACK_BTN])
            return
        async with _bulk_lock:
            row = await ensure_title(int(aid))
            if row:
                row = await fresh_row(title_id=row["id"]) or row
                result = await attach_parsed_episode(
                    row, parsed, parsed["stream_url"])
            else:
                result = "failed"
        label = (f"S{parsed['season']:02d}E{parsed['episode']:02d}"
                 + (f" {parsed['quality']}p" if parsed["quality"] else ""))
        await edit_or_reply(cq.message,
            f"✅ Added **{row['title']}** {label}" if result == "added" else
            f"🎚 Quality added **{row['title']}** {label}" if result == "quality" else
            f"⏭ Skipped duplicate {label}" if result == "skipped" else
            "❌ Failed to save. Check ADMIN_PASSWORD match.")
        if result != "failed":
            await delete_pending_source(parsed)
        return
    if data == "adm:dedupe":
        status, result = await site_api("POST", "/api/admin/dedupe", {})
        await send_titles(cq.message, edit=True,
            note=f"🧹 Removed {result.get('removed',0)} duplicate(s)."
            if status == 200 else "❌ Cleanup failed.")
        return
    if data.startswith("adm:browse:"):
        await send_browse(cq.message, data.split(":")[2], edit=True)
        return
    if data.startswith("adm:poster:"):
        aid = int(data.split(":")[2])
        try:
            m = await fetch_anilist(str(aid))
        except Exception:  # noqa: BLE001
            await edit_or_reply(cq.message, "❌ AniList fetch failed.", [nav_row("adm:browse:trending", "⬅️ Back to Posters")])
            return
        title = (m.get("title") or {}).get("english") or \
                (m.get("title") or {}).get("romaji") or "Untitled"
        _, mine = await site_api("GET", "/api/admin/titles")
        row = next((t for t in mine.get("results", [])
                    if int(t.get("anilist_id") or 0) == aid), None)
        import json as _json
        eps = len(_json.loads(row.get("episodes") or "[]")) if row else 0
        dub = "🇮🇳 Hindi Dub ON" if row and row.get("hindi_dub") else "Hindi Dub OFF"
        skip_line = (f"⏭ Intro {fmt_skip(row.get('intro_start'), row.get('intro_end'))}"
                     f" · Outro {fmt_skip(row.get('outro_start'), row.get('outro_end'))}\n") if row else ""
        await edit_or_reply(cq.message, ui(
            f"🖼 <b>{esc(title)}</b>",
            f"{eps} episode(s) added · {dub}",
            (skip_line +
             f"▶️ {WEBSITE_URL}/anime/{aid}").strip()),
            [[InlineKeyboardButton("➕ Add Episode",
                                   callback_data=f"adm:posterep:{aid}")],
             [InlineKeyboardButton("🎚 Add Quality (360/480/720/1080)",
                                   callback_data=f"adm:posterquality:{aid}")],
             [InlineKeyboardButton("🇮🇳 Toggle Hindi Dub",
                                   callback_data=f"adm:posterdub:{aid}"),
              InlineKeyboardButton("🗓 Schedule",
                                   callback_data=f"adm:postersched:{aid}")],
             [InlineKeyboardButton("⏭ Skip Intro/Outro",
                                   callback_data=f"adm:posterskip:{aid}")],
             [InlineKeyboardButton("📌 Pin Trending",
                                   callback_data=f"adm:posterpin:trending:{aid}"),
              InlineKeyboardButton("🚫 Hide",
                                   callback_data=f"adm:posterhide:{aid}")],
             nav_row("adm:browse:trending", "⬅️ Back to Posters")])
        return
    if data == "adm:skip":
        await send_skip_list(cq.message, edit=True); return
    if data.startswith("adm:posterskip:"):
        aid = int(data.split(":")[2])
        row = await ensure_title(aid)
        if row:
            row = await fresh_row(title_id=row["id"]) or row
            await send_skip_menu(cq.message, row, back=f"adm:poster:{aid}")
        else:
            await edit_or_reply(cq.message, "❌ Could not create title. Check ADMIN_PASSWORD match.",
                                [nav_row(f"adm:poster:{aid}")])
        return
    if data.startswith("adm:skip:"):
        parts = data.split(":"); tid = int(parts[2])
        season = int(parts[3]) if len(parts) > 3 else 1
        row = await fresh_row(title_id=tid)
        if row:
            await send_skip_menu(cq.message, row, season=season)
        return
    if data.startswith(("adm:skipintro:", "adm:skipoutro:")):
        kind = "intro" if data.startswith("adm:skipintro:") else "outro"
        parts = data.split(":"); tid = int(parts[2])
        season = int(parts[3]) if len(parts) > 3 else 1
        _pending[uid] = {"step": f"skip_{kind}", "title_id": tid, "season": season, **prompt_ref(cq.message)}
        example = "`0:00-1:30`" if kind == "intro" else "`21:20-end` or `21:20-22:50`"
        await edit_or_reply(cq.message,
            f"⏭ Season {season} {kind} time like {example}\n"
            "Format `mm:ss-mm:ss`, or send `clear` for no button:",
            [nav_row(f"adm:skip:{tid}:{season}")])
        return
    if data.startswith("adm:skipclear:"):
        parts = data.split(":"); tid = int(parts[2])
        season = int(parts[3]) if len(parts) > 3 else 1
        cur = await fresh_row(title_id=tid) or {}
        import json as _j
        m = skip_season_map(cur); m[str(season)] = {"intro_start":-1,"intro_end":-1,"outro_start":-1,"outro_end":-1}
        changes = {"skip_seasons": _j.dumps(m)}
        if season == 1:
            changes.update(intro_start=-1, intro_end=-1, outro_start=-1, outro_end=-1)
        row = await update_title_fields(cq.message, tid, **changes)
        if row:
            row = await fresh_row(title_id=tid) or row
            await send_skip_menu(cq.message, row, season=season)
        return
    if data.startswith("adm:posterep:"):
        aid = int(data.split(":")[2])
        row = await ensure_title(aid)
        if not row:
            await edit_or_reply(cq.message,
                "❌ Could not create title. Check ADMIN_PASSWORD match.",
                [nav_row(f"adm:poster:{aid}")])
            return
        _pending[uid] = {"step": "await_video", "title_id": row["id"]}
        await edit_or_reply(cq.message,
            f"➕ **Add Episode — {row['title']}**\n"
            "Now send/forward the video file. It adds automatically.",
            [nav_row(f"adm:poster:{aid}")])
        return
    if data.startswith("adm:posterdub:"):
        aid = int(data.split(":")[2])
        row = await ensure_title(aid)
        if row:
            new_val = not bool(row.get("hindi_dub"))
            await update_title_fields(cq.message, row["id"], hindi_dub=new_val)
            await edit_or_reply(cq.message,
                f"{'🇮🇳' if new_val else '⚪'} **{row['title']}** Hindi Dub "
                f"{'ON — in Schedule' if new_val else 'OFF'}",
                [nav_row(f"adm:poster:{aid}")])
        return
    if data.startswith("adm:postersched:"):
        aid = int(data.split(":")[2])
        row = await ensure_title(aid)
        if row:
            days = ["Monday","Tuesday","Wednesday","Thursday","Friday",
                    "Saturday","Sunday"]
            await edit_or_reply(cq.message, "🗓 Pick upload day:",
                [[InlineKeyboardButton(d, callback_data=f"adm:day:{row['id']}:{d}")]
                 for d in days] + [nav_row(f"adm:poster:{aid}")])
        return
    if data.startswith("adm:posterpin:"):
        _, _, section, aid = data.split(":", 3)
        m = await fetch_anilist(aid)
        title = (m.get("title") or {}).get("english") or \
                (m.get("title") or {}).get("romaji") or "Untitled"
        cfg = await get_settings()
        pins = [x for x in cfg.get(section, []) if x["id"] != int(aid)]
        pins.insert(0, {"id": int(aid), "title": title, "image": m.get("image", "")})
        cfg[section] = pins
        await site_api("PUT", "/api/admin/settings", cfg)
        await edit_or_reply(cq.message,
            f"📌 **{title}** pinned first in {SECTIONS[section]}",
            [nav_row(f"adm:poster:{aid}")])
        return
    if data.startswith("adm:posterhide:"):
        aid = int(data.split(":")[2])
        cfg = await get_settings()
        hidden = cfg.get("hidden", [])
        if aid not in hidden:
            hidden.append(aid)
        cfg["hidden"] = hidden
        await site_api("PUT", "/api/admin/settings", cfg)
        await edit_or_reply(cq.message, "🚫 Hidden from homepage.",
            [nav_row("adm:browse:trending", "⬅️ Back to Posters")])
        return

    if data.startswith("adm:posterquality:"):
        aid = int(data.split(":")[2])
        row = await ensure_title(aid)
        if not row:
            await edit_or_reply(cq.message, "❌ Title not found.", [nav_row(f"adm:poster:{aid}")])
            return
        import json as _json
        try:
            eps = _json.loads(row.get("episodes") or "[]")
        except Exception:  # noqa: BLE001
            eps = []
        if not eps:
            await edit_or_reply(cq.message,
                "No episodes yet. Add Episode first, then add quality.",
                [[InlineKeyboardButton("➕ Add Episode",
                                       callback_data=f"adm:posterep:{aid}")],
                 nav_row(f"adm:poster:{aid}")])
            return
        await edit_or_reply(cq.message,
            f"🎚 **Add Quality — {row['title']}**\nPick episode:",
            [[InlineKeyboardButton(f"Ep {e.get('n')}",
                                   callback_data=f"adm:qep:{row['id']}:{e.get('n')}:{aid}")]
             for e in eps] + [nav_row(f"adm:poster:{aid}")])
        return
    if data.startswith("adm:qep:"):
        parts = data.split(":"); tid, ep_n = parts[2], parts[3]
        aid = parts[4] if len(parts) > 4 else ""
        await edit_or_reply(cq.message, "🎚 Pick quality:",
            [[InlineKeyboardButton(f"{q}p",
                                   callback_data=f"adm:q:{tid}:{ep_n}:{q}:{aid}")]
             for q in (360, 480, 720, 1080)] +
            [nav_row(f"adm:posterquality:{aid}" if aid else "adm:panel")])
        return
    if data.startswith("adm:q:"):
        parts = data.split(":"); tid, ep_n, quality = parts[2], parts[3], parts[4]
        aid = parts[5] if len(parts) > 5 else ""
        _pending[uid] = {"step": "await_video_quality", "title_id": int(tid),
                         "ep_n": int(ep_n), "quality": quality}
        await edit_or_reply(cq.message,
            f"🎚 Send the **{quality}p** video file for Episode {ep_n}. "
            "It will attach as quality option.",
            [nav_row(f"adm:qep:{tid}:{ep_n}:{aid}" if aid else "adm:panel")])
        return
    if data == "adm:titles":
        await send_titles(cq.message, edit=True); return
    if data == "adm:manage":
        await send_manage(cq.message, edit=True); return
    if data == "adm:sections":
        cfg = await get_settings()
        lines = []
        for key, label in SECTIONS.items():
            pins = cfg.get(key, [])
            lines.append(f"{label}: " + (", ".join(x["title"] for x in pins) or "auto"))
        lines.append(f"🚫 Hidden: {len(cfg.get('hidden', []))} title(s)")
        await edit_or_reply(cq.message, ui(
            "📌 <b>Homepage Sections</b>",
            "Pin = title shows first. Rest is auto.",
            "\n".join(esc(line) for line in lines)),
            [[InlineKeyboardButton(f"📌 Pin to {label}",
                                   callback_data=f"sec:pin:{key}")]
             for key, label in SECTIONS.items()] +
            [[InlineKeyboardButton("🚫 Hide a Title", callback_data="sec:pin:hidden")],
             [InlineKeyboardButton("🧹 Clear All Pins", callback_data="sec:clear")],
             [InlineKeyboardButton("🚫 Unhide All", callback_data="sec:unhide")],
             BACK_BTN])
        return
    if data == "adm:panel":
        _pending.pop(uid, None)
        await edit_or_reply(cq.message, ADMIN_PANEL_TEXT, ADMIN_PANEL_BUTTONS)
        return
    if data == "adm:cancel":
        _pending.pop(uid, None)
        await edit_or_reply(cq.message, "❌ Cancelled.\n\n" + ADMIN_PANEL_TEXT,
                            ADMIN_PANEL_BUTTONS)
        return
    if data.startswith("adm:addep:"):
        tid = int(data.split(":")[2])
        _pending[uid] = {"step": "await_video", "title_id": tid}
        await edit_or_reply(cq.message,
            "➕ **Add Episode**\nNow send/forward the video file here. "
            "It will be added to this title automatically.",
            [nav_row("adm:titles")])
        return
    if data.startswith("adm:edit:"):
        tid = int(data.split(":")[2])
        _pending[uid] = {"step": "edit_title", "title_id": tid, **prompt_ref(cq.message)}
        await edit_or_reply(cq.message,
            "✏️ Send the new title name:", [nav_row("adm:titles")])
        return
    if data.startswith("adm:del:"):
        tid = int(data.split(":")[2])
        await edit_or_reply(cq.message, "🗑 Delete this title from website?",
            [[InlineKeyboardButton("✅ Yes, Delete",
                                   callback_data=f"adm:delyes:{tid}")],
             nav_row("adm:titles")])
        return
    if data.startswith("adm:delyes:"):
        tid = int(data.split(":")[2])
        await site_api("DELETE", f"/api/admin/titles/{tid}")
        await send_titles(cq.message, edit=True, note="🗑 Deleted.")
        return
    if data.startswith("sec:pin:"):
        section = data.split(":")[2]
        _pending[uid] = {"step": "sec_search", "section": section, **prompt_ref(cq.message)}
        await edit_or_reply(cq.message,
            "🚫 Send anime name to hide from homepage:"
            if section == "hidden" else
            f"📌 Send anime name to pin to {SECTIONS[section]}:",
            [nav_row("adm:upcoming" if section == "upcoming" else "adm:sections")])
        return
    if data in ("sec:clearupcoming", "adm:upreset"):
        cfg = await get_settings()
        ok = await save_upcoming(cfg, [dict(x) for x in DEFAULT_UPCOMING])
        await edit_or_reply(cq.message,
            "✅ Upcoming reset to default list." if ok else "❌ Failed to save.",
            [nav_row("adm:upcoming", "⬅️ Back to Upcoming")])
        return
    if data == "adm:upcoming":
        await send_upcoming(cq.message, edit=True)
        return
    if data == "adm:upadd":
        _pending[uid] = {"step": "sec_search", "section": "upcoming_list", **prompt_ref(cq.message)}
        await edit_or_reply(cq.message,
            "➕ Send anime name to add to Upcoming Animes:",
            [nav_row("adm:upcoming", "⬅️ Back to Upcoming")])
        return
    if data.startswith("adm:upedit:"):
        aid = int(data.split(":")[2])
        cfg = await get_settings(); items = upcoming_list_from(cfg)
        item = next((x for x in items if int(x["id"]) == aid), None)
        if not item:
            await edit_or_reply(cq.message, "❌ Not in Upcoming list.",
                [nav_row("adm:upcoming", "⬅️ Back to Upcoming")]); return
        await edit_or_reply(cq.message,
            f"🔜 **{item.get('title','Untitled')}**\n"
            f"Date: {item.get('date') or 'not set'}\nAniList ID: {aid}",
            [[InlineKeyboardButton("✏️ Edit Title",
                                   callback_data=f"adm:uptitle:{aid}"),
              InlineKeyboardButton("🗓 Edit Date",
                                   callback_data=f"adm:update:{aid}")],
             [InlineKeyboardButton("🗑 Delete from Upcoming",
                                   callback_data=f"adm:updel:{aid}")],
             nav_row("adm:upcoming", "⬅️ Back to Upcoming")])
        return
    if data.startswith("adm:uptitle:"):
        aid = int(data.split(":")[2])
        _pending[uid] = {"step": "up_title", "anilist_id": aid, **prompt_ref(cq.message)}
        await edit_or_reply(cq.message, "✏️ Send the new Upcoming title name:",
            [nav_row(f"adm:upedit:{aid}")])
        return
    if data.startswith("adm:update:"):
        aid = int(data.split(":")[2])
        _pending[uid] = {"step": "up_date", "anilist_id": aid, **prompt_ref(cq.message)}
        await edit_or_reply(cq.message,
            "🗓 Send release date, e.g. `1 Jan 2027` (or `clear` for no date):",
            [nav_row(f"adm:upedit:{aid}")])
        return
    if data.startswith("adm:updel:"):
        aid = int(data.split(":")[2])
        cfg = await get_settings(); items = upcoming_list_from(cfg)
        item = next((x for x in items if int(x["id"]) == aid), None)
        await edit_or_reply(cq.message,
            f"🗑 Delete **{item.get('title','this anime') if item else 'this anime'}** "
            "from Upcoming Animes on website?",
            [[InlineKeyboardButton("✅ Yes, Delete",
                                   callback_data=f"adm:updelyes:{aid}")],
             nav_row("adm:upcoming", "⬅️ Back to Upcoming")])
        return
    if data.startswith("adm:updelyes:"):
        aid = int(data.split(":")[2])
        cfg = await get_settings()
        items = [x for x in upcoming_list_from(cfg) if int(x["id"]) != aid]
        ok = await save_upcoming(cfg, items)
        if ok:
            await send_upcoming(cq.message, edit=True)
        else:
            await edit_or_reply(cq.message, "❌ Failed to save. Check ADMIN_PASSWORD match.",
                [nav_row("adm:upcoming", "⬅️ Back to Upcoming")])
        return
    if data in ("sec:clear", "sec:unhide"):
        cfg = await get_settings()
        if data == "sec:clear":
            cfg.update({"trending": [], "popular": [], "top": []})
        else:
            cfg["hidden"] = []
        await site_api("PUT", "/api/admin/settings", cfg)
        await edit_or_reply(cq.message, "✅ Done. Homepage updated.",
            [nav_row("adm:sections", "⬅️ Back to Sections")])
        return
    if data.startswith("sec:ani:"):
        pending = _pending.get(uid, {})
        section = pending.get("section", "trending")
        try:
            m = await fetch_anilist(data.split(":")[2])
        except Exception:  # noqa: BLE001
            await edit_or_reply(cq.message, "❌ AniList fetch failed. Try again.", [BACK_BTN])
            return
        title = (m.get("title") or {}).get("english") or \
                (m.get("title") or {}).get("romaji") or "Untitled"
        cfg = await get_settings()
        if section == "hidden":
            hidden = cfg.get("hidden", [])
            if int(m["id"]) not in hidden:
                hidden.append(int(m["id"]))
            cfg["hidden"] = hidden
            status, _ = await site_api("PUT", "/api/admin/settings", cfg)
            await edit_or_reply(cq.message,
                f"🚫 **{title}** hidden from homepage"
                if status == 200 else "❌ Failed to save. Check ADMIN_PASSWORD match.",
                [nav_row("adm:sections", "⬅️ Back to Sections")])
            _pending.pop(uid, None)
            return
        if section in ("upcoming", "upcoming_list"):
            items = upcoming_list_from(cfg)
            if any(int(x["id"]) == int(m["id"]) for x in items):
                _pending.pop(uid, None)
                await edit_or_reply(cq.message,
                    f"ℹ️ **{title}** is already in Upcoming Animes.",
                    [nav_row("adm:upcoming", "⬅️ Back to Upcoming")])
                return
            items.append({"id": int(m["id"]), "title": title,
                          "image": m.get("image", ""), "score": 0, "date": ""})
            cfg["hidden"] = [h for h in cfg.get("hidden", []) if h != int(m["id"])]
            ok = await save_upcoming(cfg, items)
            _pending.pop(uid, None)
            if ok:
                await send_upcoming(cq.message, edit=True)
            else:
                await edit_or_reply(cq.message,
                    "❌ Failed to save. Check ADMIN_PASSWORD match.",
                    [nav_row("adm:upcoming", "⬅️ Back to Upcoming")])
            return
        pins = [x for x in cfg.get(section, []) if x["id"] != int(m["id"])]
        pins.insert(0, {"id": int(m["id"]), "title": title,
                        "image": m.get("image", "")})
        cfg[section] = pins
        cfg["hidden"] = [h for h in cfg.get("hidden", []) if h != int(m["id"])]
        status, _ = await site_api("PUT", "/api/admin/settings", cfg)
        await edit_or_reply(cq.message,
            f"📌 **{title}** pinned first in {SECTIONS[section]}"
            if status == 200 else "❌ Failed to save. Check ADMIN_PASSWORD match.",
            [nav_row("adm:sections", "⬅️ Back to Sections")])
        _pending.pop(uid, None)
        return
    if data == "adm:titles":
        await send_titles(cq.message, edit=True)
        return
    if data.startswith("adm:add:"):
        key = data.split(":", 2)[2] if data.count(":") >= 2 else ""
        old = _link_pending.get(key) or _bulk_pending.get(key) or \
            _pending.get(uid, {})
        _pending[uid] = {"step": "pick_title",
                         "stream_url": old.get("stream_url", ""),
                         **{k: old[k] for k in ("source_chat_id",
                             "source_message_id", "source_stored")
                            if k in old}}
        await send_titles(cq.message, edit=True)
        return
    if data.startswith("adm:pick:"):
        pending = _pending.get(uid, {})
        if not pending.get("stream_url"):
            await edit_or_reply(cq.message,
                "Send a video first, tap **➕ Add to Website**, then pick the title.",
                [BACK_BTN])
            return
        _, data2 = await site_api("GET", "/api/admin/titles")
        row = next((t for t in data2.get("results", [])
                    if t["id"] == int(data.split(":")[2])), None)
        if row:
            if await add_episode(cq.message, row, pending["stream_url"]):
                await delete_pending_source(pending)
            _pending.pop(uid, None)
        return
    if data.startswith("adm:dub:"):
        tid = int(data.split(":")[2])
        _, data2 = await site_api("GET", "/api/admin/titles")
        row = next((t for t in data2.get("results", []) if t["id"] == tid), None)
        if row:
            new_val = not bool(row.get("hindi_dub"))
            await update_title_fields(cq.message, tid, hindi_dub=new_val)
            await send_manage(cq.message, edit=True,
                note=f"{'🇮🇳' if new_val else '⚪'} **{row['title']}** Hindi Dub "
                     f"{'ON — now in Schedule section' if new_val else 'OFF'}")
        return
    if data.startswith("adm:sched:"):
        tid = int(data.split(":")[2])
        days = ["Monday","Tuesday","Wednesday","Thursday","Friday","Saturday","Sunday"]
        await edit_or_reply(cq.message, "🗓 Pick upload day:",
            [[InlineKeyboardButton(d, callback_data=f"adm:day:{tid}:{d}")]
             for d in days] + [nav_row("adm:manage")])
        return
    if data.startswith("adm:day:"):
        _, _, tid, day = data.split(":", 3)
        _pending[uid] = {"step": "sched_time", "title_id": int(tid), "day": day, **prompt_ref(cq.message)}
        await edit_or_reply(cq.message,
            f"🗓 {day} selected. Now send upload time, e.g. `7 PM` "
            "(or send `skip`):", [nav_row(f"adm:sched:{tid}")])
        return
    if data.startswith("adm:ani:"):
        pending = _pending.get(uid, {})
        try:
            m = await fetch_anilist(data.split(":")[2])
        except Exception:  # noqa: BLE001
            await edit_or_reply(cq.message, "❌ AniList fetch failed. Try again.", [BACK_BTN])
            return
        title = (m.get("title") or {}).get("english") or \
                (m.get("title") or {}).get("romaji") or "Untitled"
        desc = re.sub(r"<[^>]+>", " ", m.get("description") or "").strip()
        eps = [{"n": 1, "url": pending["stream_url"]}] if pending.get("stream_url") else []
        status, created = await site_api("POST", "/api/admin/titles", {
            "title": title, "image": m.get("image", ""), "description": desc,
            "anilist_id": int(m.get("id") or 0), "episodes": eps})
        if status == 200:
            await edit_or_reply(cq.message,
                f"✅ **{title}** added to website"
                + (" with Episode 1" if eps else
                   ". Now send a video and tap ➕ Add to Website.")
                + f"\n▶️ {WEBSITE_URL}/anime/{m.get('id')}",
                [BACK_BTN])
            if eps:
                await delete_pending_source(pending)
            _pending.pop(uid, None)
        else:
            await edit_or_reply(cq.message,
                "❌ Failed to add. ADMIN_PASSWORD in Render must match "
                "Cloudflare secret.", [BACK_BTN])
        return

@bot.on_message(filters.private & filters.text & ~filters.command(
    ["start", "help", "website", "ping", "id", "admin", "titles", "search", "manage", "schedule", "hindi", "hindidub", "trending", "popular", "toprated", "top", "episode", "quality", "addepisode", "sections", "upcoming", "hide", "cancel", "browse", "session", "skip"]))
async def admin_text(_, message: Message):
    # Text-input flows: edit the original bot prompt message on save and
    # delete the user's input message, so the chat does not fill with
    # prompt / input / confirmation / menu messages.
    uid = message.from_user.id
    pending = _pending.get(uid, {})
    step = pending.get("step")
    if not step or not is_admin(message):
        return
    pm = await prompt_message(pending)

    if step == "edit_title":
        new_name = message.text.strip()[:200]
        row = await update_title_fields(pm or message, pending["title_id"],
                                        title=new_name)
        if not row:
            await edit_prompt(pending, message, "❌ Rename failed. Send again:",
                              [nav_row("adm:titles")])
            return
        _pending.pop(uid, None)
        await delete_user_message(message)
        if pm:
            await send_titles(pm, edit=True,
                              note=f"✏️ Renamed to **{new_name}**")
        else:
            await message.reply_text(f"✏️ Renamed to **{new_name}**")
            await send_titles(message)
        return

    if step in ("skip_intro", "skip_outro"):
        kind = step.split("_")[1]
        parsed = parse_skip_range(message.text, allow_end=(kind == "outro"))
        if parsed is None:
            await edit_prompt(pending, message,
                "❌ Wrong format. Send like `0:00-1:30`"
                + (" or `21:20-end`" if kind == "outro" else "")
                + ", or `clear`:",
                [nav_row(f"adm:skip:{pending['title_id']}")])
            return
        season = int(pending.get("season") or 1)
        cur = await fresh_row(title_id=pending["title_id"]) or {}
        import json as _j
        m = skip_season_map(cur)
        x = dict(season_skip(cur, season))
        x[f"{kind}_start"], x[f"{kind}_end"] = parsed
        for k in ("intro_start","intro_end","outro_start","outro_end"):
            x[k] = int(x.get(k) if x.get(k) is not None else -1)
        m[str(season)] = x
        changes = {"skip_seasons": _j.dumps(m)}
        if season == 1:
            changes.update({f"{kind}_start": parsed[0], f"{kind}_end": parsed[1]})
        row = await update_title_fields(pm or message, pending["title_id"], **changes)
        if not row:
            await edit_prompt(pending, message,
                "❌ Failed to save. Check ADMIN_PASSWORD match. Send again:",
                [nav_row(f"adm:skip:{pending['title_id']}")])
            return
        _pending.pop(uid, None)
        await delete_user_message(message)
        row = await fresh_row(title_id=pending["title_id"]) or row
        note = (f"✅ **{row['title']}** {kind}: "
                f"{fmt_skip(parsed[0], parsed[1])}"
                + (" (no button)" if parsed[0] < 0 else ""))
        if pm:
            await send_skip_menu(pm, row, edit=True, note=note, season=season)
        else:
            await message.reply_text(note)
            await send_skip_menu(message, row, edit=False, season=season)
        return

    if step == "sched_time":
        time_text = message.text.strip()
        row = await update_title_fields(
            pm or message, pending["title_id"], hindi_dub=True,
            schedule_day=pending["day"],
            schedule_time="" if time_text.lower() == "skip" else time_text)
        if not row:
            await edit_prompt(pending, message,
                "❌ Failed to save. Send upload time again, e.g. `7 PM`:",
                [nav_row(f"adm:sched:{pending['title_id']}")])
            return
        _pending.pop(uid, None)
        await delete_user_message(message)
        note = (f"✅ **{row['title']}** scheduled: {pending['day']}"
                + ("" if time_text.lower() == "skip" else f" · {time_text}")
                + "\n🇮🇳 Hindi Dub ON — visible in Schedule section.")
        if pm:
            await send_manage(pm, edit=True, note=note)
        else:
            await message.reply_text(note)
        return

    if step in ("up_title", "up_date"):
        cfg = await get_settings(); items = upcoming_list_from(cfg)
        aid = pending.get("anilist_id")
        item = next((x for x in items if int(x["id"]) == aid), None)
        if not item:
            _pending.pop(uid, None)
            await edit_prompt(pending, message, "❌ Not in Upcoming list.",
                              [nav_row("adm:upcoming", "⬅️ Back to Upcoming")])
            return
        if step == "up_title":
            item["title"] = message.text.strip()[:200]
        else:
            val = message.text.strip()
            item["date"] = "" if val.lower() in ("clear", "skip", "none") else val[:60]
        ok = await save_upcoming(cfg, items)
        if not ok:
            await edit_prompt(pending, message,
                "❌ Failed to save. Check ADMIN_PASSWORD match. Send again:",
                [nav_row(f"adm:upedit:{aid}")])
            return
        _pending.pop(uid, None)
        await delete_user_message(message)
        note = (f"✅ Upcoming updated: **{item['title']}**" +
                (f" — {item['date']}" if item.get("date") else ""))
        if pm:
            await send_upcoming(pm, edit=True, note=note)
        else:
            await message.reply_text(note)
            await send_upcoming(message)
        return

    if step in ("search", "sec_search"):
        pending.pop("step", None)
        pending.pop("prompt_chat_id", None)
        pending.pop("prompt_message_id", None)
        await do_search(message, message.text.strip(), edit_message=pm)
        if pm:
            await delete_user_message(message)
        return

@bot.on_message((filters.video | filters.document | filters.animation | filters.audio))
async def media_handler(client: Client, message: Message):
    if not allowed(message):
        await message.reply_text("⛔ You are not allowed to use this bot.")
        return
    if not BASE_URL:
        await message.reply_text(
            "⚠️ BASE_URL is not set, so I can't build links yet. "
            "On Render it is picked up automatically after the first deploy; "
            "otherwise set BASE_URL to your public https URL.",
        )
        return

    media = get_media(message)
    if media is None:
        return
    name = media_name(message, media)
    size = getattr(media, "file_size", 0) or 0

    # Plain message, not a reply quoting the video: the video is deleted
    # once its link is made, and the PM should stay clean.
    status = await bot.send_message(message.chat.id,
                                    "⏳ Generating your stream link…")
    stored_in_bin = False
    try:
        if BIN_CHANNEL_ID:
            # Copy into the bin channel so the link keeps working even if the
            # original chat/message is deleted.
            try:
                stored = await message.copy(BIN_CHANNEL_ID)
            except FloodWait as e:
                await asyncio.sleep(e.value + 1)
                stored = await message.copy(BIN_CHANNEL_ID)
            chat_id, message_id = BIN_CHANNEL_ID, stored.id
            stored_in_bin = True
        else:
            chat_id, message_id = message.chat.id, message.id
    except Exception as e:  # noqa: BLE001
        log.exception("copy to bin channel failed")
        await status.edit_text(
            f"❌ Could not store the file: `{e}`\n"
            "Check BIN_CHANNEL_ID and make sure the bot is an admin of that channel."
        )
        return

    watch_url, stream_url = links_for(chat_id, message_id)
    pending = _pending.get(message.from_user.id, {}) if message.from_user else {}
    if pending.get("step") not in ("await_video", "await_video_quality") \
            and is_admin(message):
        parsed = parse_episode_filename(name) or \
            parse_episode_filename(message.caption or "")
        if parsed:
            if message.from_user:
                _pending[message.from_user.id] = {
                    "stream_url": stream_url,
                    **source_ref(message, stored_in_bin)}
            await status.delete()
            await bulk_auto_add(message, parsed, stream_url, stored_in_bin)
            return
    if pending.get("step") == "await_video_quality" and pending.get("title_id"):
        import json as _json
        _, data = await site_api("GET", "/api/admin/titles")
        row = next((t for t in data.get("results", [])
                    if t["id"] == pending["title_id"]), None)
        _pending.pop(message.from_user.id, None)
        if row:
            try:
                eps = _json.loads(row.get("episodes") or "[]")
            except Exception:  # noqa: BLE001
                eps = []
            found = False
            for e in eps:
                if e.get("n") == pending["ep_n"]:
                    e.setdefault("qualities", {})[pending["quality"]] = stream_url
                    found = True
            payload = {"title": row["title"], "image": row.get("image", ""),
                       "description": row.get("description", ""),
                       "anilist_id": row.get("anilist_id", 0), "episodes": eps,
                       "hindi_dub": bool(row.get("hindi_dub")),
                       "schedule_day": row.get("schedule_day", ""),
                       "schedule_time": row.get("schedule_time", ""),
                       **skip_fields(row)}
            save_status, _ = await site_api(
                "PUT", f"/api/admin/titles/{row['id']}", payload)
            await status.delete()
            ok = found and save_status == 200
            await bot.send_message(
                message.chat.id,
                f"🎚 **{pending['quality']}p** added to "
                f"**{row['title']}** Episode {pending['ep_n']}"
                if ok else "❌ Failed to save quality.")
            if ok:
                await delete_source_or_warn(
                    message.chat.id, message.id, stored_in_bin)
            return
    if pending.get("step") == "await_video" and pending.get("title_id"):
        _, data = await site_api("GET", "/api/admin/titles")
        row = next((t for t in data.get("results", [])
                    if t["id"] == pending["title_id"]), None)
        _pending.pop(message.from_user.id, None)
        if row:
            await status.delete()
            if await add_episode(message, row, stream_url):
                await delete_source_or_warn(
                    message.chat.id, message.id, stored_in_bin)
            return
    embed_code = (
        f'<iframe src="{watch_url}?embed=1" '
        'style="width:100%;aspect-ratio:16/9;border:0;border-radius:16px" '
        'allow="autoplay; fullscreen; picture-in-picture" allowfullscreen></iframe>'
    )
    if message.from_user:
        _pending[message.from_user.id] = {
            "stream_url": stream_url,
            **source_ref(message, stored_in_bin)}
    link_token = hashlib.sha256(
        f"{message.chat.id}:{message.id}:{stream_url}".encode()
    ).hexdigest()[:12]
    if len(_link_pending) > 200:
        _link_pending.pop(next(iter(_link_pending)), None)
    _link_pending[link_token] = {"stream_url": stream_url,
                                 **source_ref(message, stored_in_bin)}
    admin = is_admin(message)
    if admin:
        # Admin bulk flow: this file was not auto-added. Keep it short —
        # no big link/button stack in the PM.
        log.info("not auto-added (filename not read): %s", name)
        buttons = [[
            InlineKeyboardButton("➕ Add to Website",
                                 callback_data=f"adm:add:{link_token}"),
            InlineKeyboardButton("▶️ Watch", url=watch_url)]]
        head = ui("⚠️ <b>Not auto-added</b>",
                  f"{esc(clean_title(name)[:80])}\n"
                  "Filename not read. Tap Add to Website, pick anime.")
    else:
        buttons = [[InlineKeyboardButton(
                        "➕ Add to Website",
                        callback_data=f"adm:add:{link_token}")],
                   [InlineKeyboardButton("▶️ Watch Online", url=watch_url)],
                   [InlineKeyboardButton("⬇️ Download",
                                         url=f"{stream_url}?dl=1")],
                   BACK_BTN]
        if WEBSITE_URL:
            buttons.insert(0, [InlineKeyboardButton(
                "🌐 Open Anicore Website", url=WEBSITE_URL)])
        head = ui(f"✅ <b>{esc(clean_title(name))}</b>",
                  f"📦 {human_size(size)} · Link ready.")
    await status.edit_text(head + "\n" + details(
        f"▶️ <b>Watch</b>\n{watch_url}\n\n"
        f"🧩 <b>Embed code</b>\n<code>{esc(embed_code)}</code>\n\n"
        "🔒 Playback only inside your website"
        + ("" if EMBED_ONLY else " (EMBED_ONLY off, direct links also work)")
        + "."),
        reply_markup=InlineKeyboardMarkup(buttons),
        link_preview_options=LinkPreviewOptions(is_disabled=True),
    )
    # URL is made and the file copy is in the bin channel: delete the
    # video from the PM so it stays clean. Add to Website still works —
    # the stream URL is kept in _pending.
    if await delete_source_or_warn(message.chat.id, message.id,
                                   stored_in_bin):
        if message.from_user:
            _pending.get(message.from_user.id, {}).pop(
                "source_message_id", None)
        _link_pending.get(link_token, {}).pop("source_message_id", None)


# ------------------------------------------------------------------------ web
async def fetch_message(token: str):
    cached = _message_cache.get(token)
    if cached and cached[0] > time.time():
        return cached[1]
    parsed = parse_token(token)
    if not parsed:
        raise web.HTTPNotFound(text="Invalid or expired link")
    chat_id, message_id = parsed
    message = await bot.get_messages(chat_id, message_id)
    if message is None or message.empty or get_media(message) is None:
        raise web.HTTPNotFound(text="File not found (it may have been deleted)")
    if len(_message_cache) > 200:
        _message_cache.clear()
    _message_cache[token] = (time.time() + 600, message)
    return message


LOGO_HTML = ('<span class="logo">ANIC<span class="ring"><span class="core"></span>'
             '</span>RE</span>')

PLAYER_PAGE = """<!doctype html>
<html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>__TITLE__ — Anicore</title>
<style>
  *{box-sizing:border-box} html,body{margin:0;padding:0}
  body{background:#0a0a0e;color:#fff;min-height:100vh;
    font-family:system-ui,-apple-system,"Segoe UI",Roboto,sans-serif;
    background-image:radial-gradient(900px 500px at 85% -10%,rgba(124,92,255,.16),transparent 60%),
                     radial-gradient(700px 420px at -10% 110%,rgba(198,243,46,.08),transparent 60%)}
  header{padding:16px 20px}
  .logo{font-weight:800;letter-spacing:.14em;font-size:20px;display:inline-flex;align-items:center}
  .logo .ring{width:.82em;height:.82em;border:.11em solid #fff;border-radius:50%;
    display:inline-flex;align-items:center;justify-content:center;margin:0 .04em;
    box-shadow:none}
  .logo .core{width:.34em;height:.34em;border-radius:50%;background:#c6f32e;
    box-shadow:0 0 10px #c6f32e}
  main{max-width:960px;margin:0 auto;padding:0 16px 40px}
  body.embed{background:#000} body.embed header,body.embed .below{display:none}
  body.embed main{max-width:none;padding:0}
  .player{position:relative;width:100%;aspect-ratio:16/9;background:#000;
    border-radius:16px;overflow:hidden;box-shadow:0 20px 60px rgba(0,0,0,.55),
    0 0 0 1px rgba(255,255,255,.14)}
  body.embed .player{border-radius:0;box-shadow:none;height:100vh;aspect-ratio:auto}
  video{width:100%;height:100%;display:block;background:#000}
  .shade{position:absolute;inset:0;pointer-events:none;opacity:1;transition:opacity .25s;
    background:linear-gradient(180deg,rgba(11,10,46,.55),transparent 30%,transparent 55%,rgba(11,10,46,.85))}
  .player.idle .shade,.player.idle .controls,.player.idle .ptitle{opacity:0;pointer-events:none}
  .player.idle{cursor:none}
  .ptitle{position:absolute;top:0;left:0;right:0;padding:14px 16px;font-weight:700;
    font-size:15px;text-shadow:0 2px 8px rgba(0,0,0,.8);transition:opacity .25s;
    white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
  .ptitle .logo{font-size:13px;margin-right:10px;vertical-align:middle}
  .bigplay{position:absolute;inset:0;margin:auto;width:76px;height:76px;border:0;
    border-radius:50%;background:rgba(255,255,255,.94);color:#0a0a0e;color:#fff;font-size:30px;cursor:pointer;
    box-shadow:0 0 0 6px rgba(198,243,46,.25),0 12px 34px rgba(0,0,0,.5);transition:transform .15s}
  .bigplay:hover{transform:scale(1.06)} .bigplay[hidden]{display:none}
  .spinner{position:absolute;inset:0;margin:auto;width:58px;height:58px;border-radius:50%;
    border:5px solid rgba(124,92,255,.3);border-top-color:#c6f32e;animation:spin .8s linear infinite}
  .spinner[hidden]{display:none} @keyframes spin{to{transform:rotate(360deg)}}
  .controls{position:absolute;left:0;right:0;bottom:0;padding:0 14px 10px;transition:opacity .25s}
  .seekwrap{position:relative;height:18px;display:flex;align-items:center}
  .track{position:absolute;left:0;right:0;height:5px;border-radius:99px;background:rgba(255,255,255,.22)}
  .buffered{position:absolute;left:0;height:5px;border-radius:99px;background:rgba(185,180,255,.55);width:0}
  .played{position:absolute;left:0;height:5px;border-radius:99px;background:#c6f32e;width:0;
    box-shadow:0 0 8px rgba(198,243,46,.8)}
  input.seek{position:relative;width:100%;appearance:none;-webkit-appearance:none;background:transparent;
    height:18px;margin:0;cursor:pointer}
  input.seek::-webkit-slider-thumb{-webkit-appearance:none;width:15px;height:15px;border-radius:50%;
    background:#c6f32e;border:2px solid #0b0a2e;box-shadow:0 0 10px rgba(198,243,46,.9)}
  input.seek::-moz-range-thumb{width:13px;height:13px;border-radius:50%;background:#c6f32e;border:2px solid #0b0a2e}
  .row{display:flex;align-items:center;gap:6px;margin-top:2px}
  .row button{background:transparent;border:0;color:#fff;font-size:17px;cursor:pointer;
    padding:7px 8px;border-radius:10px;line-height:1}
  .row button:hover{background:rgba(124,92,255,.35)}
  .row .spacer{flex:1} .time{font-size:13px;color:#d9d5ff;font-variant-numeric:tabular-nums}
  .speed{font-size:13px!important;font-weight:700;min-width:44px}
  input.vol{width:74px;accent-color:#c6f32e;cursor:pointer}
  @media(max-width:560px){input.vol{display:none}.ptitle{font-size:13px}}
  h1{font-size:20px;line-height:1.35;margin:18px 0 6px}
  .meta{color:#b9b4ff;font-size:14px}
  a.btn{display:inline-block;margin:14px 10px 0 0;padding:11px 18px;border-radius:999px;
    background:#c6f32e;color:#fff;text-decoration:none;font-weight:700}
  a.btn.alt{background:transparent;border:1px solid #c6f32e}
  .note{color:#8f8ac9;font-size:13px;margin-top:16px;line-height:1.5}
</style></head><body class="__BODY_CLASS__">
<header>__LOGO__</header>
<main>
  <div class="player" id="player">
    <video id="video" playsinline preload="auto" __POSTER__ src="__STREAM_URL__"></video>
    <div class="shade"></div>
    <div class="ptitle">__LOGO__ __TITLE__</div>
    <button class="bigplay" id="bigplay" aria-label="Play">▶</button>
    <div class="spinner" id="spinner" hidden></div>
    <div class="controls" id="controls">
      <div class="seekwrap">
        <div class="track"></div><div class="buffered" id="buffered"></div>
        <div class="played" id="played"></div>
        <input class="seek" id="seek" type="range" min="0" max="1000" value="0" aria-label="Seek">
      </div>
      <div class="row">
        <button id="play" aria-label="Play or pause">▶</button>
        <button id="back" aria-label="Back 10 seconds">⏪</button>
        <button id="fwd" aria-label="Forward 10 seconds">⏩</button>
        <span class="time"><span id="cur">0:00</span> / <span id="dur">0:00</span></span>
        <span class="spacer"></span>
        <button id="mute" aria-label="Mute">🔊</button>
        <input class="vol" id="vol" type="range" min="0" max="1" step="0.05" value="1" aria-label="Volume">
        <button class="speed" id="speed" aria-label="Playback speed">1×</button>
        <button id="pip" aria-label="Picture in picture">🗔</button>
        <button id="full" aria-label="Fullscreen">⛶</button>
      </div>
    </div>
  </div>
  <div class="below">
    <h1>__TITLE__</h1>
    <div class="meta">__SIZE__</div>
    <a class="btn" href="__STREAM_URL__?dl=1">⬇ Download</a>
    __WEBSITE_BTN__
    <p class="note">Streaming from Anicore. If the video does not play in the
    browser (common with MKV / HEVC files), it needs an MP4 (H.264 + AAC) version.</p>
  </div>
</main>
<script>
(function(){
  var v=document.getElementById('video'),player=document.getElementById('player'),
      big=document.getElementById('bigplay'),playBtn=document.getElementById('play'),
      seek=document.getElementById('seek'),played=document.getElementById('played'),
      buffered=document.getElementById('buffered'),cur=document.getElementById('cur'),
      dur=document.getElementById('dur'),spin=document.getElementById('spinner'),
      seeking=false,idleTimer=null;
  function fmt(s){if(!isFinite(s))return'0:00';s=Math.max(0,Math.floor(s));
    var h=Math.floor(s/3600),m=Math.floor(s%3600/60),x=s%60;
    return (h?h+':':'')+(h&&m<10?'0':'')+m+':'+(x<10?'0':'')+x;}
  function toggle(){if(v.paused)v.play();else v.pause();}
  function wake(){player.classList.remove('idle');clearTimeout(idleTimer);
    if(!v.paused)idleTimer=setTimeout(function(){player.classList.add('idle');},2600);}
  v.addEventListener('play',function(){playBtn.textContent='⏸';big.hidden=true;wake();});
  v.addEventListener('pause',function(){playBtn.textContent='▶';big.hidden=false;wake();});
  v.addEventListener('waiting',function(){spin.hidden=false;});
  v.addEventListener('playing',function(){spin.hidden=true;});
  v.addEventListener('canplay',function(){spin.hidden=true;});
  v.addEventListener('loadedmetadata',function(){dur.textContent=fmt(v.duration);});
  v.addEventListener('timeupdate',function(){
    cur.textContent=fmt(v.currentTime);
    if(!seeking&&v.duration){var p=v.currentTime/v.duration;
      seek.value=Math.round(p*1000);played.style.width=(p*100)+'%';}
    if(v.buffered.length&&v.duration){
      buffered.style.width=(v.buffered.end(v.buffered.length-1)/v.duration*100)+'%';}
  });
  v.addEventListener('click',toggle);
  big.addEventListener('click',toggle);
  playBtn.addEventListener('click',toggle);
  document.getElementById('back').addEventListener('click',function(){v.currentTime-=10;wake();});
  document.getElementById('fwd').addEventListener('click',function(){v.currentTime+=10;wake();});
  seek.addEventListener('input',function(){seeking=true;
    played.style.width=(seek.value/10)+'%';
    if(v.duration)cur.textContent=fmt(seek.value/1000*v.duration);});
  seek.addEventListener('change',function(){seeking=false;
    if(v.duration)v.currentTime=seek.value/1000*v.duration;wake();});
  var vol=document.getElementById('vol'),mute=document.getElementById('mute');
  vol.addEventListener('input',function(){v.volume=vol.value;v.muted=vol.value==0;
    mute.textContent=v.muted?'🔇':'🔊';});
  mute.addEventListener('click',function(){v.muted=!v.muted;
    mute.textContent=v.muted?'🔇':'🔊';});
  var speeds=[1,1.25,1.5,2,0.5],si=0,speedBtn=document.getElementById('speed');
  speedBtn.addEventListener('click',function(){si=(si+1)%speeds.length;
    v.playbackRate=speeds[si];speedBtn.textContent=speeds[si]+'×';wake();});
  document.getElementById('pip').addEventListener('click',function(){
    if(document.pictureInPictureElement)document.exitPictureInPicture();
    else if(v.requestPictureInPicture)v.requestPictureInPicture();});
  document.getElementById('full').addEventListener('click',function(){
    if(document.fullscreenElement)document.exitFullscreen();
    else if(player.requestFullscreen)player.requestFullscreen();
    else if(v.webkitEnterFullscreen)v.webkitEnterFullscreen();});
  player.addEventListener('mousemove',wake);
  player.addEventListener('touchstart',wake,{passive:true});
  document.addEventListener('keydown',function(e){
    if(e.code==='Space'){e.preventDefault();toggle();}
    else if(e.code==='ArrowRight')v.currentTime+=10;
    else if(e.code==='ArrowLeft')v.currentTime-=10;});
})();
</script>
</body></html>"""

BLOCKED_PAGE = """<!doctype html>
<html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Watch on Anicore</title>
<style>
  body{margin:0;min-height:100vh;display:flex;align-items:center;justify-content:center;
    background:#0a0a0e;color:#fff;text-align:center;padding:24px;
    font-family:system-ui,-apple-system,"Segoe UI",Roboto,sans-serif;
    background-image:radial-gradient(800px 460px at 85% -10%,rgba(124,92,255,.4),transparent 60%)}
  .logo{font-weight:800;letter-spacing:.14em;font-size:30px;display:inline-flex;align-items:center}
  .logo .ring{width:.82em;height:.82em;border:.11em solid #fff;border-radius:50%;
    display:inline-flex;align-items:center;justify-content:center;margin:0 .04em;
    box-shadow:0 0 16px rgba(124,92,255,.8)}
  .logo .core{width:.34em;height:.34em;border-radius:50%;background:#c6f32e;box-shadow:0 0 10px #c6f32e}
  p{color:#b9b4ff;line-height:1.6;max-width:420px}
  a.btn{display:inline-block;margin-top:10px;padding:13px 24px;border-radius:999px;
    background:#c6f32e;color:#fff;text-decoration:none;font-weight:700}
</style></head><body><div>
  __LOGO__
  <h1>This video plays on Anicore</h1>
  <p>Playback is only available inside the Anicore website, so direct and
  shared links don't open the player.</p>
  __WEBSITE_BTN__
</div></body></html>"""


def website_button(label: str = "▶ Watch on Anicore") -> str:
    if not WEBSITE_URL:
        return ""
    return f'<a class="btn" href="{html.escape(WEBSITE_URL)}">{label}</a>'


async def watch_page(request: web.Request) -> web.Response:
    if not embed_allowed(request):
        page = (BLOCKED_PAGE.replace("__LOGO__", LOGO_HTML)
                .replace("__WEBSITE_BTN__", website_button()))
        return web.Response(text=page, content_type="text/html", status=403,
                            headers={"Content-Security-Policy": frame_ancestors()})
    token = request.match_info["token"]
    message = await fetch_message(token)
    media = get_media(message)
    name = media_name(message, media)
    has_poster = bool(getattr(media, "thumbs", None))
    page = (PLAYER_PAGE
            .replace("__TITLE__", html.escape(clean_title(name)))
            .replace("__SIZE__", human_size(getattr(media, "file_size", 0) or 0))
            .replace("__STREAM_URL__", f"/stream/{token}")
            .replace("__POSTER__", f'poster="/thumb/{token}"' if has_poster else "")
            .replace("__BODY_CLASS__", "embed" if request.query.get("embed") else "")
            .replace("__WEBSITE_BTN__",
                     website_button("🌐 Anicore Website").replace(
                         'class="btn"', 'class="btn alt"'))
            .replace("__LOGO__", LOGO_HTML))
    return web.Response(text=page, content_type="text/html",
                        headers={"Content-Security-Policy": frame_ancestors(),
                                 "Cache-Control": "private, max-age=300"})


async def thumb(request: web.Request) -> web.Response:
    token = request.match_info["token"]
    if not embed_allowed(request, allow_same_origin=True, media=True):
        raise _refuse(request)
    if token in _thumb_cache:
        return web.Response(body=_thumb_cache[token], content_type="image/jpeg",
                            headers={"Cache-Control": "private, max-age=86400"})
    message = await fetch_message(token)
    media = get_media(message)
    thumbs = getattr(media, "thumbs", None) or []
    if not thumbs:
        raise web.HTTPNotFound(text="No thumbnail")
    data = await bot.download_media(thumbs[-1].file_id, in_memory=True)
    body = data.getvalue() if hasattr(data, "getvalue") else bytes(data or b"")
    if not body:
        raise web.HTTPNotFound(text="No thumbnail")
    if len(_thumb_cache) > 50:
        _thumb_cache.clear()
    _thumb_cache[token] = body
    return web.Response(body=body, content_type="image/jpeg",
                        headers={"Cache-Control": "private, max-age=86400"})


RANGE_RE = re.compile(r"bytes=(\d*)-(\d*)$")


async def stream_file(request: web.Request) -> web.StreamResponse:
    if not embed_allowed(request, allow_same_origin=True, media=True):
        raise _refuse(request)
    message = await fetch_message(request.match_info["token"])
    media = get_media(message)
    file_size = getattr(media, "file_size", 0) or 0
    name = media_name(message, media)
    mime = getattr(media, "mime_type", None) or mimetypes.guess_type(name)[0] \
        or "application/octet-stream"

    start, end, status = 0, file_size - 1, 200
    range_header = request.headers.get("Range", "")
    if range_header and file_size:
        m = RANGE_RE.match(range_header.strip())
        if not m:
            raise web.HTTPRequestRangeNotSatisfiable(
                headers={"Content-Range": f"bytes */{file_size}"})
        first, last = m.groups()
        if first == "":                       # suffix range: last N bytes
            start = max(0, file_size - int(last or 0))
        else:
            start = int(first)
            end = int(last) if last else file_size - 1
        if start >= file_size or start > end:
            raise web.HTTPRequestRangeNotSatisfiable(
                headers={"Content-Range": f"bytes */{file_size}"})
        end = min(end, file_size - 1)
        status = 206

    length = end - start + 1 if file_size else 0
    disposition = "inline"
    headers = {
        "Content-Type": mime,
        "Accept-Ranges": "bytes",
        "Content-Disposition": f"{disposition}; filename*=UTF-8''{quote(name)}",
        "Cache-Control": "private, max-age=86400",
        # Set here too: this response is prepared (headers sent) inside the
        # handler, before the CORS middleware could add them.
        "Access-Control-Expose-Headers":
            "Content-Range, Content-Length, Accept-Ranges, Content-Type",
    }
    if file_size:
        headers["Content-Length"] = str(length)
    if status == 206:
        headers["Content-Range"] = f"bytes {start}-{end}/{file_size}"

    _origin = request.headers.get("Origin", "")
    _ohost = (urlparse(_origin).hostname or "").lower() if _origin else ""
    if _ohost and (_ohost in ALLOWED_EMBED_HOSTS or any(_ohost.endswith("." + h) for h in ALLOWED_EMBED_HOSTS)):
        headers["Access-Control-Allow-Origin"] = _origin
        headers["Vary"] = "Origin"
    elif _origin in ("", "null"):
        headers["Access-Control-Allow-Origin"] = "*"
    response = web.StreamResponse(status=status, headers=headers)
    await response.prepare(request)
    if request.method == "HEAD" or length == 0:
        return response

    # Kurigram offsets/limits are in 1 MiB chunks: align, then trim the edges.
    chunk_offset = start // CHUNK
    skip = start % CHUNK
    chunk_limit = (end // CHUNK) - chunk_offset + 1
    remaining = length

    async with stream_slots:
        # Prefetch pipeline: keep downloading from Telegram while the client
        # is still receiving the previous chunks, instead of fetch-write-wait.
        queue: asyncio.Queue = asyncio.Queue(maxsize=PREFETCH_CHUNKS)

        async def producer() -> None:
            try:
                async for chunk in bot.stream_media(
                        message, offset=chunk_offset, limit=chunk_limit):
                    await queue.put(chunk)
            except Exception as exc:  # noqa: BLE001 - handed to the consumer
                await queue.put(exc)
            finally:
                await queue.put(None)

        task = asyncio.create_task(producer())
        try:
            while remaining > 0:
                chunk = await queue.get()
                if chunk is None:
                    break
                if isinstance(chunk, Exception):
                    if isinstance(chunk, FloodWait):
                        log.warning("FloodWait %ss during stream", chunk.value)
                    else:
                        log.warning("stream error: %s", chunk)
                    break
                if skip:
                    chunk = chunk[skip:]
                    skip = 0
                if len(chunk) > remaining:
                    chunk = chunk[:remaining]
                remaining -= len(chunk)
                await response.write(chunk)
        except (ConnectionResetError, asyncio.CancelledError):
            log.info("client disconnected during stream")
            raise
        finally:
            task.cancel()
    return response


async def health(_request: web.Request) -> web.Response:
    return web.json_response({"ok": True, "bot": bot_ready.is_set(), "service": "anicore-stream"})


async def index(_request: web.Request) -> web.Response:
    return web.Response(
        text="Anicore Stream Bot is running. Send a video to the Telegram bot to get a watch link.",
        content_type="text/plain",
    )


@web.middleware
async def cors_middleware(request: web.Request, handler):
    """The Anicore website runs in a sandboxed frame with an opaque origin,
    so browsers CORS-check its stream requests. Answer preflights and tag
    every response as cross-origin readable (the signed token still gates
    the file; direct navigations stay blocked by embed_allowed)."""
    if request.method == "OPTIONS":
        response = web.Response(status=204)
    else:
        try:
            response = await handler(request)
        except web.HTTPException as exc:
            response = exc
    origin = request.headers.get("Origin", "")
    ohost = (urlparse(origin).hostname or "").lower() if origin else ""
    if ohost and (ohost in ALLOWED_EMBED_HOSTS or any(ohost.endswith("." + h) for h in ALLOWED_EMBED_HOSTS)):
        response.headers["Access-Control-Allow-Origin"] = origin
        response.headers["Vary"] = "Origin"
    elif origin in ("", "null") and request.path.startswith(("/stream/", "/thumb/")):
        # sandboxed opaque-origin player; signed token still gates file
        response.headers["Access-Control-Allow-Origin"] = "*"
    response.headers.setdefault("X-Content-Type-Options", "nosniff")
    response.headers.setdefault("Referrer-Policy", "strict-origin-when-cross-origin")
    response.headers.setdefault("Strict-Transport-Security", "max-age=31536000; includeSubDomains")
    response.headers.setdefault("Permissions-Policy", "camera=(), microphone=(), geolocation=(), payment=()")
    response.headers["Access-Control-Allow-Methods"] = "GET, HEAD, OPTIONS"
    response.headers["Access-Control-Allow-Headers"] = "Range, Content-Type"
    response.headers["Access-Control-Expose-Headers"] = (
        "Content-Range, Content-Length, Accept-Ranges, Content-Type")
    response.headers["Access-Control-Max-Age"] = "86400"
    if isinstance(response, web.HTTPException):
        raise response
    return response


def build_app() -> web.Application:
    app = web.Application(middlewares=[cors_middleware])
    app.router.add_get("/", index)
    app.router.add_get("/health", health)
    app.router.add_get("/watch/{token}", watch_page)
    app.router.add_get("/thumb/{token}", thumb)
    app.router.add_route("*", "/stream/{token}", stream_file)
    return app


async def main() -> None:
    runner = web.AppRunner(build_app())
    await runner.setup()
    site = web.TCPSite(runner, "0.0.0.0", PORT)
    await site.start()                      # open the port first (Render health check)
    log.info("web server listening on :%s  base_url=%s  embed_only=%s",
             PORT, BASE_URL or "(not set)", EMBED_ONLY)

    while True:
        try:
            await bot.start()
            break
        except FloodWait as e:
            wait = int(getattr(e, "value", 60)) + 5
            log.warning("Telegram flood wait: sleeping %ss before login retry", wait)
            await asyncio.sleep(wait)
    bot_ready.set()
    me = await bot.get_me()
    log.info("bot started as @%s", me.username)
    await register_commands()

    # Notify admins on every restart (e.g. after a GitHub commit deploy)
    commit = (env("RENDER_GIT_COMMIT") or env("RAILWAY_GIT_COMMIT_SHA"))[:7]
    for uid in (ADMIN_USER_IDS or ALLOWED_USER_IDS):
        try:
            await bot.send_message(
                uid,
                ui("🟢 <b>Bot is online</b>",
                   "Forward episodes, or tap /admin.",
                   (f"Commit: `{commit}`\n" if commit else "")
                   + "/admin · /browse · /titles · /sections"),
            )
        except Exception:  # noqa: BLE001 - notification is best-effort
            log.exception("online notification failed for %s", uid)

    if not SESSION_STRING:
        try:
            exported = await bot.export_session_string()
            for uid in (ADMIN_USER_IDS or ALLOWED_USER_IDS):
                await bot.send_message(
                    uid,
                    "🔐 **Save this session** in Render → Environment as "
                    "`SESSION_STRING`, then redeploy once. After that restarts "
                    "won't re-login / flood-wait.\n\n"
                    f"`{exported}`\n\n⚠️ Keep it secret, like a password.")
        except Exception:  # noqa: BLE001
            log.exception("session export failed")

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop.set)
        except NotImplementedError:
            pass
    await stop.wait()

    log.info("shutting down…")
    await bot.stop()
    await runner.cleanup()


if __name__ == "__main__":
    try:
        import uvloop

        uvloop.install()  # faster event loop (Kurigram speedup)
    except ImportError:
        pass
    asyncio.run(main())
