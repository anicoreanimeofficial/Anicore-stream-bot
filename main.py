"""
Anicore Stream Bot
------------------
A Kurigram (Pyrogram fork) Telegram bot + aiohttp web server in one process,
made for Render's free Web Service tier.

Send the bot a video/document -> it copies the file to your BIN channel and
replies with a signed Watch link (HTML5 player page) and a direct stream link.
The stream endpoint supports HTTP Range requests, so seeking works.

Required env vars:  API_ID, API_HASH, BOT_TOKEN, SECRET_KEY
Recommended:        BIN_CHANNEL_ID  (private channel, bot must be admin)
Optional:           BASE_URL (defaults to RENDER_EXTERNAL_URL on Render),
                    ALLOWED_USER_IDS (comma separated; empty = everyone),
                    LINK_TTL_DAYS (0 = links never expire),
                    MAX_STREAMS (parallel streams, default 3),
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
from urllib.parse import quote

from aiohttp import web
from pyrogram import Client, filters
from pyrogram.errors import FloodWait
from pyrogram.types import InlineKeyboardButton, InlineKeyboardMarkup, Message

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
log = logging.getLogger("anicore-stream")

CHUNK = 1024 * 1024  # Kurigram streams media in 1 MiB chunks


def env(name: str, default: str = "") -> str:
    return os.environ.get(name, default).strip()


API_ID = env("API_ID")
API_HASH = env("API_HASH")
BOT_TOKEN = env("BOT_TOKEN")
SECRET_KEY = env("SECRET_KEY")
BIN_CHANNEL_ID = int(env("BIN_CHANNEL_ID", "0") or 0)
BASE_URL = (env("BASE_URL") or env("RENDER_EXTERNAL_URL")).rstrip("/")
PORT = int(env("PORT", "10000"))
LINK_TTL_DAYS = int(env("LINK_TTL_DAYS", "0") or 0)
MAX_STREAMS = max(1, int(env("MAX_STREAMS", "3") or 3))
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
    in_memory=True,          # Render free disk is ephemeral; no session file needed
    skip_updates=False,      # don't drop messages sent while the service slept
    sleep_threshold=60,
    max_concurrent_transmissions=4,
    workers=8,
)

stream_slots = asyncio.Semaphore(MAX_STREAMS)
bot_ready = asyncio.Event()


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


@bot.on_message(filters.command(["start", "help"]) & filters.private)
async def start_cmd(_, message: Message):
    await message.reply_text(
        "👋 **Anicore Stream Bot**\n\n"
        "Send or forward me any video / document file and I'll give you:\n"
        "▶️ a **Watch link** with an online video player\n"
        "🔗 a **direct stream link** (works in VLC / MX Player / browsers)\n\n"
        "Commands: /start  /help  /ping  /id",
        quote=True,
    )


@bot.on_message(filters.command("ping") & filters.private)
async def ping_cmd(_, message: Message):
    await message.reply_text("🏓 Pong! Bot and stream server are alive.", quote=True)


@bot.on_message(filters.command("id") & filters.private)
async def id_cmd(_, message: Message):
    await message.reply_text(
        f"Your user ID: `{message.from_user.id}`\nThis chat ID: `{message.chat.id}`",
        quote=True,
    )


@bot.on_message((filters.video | filters.document | filters.animation | filters.audio))
async def media_handler(client: Client, message: Message):
    if not allowed(message):
        await message.reply_text("⛔ You are not allowed to use this bot.", quote=True)
        return
    if not BASE_URL:
        await message.reply_text(
            "⚠️ BASE_URL is not set, so I can't build links yet. "
            "On Render it is picked up automatically after the first deploy; "
            "otherwise set BASE_URL to your public https URL.",
            quote=True,
        )
        return

    media = get_media(message)
    if media is None:
        return
    name = media_name(message, media)
    size = getattr(media, "file_size", 0) or 0

    status = await message.reply_text("⏳ Generating your stream link…", quote=True)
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
    buttons = InlineKeyboardMarkup([
        [InlineKeyboardButton("▶️ Watch Online", url=watch_url)],
        [InlineKeyboardButton("⬇️ Download", url=f"{stream_url}?dl=1")],
    ])
    await status.edit_text(
        f"✅ **{name}**\n"
        f"📦 Size: {human_size(size)}\n\n"
        f"▶️ **Watch:** {watch_url}\n\n"
        f"🔗 **Direct stream:** `{stream_url}`",
        reply_markup=buttons,
        disable_web_page_preview=True,
    )


# ------------------------------------------------------------------------ web
async def fetch_message(token: str):
    parsed = parse_token(token)
    if not parsed:
        raise web.HTTPNotFound(text="Invalid or expired link")
    chat_id, message_id = parsed
    message = await bot.get_messages(chat_id, message_id)
    if message is None or message.empty or get_media(message) is None:
        raise web.HTTPNotFound(text="File not found (it may have been deleted)")
    return message


PLAYER_PAGE = """<!doctype html>
<html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>{title} — Anicore</title>
<style>
  *{{box-sizing:border-box}} body{{margin:0;background:#0b0a2e;color:#fff;
  font-family:system-ui,-apple-system,Segoe UI,Roboto,sans-serif}}
  header{{padding:16px 20px;font-weight:800;letter-spacing:.12em}}
  header .o{{color:#c6f32e}} main{{max-width:960px;margin:0 auto;padding:0 16px 40px}}
  video{{width:100%;border-radius:16px;background:#000;box-shadow:0 20px 60px rgba(0,0,0,.5)}}
  h1{{font-size:20px;word-break:break-all}} .meta{{color:#b9b4ff;font-size:14px}}
  a.btn{{display:inline-block;margin:14px 10px 0 0;padding:11px 18px;border-radius:999px;
  background:#7c5cff;color:#fff;text-decoration:none;font-weight:700}}
  a.btn.alt{{background:transparent;border:1px solid #7c5cff}}
  .note{{color:#8f8ac9;font-size:13px;margin-top:16px;line-height:1.5}}
</style></head><body>
<header>ANIC<span class="o">●</span>RE</header>
<main>
  <video controls autoplay playsinline preload="metadata" src="{stream_url}"></video>
  <h1>{title}</h1>
  <div class="meta">{size}</div>
  <a class="btn" href="{stream_url}?dl=1">⬇ Download</a>
  <a class="btn alt" href="{stream_url}">Direct stream link</a>
  <p class="note">If the video does not play in the browser (common with MKV / HEVC files),
  copy the direct stream link into VLC or MX Player instead.</p>
</main></body></html>"""


async def watch_page(request: web.Request) -> web.Response:
    message = await fetch_message(request.match_info["token"])
    media = get_media(message)
    page = PLAYER_PAGE.format(
        title=html.escape(media_name(message, media)),
        size=human_size(getattr(media, "file_size", 0) or 0),
        stream_url=f"/stream/{request.match_info['token']}",
    )
    return web.Response(text=page, content_type="text/html")


RANGE_RE = re.compile(r"bytes=(\d*)-(\d*)$")


async def stream_file(request: web.Request) -> web.StreamResponse:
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
    disposition = "attachment" if request.query.get("dl") else "inline"
    headers = {
        "Content-Type": mime,
        "Accept-Ranges": "bytes",
        "Content-Disposition": f"{disposition}; filename*=UTF-8''{quote(name)}",
        "Cache-Control": "private, max-age=3600",
    }
    if file_size:
        headers["Content-Length"] = str(length)
    if status == 206:
        headers["Content-Range"] = f"bytes {start}-{end}/{file_size}"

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
        try:
            async for chunk in bot.stream_media(
                    message, offset=chunk_offset, limit=chunk_limit):
                if skip:
                    chunk = chunk[skip:]
                    skip = 0
                if len(chunk) > remaining:
                    chunk = chunk[:remaining]
                remaining -= len(chunk)
                await response.write(chunk)
                if remaining <= 0:
                    break
        except (ConnectionResetError, asyncio.CancelledError):
            log.info("client disconnected during stream")
            raise
        except FloodWait as e:
            log.warning("FloodWait %ss during stream", e.value)
    return response


async def health(_request: web.Request) -> web.Response:
    return web.json_response({"ok": True, "bot": bot_ready.is_set(), "service": "anicore-stream"})


async def index(_request: web.Request) -> web.Response:
    return web.Response(
        text="Anicore Stream Bot is running. Send a video to the Telegram bot to get a watch link.",
        content_type="text/plain",
    )


def build_app() -> web.Application:
    app = web.Application()
    app.router.add_get("/", index)
    app.router.add_get("/health", health)
    app.router.add_get("/watch/{token}", watch_page)
    app.router.add_route("*", "/stream/{token}", stream_file)
    return app


async def main() -> None:
    runner = web.AppRunner(build_app())
    await runner.setup()
    site = web.TCPSite(runner, "0.0.0.0", PORT)
    await site.start()                      # open the port first (Render health check)
    log.info("web server listening on :%s  base_url=%s", PORT, BASE_URL or "(not set)")

    await bot.start()
    bot_ready.set()
    me = await bot.get_me()
    log.info("bot started as @%s", me.username)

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
    asyncio.run(main())
