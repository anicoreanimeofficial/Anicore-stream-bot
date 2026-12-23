# Anicore Stream Bot 🎬

Telegram stream bot built with **Kurigram** (Pyrogram fork) + **aiohttp**, in a
single Python process, ready for **Render free Web Service**.

Send the bot a video/document → it stores a copy in your bin channel and replies with:

- ▶️ **Watch link** — custom Anicore player (`/watch/<token>`, Core Orbit theme,
  custom controls, speed / PiP / fullscreen, thumbnail poster)
- 🧩 **Embed code** — an `<iframe>` snippet to put the player on your website
  (`/watch/<token>?embed=1` fills the frame)
- ⬇️ **Download link** (`/stream/<token>?dl=1`)

Links are HMAC-signed with `SECRET_KEY`, so nobody can guess file IDs.

**Website-only playback** (`EMBED_ONLY=1`, the default): the player and stream
only load when embedded in an allowed website host (`ALLOWED_EMBED_HOSTS`) or
requested by the player page itself. Opening a watch/stream link directly, or
hotlinking it from another site, shows a "Watch on Anicore" page instead.
Set `EMBED_ONLY=0` to allow direct links again (e.g. for VLC / MX Player).

**Speed:** `kuricrypt` (fast Telegram crypto) + `uvloop` are installed from
`requirements.txt`, Telegram message lookups are cached across the browser's
many Range requests, and chunks are prefetched ahead of the viewer.

## 1. Get your keys

| What | Where |
|---|---|
| `API_ID`, `API_HASH` | https://my.telegram.org → *API development tools* |
| `BOT_TOKEN` | [@BotFather](https://t.me/BotFather) → `/newbot` |
| `BIN_CHANNEL_ID` | Create a **private channel**, add your bot as **admin**, forward any message from it to [@userinfobot](https://t.me/userinfobot) → ID looks like `-1001234567890` |
| `SECRET_KEY` | Any long random string |

## 2. Deploy on Render (free)

1. Push this folder to a GitHub repo.
2. Render Dashboard → **New → Blueprint** → pick the repo (`render.yaml` does the rest),
   **or** New → Web Service with:
   - Runtime: **Python 3**
   - Build command: `pip install -r requirements.txt`
   - Start command: `python main.py`
   - Instance type: **Free**
   - Health check path: `/health`
3. Add the environment variables from the table above.
   `BASE_URL` is **not** needed on Render — the app reads `RENDER_EXTERNAL_URL` automatically.
4. Deploy, wait for **Live**, then send your bot a video. 🎉

## 3. Run locally

```bash
cp .env.example .env   # fill it in, and set BASE_URL=http://localhost:10000
pip install -r requirements.txt
set -a; source .env; set +a
python main.py
```

## Environment variables

| Variable | Required | Notes |
|---|---|---|
| `API_ID` / `API_HASH` / `BOT_TOKEN` | ✅ | Telegram credentials |
| `SECRET_KEY` | ✅ | Signs links; changing it invalidates old links |
| `BIN_CHANNEL_ID` | Recommended | Without it, links point at the original chat and break if the message is deleted |
| `BASE_URL` | On non-Render hosts | Public https URL, no trailing slash |
| `ALLOWED_USER_IDS` | – | Comma-separated user IDs; empty = everyone can use the bot |
| `LINK_TTL_DAYS` | – | `0` (default) = links never expire |
| `WEBSITE_URL` | Recommended | Your Anicore website URL (blocked-page button, `/website`) |
| `EMBED_ONLY` | – | `1` (default) = website-only playback, `0` = direct links allowed |
| `ALLOWED_EMBED_HOSTS` | – | Hostnames allowed to embed the player (default `muse.ai,anicoreanimes.online,www.anicoreanimes.online`) |
| `MAX_STREAMS` | – | Parallel streams (default `8`) |
| `PORT` | – | Set by Render automatically |

## ⚠️ Render free tier — read this

- The service **sleeps after ~15 minutes** without web traffic. While asleep the bot is
  offline; the first watch-link visit (or any web request) wakes it in ~30–60 s, and
  Telegram messages sent meanwhile are picked up on wake.
- 512 MB RAM / shared CPU: fine for a few viewers, not for heavy public traffic.
  Streaming is chunked (1 MiB) and never loads a whole file into memory.
- Browser playback depends on the file: **MP4 (H.264/AAC)** plays everywhere;
  **MKV / HEVC** often won't play in browsers — upload an MP4 (H.264/AAC) version.

## Bot commands

`/start` `/help` — how to use · `/website` — open Anicore · `/ping` — alive check ·
`/id` — your user/chat IDs

Commands are **registered automatically on every startup** (`set_bot_commands`),
so they appear in Telegram's `/` menu with no BotFather setup.
