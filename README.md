# YouTube Telegram Downloader Bot (`yt-dlp` + Pyrogram)

FastAPI + Pyrogram Telegram bot powered by `yt-dlp[default]`, `ffmpeg`, and `deno`, supporting up to **2 GB** Telegram uploads, custom YouTube cookies, **parallel download & upload**, **multi-line batches**, **playlist ranges**, and automatic **streamable MP4** conversion.

---

## Features

- **Dynamic Quality & Format Detection:** Inspects all available video streams (`4320p 8K`, `2160p 4K`, `1440p 2K`, `1080p`, `720p`, `480p`, `360p`, `240p`, `144p`) in **MP4** and **WEBM**, plus **MP3 Audio**, showing estimated file sizes on buttons.
- **Always Streamable Video Output (`MP4` + `faststart`):** Any selected video format (including **WEBM / VP9 / VP8**) is automatically remuxed/converted into a faststart `.mp4` (`AAC` audio) and uploaded with `supports_streaming=True` so Telegram always delivers a playable inline video (never a plain document file).
- **Clean Video Captions:** Uploaded Telegram videos and audio include only **Title**, **Quality** (e.g., `480p`, `1080p`, `4K (2160p)`), and exact **File Size** — without extra link or format clutter.
- **Parallel Download & Upload Pipeline (Unlimited Queue):** Runs **2 parallel downloads + 2 parallel uploads** (`MAX_PARALLEL_DOWNLOADS=2`, `MAX_PARALLEL_UPLOADS=2`) in non-blocking background tasks so users can queue **unlimited** links, batches, and playlists without freezing handlers or overflowing disk (`MAX_BUFFERED_DISK_JOBS=4` keeps active temp files bounded). Check live queue state anytime with `/queue`.
- **Direct Quick Flag Mode (`-q`):** Skip quality buttons using flags like `-q 1080p`, `-q 480p webm`, `-q 1080w`, `-q 4k`, or `-q mp3`.
- **Multi-Line Batch Processing:** Send multiple YouTube links in one message (one per line) with individual `-q` flags or a single shared `-q` line.
- **Playlist & Range Support:** Download full playlists or specific index ranges (such as `41-60` or `from 41 to 60`), either interactively with a quality picker or directly with `-q`.
- **Human-Readable Live Progress & Instant Cancel:** Progress cards show clear quality labels (`1080p MP4`, `480p WEBM`, `4K (2160p) MP4`, `MP3 Audio`) alongside a clickable video/playlist title hyperlink and inline **❌ Cancel** buttons (**🛑 Cancel Whole Playlist** / **❌ Cancel Video**) that stop downloads, FFmpeg, or uploads (`stop_transmission`) and clean temp files immediately.
- **Wake-Up "I'm Alive" Telegram Alert:** Automatically notifies your Telegram chat (`OWNER_CHAT_ID` / `/notify on`) the moment the bot connects after waking from sleep or resuming from paused (and supports `/alive` or `/ping` plus authenticated `/wake` pings from the Cloudflare Wake Worker).
- **Disk-Backed Storage (`/app/work`):** Downloads, `yt-dlp` temp chunks, FFmpeg faststart intermediates, and `deno`/`yt-dlp` caches write to `/app/work` (`overlay` disk) instead of RAM-backed `/tmp` (`tmpfs`), keeping 512 MB free-tier containers stable.
- **Health Endpoint (`GET /`):** Reports bot connection state, cookie source, parallel worker limits, and container mount/disk stats on port `8080`, with background `FloodWait` startup retries.

---

## How to Use in Telegram

**Commands:**
- `/start` — Welcome message and quick command shortcuts
- `/help` — Full usage guide covering all flags (`-q`, batches, playlist All/Individual/Full List, ranges, cancel)
- `/info` — Bot & system info (cookie source, delivery mode, parallel capacity, disk free, upload limit)
- `/cookies` — Check active YouTube cookies & live update instructions
- `/clearcookies` — Clear uploaded Telegram/D1 cookie override and revert to host env
- `/queue` (or `/status`) — Live active downloads, uploads, and disk slot counts
- `/alive` (or `/ping`) — Check if bot is awake & ready
- `/notify on` / `/notify off` — Manage automatic wake-up alerts

### 1. Single Video (Interactive Buttons)
Send any YouTube link (standard, Shorts, Live, or `youtu.be`):
```text
https://youtu.be/dQw4w9WgXcQ
```
Bot shows all available resolutions (`4K`, `2K`, `1080p`, `720p`, `480p`, ...) in MP4/WEBM + MP3 Audio with estimated sizes. Pick any option and it downloads and uploads as a streamable video.

### 2. Direct Quality Download (`-q`, No Buttons)
Skip buttons by appending `-q`:
```text
https://youtu.be/dQw4w9WgXcQ -q 480p
https://youtu.be/dQw4w9WgXcQ -q 1080p
https://youtu.be/dQw4w9WgXcQ -q 4k
https://youtu.be/dQw4w9WgXcQ -q mp3
```

### 3. Direct WEBM Stream (Auto-Converted to Streamable MP4)
Force `yt-dlp` to fetch the WEBM stream directly without buttons (uploaded to Telegram as a streamable MP4 video):
```text
https://youtu.be/dQw4w9WgXcQ -q 480p webm
https://youtu.be/dQw4w9WgXcQ -q 1080p webm
https://youtu.be/dQw4w9WgXcQ -q 480w
https://youtu.be/dQw4w9WgXcQ -q 1080w
https://youtu.be/dQw4w9WgXcQ -q 4k webm
https://youtu.be/dQw4w9WgXcQ -q webm
```

### 4. Multi-Line Batch (Multiple Videos in One Message)
Send multiple links together (one video per line) to process them through the parallel download/upload pipeline:

**Option A — Per-line quality:**
```text
https://youtu.be/VIDEO_1 -q 480p webm
https://youtu.be/VIDEO_2 -q 1080p webm
https://youtu.be/VIDEO_3 -q 720p
https://youtu.be/VIDEO_4 -q mp3
```

**Option B — Shared quality for all lines:**
```text
-q 1080p webm
https://youtu.be/VIDEO_1
https://youtu.be/VIDEO_2
https://youtu.be/VIDEO_3
https://youtu.be/VIDEO_4
```

### 5. Playlist & Range Downloads (`41-60` / `from 41 to 60`)
Send a playlist URL (or a `watch?v=...&list=...` link with a range):

**With direct quality & format:**
```text
https://www.youtube.com/playlist?list=PLAYLIST_ID 41-60 -q 1080p webm
https://www.youtube.com/playlist?list=PLAYLIST_ID from 41 to 60 -q 480p
https://www.youtube.com/playlist?list=PLAYLIST_ID -r 41-60 -q 720p
https://www.youtube.com/watch?v=VIDEO_ID&list=PLAYLIST_ID 41 to 60 -q 1080w
```

**Without `-q` (interactive playlist menu — All / Individual / Full Episode List):**
```text
https://www.youtube.com/playlist?list=PLAYLIST_ID
https://www.youtube.com/playlist?list=PLAYLIST_ID 41-60
https://www.youtube.com/playlist?list=PLAYLIST_ID -list
```
Bot extracts items and lets you choose between:
1. **📥 All (One by One):** Pick quality (`4K`, `2K`, `1080p`, `720p`, `480p`, `MP3`) and download/upload all selected videos strictly in order one at a time.
2. **✅ Individual (Pick & Download):** Browse paginated playlist entries (`8 per page`), tap to multi-select **1 or multiple videos** (`⬜` -> `✅` across pages), then tap **`✅ Done`** to check available qualities/formats and start downloading/uploading your selection one by one.
3. **📋 Full Episode List (Titles + Links):** Sends the complete index-numbered list (`1.`, `2.`, ...) with **full YouTube video titles hyperlinked** to each video's URL (chunked safely for long playlists) so you can quickly spot new episodes (also via `-list`).

---

## Project Structure

- `app.py` — FastAPI health server, Pyrogram handlers, batch/playlist/range parsers, parallel download/upload pipeline, clean captions, and startup retry logic
- `downloader.py` — `yt-dlp` format & flat playlist inspection, per-job cookie materialization, download hooks, FFmpeg streamable MP4 conversion (`ensure_streamable_mp4`), and thumbnail scaling
- `main.py` — Uvicorn entrypoint on `0.0.0.0:8080`
- `Dockerfile` — Python `3.11-slim` + `ffmpeg` + `deno` (`denoland/deno:bin`) with `/app/work` disk directories (`TMPDIR`, `XDG_CACHE_HOME`, `DENO_DIR`)
- `requirements.txt` — Python dependencies (`fastapi`, `uvicorn`, `pyrogram`, `tgcrypto`, `httpx`, `python-dotenv`, `yt-dlp[default]`)

---

## Environment Variables (Set in Host Secrets, NEVER in Git)

| Variable | Required | Purpose |
| --- | --- | --- |
| `API_ID` | Yes | Telegram API ID |
| `API_HASH` | Yes | Telegram API Hash |
| `BOT_TOKEN` | Yes | Telegram Bot Token |
| `OWNER_CHAT_ID` | Recommended | Telegram chat ID to receive automatic `"🟢 Bot is Alive & Ready!"` wake-up alerts |
| `WAKE_PING_TOKEN` | Optional | Shared secret header (`X-Wake-Token`) for `POST /wake` pings when the Cloudflare Wake Worker checks an already-running bot |
| `YT_COOKIES_GZ_B64` | Recommended | Gzip + Base64-encoded Netscape `cookie.txt` (compact for 4KB env limits) |
| `YT_COOKIES_B64` | Optional | Base64-encoded `cookie.txt` |
| `YT_COOKIES` | Optional | Raw Netscape cookie text |
| `COOKIES_FILE` | Optional | Path to a local cookie file |
| `MAX_PARALLEL_DOWNLOADS` | Optional | Concurrent `yt-dlp` downloads (default: `2`) |
| `MAX_PARALLEL_UPLOADS` | Optional | Concurrent Telegram uploads (default: `2`) |
| `WORK_DIR` | Optional | Disk workspace directory (default: `./work` -> `/app/work` in Docker) |

---

## Updating YouTube Cookies Live (Telegram Chat) or via Blitz

**Method 1 — Live in Telegram Chat (Instant, No Restart Needed):**
Ensure `OWNER_CHAT_ID` is set in your host environment variables, then send your fresh Netscape **`cookie.txt`** file directly to the bot in Telegram:
- Applied immediately to all subsequent downloads (`telegram/d1`) without restarting the container.
- Automatically synced to **Cloudflare D1** (`/internal/config/yt/cookies`) so it persists across Blitz 30-minute sleeps and rebuilds.
- Use `/cookies` to inspect active status or `/clearcookies` to revert back to `YT_COOKIES_GZ_B64`.

**Method 2 — Blitz Environment Variable:**
Never commit `cookie.txt` to GitHub. To refresh `YT_COOKIES_GZ_B64` from Termux:

```bash
GZB64=$(gzip -c /storage/emulated/0/Download/cookie.txt | base64 | tr -d '\n')
BLITZ_API_KEY="<YOUR_BLITZ_API_KEY>" node ~/.local/bin/blitz env set "Yt tg bot" YT_COOKIES_GZ_B64 "$GZB64"
```

---

## No-Login Wake-Up Solution (Blitz Free + Cloudflare Worker)

On Blitz's free plan:
- After **30 minutes** without HTTP traffic, the app goes into **Sleeping** mode (`waking` gate).
- After prolonged inactivity, Blitz moves it to **Paused** mode (`x-blitz-gate: paused`), where the public Blitz URL shows *"Start it again"* and asks for Blitz Dashboard login.

To wake/resume without logging into the Blitz Dashboard, use a separate **Cloudflare Worker** (`yt-bot-wake`) with secrets stored in Cloudflare (`secret_text` bindings, never in code):
- `BLITZ_API_KEY` — Blitz API key
- `WAKE_SECRET` — Secret URL token verified via SHA-256 + `timingSafeEqual`

Wake URL format (keep `?key=...` private):
```text
https://<your-worker>.workers.dev/?key=<YOUR_WAKE_SECRET>
```
Append `&format=json` for JSON responses.

### Auto-Wake When Sending Telegram Tasks (Webhook + Cloudflare D1 Queue)

Instead of waking the bot manually first, you can set the Telegram Webhook on `@BotFather` token to the Worker so **sending a link or command while Offline automatically starts the bot and runs your task**:

1. While Offline (`sleeping` / `paused`), sending a YouTube URL, `-q` command, playlist, or button tap hits `POST /tg-webhook/yt` on Cloudflare Worker.
2. The Worker stores the update in **Cloudflare D1** (`pending_updates`), immediately notifies you in Telegram (`⏳ Your bot was offline — starting it up now...`), and triggers Blitz wake/resume automatically (including automatic sibling RAM failover if needed).
3. As soon as the Blitz container connects to Telegram (`bot.start()`), `yt-tg-bot` fetches queued updates from `GET /internal/pending/yt`, edits the `⏳` message into `🟢 Bot is Alive & Ready!`, and immediately runs your queued tasks (checking qualities, starting `-q` downloads, etc.) in order.
4. When already Online (`bot_connected: true` and `draining: false`), updates forward straight to `POST /tg-update` with zero delay. Pyrogram MTProto peers/session are synced to D1 (`GET/POST /internal/session/yt`) so **up to 2 GB streaming uploads** stay fast across restarts, with automatic Bot API fallback for files `<= 50 MB` on brand-new chats.

**Additional Blitz environment variables (for Webhook + Auto-Wake mode):**
- `WAKE_WORKER_URL` — Base URL of your Cloudflare Worker (e.g. `https://<your-worker>.workers.dev`)
- `WAKE_PING_TOKEN` — Shared secret header (`X-Wake-Token`) between Worker and `yt-tg-bot`
- `WORKER_BOT_SLUG` — Bot key inside Worker (default: `yt`)

**Additional Cloudflare Worker bindings & secrets:**
- `DB` — Cloudflare **D1 Database** binding (auto-initializes `pending_updates`, `wake_notices`, `wake_locks`, and `bot_sessions` tables)
- `TG_WEBHOOK_SECRET` — Secret token configured in Telegram `setWebhook` (`X-Telegram-Bot-Api-Secret-Token`)
- `TG_BOT_TOKEN_YT` — Telegram Bot API token for the `yt` slug used by the Worker to send/update `⏳ Starting...` notices
- `WAKE_PING_TOKEN` — Matching shared secret for `POST /tg-update` and `GET/POST /internal/*`
