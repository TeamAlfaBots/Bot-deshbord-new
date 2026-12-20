# Bot Dashboard

Telegram Bot (`aiogram`) + iOS-style Web Dashboard (`FastAPI` + `MongoDB`).

## Environment Variables
Copy `simple.env` to `.env` and fill in:
- `BOT_TOKEN` — Telegram BotFather token
- `ADMIN_USER` — Dashboard login username (default: `admin`)
- `ADMIN_PASS` — Dashboard login password (required, non-empty)
- `MONGO_URI` — MongoDB connection string (required)
- `MONGO_DB` — Database name (default: `tgbot`)
- `STORAGE_DIR` — Local cache directory for avatars, media & stickers (falls back to `DB_PATH` dir)
- `TAG_DELAY` — Delay in seconds between `/tag` messages (default: `3.2`)
- `PING_EVERY` — Keep-alive interval in seconds (default: `600`)

## Run Locally
```bash
pip install -r requirements.txt
uvicorn main:app --host 0.0.0.0 --port 10000
```
