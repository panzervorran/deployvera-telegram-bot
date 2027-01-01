# DeployVera Telegram Bot

Lightweight Telegram Webhook bot with scheduled reminders built for DeployVera's Free plan (single container, no WebSocket needed, low memory footprint).

## Commands

- `/start` — Show welcome message and available commands
- `/help` — Show command usage
- `/ping` — Quick liveness check
- `/status` — Show uptime, server time, and active reminder count
- `/remind <minutes> <text>` — Schedule a one-time reminder (e.g. `/remind 30 Take a break`)
- `/daily <HH:MM> <text>` — Schedule a daily reminder in `TIMEZONE` (default `Asia/Shanghai`)
- `/list` — List active reminders
- `/del <id>` — Delete a reminder by ID

## Environment Variables

| Variable | Required | Description |
| --- | --- | --- |
| `TELEGRAM_BOT_TOKEN` | Yes | Bot token from `@BotFather` |
| `BASE_URL` | Recommended | Public HTTPS URL (e.g. `https://your-app.apps.deployvera.com`) to auto-register the webhook on startup |
| `WEBHOOK_SECRET` | Recommended | Secret token sent in `X-Telegram-Bot-Api-Secret-Token` |
| `ALLOWED_CHAT_IDS` | Optional | Comma-separated chat IDs allowed to use the bot |
| `TIMEZONE` | Optional | IANA timezone for `/daily` and timestamps (default: `Asia/Shanghai`) |
| `PORT` | Optional | HTTP port (default: `8000`) |
| `DB_PATH` | Optional | SQLite path for storing reminders (default: `/tmp/reminders.db`) |
