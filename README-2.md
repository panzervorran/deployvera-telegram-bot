# DeployVera Telegram Bot

Lightweight Telegram Webhook bot with scheduled reminders, RSS feed monitoring, webpage change detection, and price alerts — built for DeployVera's Free plan (single container, no WebSocket, low RAM).

## Commands

### Reminders & Status
- `/start`, `/help` — Show command menu
- `/ping` — Quick liveness check
- `/status` — Show uptime, server time, reminders, RSS feeds, and watch counts
- `/remind <minutes> <text>` — One-time reminder (e.g. `/remind 30 Take a break`)
- `/daily <HH:MM> <text>` — Daily reminder in `TIMEZONE` (default `Asia/Shanghai`)
- `/list` — List active reminders
- `/del <id>` — Delete a reminder

### RSS Monitoring
- `/rss <url> [label]` — Subscribe to an RSS/Atom feed (seeds existing items so you only get new posts)
- `/rsslist` — List RSS subscriptions
- `/rssdel <id>` — Delete an RSS subscription
- `/rsscheck` — Run an immediate RSS check

### Webpage & Price Monitoring
- `/watch <url> [css_selector]` — Alert when page (or selected element) text changes
- `/price <url> <css_selector> <target_price>` — Alert when extracted price reaches/drops below target or changes
- `/watchlist` — List webpage & price monitors
- `/watchdel <id>` — Delete a monitor
- `/watchcheck` — Run an immediate webpage/price check

## Environment Variables

| Variable | Required | Description |
| --- | --- | --- |
| `TELEGRAM_BOT_TOKEN` | Yes | Bot token from `@BotFather` |
| `BASE_URL` | Recommended | Public HTTPS URL to auto-register Telegram webhook on startup |
| `WEBHOOK_SECRET` | Recommended | Secret token sent in `X-Telegram-Bot-Api-Secret-Token` |
| `ALLOWED_CHAT_IDS` | Optional | Comma-separated Telegram chat IDs allowed to use the bot |
| `TIMEZONE` | Optional | IANA timezone (default: `Asia/Shanghai`) |
| `RSS_INTERVAL_MINUTES` | Optional | RSS polling interval in minutes (default: `15`) |
| `WATCH_INTERVAL_MINUTES` | Optional | Webpage/price check interval in minutes (default: `30`) |
| `DB_PATH` | Optional | SQLite path (default: `/tmp/reminders.db`) |
| `PORT` | Optional | HTTP port (default: `8000`) |
