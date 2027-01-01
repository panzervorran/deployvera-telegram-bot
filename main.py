import hmac
import logging
import os
import re
import sqlite3
import time
from contextlib import asynccontextmanager
from datetime import datetime, timedelta
from typing import Optional
from zoneinfo import ZoneInfo

import httpx
from apscheduler.schedulers.asyncio import AsyncIOScheduler
from apscheduler.triggers.cron import CronTrigger
from apscheduler.triggers.date import DateTrigger
from fastapi import FastAPI, Header, HTTPException, Request

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)
logger = logging.getLogger("telegram-bot")

BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
WEBHOOK_SECRET = os.getenv("WEBHOOK_SECRET", "").strip()
BASE_URL = os.getenv("BASE_URL", "").strip().rstrip("/")
WEBHOOK_URL = os.getenv("WEBHOOK_URL", "").strip() or (
    f"{BASE_URL}/webhook" if BASE_URL else ""
)
TZ_NAME = os.getenv("TIMEZONE", "Asia/Shanghai").strip() or "Asia/Shanghai"
DB_PATH = os.getenv("DB_PATH", "/tmp/reminders.db").strip() or "/tmp/reminders.db"

_allowed_raw = os.getenv("ALLOWED_CHAT_IDS", "").strip()
ALLOWED_CHAT_IDS: Optional[set[int]] = None
if _allowed_raw:
    ALLOWED_CHAT_IDS = {
        int(item.strip()) for item in _allowed_raw.split(",") if item.strip().lstrip("-").isdigit()
    }

TZ = ZoneInfo(TZ_NAME)
START_TIME = time.time()
scheduler = AsyncIOScheduler(timezone=TZ)
http_client: Optional[httpx.AsyncClient] = None


def init_db() -> None:
    os.makedirs(os.path.dirname(DB_PATH) or ".", exist_ok=True)
    with sqlite3.connect(DB_PATH) as conn:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS reminders (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                chat_id INTEGER NOT NULL,
                kind TEXT NOT NULL,
                spec TEXT NOT NULL,
                text TEXT NOT NULL,
                created_at TEXT NOT NULL
            )
            """
        )
        conn.commit()


async def tg_api(method: str, payload: dict) -> dict:
    if not BOT_TOKEN or http_client is None:
        logger.warning("Skipping Telegram API call %s: BOT_TOKEN or client missing", method)
        return {"ok": False}
    url = f"https://api.telegram.org/bot{BOT_TOKEN}/{method}"
    try:
        resp = await http_client.post(url, json=payload, timeout=15.0)
        data = resp.json()
        if not data.get("ok"):
            logger.error("Telegram API %s error: %s", method, data)
        return data
    except Exception as exc:
        logger.exception("Telegram API %s failed: %s", method, exc)
        return {"ok": False}


async def send_message(chat_id: int, text: str) -> None:
    await tg_api("sendMessage", {"chat_id": chat_id, "text": text})


async def fire_one_time_reminder(reminder_id: int, chat_id: int, text: str) -> None:
    await send_message(chat_id, f"⏰ 提醒：{text}")
    with sqlite3.connect(DB_PATH) as conn:
        conn.execute("DELETE FROM reminders WHERE id = ?", (reminder_id,))
        conn.commit()


async def fire_daily_reminder(chat_id: int, text: str) -> None:
    await send_message(chat_id, f"🔁 每日提醒：{text}")


def schedule_reminder_row(row: tuple) -> bool:
    reminder_id, chat_id, kind, spec, text = row
    job_id = f"reminder-{reminder_id}"
    if kind == "once":
        run_at = datetime.fromisoformat(spec)
        if run_at.tzinfo is None:
            run_at = run_at.replace(tzinfo=TZ)
        if run_at <= datetime.now(TZ):
            return False
        scheduler.add_job(
            fire_one_time_reminder,
            trigger=DateTrigger(run_date=run_at, timezone=TZ),
            args=[reminder_id, chat_id, text],
            id=job_id,
            replace_existing=True,
        )
        return True
    if kind == "daily":
        hour_str, minute_str = spec.split(":")
        scheduler.add_job(
            fire_daily_reminder,
            trigger=CronTrigger(hour=int(hour_str), minute=int(minute_str), timezone=TZ),
            args=[chat_id, text],
            id=job_id,
            replace_existing=True,
        )
        return True
    return False


def load_saved_reminders() -> None:
    with sqlite3.connect(DB_PATH) as conn:
        rows = conn.execute(
            "SELECT id, chat_id, kind, spec, text FROM reminders"
        ).fetchall()
        expired_ids = []
        for row in rows:
            if not schedule_reminder_row(row):
                expired_ids.append(row[0])
        if expired_ids:
            conn.executemany(
                "DELETE FROM reminders WHERE id = ?",
                [(rid,) for rid in expired_ids],
            )
            conn.commit()


def format_help() -> str:
    return (
        "可用命令：\n"
        "/ping — 检测在线状态\n"
        "/status — 查看运行时间与提醒数量\n"
        "/remind <分钟> <内容> — 一次性提醒（例：/remind 30 喝水）\n"
        "/daily <HH:MM> <内容> — 每日定时提醒（例：/daily 09:00 看早报）\n"
        "/list — 查看当前提醒\n"
        "/del <ID> — 删除提醒"
    )


async def handle_message(chat_id: int, text: str) -> None:
    if ALLOWED_CHAT_IDS is not None and chat_id not in ALLOWED_CHAT_IDS:
        await send_message(chat_id, "未授权的会话。")
        return

    msg = text.strip()
    if not msg:
        return

    if msg.startswith("/start") or msg.startswith("/help"):
        await send_message(chat_id, f"机器人已就绪。\n\n{format_help()}")
        return

    if msg.startswith("/ping"):
        await send_message(chat_id, "pong")
        return

    if msg.startswith("/status"):
        uptime = int(time.time() - START_TIME)
        hours, rem = divmod(uptime, 3600)
        minutes, seconds = divmod(rem, 60)
        with sqlite3.connect(DB_PATH) as conn:
            count = conn.execute(
                "SELECT COUNT(*) FROM reminders WHERE chat_id = ?", (chat_id,)
            ).fetchone()[0]
        now_str = datetime.now(TZ).strftime("%Y-%m-%d %H:%M:%S")
        await send_message(
            chat_id,
            f"状态：在线\n"
            f"时间（{TZ_NAME}）：{now_str}\n"
            f"运行时长：{hours}h {minutes}m {seconds}s\n"
            f"当前提醒：{count} 条",
        )
        return

    if msg.startswith("/remind"):
        match = re.match(r"^/remind(?:@\w+)?\s+(\d+)\s+(.+)$", msg, re.DOTALL)
        if not match:
            await send_message(chat_id, "用法：/remind <分钟> <内容>\n例如：/remind 30 喝水")
            return
        minutes = int(match.group(1))
        content = match.group(2).strip()
        if minutes < 1 or minutes > 60 * 24 * 365:
            await send_message(chat_id, "分钟数需在 1 到 525600 之间。")
            return
        run_at = datetime.now(TZ) + timedelta(minutes=minutes)
        with sqlite3.connect(DB_PATH) as conn:
            cur = conn.execute(
                "INSERT INTO reminders (chat_id, kind, spec, text, created_at) VALUES (?, ?, ?, ?, ?)",
                (chat_id, "once", run_at.isoformat(), content, datetime.now(TZ).isoformat()),
            )
            rid = cur.lastrowid
            conn.commit()
        schedule_reminder_row((rid, chat_id, "once", run_at.isoformat(), content))
        await send_message(
            chat_id,
            f"已设提醒 #{rid}：{run_at.strftime('%Y-%m-%d %H:%M')}（{TZ_NAME}）\n内容：{content}",
        )
        return

    if msg.startswith("/daily"):
        match = re.match(r"^/daily(?:@\w+)?\s+(\d{1,2}):(\d{2})\s+(.+)$", msg, re.DOTALL)
        if not match:
            await send_message(chat_id, "用法：/daily <HH:MM> <内容>\n例如：/daily 09:00 看早报")
            return
        hour, minute = int(match.group(1)), int(match.group(2))
        content = match.group(3).strip()
        if not (0 <= hour <= 23 and 0 <= minute <= 59):
            await send_message(chat_id, "时间格式不正确，请用 00:00 到 23:59。")
            return
        spec = f"{hour:02d}:{minute:02d}"
        with sqlite3.connect(DB_PATH) as conn:
            cur = conn.execute(
                "INSERT INTO reminders (chat_id, kind, spec, text, created_at) VALUES (?, ?, ?, ?, ?)",
                (chat_id, "daily", spec, content, datetime.now(TZ).isoformat()),
            )
            rid = cur.lastrowid
            conn.commit()
        schedule_reminder_row((rid, chat_id, "daily", spec, content))
        await send_message(
            chat_id,
            f"已设每日提醒 #{rid}：每天 {spec}（{TZ_NAME}）\n内容：{content}",
        )
        return

    if msg.startswith("/list"):
        with sqlite3.connect(DB_PATH) as conn:
            rows = conn.execute(
                "SELECT id, kind, spec, text FROM reminders WHERE chat_id = ? ORDER BY id",
                (chat_id,),
            ).fetchall()
        if not rows:
            await send_message(chat_id, "当前没有提醒。")
            return
        lines = []
        for rid, kind, spec, content in rows:
            if kind == "once":
                when = datetime.fromisoformat(spec).strftime("%m-%d %H:%M")
                lines.append(f"#{rid} [单次 {when}] {content}")
            else:
                lines.append(f"#{rid} [每天 {spec}] {content}")
        await send_message(chat_id, "\n".join(lines))
        return

    if msg.startswith("/del"):
        match = re.match(r"^/del(?:@\w+)?\s+(\d+)$", msg)
        if not match:
            await send_message(chat_id, "用法：/del <ID>")
            return
        rid = int(match.group(1))
        with sqlite3.connect(DB_PATH) as conn:
            cur = conn.execute(
                "DELETE FROM reminders WHERE id = ? AND chat_id = ?", (rid, chat_id)
            )
            conn.commit()
            deleted = cur.rowcount
        if deleted:
            job = scheduler.get_job(f"reminder-{rid}")
            if job:
                job.remove()
            await send_message(chat_id, f"已删除提醒 #{rid}。")
        else:
            await send_message(chat_id, f"未找到提醒 #{rid}。")
        return

    await send_message(chat_id, f"收到：{msg}\n\n发送 /help 查看提醒命令。")


@asynccontextmanager
async def lifespan(_app: FastAPI):
    global http_client
    init_db()
    http_client = httpx.AsyncClient()
    scheduler.start()
    load_saved_reminders()

    if BOT_TOKEN and WEBHOOK_URL:
        payload = {"url": WEBHOOK_URL}
        if WEBHOOK_SECRET:
            payload["secret_token"] = WEBHOOK_SECRET
        result = await tg_api("setWebhook", payload)
        logger.info("setWebhook result: %s", result)

    yield

    scheduler.shutdown(wait=False)
    if http_client is not None:
        await http_client.aclose()


app = FastAPI(title="DeployVera Telegram Bot", lifespan=lifespan)


@app.get("/")
@app.get("/health")
async def health():
    with sqlite3.connect(DB_PATH) as conn:
        total = conn.execute("SELECT COUNT(*) FROM reminders").fetchone()[0]
    return {
        "ok": True,
        "timezone": TZ_NAME,
        "uptime_seconds": int(time.time() - START_TIME),
        "reminders": total,
    }


@app.post("/webhook")
async def webhook(
    request: Request,
    x_telegram_bot_api_secret_token: Optional[str] = Header(default=None),
):
    if WEBHOOK_SECRET:
        if not x_telegram_bot_api_secret_token or not hmac.compare_digest(
            x_telegram_bot_api_secret_token, WEBHOOK_SECRET
        ):
            raise HTTPException(status_code=403, detail="Invalid secret token")

    update = await request.json()
    message = update.get("message") or update.get("edited_message")
    if isinstance(message, dict):
        chat = message.get("chat") or {}
        chat_id = chat.get("id")
        text = message.get("text")
        if chat_id is not None and isinstance(text, str):
            await handle_message(int(chat_id), text)

    return {"ok": True}
