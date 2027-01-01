import hashlib
import hmac
import json
import logging
import os
import re
import sqlite3
import time
from contextlib import asynccontextmanager
from datetime import datetime, timedelta
from typing import Optional
from urllib.parse import urlparse
from zoneinfo import ZoneInfo

import feedparser
import httpx
from apscheduler.schedulers.asyncio import AsyncIOScheduler
from apscheduler.triggers.cron import CronTrigger
from apscheduler.triggers.date import DateTrigger
from apscheduler.triggers.interval import IntervalTrigger
from bs4 import BeautifulSoup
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
RSS_INTERVAL_MIN = max(5, int(os.getenv("RSS_INTERVAL_MINUTES", "15") or "15"))
WATCH_INTERVAL_MIN = max(5, int(os.getenv("WATCH_INTERVAL_MINUTES", "30") or "30"))
MAX_FETCH_BYTES = 2 * 1024 * 1024
USER_AGENT = (
    "Mozilla/5.0 (compatible; PersonalFeedMonitor/1.0; +https://apps.deployvera.com)"
)

_allowed_raw = os.getenv("ALLOWED_CHAT_IDS", "").strip()
ALLOWED_CHAT_IDS: Optional[set[int]] = None
if _allowed_raw:
    ALLOWED_CHAT_IDS = {
        int(item.strip())
        for item in _allowed_raw.split(",")
        if item.strip().lstrip("-").isdigit()
    }

TZ = ZoneInfo(TZ_NAME)
START_TIME = time.time()
scheduler = AsyncIOScheduler(timezone=TZ)
http_client: Optional[httpx.AsyncClient] = None


def is_valid_http_url(url: str) -> bool:
    try:
        parsed = urlparse(url)
        return parsed.scheme in ("http", "https") and bool(parsed.netloc)
    except Exception:
        return False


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
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS rss_feeds (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                chat_id INTEGER NOT NULL,
                url TEXT NOT NULL,
                label TEXT NOT NULL DEFAULT '',
                seen_keys TEXT NOT NULL DEFAULT '[]',
                created_at TEXT NOT NULL
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS web_watches (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                chat_id INTEGER NOT NULL,
                kind TEXT NOT NULL,
                url TEXT NOT NULL,
                selector TEXT NOT NULL DEFAULT '',
                target_price REAL,
                last_hash TEXT NOT NULL DEFAULT '',
                last_price REAL,
                last_preview TEXT NOT NULL DEFAULT '',
                alerted_below INTEGER NOT NULL DEFAULT 0,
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
    await tg_api(
        "sendMessage",
        {"chat_id": chat_id, "text": text[:4000], "disable_web_page_preview": True},
    )


async def fetch_bytes(url: str) -> bytes:
    if http_client is None:
        raise RuntimeError("HTTP client not initialized")
    headers = {"User-Agent": USER_AGENT, "Accept-Language": "en-US,en;q=0.9,zh-CN;q=0.8"}
    async with http_client.stream(
        "GET", url, headers=headers, follow_redirects=True, timeout=15.0
    ) as resp:
        resp.raise_for_status()
        chunks = []
        total = 0
        async for chunk in resp.aiter_bytes():
            total += len(chunk)
            if total > MAX_FETCH_BYTES:
                break
            chunks.append(chunk)
        return b"".join(chunks)


def extract_entry_key(entry: dict) -> str:
    return (
        entry.get("id")
        or entry.get("guid")
        or entry.get("link")
        or entry.get("title")
        or ""
    ).strip()


def extract_page_text(html_bytes: bytes, selector: str = "") -> str:
    soup = BeautifulSoup(html_bytes, "html.parser")
    for tag in soup(["script", "style", "noscript"]):
        tag.decompose()
    if selector:
        nodes = soup.select(selector)
        if not nodes:
            raise ValueError(f"未匹配到 CSS 选择器：{selector}")
        raw = " ".join(node.get_text(" ", strip=True) for node in nodes)
    else:
        raw = soup.get_text(" ", strip=True)
    return re.sub(r"\s+", " ", raw).strip()


def parse_price(text: str) -> Optional[float]:
    cleaned = text.replace("\u00a0", " ")
    # Match numbers like 1,299.99, 1299, 19.9
    m = re.search(r"(?<!\d)(\d{1,3}(?:,\d{3})+|\d+)(?:\.(\d{1,2}))?(?!\d)", cleaned)
    if not m:
        return None
    whole = m.group(1).replace(",", "")
    frac = m.group(2)
    return float(f"{whole}.{frac}" if frac else whole)


def text_hash(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8", errors="ignore")).hexdigest()


async def check_single_rss(row: tuple, notify: bool = True) -> int:
    feed_id, chat_id, url, label, seen_raw = row
    try:
        raw = await fetch_bytes(url)
    except Exception as exc:
        logger.warning("RSS fetch failed for #%s (%s): %s", feed_id, url, exc)
        return 0

    parsed = feedparser.parse(raw)
    entries = parsed.entries or []
    try:
        seen = set(json.loads(seen_raw or "[]"))
    except Exception:
        seen = set()

    new_items = []
    for entry in entries[:30]:
        key = extract_entry_key(entry)
        if not key or key in seen:
            continue
        seen.add(key)
        title = (entry.get("title") or "(无标题)").strip()
        link = (entry.get("link") or url).strip()
        new_items.append((title, link))

    # Keep only the latest 200 keys to keep SQLite tiny
    seen_list = list(seen)[-200:]
    with sqlite3.connect(DB_PATH) as conn:
        conn.execute(
            "UPDATE rss_feeds SET seen_keys = ? WHERE id = ?",
            (json.dumps(seen_list, ensure_ascii=False), feed_id),
        )
        conn.commit()

    if notify and new_items:
        display_name = label or (parsed.feed.get("title") or "").strip() or urlparse(url).netloc
        # Cap at 5 items per push to avoid spam
        lines = [f"📰 RSS 更新 · {display_name}（{len(new_items)} 条新内容）"]
        for title, link in new_items[:5]:
            lines.append(f"• {title}\n{link}")
        if len(new_items) > 5:
            lines.append(f"…其余 {len(new_items) - 5} 条已省略")
        await send_message(chat_id, "\n\n".join(lines))

    return len(new_items)


async def check_all_rss() -> None:
    with sqlite3.connect(DB_PATH) as conn:
        rows = conn.execute(
            "SELECT id, chat_id, url, label, seen_keys FROM rss_feeds"
        ).fetchall()
    for row in rows:
        await check_single_rss(row, notify=True)


async def check_single_watch(row: tuple, notify: bool = True) -> bool:
    (
        watch_id,
        chat_id,
        kind,
        url,
        selector,
        target_price,
        last_hash,
        last_price,
        last_preview,
        alerted_below,
    ) = row
    try:
        html_bytes = await fetch_bytes(url)
        extracted = extract_page_text(html_bytes, selector)
    except Exception as exc:
        logger.warning("Watch check failed for #%s (%s): %s", watch_id, url, exc)
        return False

    preview = extracted[:180]
    digest = text_hash(extracted)

    if kind == "page":
        changed = bool(last_hash) and digest != last_hash
        with sqlite3.connect(DB_PATH) as conn:
            conn.execute(
                "UPDATE web_watches SET last_hash = ?, last_preview = ? WHERE id = ?",
                (digest, preview, watch_id),
            )
            conn.commit()
        if notify and changed:
            sel_note = f"\n选择器：{selector}" if selector else ""
            await send_message(
                chat_id,
                f"🔔 网页有更新 #{watch_id}\n{url}{sel_note}\n\n最新内容预览：\n{preview}",
            )
        return changed

    if kind == "price":
        price = parse_price(extracted)
        if price is None:
            logger.warning("Could not parse price for #%s (%s): %r", watch_id, url, preview)
            return False

        hit_target = (
            target_price is not None and price <= target_price and not bool(alerted_below)
        )
        price_changed = last_price is not None and abs(price - last_price) > 1e-6
        new_alerted = 1 if (target_price is not None and price <= target_price) else 0

        with sqlite3.connect(DB_PATH) as conn:
            conn.execute(
                """
                UPDATE web_watches
                SET last_hash = ?, last_price = ?, last_preview = ?, alerted_below = ?
                WHERE id = ?
                """,
                (digest, price, preview, new_alerted, watch_id),
            )
            conn.commit()

        if notify and (hit_target or price_changed):
            if hit_target:
                header = f"💰 价格已达目标 #{watch_id}！"
            else:
                direction = "下降" if price < (last_price or price) else "上涨"
                header = f"📈 价格{direction} #{watch_id}"
            target_line = f"\n目标价：{target_price:g}" if target_price is not None else ""
            prev_line = f"（原 {last_price:g}）" if last_price is not None and price_changed else ""
            await send_message(
                chat_id,
                f"{header}\n当前价：{price:g}{prev_line}{target_line}\n{url}",
            )
            return True
    return False


async def check_all_watches() -> None:
    with sqlite3.connect(DB_PATH) as conn:
        rows = conn.execute(
            """
            SELECT id, chat_id, kind, url, selector, target_price,
                   last_hash, last_price, last_preview, alerted_below
            FROM web_watches
            """
        ).fetchall()
    for row in rows:
        await check_single_watch(row, notify=True)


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
        "【提醒】\n"
        "/remind <分钟> <内容> — 单次提醒\n"
        "/daily <HH:MM> <内容> — 每日定时提醒\n"
        "/list — 查看提醒  |  /del <ID> — 删除提醒\n\n"
        f"【RSS 聚合（每 {RSS_INTERVAL_MIN} 分钟）】\n"
        "/rss <URL> [备注] — 订阅 RSS/Atom\n"
        "/rsslist — 订阅列表  |  /rssdel <ID> — 退订\n"
        "/rsscheck — 立即检查 RSS\n\n"
        f"【网页 / 价格监控（每 {WATCH_INTERVAL_MIN} 分钟）】\n"
        "/watch <URL> [CSS选择器] — 监控网页改动\n"
        "/price <URL> <CSS选择器> <目标价> — 监控价格\n"
        "/watchlist — 监控列表  |  /watchdel <ID> — 删除\n"
        "/watchcheck — 立即检查网页/价格\n\n"
        "【状态】\n"
        "/ping — 在线检测  |  /status — 运行状态"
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
            rem_count = conn.execute(
                "SELECT COUNT(*) FROM reminders WHERE chat_id = ?", (chat_id,)
            ).fetchone()[0]
            rss_count = conn.execute(
                "SELECT COUNT(*) FROM rss_feeds WHERE chat_id = ?", (chat_id,)
            ).fetchone()[0]
            watch_count = conn.execute(
                "SELECT COUNT(*) FROM web_watches WHERE chat_id = ?", (chat_id,)
            ).fetchone()[0]
        now_str = datetime.now(TZ).strftime("%Y-%m-%d %H:%M:%S")
        await send_message(
            chat_id,
            f"状态：在线\n"
            f"时间（{TZ_NAME}）：{now_str}\n"
            f"运行时长：{hours}h {minutes}m {seconds}s\n"
            f"提醒：{rem_count} 条\n"
            f"RSS 订阅：{rss_count} 个（每 {RSS_INTERVAL_MIN} 分钟）\n"
            f"网页/价格监控：{watch_count} 个（每 {WATCH_INTERVAL_MIN} 分钟）",
        )
        return

    if msg.startswith("/remind"):
        match = re.match(r"^/remind(?:@\w+)?\s+(\d+)\s+(.+)$", msg, re.DOTALL)
        if not match:
            await send_message(chat_id, "用法：/remind <分钟> <内容>\n例：/remind 30 喝水")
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
            await send_message(chat_id, "用法：/daily <HH:MM> <内容>\n例：/daily 09:00 看早报")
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

    # --- RSS commands ---
    if msg.startswith("/rsslist"):
        with sqlite3.connect(DB_PATH) as conn:
            rows = conn.execute(
                "SELECT id, label, url FROM rss_feeds WHERE chat_id = ? ORDER BY id",
                (chat_id,),
            ).fetchall()
        if not rows:
            await send_message(chat_id, "当前没有 RSS 订阅。")
            return
        lines = [f"#{fid} {label or urlparse(url).netloc}\n{url}" for fid, label, url in rows]
        await send_message(chat_id, "\n\n".join(lines))
        return

    if msg.startswith("/rssdel"):
        match = re.match(r"^/rssdel(?:@\w+)?\s+(\d+)$", msg)
        if not match:
            await send_message(chat_id, "用法：/rssdel <ID>")
            return
        fid = int(match.group(1))
        with sqlite3.connect(DB_PATH) as conn:
            cur = conn.execute(
                "DELETE FROM rss_feeds WHERE id = ? AND chat_id = ?", (fid, chat_id)
            )
            conn.commit()
            deleted = cur.rowcount
        await send_message(
            chat_id, f"已退订 RSS #{fid}。" if deleted else f"未找到 RSS #{fid}。"
        )
        return

    if msg.startswith("/rsscheck"):
        with sqlite3.connect(DB_PATH) as conn:
            rows = conn.execute(
                "SELECT id, chat_id, url, label, seen_keys FROM rss_feeds WHERE chat_id = ?",
                (chat_id,),
            ).fetchall()
        if not rows:
            await send_message(chat_id, "当前没有 RSS 订阅。")
            return
        total_new = 0
        for row in rows:
            total_new += await check_single_rss(row, notify=True)
        await send_message(chat_id, f"RSS 检查完成，共发现 {total_new} 条新内容。")
        return

    if msg.startswith("/rss"):
        match = re.match(r"^/rss(?:@\w+)?\s+(\S+)(?:\s+(.+))?$", msg)
        if not match or not is_valid_http_url(match.group(1)):
            await send_message(
                chat_id, "用法：/rss <URL> [备注]\n例：/rss https://github.com/yt-dlp/yt-dlp/releases.atom yt-dlp"
            )
            return
        url = match.group(1).strip()
        label = (match.group(2) or "").strip()
        try:
            raw = await fetch_bytes(url)
            parsed = feedparser.parse(raw)
        except Exception as exc:
            await send_message(chat_id, f"抓取 RSS 失败：{exc}")
            return
        if parsed.bozo and not parsed.entries:
            await send_message(chat_id, "这个地址看起来不是有效的 RSS/Atom 源。")
            return
        seed_keys = [extract_entry_key(e) for e in (parsed.entries or [])[:50] if extract_entry_key(e)]
        final_label = label or (parsed.feed.get("title") or "").strip() or urlparse(url).netloc
        with sqlite3.connect(DB_PATH) as conn:
            cur = conn.execute(
                "INSERT INTO rss_feeds (chat_id, url, label, seen_keys, created_at) VALUES (?, ?, ?, ?, ?)",
                (
                    chat_id,
                    url,
                    final_label,
                    json.dumps(seed_keys, ensure_ascii=False),
                    datetime.now(TZ).isoformat(),
                ),
            )
            fid = cur.lastrowid
            conn.commit()
        await send_message(
            chat_id,
            f"已订阅 RSS #{fid}：{final_label}\n已记录当前 {len(seed_keys)} 条历史内容，之后有新条目每 {RSS_INTERVAL_MIN} 分钟内推送。",
        )
        return

    # --- Webpage & Price Watch commands ---
    if msg.startswith("/watchlist"):
        with sqlite3.connect(DB_PATH) as conn:
            rows = conn.execute(
                """
                SELECT id, kind, url, selector, target_price, last_price
                FROM web_watches WHERE chat_id = ? ORDER BY id
                """,
                (chat_id,),
            ).fetchall()
        if not rows:
            await send_message(chat_id, "当前没有网页或价格监控。")
            return
        lines = []
        for wid, kind, url, selector, target, last_price in rows:
            if kind == "price":
                lines.append(
                    f"#{wid} [价格] 当前 {last_price if last_price is not None else '-'} / 目标 {target:g}\n{url}\n选择器：{selector}"
                )
            else:
                sel = f"\n选择器：{selector}" if selector else ""
                lines.append(f"#{wid} [网页]{sel}\n{url}")
        await send_message(chat_id, "\n\n".join(lines))
        return

    if msg.startswith("/watchdel"):
        match = re.match(r"^/watchdel(?:@\w+)?\s+(\d+)$", msg)
        if not match:
            await send_message(chat_id, "用法：/watchdel <ID>")
            return
        wid = int(match.group(1))
        with sqlite3.connect(DB_PATH) as conn:
            cur = conn.execute(
                "DELETE FROM web_watches WHERE id = ? AND chat_id = ?", (wid, chat_id)
            )
            conn.commit()
            deleted = cur.rowcount
        await send_message(
            chat_id, f"已删除监控 #{wid}。" if deleted else f"未找到监控 #{wid}。"
        )
        return

    if msg.startswith("/watchcheck"):
        with sqlite3.connect(DB_PATH) as conn:
            rows = conn.execute(
                """
                SELECT id, chat_id, kind, url, selector, target_price,
                       last_hash, last_price, last_preview, alerted_below
                FROM web_watches WHERE chat_id = ?
                """,
                (chat_id,),
            ).fetchall()
        if not rows:
            await send_message(chat_id, "当前没有网页或价格监控。")
            return
        changed_count = 0
        for row in rows:
            if await check_single_watch(row, notify=True):
                changed_count += 1
        await send_message(chat_id, f"监控检查完成，{changed_count} 项有变化/触发。")
        return

    if msg.startswith("/watch"):
        match = re.match(r"^/watch(?:@\w+)?\s+(\S+)(?:\s+(.+))?$", msg)
        if not match or not is_valid_http_url(match.group(1)):
            await send_message(
                chat_id,
                "用法：/watch <URL> [CSS选择器]\n例：/watch https://example.com h1",
            )
            return
        url = match.group(1).strip()
        selector = (match.group(2) or "").strip()
        try:
            html_bytes = await fetch_bytes(url)
            extracted = extract_page_text(html_bytes, selector)
        except Exception as exc:
            await send_message(chat_id, f"抓取网页失败：{exc}")
            return
        digest = text_hash(extracted)
        preview = extracted[:180]
        with sqlite3.connect(DB_PATH) as conn:
            cur = conn.execute(
                """
                INSERT INTO web_watches (chat_id, kind, url, selector, last_hash, last_preview, created_at)
                VALUES (?, 'page', ?, ?, ?, ?, ?)
                """,
                (chat_id, url, selector, digest, preview, datetime.now(TZ).isoformat()),
            )
            wid = cur.lastrowid
            conn.commit()
        sel_note = f"\n选择器：{selector}" if selector else "\n范围：整页正文"
        await send_message(
            chat_id,
            f"已添加网页监控 #{wid}{sel_note}\n每 {WATCH_INTERVAL_MIN} 分钟检查一次。\n当前预览：\n{preview}",
        )
        return

    if msg.startswith("/price"):
        match = re.match(r"^/price(?:@\w+)?\s+(\S+)\s+(.+?)\s+(\d+(?:\.\d+)?)$", msg)
        if not match or not is_valid_http_url(match.group(1)):
            await send_message(
                chat_id,
                "用法：/price <URL> <CSS选择器> <目标价>\n例：/price https://example.com/item .price 199",
            )
            return
        url = match.group(1).strip()
        selector = match.group(2).strip()
        target_price = float(match.group(3))
        try:
            html_bytes = await fetch_bytes(url)
            extracted = extract_page_text(html_bytes, selector)
        except Exception as exc:
            await send_message(chat_id, f"抓取价格失败：{exc}")
            return
        current_price = parse_price(extracted)
        if current_price is None:
            await send_message(
                chat_id, f"已抓取到内容，但没解析出数字价格：\n{extracted[:120]}"
            )
            return
        digest = text_hash(extracted)
        alerted = 1 if current_price <= target_price else 0
        with sqlite3.connect(DB_PATH) as conn:
            cur = conn.execute(
                """
                INSERT INTO web_watches (
                    chat_id, kind, url, selector, target_price,
                    last_hash, last_price, last_preview, alerted_below, created_at
                )
                VALUES (?, 'price', ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    chat_id,
                    url,
                    selector,
                    target_price,
                    digest,
                    current_price,
                    extracted[:180],
                    alerted,
                    datetime.now(TZ).isoformat(),
                ),
            )
            wid = cur.lastrowid
            conn.commit()
        note = "（当前已低于或等于目标价）" if alerted else ""
        await send_message(
            chat_id,
            f"已添加价格监控 #{wid}{note}\n当前价：{current_price:g}\n目标价：{target_price:g}\n每 {WATCH_INTERVAL_MIN} 分钟检查一次。",
        )
        return

    await send_message(chat_id, f"收到：{msg}\n\n发送 /help 查看所有命令。")


@asynccontextmanager
async def lifespan(_app: FastAPI):
    global http_client
    init_db()
    http_client = httpx.AsyncClient()
    scheduler.start()
    load_saved_reminders()

    scheduler.add_job(
        check_all_rss,
        trigger=IntervalTrigger(minutes=RSS_INTERVAL_MIN, timezone=TZ),
        id="rss-monitor",
        replace_existing=True,
    )
    scheduler.add_job(
        check_all_watches,
        trigger=IntervalTrigger(minutes=WATCH_INTERVAL_MIN, timezone=TZ),
        id="watch-monitor",
        replace_existing=True,
    )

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
        reminders = conn.execute("SELECT COUNT(*) FROM reminders").fetchone()[0]
        rss_feeds = conn.execute("SELECT COUNT(*) FROM rss_feeds").fetchone()[0]
        watches = conn.execute("SELECT COUNT(*) FROM web_watches").fetchone()[0]
    return {
        "ok": True,
        "timezone": TZ_NAME,
        "uptime_seconds": int(time.time() - START_TIME),
        "reminders": reminders,
        "rss_feeds": rss_feeds,
        "watches": watches,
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
