#!/usr/bin/env python3
"""Read-only Telegram interface for the Simple-Hyper console."""

from __future__ import annotations

import json
import os
import ssl
import time
from typing import Any
from urllib.error import URLError
from urllib.request import Request, urlopen


TOKEN = (os.environ.get("TELEGRAM_BOT_TOKEN") or os.environ.get("Telegram_bot", "")).strip()
ALLOWED_CHAT_IDS = {
    item.strip()
    for item in os.environ.get("TELEGRAM_ALLOWED_CHAT_IDS", "").split(",")
    if item.strip()
}
CONSOLE_URL = os.environ.get("SIMPLE_HYPER_CONSOLE_URL", "http://127.0.0.1:8787").rstrip("/")
CONSOLE_TLS_CERT = os.environ.get("SIMPLE_HYPER_TLS_CERT", "")
COMMANDS = {
    "/p0": ("P0 View", "positions"),
    "/p0history": ("最近10笔 P0 触发", "p0_triggers"),
    "/p1": ("P1 View", "withdrawable"),
    "/p2": ("P2 View", "active_orders_by_coin"),
    "/p3": ("P3 View", "p3_queue"),
    "/p4": ("P4 View", "p4_view"),
    "/p4births": ("最近10笔 P4 新出生单", "p4_births"),
    "/p5": ("P5 View", "p5_restructures"),
    "/pnl": ("盈亏统计（最近7天）", "trade_pnl"),
}


def telegram(method: str, payload: dict[str, Any], timeout: float = 40) -> Any:
    request = Request(
        f"https://api.telegram.org/bot{TOKEN}/{method}",
        data=json.dumps(payload).encode("utf-8"),
        headers={"Content-Type": "application/json"},
    )
    with urlopen(request, timeout=timeout) as response:
        result = json.loads(response.read())
    if not result.get("ok"):
        raise RuntimeError("Telegram API returned an error")
    return result.get("result")


def console_view() -> dict[str, Any]:
    request = Request(
        f"{CONSOLE_URL}/api/view",
        data=b"{}",
        headers={"Content-Type": "application/json"},
    )
    ssl_context = ssl.create_default_context(cafile=CONSOLE_TLS_CERT) if CONSOLE_URL.startswith("https://") and CONSOLE_TLS_CERT else None
    with urlopen(request, timeout=320, context=ssl_context) as response:
        result = json.loads(response.read())
    if not result.get("ok"):
        raise RuntimeError("Console read-only query failed")
    return result


def format_value(value: Any) -> str:
    if isinstance(value, list):
        if not value:
            return "（暂无数据）"
        return "\n".join(json.dumps(row, ensure_ascii=False, separators=(",", ":")) for row in value)
    if isinstance(value, dict):
        if "items" in value and isinstance(value["items"], list):
            return format_value(value["items"])
        return "\n".join(f"{key}: {item}" for key, item in value.items())
    return str(value) if value is not None else "暂无数据"


def send(chat_id: int, text: str) -> None:
    # Telegram limits each message to 4096 characters.
    chunks = [text[index:index + 3900] for index in range(0, len(text), 3900)] or [text]
    for chunk in chunks:
        telegram("sendMessage", {"chat_id": chat_id, "text": chunk})


def handle(message: dict[str, Any]) -> None:
    chat_id = message.get("chat", {}).get("id")
    if chat_id is None:
        return
    text = str(message.get("text", "")).strip().split(maxsplit=1)[0].lower()
    if text in ("/start", "/id"):
        send(chat_id, f"Chat ID: {chat_id}\n请将此 ID 加入 TELEGRAM_ALLOWED_CHAT_IDS 后重启机器人。")
        return
    if str(chat_id) not in ALLOWED_CHAT_IDS:
        return
    if text in ("/help", "/start"):
        send(chat_id, "只读模块命令：\n" + "\n".join(COMMANDS))
        return
    if text not in COMMANDS:
        send(chat_id, "未知命令。发送 /help 查看可用模块。")
        return
    title, key = COMMANDS[text]
    try:
        data = console_view()
        send(chat_id, f"{title} · {data.get('updated_at', '')}\n{format_value(data.get(key))}")
    except (OSError, URLError, TimeoutError, ValueError, RuntimeError):
        send(chat_id, f"{title}读取失败，请稍后重试。")


def main() -> None:
    if not TOKEN:
        raise SystemExit("TELEGRAM_BOT_TOKEN is required")
    offset = 0
    while True:
        try:
            updates = telegram("getUpdates", {"offset": offset, "timeout": 25}, timeout=35)
            for update in updates:
                offset = max(offset, int(update["update_id"]) + 1)
                message = update.get("message") or update.get("edited_message")
                if message:
                    handle(message)
        except (OSError, URLError, TimeoutError, ValueError, RuntimeError):
            time.sleep(3)


if __name__ == "__main__":
    main()
