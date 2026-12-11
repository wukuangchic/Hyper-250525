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
PAGE_SIZE = 20
FIELD_LABELS = {
    "coin": "币种", "direction_label": "方向", "direction": "方向", "leverage": "杠杆",
    "entry_price": "开仓价", "mid_price": "中间价", "liquidation_price": "强平价",
    "pnl": "盈亏", "panic_ratio": "panic_ratio", "time": "时间", "side": "方向",
    "action": "动作", "price": "价格", "size": "数量", "result": "结果",
    "raw_deficit": "Raw deficit", "position_value": "仓位价值", "active_add_value": "增仓挂单",
    "active_reduce_value": "减仓挂单", "net_value": "合计差值", "seq": "Seq", "leg": "Leg",
    "iteration": "Iter", "source": "入队原因", "status": "状态", "value": "价值",
    "economic_chain_id": "经济链", "chainPnl": "链盈亏", "net_filled_size": "净成交量",
    "cumulative_cash_flow": "累计现金流", "cumulative_fees": "累计手续费",
    "debt_transfer_net": "债务转移净额", "p3_queue_seq": "P3 Seq", "mid": "中间价",
    "buy_ref": "买单", "buy_price": "买单价格", "buy_size": "买单数量", "buy_chain": "买单链",
    "sell_ref": "卖单", "sell_price": "卖单价格", "sell_size": "卖单数量", "sell_chain": "卖单链",
    "source_spread": "原价差", "repriced_spread": "重排价差", "debt_transfer": "债务转移",
    "trade_pnl": "交易PnL", "opening_size": "期初仓位", "opening_px": "期初估值价",
    "cash_flow": "净资金流", "fees": "手续费", "valuation_px": "估值价", "days": "天数",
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


def display_row(row: dict[str, Any], fields: tuple[str, ...]) -> str:
    return "\n".join(f"{FIELD_LABELS.get(key, key)}：{row.get(key, '-')}" for key in fields if key in row)


def format_module(key: str, data: dict[str, Any], page: int) -> str:
    value = data.get(key)
    if key == "withdrawable":
        return f"可提取：{value if value is not None else '暂不可用'} USDC\nRaw deficit：{data.get('raw_deficit', '-')}"
    if key == "positions":
        fields = ("coin", "direction_label", "leverage", "entry_price", "mid_price", "liquidation_price", "pnl", "panic_ratio")
    elif key == "p0_triggers":
        fields = ("time", "coin", "side", "action", "price", "size", "panic_ratio", "result")
    elif key == "p4_view":
        fields = ("coin", "position_value", "active_add_value", "active_reduce_value", "net_value")
    elif key == "p4_births":
        fields = ("time", "coin", "side", "price", "size", "p3_queue_seq", "economic_chain_id", "status")
    elif key == "p5_restructures":
        rows = value if isinstance(value, list) else []
        start = (page - 1) * PAGE_SIZE
        selected = rows[start:start + PAGE_SIZE]
        fields = ("time", "coin", "mid", "buy_ref", "buy_price", "sell_ref", "sell_price", "source_spread", "repriced_spread", "debt_transfer")
        if not selected:
            return f"处理记录共 {len(rows)} 对。第 {page} 页没有数据。"
        text = f"最近处理 {len(rows)} 对 · 第 {page}/{(len(rows) + PAGE_SIZE - 1) // PAGE_SIZE} 页，每页 {PAGE_SIZE} 对\n\n"
        return text + "\n\n".join(display_row(row, fields) for row in selected)
    elif key == "trade_pnl":
        rows = value.get("rows", []) if isinstance(value, dict) else []
        fields = ("coin", "trade_pnl", "pnl", "fees", "days")
        summary = f"区间：最近7天 · 成交 {value.get('fill_count', 0)} 笔 · 合计盈亏 {value.get('total_pnl', '-')} USDC"
        return summary + ("\n\n" + "\n\n".join(display_row(row, fields) for row in rows) if rows else "\n期间暂无可统计成交。")
    elif key == "p3_queue":
        rows = value if isinstance(value, list) else []
        start = (page - 1) * PAGE_SIZE
        selected = rows[start:start + PAGE_SIZE]
        if not selected:
            return f"队列共 {len(rows)} 条。第 {page} 页没有数据。"
        fields = ("seq", "coin", "side", "price", "size", "leg", "iteration", "source", "chainPnl")
        text = f"队列共 {len(rows)} 条 · 第 {page}/{(len(rows) + PAGE_SIZE - 1) // PAGE_SIZE} 页，每页 {PAGE_SIZE} 条\n\n"
        return text + "\n\n".join(display_row(row, fields) for row in selected)
    elif key == "active_orders_by_coin":
        groups = value if isinstance(value, list) else []
        sections = []
        for group in groups:
            orders = group.get("orders", [])
            if not orders and not group.get("has_position"):
                continue
            title = f"{group.get('coin', '-')} · 中间价 {group.get('mid_price', '-')}"
            overview = f"仓位价值 {group.get('position_value', '-')} · 减仓差价 {group.get('base_reduce_spread', '-')} · 加仓差价 {group.get('dynamic_add_spread', '-')}"
            lines = [f"{order.get('direction', '-')} {order.get('size', '-')} @ {order.get('price', '-')} · {('减仓' if order.get('reduce_only') else '增仓')} · 链 {order.get('economic_chain_id', '-')} · leg {order.get('leg', '-')} · iter {order.get('iteration', '-')}" for order in orders]
            sections.append(title + "\n" + overview + ("\n" + "\n".join(lines) if lines else "\n当前无活跃委托"))
        return "\n\n".join(sections) if sections else "当前没有活跃委托。"
    elif not isinstance(value, list):
        return format_value(value)
    rows = value
    if not rows:
        return "暂无数据。"
    return "\n\n".join(display_row(row, fields) for row in rows)


def send(chat_id: int, text: str) -> None:
    # Telegram limits each message to 4096 characters.
    chunks = [text[index:index + 3900] for index in range(0, len(text), 3900)] or [text]
    for chunk in chunks:
        telegram("sendMessage", {"chat_id": chat_id, "text": chunk})


def handle(message: dict[str, Any]) -> None:
    chat_id = message.get("chat", {}).get("id")
    if chat_id is None:
        return
    parts = str(message.get("text", "")).strip().split()
    text = parts[0].lower() if parts else ""
    if text in ("/start", "/id"):
        send(chat_id, f"Chat ID: {chat_id}\n请将此 ID 加入 TELEGRAM_ALLOWED_CHAT_IDS 后重启机器人。")
        return
    if str(chat_id) not in ALLOWED_CHAT_IDS:
        return
    if text in ("/help", "/start"):
        send(chat_id, "只读模块命令：\n" + "\n".join(COMMANDS) + "\n\nP3/P5 可加页码，例如 /p3 2")
        return
    if text not in COMMANDS:
        send(chat_id, "未知命令。发送 /help 查看可用模块。")
        return
    title, key = COMMANDS[text]
    page = 1
    if key in ("p3_queue", "p5_restructures") and len(parts) > 1:
        try:
            page = max(1, int(parts[1]))
        except ValueError:
            send(chat_id, "页码请填写正整数，例如 /p3 2")
            return
    try:
        data = console_view()
        send(chat_id, f"{title} · 更新于 {data.get('updated_at', '')}\n\n{format_module(key, data, page)}")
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
