#!/usr/bin/env python3
"""Minimal mobile web command console for the local Hyperliquid order helper."""

from __future__ import annotations

import argparse
import json
import os
import re
import shlex
import socket
import sqlite3
import ssl
import subprocess
import sys
import time
from contextlib import closing
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import BoundedSemaphore, Lock
from typing import Any
from urllib.parse import urlparse
from urllib.request import Request, urlopen

from simple_hyper.order_specs import coin_dex
from simple_hyper.p0_pool import pool_view


PROJECT_DIR = Path(__file__).resolve().parent
DEFAULT_RUNTIME_DIR = Path("/var/lib/simple-hyper")
RUNTIME_DIR = Path(
    os.environ.get(
        "SIMPLE_HYPER_STATE_DIR",
        str(DEFAULT_RUNTIME_DIR if DEFAULT_RUNTIME_DIR.is_dir() and os.access(DEFAULT_RUNTIME_DIR, os.W_OK) else PROJECT_DIR),
    )
)


P11_VIEW_PAIR_LIMIT = 50


def load_recent_p11_pairs(limit: int = P11_VIEW_PAIR_LIMIT, runtime_dir: Path | None = None) -> list[dict[str, Any]]:
    """Read recent P11 births, including the unsynced tail of the action audit."""
    root = runtime_dir or RUNTIME_DIR
    if limit <= 0:
        return []
    events: dict[tuple, dict[str, Any]] = {}

    def add(event: Any) -> bool:
        if not isinstance(event, dict) or event.get("action") != "grid_p11_pair_enqueued":
            return False
        orders = event.get("orders")
        if not isinstance(orders, list):
            return False
        sides = {o["side"]: o for o in orders if isinstance(o, dict) and o.get("side") in ("buy", "sell")}
        if "buy" not in sides or "sell" not in sides:
            return False
        try:
            ts = int(event["ts"])
            timestamp = ts * 1000
        except (KeyError, TypeError, ValueError, OverflowError, OSError):
            return False
        key = (str(event.get("coin")), str(sides["buy"].get("economic_chain_id")),
               str(sides["sell"].get("economic_chain_id")))
        events[key] = {"time": timestamp,
                       "coin": str(event.get("coin") or "-"),
                       "buy_price": str(sides["buy"].get("price", "-")),
                       "buy_size": str(sides["buy"].get("size", "-")),
                       "buy_seq": str(sides["buy"].get("p3_queue_seq", "-")),
                       "sell_price": str(sides["sell"].get("price", "-")),
                       "sell_size": str(sides["sell"].get("size", "-")),
                       "sell_seq": str(sides["sell"].get("p3_queue_seq", "-")),
                       "_ts": ts, "_seq": int(sides["buy"].get("p3_queue_seq") or 0)
                       if str(sides["buy"].get("p3_queue_seq") or "").isdigit() else 0}
        return True

    ledger = root / "grid-economic-ledger.sqlite3"
    if ledger.is_file():
        try:
            with closing(sqlite3.connect(ledger.resolve().as_uri() + "?mode=ro", uri=True)) as db:
                for (payload,) in db.execute(
                    "SELECT payload_json FROM actions WHERE action='grid_p11_pair_enqueued' "
                    "ORDER BY ts DESC, source_offset DESC LIMIT ?", (limit,)
                ):
                    try:
                        add(json.loads(payload))
                    except (ValueError, TypeError, OverflowError, OSError):
                        continue
        except sqlite3.Error:
            pass
    # Read backwards in chunks so a console refresh never scans the full log.
    audit = root / "logs" / "trail-action-audit.jsonl"
    try:
        with audit.open("rb") as handle:
            handle.seek(0, os.SEEK_END)
            position = handle.tell()
            scan_floor = max(0, position - 8 * 1024 * 1024)
            carry = b""
            found = 0
            while position > scan_floor and found < limit:
                count = min(position - scan_floor, 65536)
                position -= count
                handle.seek(position)
                chunk = handle.read(count) + carry
                lines = chunk.split(b"\n")
                carry = lines.pop(0) if position else b""
                for line in reversed(lines):
                    if b'"grid_p11_pair_enqueued"' not in line:
                        continue
                    try:
                        if add(json.loads(line)):
                            found += 1
                    except (ValueError, TypeError, OverflowError, OSError):
                        continue
    except OSError:
        pass
    result = sorted(events.values(), key=lambda item: (item["_ts"], item["_seq"]), reverse=True)[:limit]
    for item in result:
        item.pop("_ts")
        item.pop("_seq")
    return result


ICON_FILES = {
    "/apple-touch-icon.png": PROJECT_DIR / "simple-hyper-icon-180.png",
    "/apple-touch-icon-180.png": PROJECT_DIR / "simple-hyper-icon-180.png",
    "/apple-touch-icon-precomposed.png": PROJECT_DIR / "simple-hyper-icon-180.png",
    "/apple-touch-icon-120x120.png": PROJECT_DIR / "simple-hyper-icon-180.png",
    "/apple-touch-icon-152x152.png": PROJECT_DIR / "simple-hyper-icon-180.png",
    "/apple-touch-icon-167x167.png": PROJECT_DIR / "simple-hyper-icon-180.png",
    "/apple-touch-icon-180x180.png": PROJECT_DIR / "simple-hyper-icon-180.png",
    "/icon.png": PROJECT_DIR / "simple-hyper-icon-192.png",
    "/icon-192.png": PROJECT_DIR / "simple-hyper-icon-192.png",
    "/icon-512.png": PROJECT_DIR / "simple-hyper-icon-512.png",
    "/favicon.ico": PROJECT_DIR / "simple-hyper-icon-192.png",
}
TLS_CERT = os.environ.get("SIMPLE_HYPER_TLS_CERT", "")
TLS_KEY = os.environ.get("SIMPLE_HYPER_TLS_KEY", "")
COMMAND_TIMEOUT = float(os.environ.get("SIMPLE_HYPER_COMMAND_TIMEOUT", "300"))
CONNECTION_READ_TIMEOUT = float(os.environ.get("SIMPLE_HYPER_CONNECTION_READ_TIMEOUT", "15"))
MAX_CONCURRENT_COMMANDS = int(os.environ.get("SIMPLE_HYPER_MAX_CONCURRENT_COMMANDS", "2"))
MAX_CONNECTIONS = int(os.environ.get("SIMPLE_HYPER_MAX_CONNECTIONS", "32"))
if CONNECTION_READ_TIMEOUT <= 0:
    raise ValueError("SIMPLE_HYPER_CONNECTION_READ_TIMEOUT must be greater than zero")
if MAX_CONCURRENT_COMMANDS <= 0:
    raise ValueError("SIMPLE_HYPER_MAX_CONCURRENT_COMMANDS must be greater than zero")
if MAX_CONNECTIONS <= 0:
    raise ValueError("SIMPLE_HYPER_MAX_CONNECTIONS must be greater than zero")
COMMAND_SLOTS = BoundedSemaphore(MAX_CONCURRENT_COMMANDS)
MAX_COMMAND_LENGTH = int(os.environ.get("SIMPLE_HYPER_MAX_COMMAND_LENGTH", "240"))
COMMAND_HISTORY_LIMIT = int(os.environ.get("SIMPLE_HYPER_COMMAND_HISTORY_LIMIT", "30"))
COMMAND_HISTORY_PATH = Path(os.environ.get("SIMPLE_HYPER_COMMAND_HISTORY", str(RUNTIME_DIR / "command_history.json")))
COMMAND_HISTORY_LOCK = Lock()
ADDRESS_RE = re.compile(r"^0x[a-fA-F0-9]{40}$")
SECRET_RE = re.compile(r"^0x[a-fA-F0-9]{64}$")


INDEX_HTML = r"""<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1, viewport-fit=cover">
  <meta name="theme-color" content="#f6f2ea">
  <meta name="apple-mobile-web-app-capable" content="yes">
  <meta name="apple-mobile-web-app-title" content="Simple-Hyper">
  <meta name="apple-mobile-web-app-status-bar-style" content="default">
  <meta name="mobile-web-app-capable" content="yes">
  <meta name="application-name" content="Simple-Hyper">
  <title>Simple-Hyper</title>
  <link rel="manifest" href="/manifest.webmanifest">
  <link rel="icon" href="/icon-192.png" sizes="192x192" type="image/png">
  <link rel="apple-touch-icon" href="/apple-touch-icon.png">
  <link rel="apple-touch-icon" sizes="180x180" href="/apple-touch-icon-180.png">
  <style>
    :root {
      color-scheme: light;
      --bg: #f6f2ea;
      --panel: #fffdf8;
      --ink: #151515;
      --muted: #675f55;
      --line: #d8cfc2;
      --accent: #245f73;
      --accent-2: #137547;
      --terminal: #151310;
      --terminal-ink: #f6efe5;
    }

    * {
      box-sizing: border-box;
    }

    html,
    body {
      margin: 0;
      min-height: 100%;
      background: var(--bg);
      color: var(--ink);
      font-family: -apple-system, BlinkMacSystemFont, "SF Pro Text", "Segoe UI", sans-serif;
      letter-spacing: 0;
    }

    body {
      padding: env(safe-area-inset-top) 0 env(safe-area-inset-bottom);
    }

    button,
    input,
    select {
      font: inherit;
    }

    .shell {
      width: min(100%, 720px);
      margin: 0 auto;
      padding: 18px 12px 28px;
    }

    .content-grid {
      display: grid;
      grid-template-columns: 1fr;
      gap: 10px;
      align-items: start;
    }

    .header-block {
      grid-column: 1 / -1;
    }

    .auth-block,
    .verified-block,
    .command-block,
    .footer-block,
    .output-block {
      min-width: 0;
    }

    header {
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 12px;
      margin-bottom: 12px;
    }

    .header-actions {
      display: flex;
      align-items: center;
      gap: 8px;
    }

    h1 {
      margin: 0;
      font-size: 24px;
      line-height: 1.12;
      font-weight: 760;
    }

    .status {
      min-width: 72px;
      border: 1px solid var(--line);
      border-radius: 999px;
      padding: 7px 10px;
      color: var(--muted);
      background: rgba(255, 255, 255, 0.58);
      text-align: center;
      font-size: 13px;
      white-space: nowrap;
    }

    .status.ready {
      color: var(--accent-2);
      border-color: rgba(19, 117, 71, 0.28);
      background: rgba(19, 117, 71, 0.08);
    }

    .button-link {
      min-height: 34px;
      border: 1px solid var(--line);
      border-radius: 7px;
      padding: 7px 10px;
      color: var(--accent);
      background: #fff;
      font-size: 12px;
      font-weight: 760;
      text-decoration: none;
      white-space: nowrap;
    }

    .panel {
      padding: 12px;
      border: 1px solid var(--line);
      border-radius: 8px;
      background: var(--panel);
    }

    .hidden {
      display: none;
    }

    .field {
      display: grid;
      gap: 6px;
      margin-bottom: 10px;
    }

    label {
      color: var(--muted);
      font-size: 12px;
      font-weight: 660;
    }

    input,
    select {
      width: 100%;
      min-height: 44px;
      border: 1px solid var(--line);
      border-radius: 7px;
      padding: 10px 11px;
      background: #fff;
      color: var(--ink);
      outline: none;
    }

    input:focus {
      border-color: var(--accent);
      box-shadow: 0 0 0 3px rgba(36, 95, 115, 0.14);
    }

    .credential-proxy {
      position: absolute;
      left: -9999px;
      width: 1px;
      height: 1px;
      opacity: 0;
      pointer-events: none;
    }

    .buttons {
      display: flex;
      gap: 10px;
      margin-top: 6px;
    }

    .history {
      display: flex;
      flex-wrap: wrap;
      gap: 6px;
      margin-top: 10px;
    }

    .history.hidden {
      display: none;
    }

    .verified-row {
      display: grid;
      grid-template-columns: 1fr auto;
      gap: 10px;
      align-items: start;
    }

    .verify-copy {
      margin: 0 0 8px;
      color: var(--accent-2);
      font-size: 13px;
      font-weight: 720;
    }

    button {
      min-height: 46px;
      border: 1px solid transparent;
      border-radius: 7px;
      padding: 10px 12px;
      font-weight: 760;
      color: #fff;
      background: var(--accent);
      white-space: nowrap;
    }

    button.small {
      min-height: 36px;
      padding: 7px 10px;
      font-size: 12px;
    }

    button.flex {
      flex: 1 1 auto;
    }

    button.narrow {
      flex: 0 0 86px;
    }

    button.secondary {
      color: var(--accent);
      border-color: var(--line);
      background: #fff;
    }

    button.history-item {
      min-height: 32px;
      padding: 6px 8px;
      font-size: 12px;
      font-weight: 700;
      color: var(--accent);
      border-color: var(--line);
      background: #fff;
      max-width: 100%;
      overflow: hidden;
      text-overflow: ellipsis;
    }

    button:disabled {
      opacity: 0.52;
    }

    button:active {
      transform: translateY(1px);
    }

    .output {
      min-height: 260px;
      max-height: 54vh;
      overflow: auto;
      -webkit-overflow-scrolling: touch;
      margin: 0;
      border: 1px solid #27231f;
      border-radius: 8px;
      padding: 12px;
      background: var(--terminal);
      color: var(--terminal-ink);
      font-family: "SF Mono", Menlo, Consolas, monospace;
      font-size: 12px;
      line-height: 1.55;
      white-space: pre;
      overflow-wrap: normal;
      word-break: normal;
    }

    .footer {
      margin-top: 14px;
      text-align: center;
      font-size: 13px;
    }

    .footer a {
      color: var(--accent);
      font-weight: 720;
      text-decoration: none;
    }

    @media (max-width: 520px) {
      h1 {
        font-size: 22px;
      }

      .buttons {
        grid-template-columns: 1fr;
      }

      .verified-row {
        grid-template-columns: 1fr auto;
      }

      .output-panel {
        padding: 8px;
      }

      .output {
        min-height: 340px;
        max-height: 58vh;
        padding: 10px;
        font-size: 10px;
        line-height: 1.5;
      }
    }

    @media (orientation: landscape) and (min-width: 720px) {
      .shell {
        width: min(100%, 1320px);
        padding-inline: 18px;
      }

      .content-grid {
        grid-template-columns: minmax(360px, 0.95fr) minmax(520px, 1.25fr);
        grid-template-areas:
          "header header"
          "auth output"
          "verified output"
          "command output"
          "footer output";
        gap: 12px;
      }

      .header-block {
        grid-area: header;
      }

      .auth-block {
        grid-area: auth;
      }

      .verified-block {
        grid-area: verified;
      }

      .command-block {
        grid-area: command;
      }

      .output-block {
        grid-area: output;
        position: sticky;
        top: 12px;
        align-self: start;
      }

      .footer-block {
        grid-area: footer;
      }

      .output {
        min-height: calc(100vh - 94px);
        max-height: calc(100vh - 94px);
      }
    }
  </style>
</head>
<body>
  <main class="shell content-grid">
    <header class="header-block">
      <h1>Simple-Hyper</h1>
      <div class="header-actions">
        <a class="button-link" href="/grid">Grid</a>
        <div id="status" class="status">Not verified</div>
      </div>
    </header>

    <form id="authPanel" class="panel auth-block" method="post" action="/api/run" autocomplete="off">
      <p class="verify-copy">Using the wallet and private key saved on this server.</p>
      <div class="buttons">
        <button id="verify" type="submit">Verify</button>
      </div>
    </form>

    <section id="verifiedPanel" class="panel verified-block hidden">
      <div class="verified-row">
        <div>
          <p class="verify-copy">Verification successful.</p>
          <button id="query" style="width: 100%;">Query Account</button>
        </div>
        <button id="reverify" class="secondary small">Re-verify</button>
      </div>
    </section>

    <section class="panel command-block">
      <div class="field">
        <label for="command">Command</label>
        <input id="command" autocomplete="off" autocapitalize="none" spellcheck="false" placeholder="BTC buy 10 --dry-run">
      </div>
      <div class="buttons">
        <button id="clear" class="secondary small narrow">Clear</button>
        <button id="submit" class="flex">Run</button>
      </div>
      <div id="history" class="history hidden"></div>
    </section>

    <section class="panel output-panel output-block">
      <pre id="output" class="output">Ready.</pre>
    </section>

    <footer class="footer footer-block">
      <a href="/grid">Grid Detail</a> · <a href="/readme">README</a>
    </footer>
  </main>

  <script>
    const $ = (id) => document.getElementById(id);
    const state = {
      verified: false,
      command_history: [],
      command_history_index: -1,
      command_history_draft: "",
    };

    const COMMAND_HISTORY_LIMIT = 30;

    function setStatus(text, ready = false) {
      $("status").textContent = text;
      $("status").classList.toggle("ready", ready);
    }

    function setOutput(text) {
      $("output").textContent = text || "";
      $("output").scrollTop = 0;
    }

    function normalizeHistoryCommand(command) {
      return String(command || "").trim();
    }

    function applyHistory(items) {
      if (!Array.isArray(items)) {
        state.command_history = [];
        renderHistory();
        return;
      }
      state.command_history = items.map((item) => normalizeHistoryCommand(item)).filter(Boolean).slice(0, COMMAND_HISTORY_LIMIT);
      renderHistory();
    }

    async function loadHistory() {
      try {
        const response = await fetch("/api/history", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: "{}",
        });
        const data = await response.json().catch(() => ({}));
        if (!response.ok || data.ok === false) throw new Error(data.error || `HTTP ${response.status}`);
        applyHistory(data.history);
      } catch {
        applyHistory([]);
      }
    }

    async function saveHistory(command) {
      try {
        const response = await fetch("/api/history", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ command }),
        });
        const data = await response.json().catch(() => ({}));
        if (!response.ok || data.ok === false) throw new Error(data.error || `HTTP ${response.status}`);
        applyHistory(data.history);
      } catch {
        // Keep the optimistic in-page history if the history endpoint is briefly unavailable.
      }
    }

    function resetHistory() {
      state.command_history_index = -1;
      state.command_history_draft = "";
      state.command_history = [];
      renderHistory();
    }

    function renderHistory() {
      const history = $("history");
      if (!state.command_history.length) {
        history.innerHTML = "";
        history.classList.add("hidden");
        return;
      }
      history.classList.remove("hidden");
      history.replaceChildren();
      const sortedHistory = [...state.command_history]
        .slice(0, COMMAND_HISTORY_LIMIT)
        .sort((left, right) => left.localeCompare(right, undefined, { sensitivity: "base" }));
      for (const command of sortedHistory) {
        const button = document.createElement("button");
        button.type = "button";
        button.className = "history-item";
        button.dataset.command = command;
        button.title = command;
        button.textContent = command;
        history.appendChild(button);
      }
    }

    function pushHistory(command) {
      const normalized = normalizeHistoryCommand(command);
      if (!normalized) return;
      const existing = state.command_history.indexOf(normalized);
      if (existing === 0) {
        state.command_history_index = -1;
        state.command_history_draft = "";
        saveHistory(normalized);
        renderHistory();
        return;
      }
      if (existing > 0) {
        state.command_history.splice(existing, 1);
      }
      state.command_history.unshift(normalized);
      if (state.command_history.length > COMMAND_HISTORY_LIMIT) {
        state.command_history.length = COMMAND_HISTORY_LIMIT;
      }
      state.command_history_index = -1;
      state.command_history_draft = "";
      saveHistory(normalized);
      renderHistory();
    }

    function recallHistory(direction) {
      if (!state.command_history.length) return;
      const input = $("command");
      if (state.command_history_index === -1) {
        state.command_history_draft = input.value;
      }
      if (direction < 0) {
        state.command_history_index = Math.min(state.command_history_index + 1, state.command_history.length - 1);
      } else {
        state.command_history_index = Math.max(state.command_history_index - 1, -1);
      }
      if (state.command_history_index === -1) {
        input.value = state.command_history_draft;
        return;
      }
      input.value = state.command_history[state.command_history_index];
      input.setSelectionRange(input.value.length, input.value.length);
    }

    function credentials() {
      return {};
    }

    function setBusy(busy) {
      $("submit").disabled = busy;
      $("verify").disabled = busy;
      $("query").disabled = busy;
      $("reverify").disabled = busy;
      if (busy) {
        setStatus("Running", false);
      } else {
        setStatus(state.verified ? "Verified" : "Not verified", state.verified);
      }
    }

    function syncAuth() {
      $("authPanel").classList.toggle("hidden", state.verified);
      $("verifiedPanel").classList.toggle("hidden", !state.verified);
      setStatus(state.verified ? "Verified" : "Not verified", state.verified);
    }

    async function apiRun(command) {
      const response = await fetch("/api/run", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ ...credentials(), command }),
      });
      const data = await response.json().catch(() => ({}));
      if (!response.ok || data.ok === false) {
        throw new Error(data.error || `HTTP ${response.status}`);
      }
      return data;
    }

    async function apiVerify() {
      const response = await fetch("/api/verify", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: "{}",
      });
      const data = await response.json().catch(() => ({}));
      if (!response.ok || data.ok === false) {
        throw new Error(data.error || `HTTP ${response.status}`);
      }
      return data;
    }

    function renderRun(data) {
      const shownCommand = data.command ? `$ ${data.command}\n\n` : "";
      const elapsed = data.elapsed_ms === undefined ? "" : `\n\n[${data.elapsed_ms} ms]`;
      setOutput(`${shownCommand}${data.output || ""}${elapsed}`);
    }

    function isReadOnlyCommand(command) {
      if (command === "query") return true;
      if (!command.includes(" ") && command.length > 0) return true;
      return command.includes("--dry-run");
    }

    async function run(command) {
      if (!state.verified) {
        setOutput("Verify your wallet first.");
        return;
      }
      const normalized = normalizeHistoryCommand(command);
      if (normalized) {
        pushHistory(normalized);
      }
      try {
        setBusy(true);
        renderRun(await apiRun(normalized));
      } catch (error) {
        setOutput(`error: ${error.message}`);
      } finally {
        setBusy(false);
      }
    }

    async function executeCommand(command) {
      const normalized = normalizeHistoryCommand(command);
      if (!normalized) return;
      if (!isReadOnlyCommand(normalized)) {
        if (!confirm("This command may submit a real action. Continue?")) return;
      }
      await run(normalized);
    }

    async function verify() {
      try {
        setBusy(true);
        await apiVerify();
        state.verified = true;
        syncAuth();
        await loadHistory();
        setOutput("Verified. Ready.");
      } catch (error) {
        state.verified = false;
        syncAuth();
        setOutput(`Verification failed.\n\n${error.message}`);
      } finally {
        setBusy(false);
      }
    }

    function reverify() {
      state.verified = false;
      syncAuth();
      resetHistory();
      setOutput("Ready.");
    }

    function clearCommand() {
      const input = $("command");
      input.value = "";
      state.command_history_index = -1;
      state.command_history_draft = "";
      input.focus();
      input.setSelectionRange(0, 0);
    }

    $("authPanel").addEventListener("submit", (event) => {
      event.preventDefault();
      verify();
    });
    $("reverify").addEventListener("click", reverify);
    $("clear").addEventListener("click", clearCommand);
    $("history").addEventListener("click", (event) => {
      const target = event.target;
      if (!(target instanceof HTMLButtonElement)) return;
      const command = normalizeHistoryCommand(target.dataset.command);
      if (!command) return;
      const input = $("command");
      input.value = command;
      state.command_history_index = -1;
      state.command_history_draft = "";
      executeCommand(command);
    });
    $("submit").addEventListener("click", () => executeCommand($("command").value));
    $("query").addEventListener("click", () => run("query"));
    $("command").addEventListener("keydown", (event) => {
      if (event.key === "ArrowUp") {
        event.preventDefault();
        recallHistory(-1);
        return;
      }
      if (event.key === "ArrowDown") {
        event.preventDefault();
        recallHistory(1);
        return;
      }
      if (event.key === "Enter") {
        $("submit").click();
      }
    });

    syncAuth();
    renderHistory();
  </script>
</body>
</html>
"""


GRID_HTML = r"""<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1, viewport-fit=cover">
  <meta name="theme-color" content="#eef1ed">
  <meta name="apple-mobile-web-app-capable" content="yes">
  <meta name="apple-mobile-web-app-title" content="Grid Detail">
  <title>Simple-Hyper Grid Detail</title>
  <link rel="icon" href="/icon-192.png" sizes="192x192" type="image/png">
  <link rel="apple-touch-icon" href="/apple-touch-icon.png">
  <style>
    :root {
      color-scheme: light;
      --bg: #eef1ed;
      --panel: #fffdf9;
      --ink: #141716;
      --muted: #5e6761;
      --line: #cbd4cc;
      --accent: #235c67;
      --buy: #126b47;
      --sell: #9f3333;
      --warn: #9a6a18;
      --terminal: #141716;
      --terminal-ink: #f4f0e8;
    }

    * {
      box-sizing: border-box;
    }

    html,
    body {
      margin: 0;
      min-height: 100%;
      background: var(--bg);
      color: var(--ink);
      font-family: -apple-system, BlinkMacSystemFont, "SF Pro Text", "Segoe UI", sans-serif;
      letter-spacing: 0;
    }

    body {
      padding: env(safe-area-inset-top) 0 env(safe-area-inset-bottom);
    }

    button,
    input {
      font: inherit;
    }

    .shell {
      width: min(100%, 1240px);
      margin: 0 auto;
      padding: 18px 12px 28px;
    }

    header {
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 12px;
      margin-bottom: 12px;
    }

    h1 {
      margin: 0;
      font-size: 23px;
      line-height: 1.12;
      font-weight: 780;
    }

    a {
      color: var(--accent);
      font-weight: 740;
      text-decoration: none;
    }

    .status {
      min-width: 78px;
      border: 1px solid var(--line);
      border-radius: 999px;
      padding: 7px 10px;
      color: var(--muted);
      background: rgba(255, 255, 255, 0.72);
      text-align: center;
      font-size: 13px;
      white-space: nowrap;
    }

    .status.ready {
      color: var(--buy);
      border-color: rgba(18, 107, 71, 0.28);
      background: rgba(18, 107, 71, 0.08);
    }

    .grid-layout {
      display: grid;
      grid-template-columns: 1fr;
      gap: 10px;
      align-items: start;
    }

    .panel {
      border: 1px solid var(--line);
      border-radius: 8px;
      background: var(--panel);
      padding: 12px;
      min-width: 0;
    }

    .toolbar {
      display: grid;
      grid-template-columns: 1fr;
      gap: 10px;
    }

    .field {
      display: grid;
      gap: 6px;
    }

    label {
      color: var(--muted);
      font-size: 12px;
      font-weight: 680;
    }

    input {
      width: 100%;
      min-height: 44px;
      border: 1px solid var(--line);
      border-radius: 7px;
      padding: 10px 11px;
      background: #fff;
      color: var(--ink);
      outline: none;
    }

    input:focus,
    select:focus {
      border-color: var(--accent);
      box-shadow: 0 0 0 3px rgba(35, 92, 103, 0.13);
    }

    .credential-proxy {
      position: absolute;
      left: -9999px;
      width: 1px;
      height: 1px;
      opacity: 0;
      pointer-events: none;
    }

    .actions {
      display: flex;
      gap: 8px;
      align-items: end;
    }

    button {
      min-height: 44px;
      border: 1px solid transparent;
      border-radius: 7px;
      padding: 10px 12px;
      font-weight: 760;
      color: #fff;
      background: var(--accent);
      white-space: nowrap;
    }

    button.secondary {
      color: var(--accent);
      border-color: var(--line);
      background: #fff;
    }

    button.full {
      width: 100%;
    }

    button:disabled {
      opacity: 0.52;
    }

    button:active {
      transform: translateY(1px);
    }

    .summary {
      display: grid;
      grid-template-columns: repeat(auto-fit, minmax(132px, 1fr));
      gap: 8px;
    }

    .active-list {
      display: grid;
      gap: 8px;
    }

    .grid-card {
      width: 100%;
      min-height: 0;
      border: 1px solid var(--line);
      border-radius: 8px;
      padding: 10px;
      color: var(--ink);
      background: #fff;
      text-align: left;
      white-space: normal;
    }

    .grid-card.selected {
      border-color: rgba(35, 92, 103, 0.54);
      box-shadow: 0 0 0 3px rgba(35, 92, 103, 0.11);
    }

    .grid-card-main {
      display: flex;
      justify-content: space-between;
      gap: 8px;
      align-items: baseline;
      font-weight: 780;
    }

    .grid-card-meta {
      display: grid;
      grid-template-columns: repeat(2, minmax(0, 1fr));
      gap: 5px 10px;
      margin-top: 8px;
      color: var(--muted);
      font-size: 12px;
      line-height: 1.25;
    }

    .metric {
      border: 1px solid var(--line);
      border-radius: 8px;
      background: #fff;
      padding: 9px;
      min-height: 72px;
    }

    .metric .label {
      color: var(--muted);
      font-size: 11px;
      font-weight: 720;
      text-transform: uppercase;
    }

    .metric .value {
      margin-top: 6px;
      overflow-wrap: anywhere;
      font-size: 14px;
      font-weight: 760;
      line-height: 1.25;
    }

    .section-title {
      margin: 0 0 10px;
      font-size: 14px;
      font-weight: 780;
    }

    .table-wrap {
      overflow: auto;
      -webkit-overflow-scrolling: touch;
    }

    table {
      width: 100%;
      border-collapse: collapse;
      min-width: 860px;
      font-size: 12px;
    }

    th,
    td {
      border-bottom: 1px solid var(--line);
      padding: 8px 7px;
      text-align: left;
      white-space: nowrap;
    }

    th {
      position: sticky;
      top: 0;
      z-index: 1;
      color: var(--muted);
      background: var(--panel);
      font-size: 11px;
      font-weight: 780;
    }

    td.price,
    td.value,
    td.size {
      font-variant-numeric: tabular-nums;
    }

    tr.mid td {
      color: var(--warn);
      background: rgba(154, 106, 24, 0.09);
      font-weight: 760;
    }

    .side-buy {
      color: var(--buy);
      font-weight: 760;
    }

    .side-sell {
      color: var(--sell);
      font-weight: 760;
    }

    .raw {
      min-height: 240px;
      max-height: 62vh;
      overflow: auto;
      -webkit-overflow-scrolling: touch;
      margin: 0;
      border: 1px solid #242723;
      border-radius: 8px;
      padding: 12px;
      background: var(--terminal);
      color: var(--terminal-ink);
      font-family: "SF Mono", Menlo, Consolas, monospace;
      font-size: 11px;
      line-height: 1.52;
      white-space: pre;
    }

    .empty {
      color: var(--muted);
      font-size: 13px;
    }

    @media (min-width: 900px) {
      .grid-layout {
        grid-template-columns: minmax(320px, 0.8fr) minmax(560px, 1.2fr);
        grid-template-areas:
          "controls active"
          "summary summary"
          "raw orders";
      }

      .controls-panel {
        grid-area: controls;
      }

      .active-panel {
        grid-area: active;
      }

      .summary-panel {
        grid-area: summary;
      }

      .orders-panel {
        grid-area: orders;
      }

      .raw-panel {
        grid-area: raw;
        position: sticky;
        top: 12px;
      }
    }

    @media (max-width: 560px) {
      .shell {
        padding-inline: 10px;
      }

      h1 {
        font-size: 21px;
      }

      .actions {
        display: grid;
        grid-template-columns: 1fr 1fr;
      }

      .raw {
        font-size: 10px;
      }
    }
  </style>
</head>
<body>
  <main class="shell">
    <header>
      <h1>Grid Detail</h1>
      <div id="status" class="status">Ready</div>
    </header>

    <div class="grid-layout">
      <section class="panel controls-panel">
        <form id="gridForm" class="toolbar" autocomplete="off">
          <div class="field">
            <label for="coin">Coin</label>
            <input id="coin" autocomplete="off" autocapitalize="characters" spellcheck="false" placeholder="BTC" value="BTC">
          </div>
          <div class="actions">
            <button id="refresh" type="submit">Load Active</button>
            <button id="detailRefresh" type="button" class="secondary">Detail</button>
            <button id="clear" type="button" class="secondary">Clear</button>
          </div>
        </form>
      </section>

      <section class="panel active-panel">
        <h2 class="section-title">Active Grids</h2>
        <div id="activeGrids" class="active-list">
          <div class="empty">Load active grids to pick a coin.</div>
        </div>
      </section>

      <section class="panel summary-panel">
        <h2 class="section-title">Summary</h2>
        <div id="summary" class="summary">
          <div class="empty">Run a grid query to show current config, risk, spacing, position, and live oid counts.</div>
        </div>
      </section>

      <section class="panel orders-panel">
        <h2 class="section-title">Grid Orders</h2>
        <div id="orders" class="table-wrap">
          <div class="empty">No grid orders loaded.</div>
        </div>
      </section>

      <section class="panel raw-panel">
        <h2 class="section-title">Raw Output</h2>
        <pre id="raw" class="raw">Ready.</pre>
      </section>
    </div>

    <p class="empty" style="text-align:center; margin: 14px 0 0;"><a href="/">Main console</a> · <a href="/readme">README</a></p>
  </main>

  <script>
    const $ = (id) => document.getElementById(id);
    const state = {
      active_grids: [],
      selected_grid: null,
    };

    function setStatus(text, ready = false) {
      $("status").textContent = text;
      $("status").classList.toggle("ready", ready);
    }

    function credentials() {
      return {};
    }

    function setBusy(busy) {
      $("refresh").disabled = busy;
      $("detailRefresh").disabled = busy;
      $("clear").disabled = busy;
      setStatus(busy ? "Loading" : "Ready", !busy);
    }

    function normalizeCoin(value) {
      return String(value || "").trim().toUpperCase();
    }

    async function apiGrid() {
      const response = await fetch("/api/grid", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ ...credentials(), coin: normalizeCoin($("coin").value) }),
      });
      const data = await response.json().catch(() => ({}));
      if (!response.ok || data.ok === false) {
        throw new Error(data.error || `HTTP ${response.status}`);
      }
      return data;
    }

    async function apiGrids() {
      const response = await fetch("/api/grids", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(credentials()),
      });
      const data = await response.json().catch(() => ({}));
      if (!response.ok || data.ok === false) {
        throw new Error(data.error || `HTTP ${response.status}`);
      }
      return data;
    }


    function cleanCell(value) {
      return String(value || "").trim();
    }

    function parseGridSummary(output) {
      const rows = [];
      const lines = String(output || "").split(/\r?\n/);
      let inGrid = false;
      for (const line of lines) {
        if (/^\+- Grid -+/.test(line)) {
          inGrid = true;
          rows.length = 0;
          continue;
        }
        if (inGrid && /^\+-/.test(line)) break;
        if (!inGrid || !line.startsWith("|")) continue;
        const text = line.replace(/^\|\s*/, "").replace(/\s*\|$/, "");
        const index = text.indexOf(":");
        if (index <= 0) continue;
        rows.push([cleanCell(text.slice(0, index)), cleanCell(text.slice(index + 1))]);
      }
      return rows;
    }

    function parseGridOrders(output) {
      const lines = String(output || "").split(/\r?\n/);
      const titleIndex = lines.findIndex((line) => /^\+- Grid Orders/.test(line));
      if (titleIndex < 0) return { columns: [], rows: [] };
      const tableLines = [];
      for (let i = titleIndex + 1; i < lines.length; i += 1) {
        const line = lines[i];
        if (/^\+- /.test(line) && tableLines.length) break;
        if (line.startsWith("|") || line.startsWith("+")) tableLines.push(line);
      }
      const pipeLines = tableLines.filter((line) => line.startsWith("|"));
      if (!pipeLines.length) return { columns: [], rows: [] };
      const columns = pipeLines[0].split("|").slice(1, -1).map(cleanCell);
      const rows = pipeLines.slice(1).map((line) => {
        const cells = line.split("|").slice(1, -1).map(cleanCell);
        return Object.fromEntries(columns.map((column, index) => [column, cells[index] || ""]));
      });
      return { columns, rows };
    }

    function metric(key, value) {
      const node = document.createElement("div");
      node.className = "metric";
      const label = document.createElement("div");
      label.className = "label";
      label.textContent = key;
      const body = document.createElement("div");
      body.className = "value";
      body.textContent = value || "-";
      node.append(label, body);
      return node;
    }

    function renderSummary(rows) {
      const summary = $("summary");
      summary.replaceChildren();
      if (!rows.length) {
        const empty = document.createElement("div");
        empty.className = "empty";
        empty.textContent = "No grid summary found in command output.";
        summary.appendChild(empty);
        return;
      }
      const preferred = [
        "coin", "status", "limit", "position", "min", "avg", "avg_position", "avg_multiplier",
        "avg_side", "base_gap", "topup_gap", "base_size", "topup_size", "trend", "margin_gap",
        "roe", "roe_limit", "roe_allowed", "panic_ratio", "panic_threshold", "panic_reduced",
        "panic_last", "target_side", "active_buy", "active_sell", "live_oids", "updated", "note",
      ];
      const byKey = new Map(rows);
      for (const key of preferred) {
        if (byKey.has(key)) summary.appendChild(metric(key, byKey.get(key)));
      }
      for (const [key, value] of rows) {
        if (!preferred.includes(key)) summary.appendChild(metric(key, value));
      }
    }

    function renderOrders(parsed) {
      const mount = $("orders");
      mount.replaceChildren();
      if (!parsed.rows.length) {
        const empty = document.createElement("div");
        empty.className = "empty";
        empty.textContent = "No order table found.";
        mount.appendChild(empty);
        return;
      }
      const table = document.createElement("table");
      const thead = document.createElement("thead");
      const headerRow = document.createElement("tr");
      for (const column of parsed.columns) {
        const th = document.createElement("th");
        th.textContent = column;
        headerRow.appendChild(th);
      }
      thead.appendChild(headerRow);
      const tbody = document.createElement("tbody");
      for (const row of parsed.rows) {
        const tr = document.createElement("tr");
        if (row.status === "mid") tr.className = "mid";
        for (const column of parsed.columns) {
          const td = document.createElement("td");
          const value = row[column] || "";
          td.textContent = value;
          if (column === "side" && value === "buy") td.className = "side-buy";
          if (column === "side" && value === "sell") td.className = "side-sell";
          if (["price", "value", "size"].includes(column)) td.classList.add(column);
          tr.appendChild(td);
        }
        tbody.appendChild(tr);
      }
      table.append(thead, tbody);
      mount.appendChild(table);
    }

    function renderActiveGrids(grids) {
      const mount = $("activeGrids");
      mount.replaceChildren();
      if (!grids.length) {
        const empty = document.createElement("div");
        empty.className = "empty";
        empty.textContent = "No active grid batches found for this wallet.";
        mount.appendChild(empty);
        return;
      }
      for (const grid of grids) {
        const button = document.createElement("button");
        button.type = "button";
        button.className = "grid-card";
        if (state.selected_grid && state.selected_grid.id === grid.id) button.classList.add("selected");
        button.dataset.gridId = grid.id;
        const title = document.createElement("div");
        title.className = "grid-card-main";
        const coin = document.createElement("span");
        coin.textContent = grid.coin || "-";
        const status = document.createElement("span");
        status.textContent = grid.status || "-";
        title.append(coin, status);
        const meta = document.createElement("div");
        meta.className = "grid-card-meta";
        const items = [
          ["target", "0 USDC"],
          ["gap", grid.gap || "-"],
          ["active", `B${grid.active_buy} / S${grid.active_sell}`],
          ["min", grid.min_order_value || "-"],
        ];
        for (const [key, value] of items) {
          const item = document.createElement("div");
          item.textContent = `${key}: ${value}`;
          meta.appendChild(item);
        }
        button.append(title, meta);
        mount.appendChild(button);
      }
    }

    async function selectGrid(grid) {
      state.selected_grid = grid;
      $("coin").value = grid.coin || "";
      renderActiveGrids(state.active_grids);
      await loadDetail();
    }

    function render(data) {
      const raw = `${data.command ? `$ ${data.command}\n\n` : ""}${data.output || ""}${data.elapsed_ms === undefined ? "" : `\n\n[${data.elapsed_ms} ms]`}`;
      $("raw").textContent = raw;
      renderSummary(parseGridSummary(data.output));
      renderOrders(parseGridOrders(data.output));
      setStatus(data.command_ok ? "Loaded" : "Error", Boolean(data.command_ok));
    }

    async function loadDetail() {
      if (!normalizeCoin($("coin").value)) return;
      try {
        setBusy(true);
        render(await apiGrid());
      } catch (error) {
        $("raw").textContent = `error: ${error.message}`;
        renderSummary([]);
        renderOrders({ columns: [], rows: [] });
        setStatus("Error", false);
      } finally {
        setBusy(false);
      }
    }

    async function refresh(event) {
      event.preventDefault();
      try {
        setBusy(true);
        const data = await apiGrids();
        state.active_grids = data.grids || [];
        const currentCoin = normalizeCoin($("coin").value);
        state.selected_grid = state.active_grids.find((grid) => grid.coin === currentCoin) || state.active_grids[0] || null;
        renderActiveGrids(state.active_grids);
        if (state.selected_grid) {
          $("coin").value = state.selected_grid.coin;
          await loadDetail();
        } else {
          renderSummary([]);
          renderOrders({ columns: [], rows: [] });
          $("raw").textContent = "No active grid batches found.";
        }
      } catch (error) {
        $("raw").textContent = `error: ${error.message}`;
        renderSummary([]);
        renderOrders({ columns: [], rows: [] });
        setStatus("Error", false);
      } finally {
        setBusy(false);
      }
    }

    function clearPage() {
      $("raw").textContent = "Ready.";
      renderSummary([]);
      renderOrders({ columns: [], rows: [] });
      state.active_grids = [];
      state.selected_grid = null;
      renderActiveGrids([]);
      setStatus("Ready", false);
    }

    $("gridForm").addEventListener("submit", refresh);
    $("detailRefresh").addEventListener("click", () => loadDetail());
    $("clear").addEventListener("click", clearPage);
    $("activeGrids").addEventListener("click", (event) => {
      if (!(event.target instanceof Element)) return;
      const button = event.target.closest("button[data-grid-id]");
      if (!button) return;
      const grid = state.active_grids.find((item) => item.id === button.dataset.gridId);
      if (grid) selectGrid(grid);
    });
  </script>
</body>
</html>
"""


INDEX_HTML = r"""<!doctype html>
<html lang="zh-CN">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1, viewport-fit=cover">
  <meta name="theme-color" content="#f6f2ea">
  <meta name="apple-mobile-web-app-capable" content="yes">
  <meta name="apple-mobile-web-app-title" content="Simple-Hyper">
  <title>Simple-Hyper 只读面板</title>
  <link rel="manifest" href="/manifest.webmanifest">
  <link rel="apple-touch-icon" href="/apple-touch-icon.png">
  <style>
    :root { color-scheme: light; --bg:#f6f2ea; --panel:#fffdf8; --ink:#151515; --muted:#675f55; --line:#d8cfc2; --accent:#245f73; }
    * { box-sizing:border-box; }
    body { margin:0; background:var(--bg); color:var(--ink); font-family:-apple-system,BlinkMacSystemFont,"SF Pro Text","Segoe UI",sans-serif; }
    main { width:min(100%,1100px); margin:0 auto; padding:20px 14px 32px; }
    header { display:flex; align-items:center; justify-content:space-between; gap:12px; margin-bottom:14px; }
    h1 { margin:0; font-size:22px; }
    .toolbar { display:flex; align-items:center; gap:12px; }
    #status { color:var(--muted); font-size:13px; }
    button { min-height:42px; padding:9px 16px; border:0; border-radius:7px; background:var(--accent); color:white; font:inherit; font-weight:700; }
    button:disabled { opacity:.55; }
    .panel { margin:12px 0; padding:14px; border:1px solid var(--line); border-radius:9px; background:var(--panel); }
    h2 { margin:0 0 10px; font-size:16px; }
    .subpanel-title { margin:14px 0 8px; font-size:14px; }
    .queue-count { display:inline-block; margin-left:8px; padding:2px 8px; border-radius:999px; background:#e8e2d8; color:var(--muted); font-size:12px; font-weight:700; vertical-align:1px; }
    .empty { color:var(--muted); }
    .panels { display:flex; flex-direction:column; gap:12px; }
    .panel { margin:0; min-width:0; }
    .coin-group { margin:12px 0 18px; }
    .coin-group h3 { margin:0 0 6px; font-size:14px; }
    .coin-overview { margin:0 0 8px; }
    .table-wrap { min-width:0; }
    .table-actions { display:flex; justify-content:flex-end; margin:0 0 5px; }
    .table-scroll { overflow:auto; -webkit-overflow-scrolling:touch; }
    .copy-table-button { min-height:30px; padding:4px 10px; border:1px solid var(--line); border-radius:6px; background:var(--panel); color:var(--ink); font-size:12px; font-weight:650; }
    table { width:100%; border-collapse:collapse; font-size:12px; white-space:nowrap; }
    th, td { padding:7px 8px; border-bottom:1px solid var(--line); text-align:left; }
    th { color:var(--muted); font-weight:650; }
    .long { color:#147a3d; }
    .short { color:#c23838; }
    .metric { font-size:26px; font-weight:750; font-variant-numeric:tabular-nums; }
    .p1-metrics { display:flex; flex-wrap:wrap; gap:28px; }
    .metric-block { display:flex; flex-direction:column; gap:4px; }
    .metric-label { color:var(--muted); font-size:12px; }
    .pnl-panel, .pnl-panel th, .pnl-panel td { text-align:center; }
    .pnl-filter { display:flex; flex-wrap:wrap; justify-content:center; align-items:end; gap:8px 12px; }
    .pnl-filter label { display:flex; flex-direction:column; gap:4px; font-size:12px; color:var(--muted); }
    .pnl-filter input, .pnl-filter select { min-height:42px; max-width:100%; padding:7px; border:1px solid var(--line); border-radius:7px; font:inherit; text-align:center; }
    .pnl-filter input::-webkit-date-and-time-value { text-align:center; }
    .side-badge { display:inline-block; min-width:72px; margin-right:8px; padding:3px 7px; border-radius:5px; font-size:11px; font-weight:700; text-align:center; }
    .side-badge.long { background:#e4f4e9; }
    .side-badge.short { background:#fae8e6; }
    tr.long td:first-child { box-shadow:inset 3px 0 #269254; }
    tr.short td:first-child { box-shadow:inset 3px 0 #d34b4b; }
    .p5-buy { color:#218344; font-weight:700; }
    .p5-sell { color:#c83f3f; font-weight:700; }
  </style>
</head>
<body>
  <main>
    <header>
      <h1>Simple-Hyper</h1>
      <div class="toolbar"><span id="status">待刷新</span><button id="refresh" type="button">刷新</button></div>
    </header>
    <div class="panels">
      <section class="panel pnl-panel">
        <h2>盈亏统计</h2>
        <form id="pnl-filter" class="pnl-filter">
          <label>开始日期（浏览器时区）<input id="pnl-start" type="date" required></label>
          <label>结束日期（浏览器时区）<input id="pnl-end" type="date" required></label>
          <label>估值价<select id="pnl-valuation"><option value="mid" selected>最新中间价</option><option value="last_fill">期间最后成交价</option></select></label>
          <button type="submit">查询</button>
          <button id="pnl-default" type="button">最近 7 天</button>
        </form>
        <p class="metric-label">自定义查询包含起止日期的全天。交易 PnL 只计算区间内成交。合集 PnL 以各币种首笔成交前的仓位和首笔成交价作为期初估值。盈亏扣除成交手续费，未计资金费。最新中间价取自刷新时的行情。</p>
        <div id="trade-pnl" class="empty" aria-live="polite">正在读取…</div>
      </section>
      <section class="panel"><h2>P0 View</h2><div id="positions" class="empty">正在读取…</div><h3 class="subpanel-title">P0 pool View</h3><div id="p0-pool" class="empty">正在读取…</div><h3 class="subpanel-title">最近10笔 P0 触发记录</h3><div id="p0-history" class="empty">正在读取…</div></section>
      <section class="panel"><h2>P1 View</h2><div class="p1-metrics"><div class="metric-block"><span class="metric-label">Withdrawable</span><strong id="withdrawable" class="metric empty">正在读取…</strong></div><div class="metric-block"><span class="metric-label">raw deficit</span><strong id="raw-deficit" class="metric empty">正在读取…</strong></div></div></section>
      <section class="panel"><h2>P2 View</h2><div id="active-orders" class="empty">正在读取…</div></section>
      <section class="panel"><h2>P3 View <span id="p3-count" class="queue-count">队列数：—</span></h2><div id="p3" class="empty">正在读取…</div></section>
      <section class="panel"><h2>P4 View</h2><div id="p4" class="empty">正在读取…</div><h3 class="subpanel-title">最近10笔 P4 新出生单记录</h3><div id="p4-births" class="empty">正在读取…</div></section>
      <section class="panel"><h2>P5 View</h2><h3 class="subpanel-title">最近100对处理结果</h3><div id="p5" class="empty">正在读取…</div></section>
      <section class="panel"><h2>P11 View</h2><h3 class="subpanel-title">最近50对 P11 新建单</h3><div id="p11" class="empty">正在读取…</div></section>
    </div>
  </main>
  <script>
    const $ = (id) => document.getElementById(id);
    async function refresh() {
      const button = $("refresh");
      button.disabled = true;
      $("status").textContent = "读取中…";
      try {
        const response = await fetch("/api/view", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: "{}",
          cache: "no-store",
        });
        const data = await response.json().catch(() => ({}));
        if (!response.ok || data.ok === false) throw new Error(data.error || `HTTP ${response.status}`);
        renderPositions(data.positions || []);
        renderP0Pool(data.p0_pool || []);
        renderP0Triggers(data.p0_triggers || []);
        renderP1(data.withdrawable, data.raw_deficit);
        renderOrders(data.active_orders_by_coin || []);
        renderP3(data.p3_queue || []);
        renderP4(data.p4_view || []);
        renderP4Births(data.p4_births || []);
        renderP5(data.p5_restructures || []);
        renderP11(data.p11_pairs || []);
        $("status").textContent = `更新于 ${data.updated_at ? browserTime(data.updated_at) : "刚刚"}`;
      } catch (error) {
        $("status").textContent = "读取失败";
        for (const id of ["positions", "p0-pool", "p0-history", "withdrawable", "raw-deficit", "active-orders", "p3", "p4", "p4-births", "p5", "p11"]) {
          $(id).textContent = error.message;
          $(id).classList.add("empty");
        }
        $("p3-count").textContent = "队列数：暂不可用";
      } finally {
        button.disabled = false;
      }
    }
    function makeTableHead(columns) {
      const head = document.createElement("thead");
      const row = document.createElement("tr");
      for (const [, label] of columns) {
        const cell = document.createElement("th");
        cell.textContent = label;
        row.appendChild(cell);
      }
      head.appendChild(row);
      return head;
    }
    const moneyColumns = new Set([
      "pnl", "withdrawable", "value", "position_value", "chainPnl",
      "cumulative_cash_flow", "cumulative_fees", "debt_transfer_net",
      "active_add_value", "active_reduce_value", "net_value", "debt_transfer",
      "turnover", "cash_flow", "fees",
    ]);
    function formatMoney(value) {
      const text = String(value ?? "-").trim();
      const match = text.match(/^([+-]?)(\d+)(?:\.(\d+))?(\s*.*)?$/);
      if (!match) return text;
      let whole = BigInt(match[2]);
      const fraction = (match[3] ?? "").padEnd(3, "0");
      let cents = BigInt(fraction.slice(0, 2));
      if (fraction[2] >= "5") cents += 1n;
      if (cents >= 100n) {
        whole += 1n;
        cents = 0n;
      }
      return `${match[1]}${whole}.${cents.toString().padStart(2, "0")}${match[4] ?? ""}`;
    }
    function displayCellValue(key, value) {
      if ((key === "time" || key === "updated") && typeof value === "number") return browserTime(value);
      const text = String(value ?? "-");
      return moneyColumns.has(key) ? formatMoney(text) : text;
    }
    function makeTable(columns, rows, toneKey = null, mapValue = null) {
      const table = document.createElement("table");
      table.appendChild(makeTableHead(columns));
      const body = document.createElement("tbody");
      for (const item of rows) {
        const row = document.createElement("tr");
        const tone = toneKey ? item[toneKey] : null;
        if (tone === "long" || tone === "short") row.className = tone;
        for (const [key] of columns) {
          const cell = document.createElement("td");
          if (mapValue) mapValue(cell, key, item);
          else cell.textContent = displayCellValue(key, item[key]);
          row.appendChild(cell);
        }
        body.appendChild(row);
      }
      table.appendChild(body);
      return table;
    }
    function mountCopyableTable(container, table) {
      const actions = document.createElement("div");
      actions.className = "table-actions";
      const button = document.createElement("button");
      button.type = "button";
      button.className = "copy-table-button";
      button.textContent = "复制表格";
      button.addEventListener("click", async () => {
        const text = Array.from(table.rows, row =>
          Array.from(row.cells, cell => cell.innerText.replace(/[\t\r\n]+/g, " ").trim()).join("\t")
        ).join("\n");
        try {
          await navigator.clipboard.writeText(text);
          button.textContent = "已复制";
        } catch {
          const temporary = document.createElement("textarea");
          temporary.value = text;
          temporary.style.position = "fixed";
          temporary.style.opacity = "0";
          document.body.appendChild(temporary);
          temporary.select();
          const copied = document.execCommand("copy");
          temporary.remove();
          button.textContent = copied ? "已复制" : "复制失败";
        }
        window.setTimeout(() => { button.textContent = "复制表格"; }, 1500);
      });
      actions.appendChild(button);
      const scroll = document.createElement("div");
      scroll.className = "table-scroll";
      scroll.appendChild(table);
      container.append(actions, scroll);
    }
    const localDate = (ms) => {
      const date = new Date(ms);
      const pad = n => String(n).padStart(2, "0");
      return `${date.getFullYear()}-${pad(date.getMonth() + 1)}-${pad(date.getDate())}`;
    };
    function browserTime(ms) {
      const date = new Date(ms);
      if (!Number.isFinite(date.getTime())) return "-";
      const pad = n => String(n).padStart(2, "0");
      return `${localDate(ms)} ${pad(date.getHours())}:${pad(date.getMinutes())}:${pad(date.getSeconds())}`;
    }
    const pnlLocalDisplay = browserTime;
    let pnlRange = {};
    let pnlRequest;
    async function refreshTradePnl() {
      pnlRequest?.abort();
      const request = new AbortController();
      pnlRequest = request;
      const mount = $("trade-pnl");
      mount.classList.add("empty");
      mount.textContent = "正在读取…";
      try {
        const response = await fetch("/api/trade-pnl", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ ...pnlRange, valuation: $("pnl-valuation").value }),
          cache: "no-store",
          signal: request.signal,
        });
        const data = await response.json();
        if (request.signal.aborted) return;
        if (!response.ok) throw new Error(data.error || `HTTP ${response.status}`);
        if (!pnlRange.start_ms) {
          $("pnl-start").value = localDate(data.start_ms);
          $("pnl-end").value = localDate(data.end_ms);
        }
        renderTradePnl(data);
      } catch (error) {
        if (!request.signal.aborted) mount.textContent = error.message;
      }
    }
    function formatTradeNumber(value) {
      const rounded = formatMoney(value);
      if (rounded === "-0.00") return "0.00";
      const [whole, fraction] = rounded.split(".");
      return fraction == null ? rounded : `${whole.replace(/\B(?=(\d{3})+(?!\d))/g, ",")}.${fraction}`;
    }
    function renderTradePnl(data) {
      const mount = $("trade-pnl");
      const rows = data.rows || [];
      mount.replaceChildren();
      mount.classList.toggle("empty", !rows.length);
      if (!rows.length) {
        mount.textContent = data.error || "期间暂无可统计的成交。";
        return;
      }
      const meta = document.createElement("p");
      meta.className = "metric-label";
      meta.textContent = `台账成交范围：${pnlLocalDisplay(data.first_ms)} ~ ${pnlLocalDisplay(data.last_ms)} · ${data.fill_count.toLocaleString("en-US")} 笔 · 合计盈亏 ${formatTradeNumber(data.total_pnl)}`;
      if (data.skipped) meta.textContent += ` · 已跳过 ${data.skipped} 笔无法识别的成交`;
      if (data.unknown_opening_coins.length) meta.textContent += ` · 缺少期初仓位：${data.unknown_opening_coins.join("、")}`;
      if (data.unpriced_coins.length) meta.textContent += ` · 缺少中间价：${data.unpriced_coins.join("、")}`;
      const priceLabel = data.valuation === "mid" ? "最新中间价" : "期间最后成交价";
      const columns = [["index", "序号"], ["coin", "币种"], ["opening_size", "期初仓位"], ["opening_px", "期初估值价"], ["turnover", "总资金流"], ["cash_flow", "净资金流"], ["net_size", "净成交量"], ["fees", "手续费"], ["valuation_px", priceLabel], ["trade_pnl", "交易 PnL"], ["pnl", "合集 PnL"], ["days", "统计天数"]];
      const wrap = document.createElement("div");
      wrap.className = "table-wrap";
      mountCopyableTable(wrap, makeTable(columns, rows, null, (cell, key, item) => {
        cell.textContent = key === "coin" || key === "index" ? item[key] : formatTradeNumber(item[key]);
        if (["opening_size", "opening_px", "net_size", "valuation_px"].includes(key) && item[key] != null) cell.title = item[key];
        if ((key === "trade_pnl" || key === "pnl") && item[key] != null && Number(item[key]) !== 0) {
          cell.className = Number(item[key]) > 0 ? "p5-buy" : "p5-sell";
        }
      }));
      mount.append(meta, wrap);
    }
    function renderPositions(rows) {
      const mount = $("positions");
      mount.replaceChildren();
      mount.classList.toggle("empty", !rows.length);
      if (!rows.length) {
        mount.textContent = "当前没有持仓。";
        return;
      }
      const columns = [["coin", "币种"], ["direction_label", "做多/做空"], ["leverage", "杠杆倍率"], ["entry_price", "开仓价格"], ["mid_price", "中间价格"], ["liquidation_price", "强平价格"], ["pnl", "盈亏金额"], ["panic_ratio", "panic_ratio"]];
      const wrap = document.createElement("div");
      wrap.className = "table-wrap";
      mountCopyableTable(wrap, makeTable(columns, rows, "direction"));
      mount.appendChild(wrap);
    }
    function renderP0Pool(rows) {
      const mount = $("p0-pool");
      mount.replaceChildren();
      const pending = rows.filter(r => Number(r.remaining) > 0);
      mount.classList.toggle("empty", !pending.length);
      if (!pending.length) { mount.textContent = "暂无未认领的 P0 成交。"; return; }
      const columns = [["coin","币种"],["oid","OID"],["side","方向"],["price","成交价"],
        ["size","成交数量"],["claimed","已认领数量"],["remaining","未认领数量"],
        ["remaining_value","未认领价值"]];
      const wrap = document.createElement("div");
      wrap.className = "table-wrap";
      mountCopyableTable(wrap, makeTable(columns, pending, "side"));
      mount.appendChild(wrap);
    }
    function renderP0Triggers(rows) {
      const mount = $("p0-history");
      mount.replaceChildren();
      mount.classList.toggle("empty", !rows.length);
      if (!rows.length) {
        mount.textContent = "暂无 P0 触发记录。";
        return;
      }
      const columns = [["time", "时间"], ["coin", "币种"], ["side", "方向"], ["action", "动作"], ["price", "价格"], ["size", "数量"], ["panic_ratio", "panic_ratio"], ["result", "结果"]];
      const wrap = document.createElement("div");
      wrap.className = "table-wrap";
      mountCopyableTable(wrap, makeTable(columns, rows, "direction"));
      mount.appendChild(wrap);
    }
    function renderP1(withdrawable, rawDeficit) {
      const withdrawableMount = $("withdrawable");
      const deficitMount = $("raw-deficit");
      withdrawableMount.classList.toggle("empty", withdrawable == null || withdrawable === "n/a");
      withdrawableMount.textContent = withdrawable == null || withdrawable === "n/a" ? "暂不可用" : `${formatMoney(withdrawable)} USDC`;
      deficitMount.classList.toggle("empty", rawDeficit == null || rawDeficit === "-");
      deficitMount.textContent = rawDeficit == null || rawDeficit === "-" ? "暂不可用" : String(rawDeficit);
    }
    function renderOrders(groups) {
      const mount = $("active-orders");
      mount.replaceChildren();
      const visibleGroups = groups.filter(group => (group.orders && group.orders.length) || group.has_position);
      mount.classList.toggle("empty", !visibleGroups.length);
      if (!visibleGroups.length) {
        mount.textContent = "当前没有活跃委托。";
        return;
      }
      const columns = [["size", "数量"], ["value", "订单价值"], ["price", "价格"], ["reduce_only", "reduce-only"], ["economic_chain_id", "所属链"], ["leg", "leg"], ["iteration", "iter"], ["chainPnl", "链盈亏"]];
      const overviewColumns = [["direction_label", "方向"], ["position_value", "当前持仓价值"], ["base_reduce_spread", "基础减仓价差（绝对价差）"], ["dynamic_add_spread", "动态加仓价差（绝对价差）"]];
      for (const group of visibleGroups) {
        const section = document.createElement("section");
        section.className = "coin-group";
        const title = document.createElement("h3");
        title.textContent = `${group.coin} (${group.orders.length}) · 中间价 ${group.mid_price ?? "n/a"}`;
        section.appendChild(title);
        const overview = document.createElement("div");
        overview.className = "table-wrap coin-overview";
        mountCopyableTable(overview, makeTable(overviewColumns, [group], "direction"));
        section.appendChild(overview);
        if (!group.orders.length) {
          const emptyOrders = document.createElement("div");
          emptyOrders.className = "empty";
          emptyOrders.textContent = "当前没有活跃委托。";
          section.appendChild(emptyOrders);
          mount.appendChild(section);
          continue;
        }
        const wrap = document.createElement("div");
        wrap.className = "table-wrap";
        mountCopyableTable(wrap, makeTable(columns, group.orders, "direction", (cell, key, item) => {
          if (key === "size") {
            const badge = document.createElement("span");
            badge.className = `side-badge ${item.direction}`;
            badge.textContent = item.direction === "long" ? "做多 · 买" : "做空 · 卖";
            cell.append(badge, document.createTextNode(String(item.size ?? "-")));
          } else if (key === "reduce_only") {
            cell.textContent = item.reduce_only ? "是" : "否";
          } else {
            cell.textContent = displayCellValue(key, item[key]);
          }
        }));
        section.appendChild(wrap);
        mount.appendChild(section);
      }
    }
    function renderP3(rows) {
      const mount = $("p3");
      $("p3-count").textContent = `队列数：${rows.length}`;
      mount.replaceChildren();
      mount.classList.toggle("empty", !rows.length);
      if (!rows.length) {
        mount.textContent = "P3 队列为空。";
        return;
      }
      const columns = [["seq", "seq"], ["coin", "币种"], ["side", "方向"], ["leg", "leg"], ["iteration", "iter"], ["source", "最近入队原因"], ["status", "状态"], ["price", "价格"], ["size", "数量"], ["value", "价值"], ["economic_chain_id", "经济链"], ["chainPnl", "链盈亏（按中间价估值）"], ["net_filled_size", "净成交数量"], ["cumulative_cash_flow", "累计成交现金流"], ["cumulative_fees", "累计手续费"], ["debt_transfer_net", "累计债务转移净额"], ["updated", "更新时间"]];
      const wrap = document.createElement("div");
      wrap.className = "table-wrap";
      const table = document.createElement("table");
      table.appendChild(makeTableHead(columns));
      const body = document.createElement("tbody");
      for (const item of rows) {
        const row = document.createElement("tr");
        const tone = item.side === "buy" ? "long" : item.side === "sell" ? "short" : null;
        if (tone) row.className = tone;
        for (const [key] of columns) {
          const cell = document.createElement("td");
          if (key === "side") {
            cell.textContent = item.side === "buy" ? "做多 · 买" : item.side === "sell" ? "做空 · 卖" : String(item.side ?? "-");
          } else {
            cell.textContent = displayCellValue(key, item[key]);
          }
          row.appendChild(cell);
        }
        body.appendChild(row);
      }
      table.appendChild(body);
      mountCopyableTable(wrap, table);
      mount.appendChild(wrap);
    }
    function renderP4(rows) {
      const mount = $("p4");
      mount.replaceChildren();
      mount.classList.toggle("empty", !rows.length);
      if (!rows.length) {
        mount.textContent = "当前没有持仓。";
        return;
      }
      const columns = [
        ["coin", "币种"],
        ["position_value", "仓位价值"],
        ["active_add_value", "活跃增仓挂单价值"],
        ["active_reduce_value", "活跃减仓挂单价值"],
        ["net_value", "合计差值"],
      ];
      const wrap = document.createElement("div");
      wrap.className = "table-wrap";
      mountCopyableTable(wrap, makeTable(columns, rows, "direction"));
      mount.appendChild(wrap);
    }
    function renderP4Births(rows) {
      const mount = $("p4-births");
      mount.replaceChildren();
      mount.classList.toggle("empty", !rows.length);
      if (!rows.length) {
        mount.textContent = "暂无 P4 新出生单记录。";
        return;
      }
      const columns = [
        ["time", "时间"],
        ["coin", "币种"],
        ["side", "方向"],
        ["price", "价格"],
        ["size", "数量"],
        ["p3_queue_seq", "P3 seq"],
        ["economic_chain_id", "经济链"],
        ["status", "状态"],
      ];
      const wrap = document.createElement("div");
      wrap.className = "table-wrap";
      mountCopyableTable(wrap, makeTable(columns, rows, "direction"));
      mount.appendChild(wrap);
    }
    function renderP11(rows) {
      const mount = $("p11");
      mount.replaceChildren();
      mount.classList.toggle("empty", !rows.length);
      if (!rows.length) {
        mount.textContent = "暂无 P11 新建配对记录。";
        return;
      }
      const columns = [
        ["time", "时间"], ["coin", "币种"],
        ["buy_price", "买价"], ["buy_size", "买单数量"], ["buy_seq", "买单 seq"],
        ["sell_price", "卖价"], ["sell_size", "卖单数量"], ["sell_seq", "卖单 seq"],
      ];
      const wrap = document.createElement("div");
      wrap.className = "table-wrap";
      mountCopyableTable(wrap, makeTable(columns, rows, null, (cell, key, item) => {
        cell.textContent = displayCellValue(key, item[key]);
        if (key.startsWith("buy_")) cell.className = "long";
        if (key.startsWith("sell_")) cell.className = "short";
      }));
      mount.appendChild(wrap);
    }
    function renderP5(rows) {
      const mount = $("p5");
      mount.replaceChildren();
      mount.classList.toggle("empty", !rows.length);
      if (!rows.length) {
        mount.textContent = "暂无 P5 配对处理记录。";
        return;
      }
      const columns = [
        ["time", "时间"],
        ["coin", "币种"],
        ["mid", "中间价"],
        ["buy_ref", "买单 leg / seq"],
        ["buy_price", "买单价格：原 → 新"],
        ["buy_size", "买单数量"],
        ["buy_chain", "买单经济链"],
        ["sell_ref", "卖单 leg / seq"],
        ["sell_price", "卖单价格：原 → 新"],
        ["sell_size", "卖单数量"],
        ["sell_chain", "卖单经济链"],
        ["source_spread", "原价差"],
        ["repriced_spread", "重排后价差"],
        ["debt_transfer", "债务转移"],
      ];
      const wrap = document.createElement("div");
      wrap.className = "table-wrap";
      mountCopyableTable(wrap, makeTable(columns, rows, null, (cell, key, item) => {
        cell.textContent = displayCellValue(key, item[key]);
        if (key.startsWith("buy_")) cell.className = "p5-buy";
        if (key.startsWith("sell_")) cell.className = "p5-sell";
      }));
      mount.appendChild(wrap);
    }
    $("pnl-filter").addEventListener("submit", (event) => {
      event.preventDefault();
      const start = new Date(`${$("pnl-start").value}T00:00:00`);
      const nextDay = new Date(`${$("pnl-end").value}T00:00:00`);
      nextDay.setDate(nextDay.getDate() + 1);
      if (!Number.isFinite(start.getTime()) || !Number.isFinite(nextDay.getTime())) return;
      pnlRange = { start_ms: start.getTime(), end_ms: nextDay.getTime() - 1 };
      refreshTradePnl();
    });
    $("pnl-default").addEventListener("click", () => {
      pnlRange = {};
      refreshTradePnl();
    });
    $("pnl-valuation").addEventListener("change", refreshTradePnl);
    $("refresh").addEventListener("click", () => {
      refreshTradePnl();
      refresh();
    });
    refreshTradePnl();
    refresh();
  </script>
</body>
</html>
"""


README_HTML = r"""<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <meta name="theme-color" content="#f6f2ea">
  <title>Simple-Hyper README</title>
  <style>
    body {
      margin: 0;
      background: #f6f2ea;
      color: #151515;
      font-family: -apple-system, BlinkMacSystemFont, "SF Pro Text", "Segoe UI", sans-serif;
      letter-spacing: 0;
    }
    main {
      width: min(100%, 720px);
      margin: 0 auto;
      padding: 22px 14px 34px;
    }
    h1 {
      margin: 0 0 16px;
      font-size: 24px;
    }
    section {
      margin: 12px 0;
      padding: 14px;
      border: 1px solid #d8cfc2;
      border-radius: 8px;
      background: #fffdf8;
    }
    h2 {
      margin: 0 0 10px;
      font-size: 15px;
    }
    p, li {
      color: #675f55;
      line-height: 1.5;
      font-size: 14px;
    }
    code {
      color: #151515;
      font-family: "SF Mono", Menlo, Consolas, monospace;
      font-size: 13px;
    }
    ul {
      padding-left: 20px;
    }
    a {
      color: #245f73;
      font-weight: 720;
      text-decoration: none;
    }
  </style>
</head>
<body>
  <main>
    <h1>Simple-Hyper README</h1>
    <section>
      <h2>Command Shape</h2>
      <ul>
        <li><code>coin</code>, for example <code>BTC</code></li>
        <li><code>buy/sell</code>, position-relative <code>open/close</code>, <code>both</code>, or <code>query</code>. <code>open</code> follows the current position direction and <code>close</code> uses the opposite direction; both fail when that coin has no position. For ladder orders, use explicit options like <code>--for 5 -1000</code> or <code>--while 85000 +1000</code>.</li>
        <li><code>amount</code>, default <code>10</code>; use <code>--total</code> for total notional.</li>
        <li><code>entry/exec</code> options: <code>--market</code>, <code>--price</code>, <code>--offset</code>, <code>--stop</code>, <code>--stop-limit</code>, <code>--take</code>, <code>--take-limit</code>, <code>--level</code>, <code>--range</code>, <code>--for</code>, <code>--while</code>, <code>--tif</code>, <code>--slippage</code></li>
        <li><code>tp/sl</code>: <code>--tp</code>, <code>--sl</code></li>
        <li><code>--reduce-only</code></li>
      </ul>
      <p><code>both</code> creates two symmetric limit orders: buy below the center and sell above it. Use <code>--offset 2%</code> or <code>--offset 1500</code>; <code>--price</code> sets the center, otherwise current mid is used. Grid automatically follows open perpetual positions toward a zero inventory target. Use the Grid page to view it. <code>--stop</code> / <code>--take</code> are entry triggers. <code>--stop</code> is breakout style and <code>--take</code> is if-touched style. You can append <code>+50</code>, <code>-50</code>, <code>+0.2%</code>, or <code>-0.2%</code> to set the post-trigger limit price; without a suffix the order is a market trigger. <code>--stop-limit</code> / <code>--take-limit</code> still work as explicit equivalents. Percent is literal: <code>70000+2%</code> means <code>71400</code>, while <code>70140</code> is <code>70000+0.2%</code>. These trigger-limit styles are not <code>ALO</code>; only plain limit orders use <code>--tif</code>. <code>--tp</code> / <code>--sl</code> also accept absolute prices, absolute prices plus offsets, or relative percentages from the entry / position price such as <code>2%+0.1%</code>. Unsigned TP/SL percentages auto-follow side: long TP up and SL down, short TP down and SL up. You can append <code>d0.6</code> or <code>d60%</code> to close only part of the order. <code>--for COUNT STEP</code> is a count ladder, <code>--while END STEP</code> is a range ladder, and <code>--while END --for COUNT</code> auto-calculates the step so the ladder has exactly <code>COUNT</code> legs. <code>--range START END STEP</code> is shorthand for <code>--price START --while END STEP</code>; <code>--range START END --for COUNT</code> auto-calculates the step from explicit start to end. <code>--total</code> divides total notional across ladder or symmetric legs. Use <code>--explain</code> to print the parsed plan without submitting. Ordinary ladders can also carry <code>--tp</code> / <code>--sl</code>, with each ladder leg getting its own bracket. Trigger ladders can also use <code>--stop</code> / <code>--take</code> so each leg gets its own trigger anchor. That trigger-ladder mode can work with <code>--reduce-only</code>, but it cannot share the same submit with <code>--tp</code> / <code>--sl</code> because <code>normalTpsl</code> requires a non-trigger main order. It is different from <code>--scale</code>, which splits a total amount evenly. <code>--level</code> sets the same-side book depth.</p>
    </section>
    <section>
      <h2>Flow</h2>
      <p>The server reads the wallet address and private key or agent key from its local environment. Tap Verify to run a server-side query before sending commands.</p>
    </section>
    <section>
      <h2>Examples</h2>
      <ul>
        <li><code>BTC</code></li>
        <li><code>query</code></li>
        <li><code>BTC buy 10 --dry-run</code></li>
        <li><code>BTC open 10 --dry-run</code></li>
        <li><code>BTC close 10 --dry-run</code></li>
        <li><code>BTC buy 10 --market --dry-run</code></li>
        <li><code>BTC buy 10 --price 75000 --dry-run</code></li>
        <li><code>BTC both 100 --price 75000 --offset 2% --dry-run</code></li>
        <li><code>BTC both --total 200 --offset 2% --explain</code></li>
        <li><code>JPY both 20 --offset 2% --tp 1% --sl 0.7% --explain</code></li>
        <li><code>BTC sell 10 --market --dry-run</code></li>
        <li><code>BTC sell 25 --stop 70000 --dry-run</code></li>
        <li><code>BTC buy 25 --stop 80000 --dry-run</code></li>
        <li><code>BTC sell 25 --stop 70000+50 --dry-run</code></li>
        <li><code>BTC buy 25 --stop 80000+0.2% --dry-run</code></li>
        <li><code>BTC buy 25 --take 70000 --dry-run</code></li>
        <li><code>BTC sell 25 --take 80000 --dry-run</code></li>
        <li><code>BTC buy 25 --take 70000+50 --dry-run</code></li>
        <li><code>BTC sell 25 --take 80000+100 --dry-run</code></li>
        <li><code>BTC sell 25 --sl 65000 --reduce-only --dry-run</code></li>
        <li><code>BTC sell --tp 2%+0.1% --sl 2%-0.1% --reduce-only --dry-run</code></li>
        <li><code>BTC buy --tp 2%+0.1% --sl 2%-0.1% --dry-run</code></li>
        <li><code>BTC sell --tp 2%-0.1% --sl 2%+0.1% --dry-run</code></li>
        <li><code>BTC buy 100 --price 68000 --tp 72000 --sl 65000 --dry-run</code></li>
        <li><code>BTC buy 30 --stop 80000-10 --tp 0.6%+0d0.6 --dry-run</code></li>
        <li><code>BTC buy 100 --scale 5 --from 67000 --to 63000 --dry-run</code></li>
        <li><code>BTC buy --for 5 -1000 --price 67000 --dry-run</code></li>
        <li><code>BTC sell --while 85000 +1000 --price 80000 --dry-run</code></li>
        <li><code>HYPE buy --total 50 --while 68 --for 3 --tp 0.07%+0.02d0.9 --explain</code></li>
        <li><code>HYPE buy --total 50 --range 68.5 68 --for 3 --tp 0.07%+0.02d0.9 --explain</code></li>
        <li><code>BTC sell 10 --while 80000 +1000 --stop 77000 --reduce-only --dry-run</code></li>
        <li><code>BTC buy --for 5 -1000 --price 67000 --tp 5%+0 --sl 2%-10 --dry-run</code></li>
        <li><code>HYPE buy --total 120 --range 66 65 -0.05 --tp 0.07%+0.01d0.9 --explain</code></li>
        <li><code>BTC --cancel --dry-run</code></li>
        <li><code>BTC --cancel up --dry-run</code></li>
        <li><code>BTC --cancel down --dry-run</code></li>
        <li><code>BTC --cancel up --price 80000 --dry-run</code></li>
        <li><code>BTC --cancel down --price 75000 --dry-run</code></li>
        <li><code>BTC --cancel buy --dry-run</code></li>
        <li><code>BTC --cancel sell --dry-run</code></li>
        <li><code>BTC --cancel tp --dry-run</code></li>
        <li><code>BTC --cancel sl --dry-run</code></li>
        <li><code>BTC --cancel hour --dry-run</code></li>
        <li><code>BTC --cancel day --dry-run</code></li>
        <li><code>BTC --cancel week --dry-run</code></li>
        <li><code>BTC --cancel hour --range 3 5 --dry-run</code></li>
        <li><code>BTC --cancel hour --range 3 --dry-run</code></li>
        <li><code>BTC --cancel 441260592983 --dry-run</code></li>
      </ul>
    </section>
    <section>
      <h2>Notes</h2>
      <ul>
        <li>A coin-only command such as <code>BTC</code> returns the 24h trend, high, low, turnover, and current position if any.</li>
        <li>Use <code>--dry-run</code> to preview without submitting.</li>
        <li>Limit orders default to <code>ALO</code> unless you pass <code>--tif</code>.</li>
        <li>A plain <code>buy</code> / <code>sell</code> ALO retries once only when the exchange rejects it because post-only would immediately match. Auto-priced orders refresh the selected same-side book level before retrying.</li>
        <li>Commands without <code>--dry-run</code> can place or cancel real orders, except read-only commands like <code>query</code> or <code>BTC</code>.</li>
        <li><code>--cancel</code> cancels all open orders for the coin by default. Use <code>--cancel up</code> / <code>down</code> for orders above / below the current mid, add <code>--price</code> to use a fixed threshold, use <code>buy</code> / <code>sell</code> for side filters, <code>tp</code> / <code>sl</code> for take-profit / stop-loss trigger filters, use <code>hour</code> / <code>day</code> / <code>week</code> for orders older than 1 unit by default, add <code>--range 3 5</code> for an age range or <code>--range 3</code> for age 3+ units, or pass an OID.</li>
        <li>Market orders use <code>--market</code> and Hyperliquid IOC behavior.</li>
        <li><code>--stop-entry</code> or <code>--stop</code> creates a breakout-style entry trigger. Without a suffix it becomes a market trigger; with a suffix such as <code>+50</code> or <code>+0.2%</code> it becomes a trigger-limit order.</li>
        <li><code>--take-entry</code> or <code>--take</code> creates an if-touched entry trigger. Without a suffix it becomes a market trigger; with a suffix such as <code>+50</code> or <code>+0.2%</code> it becomes a trigger-limit order.</li>
        <li>Percent offsets are literal: <code>70000+2%</code> means <code>71400</code>, while <code>70140</code> is <code>70000+0.2%</code>.</li>
        <li>Percentage-derived trigger and limit prices are snapped to the exchange's accepted price precision before submission.</li>
        <li>Trigger-limit orders are not <code>ALO</code>; only plain limit orders use <code>--tif</code>.</li>
        <li><code>--tp</code> / <code>--sl</code> can use absolute prices, absolute prices plus offsets, or relative percentages from the entry / position price such as <code>2%+0.1%</code>. Unsigned percentages auto-follow side; explicit <code>+</code> / <code>-</code> still override.</li>
        <li><code>--tp</code> / <code>--sl</code> without <code>--reduce-only</code> create a bracket order; with <code>--reduce-only</code> they create protective position TP/SL orders.</li>
        <li><code>both</code> requires <code>--offset</code>. Positional <code>amount</code> is per side; <code>--total</code> splits evenly across the buy and sell legs. It can carry <code>--tp</code> / <code>--sl</code>; the buy leg uses long TP/SL direction and the sell leg uses short TP/SL direction. Actual notional may be slightly higher after exchange size rounding and current-mid minimum-value checks.</li>
        <li><code>--for COUNT STEP</code> is a count ladder, <code>--while END STEP</code> is a range ladder, and <code>--while END --for COUNT</code> auto-calculates the step so the ladder has exactly <code>COUNT</code> legs. <code>--range START END STEP</code> is shorthand for <code>--price START --while END STEP</code>; <code>--range START END --for COUNT</code> auto-calculates the step from explicit start to end. Use <code>--total</code> to divide total notional across ladder legs, and <code>--explain</code> to print the parsed plan without submitting. Ordinary ladders can also carry <code>--tp</code> / <code>--sl</code>, with each ladder leg getting its own bracket. Trigger ladders can also use <code>--stop</code> / <code>--take</code> so each leg gets its own trigger anchor. That trigger-ladder mode can work with <code>--reduce-only</code>, but it cannot share the same submit with <code>--tp</code> / <code>--sl</code> because <code>normalTpsl</code> requires a non-trigger main order. It is different from <code>--scale</code>, which splits a total amount evenly.</li>
        <li>The web page shows the same local timestamps as the terminal.</li>
        <li><code>--level</code> sets the same-side book depth.</li>
        <li><code>--scale</code> splits a total USD amount into multiple limit orders.</li>
        <li>Command history is saved on the server, so the same history appears across devices using this server.</li>
        <li>The command box is parsed as <code>hl_order.py</code> arguments, not as a shell command.</li>
      </ul>
    </section>
    <p><a href="/">Back to Simple-Hyper</a></p>
  </main>
</body>
</html>
"""


MANIFEST = {
    "id": "/",
    "name": "Simple-Hyper",
    "short_name": "Simple-Hyper",
    "start_url": "/",
    "scope": "/",
    "display": "standalone",
    "orientation": "portrait",
    "background_color": "#f6f2ea",
    "theme_color": "#f6f2ea",
    "icons": [
        {
            "src": "/apple-touch-icon-180.png",
            "sizes": "180x180",
            "type": "image/png",
            "purpose": "any",
        },
        {
            "src": "/icon-192.png",
            "sizes": "192x192",
            "type": "image/png",
            "purpose": "any maskable",
        },
        {
            "src": "/icon-512.png",
            "sizes": "512x512",
            "type": "image/png",
            "purpose": "any maskable",
        }
    ],
}


def json_bytes(payload: dict[str, Any], status: int = HTTPStatus.OK) -> tuple[int, bytes, str]:
    return status, json.dumps(payload, ensure_ascii=False).encode("utf-8"), "application/json; charset=utf-8"


def mask_account(account_address: str) -> str:
    return f"{account_address[:6]}...{account_address[-4:]}" if account_address else ""


def parse_json_body(handler: BaseHTTPRequestHandler) -> dict[str, Any]:
    raw_length = handler.headers.get("Content-Length", "0")
    try:
        length = int(raw_length)
    except ValueError as exc:
        raise ValueError("invalid content length") from exc
    if length < 0:
        raise ValueError("invalid content length")
    if length > 8192:
        raise ValueError("request body too large")
    body = handler.rfile.read(length) if length else b"{}"
    try:
        payload = json.loads(body.decode("utf-8"))
    except json.JSONDecodeError as exc:
        raise ValueError("invalid json") from exc
    if not isinstance(payload, dict):
        raise ValueError("json body must be an object")
    return payload


def normalize_history_command(raw: Any) -> str:
    command = str(raw or "").strip()
    if not command:
        return ""
    command = " ".join(command.splitlines()).strip()
    if len(command) > MAX_COMMAND_LENGTH:
        raise ValueError("command is too long")
    return command


def normalize_history_items(items: Any) -> list[str]:
    if not isinstance(items, list):
        return []
    history: list[str] = []
    seen: set[str] = set()
    for item in items:
        command = normalize_history_command(item)
        if not command or command in seen:
            continue
        seen.add(command)
        history.append(command)
        if len(history) >= COMMAND_HISTORY_LIMIT:
            break
    return history


def load_command_history() -> list[str]:
    with COMMAND_HISTORY_LOCK:
        try:
            raw = json.loads(COMMAND_HISTORY_PATH.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            return []
        if isinstance(raw, dict):
            raw = raw.get("history")
        return normalize_history_items(raw)


def save_command_history(history: list[str]) -> None:
    with COMMAND_HISTORY_LOCK:
        COMMAND_HISTORY_PATH.parent.mkdir(parents=True, exist_ok=True)
        payload = {"history": normalize_history_items(history), "updated_at": int(time.time())}
        tmp_path = COMMAND_HISTORY_PATH.with_name(f".{COMMAND_HISTORY_PATH.name}.tmp")
        tmp_path.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        os.replace(tmp_path, COMMAND_HISTORY_PATH)


def append_command_history(command: Any) -> list[str]:
    normalized = normalize_history_command(command)
    history = load_command_history()
    if normalized:
        history = [item for item in history if item != normalized]
        history.insert(0, normalized)
        history = history[:COMMAND_HISTORY_LIMIT]
        save_command_history(history)
    return history


def load_server_credentials(env_path: Path = PROJECT_DIR / ".env") -> tuple[str, str]:
    values: dict[str, str] = {}
    if env_path.exists():
        for raw in env_path.read_text(encoding="utf-8").splitlines():
            line = raw.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, value = line.split("=", 1)
            values[key.strip().lower()] = value.strip().strip('"').strip("'")

    account_address = values.get("account_address", "")
    secret_key = values.get("secret_key", "")
    for key in ("account_address", "secret_key"):
        for env_key in (key, key.upper()):
            env_value = os.environ.get(env_key)
            if not env_value:
                continue
            if key == "account_address":
                account_address = env_value.strip()
            else:
                secret_key = env_value.strip()
            break

    if not ADDRESS_RE.fullmatch(account_address):
        raise ValueError("invalid server wallet address")
    if not SECRET_RE.fullmatch(secret_key):
        raise ValueError("invalid server key")
    return account_address, secret_key


def parse_command(raw: Any) -> list[str]:
    command = str(raw or "").strip()
    if not command:
        raise ValueError("command is required")
    if len(command) > MAX_COMMAND_LENGTH:
        raise ValueError("command is too long")
    try:
        args = shlex.split(command)
    except ValueError as exc:
        raise ValueError(f"invalid command: {exc}") from exc
    if not args:
        raise ValueError("command is required")
    if args[0] in {"./hl_order.py", "hl_order.py", "order"}:
        args = args[1:]
    if args and args[0] == "--":
        args = args[1:]
    if not args:
        raise ValueError("command is required")
    return args


def parse_grid_coin(raw: Any) -> str:
    coin = str(raw or "").strip().upper()
    if not coin:
        raise ValueError("coin is required")
    if len(coin) > 24 or not re.fullmatch(r"[A-Z0-9:_-]+", coin):
        raise ValueError("invalid coin")
    return coin


def load_grid_batch_rows(account_address: str, network: str = "mainnet") -> list[dict[str, Any]]:
    path = RUNTIME_DIR / "server_batch.json"
    if not path.exists():
        return []
    try:
        raw_rows = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return []
    if not isinstance(raw_rows, list):
        return []
    account = account_address.lower()
    rows: list[dict[str, Any]] = []
    for row in raw_rows:
        if not isinstance(row, dict):
            continue
        if row.get("type") != "grid":
            continue
        if str(row.get("status", "")) not in {"active", "error"}:
            continue
        if str(row.get("network", "mainnet")) != network:
            continue
        if str(row.get("account", "")).lower() != account:
            continue
        rows.append(row)
    rows.sort(key=lambda row: int(row.get("updated_at") or row.get("created_at") or 0), reverse=True)
    return rows


def summarize_grid_row(row: dict[str, Any]) -> dict[str, Any]:
    levels = [item for item in row.get("levels") or [] if isinstance(item, dict)]
    live_statuses = {
        "active",
        "pending",
        "paused_max",
        "paused_limit",
        "paused_margin",
        "paused_reduce_capacity",
        "paused_account_margin",
        "paused_roe",
    }
    active_buy = len([item for item in levels if item.get("side") == "buy" and str(item.get("status", "active")) in live_statuses])
    active_sell = len([item for item in levels if item.get("side") == "sell" and str(item.get("status", "active")) in live_statuses])
    return {
        "id": str(row.get("id", "")),
        "coin": str(row.get("coin", "")),
        "status": str(row.get("status", "")),
        "network": str(row.get("network", "")),
        "dex": str(row.get("dex", "")),
        "limit_mode": str(row.get("position_limit_mode", "abs")),
        "min_position_value": str(row.get("min_position_value", "0")),
        "max_position_value": str(row.get("max_position_value", "")),
        "min_order_value": str(row.get("min_order_value", "")),
        "gap": str(row.get("gap", "")),
        "gap_rate": str(row.get("gap_rate", "")),
        "avg": "" if row.get("avg") is None else str(row.get("avg", "")),
        "trend": str(row.get("trend", "0")),
        "active_buy": active_buy,
        "active_sell": active_sell,
        "level_count": len(levels),
        "updated_at": int(row.get("updated_at") or row.get("created_at") or 0),
        "note": str(row.get("note", "")),
    }


def list_grid_batches(payload: dict[str, Any], account_address: str) -> dict[str, Any]:
    network = str(payload.get("network") or "mainnet")
    if network not in {"mainnet", "testnet"}:
        raise ValueError("invalid network")
    grids = [summarize_grid_row(row) for row in load_grid_batch_rows(account_address, network)]
    return {"ok": True, "grids": grids, "count": len(grids), "network": network}


def clean_web_output(output: str) -> str:
    lines = [line for line in output.splitlines() if not line.startswith("log: ")]
    return "\n".join(lines).rstrip()


class CommandCapacityError(RuntimeError):
    pass


def run_hl_order(args: list[str], account_address: str, secret_key: str) -> dict[str, Any]:
    if not COMMAND_SLOTS.acquire(blocking=False):
        raise CommandCapacityError("command capacity is full; retry later")
    started = time.monotonic()
    try:
        command = [sys.executable, str(PROJECT_DIR / "hl_order.py"), *args]
        child_env = os.environ.copy()
        child_env["account_address"] = account_address
        child_env["secret_key"] = secret_key
        if "--console-view-json" in args:
            child_env["TZ"] = "UTC"
        completed = subprocess.run(
            command,
            cwd=PROJECT_DIR,
            env=child_env,
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            timeout=COMMAND_TIMEOUT,
            check=False,
        )
    finally:
        COMMAND_SLOTS.release()
    elapsed_ms = int((time.monotonic() - started) * 1000)
    return {
        "ok": True,
        "command_ok": completed.returncode == 0,
        "command": f"hl_order.py {shlex.join(args)}",
        "output": clean_web_output(completed.stdout),
        "elapsed_ms": elapsed_ms,
        "returncode": completed.returncode,
    }


def run_grid_query(payload: dict[str, Any], account_address: str, secret_key: str) -> dict[str, Any]:
    coin = parse_grid_coin(payload.get("coin"))
    return run_hl_order([coin, "grid", "--query"], account_address, secret_key)


@dataclass
class TradePnlTotals:
    first_ms: int
    last_ms: int
    last_px: Decimal
    opening_px: Decimal
    opening_size: Decimal | None
    turnover: Decimal = Decimal("0")
    cash_flow: Decimal = Decimal("0")
    net_size: Decimal = Decimal("0")
    fees: Decimal = Decimal("0")


def console_timestamps(value: Any) -> Any:
    """Convert UTC console display timestamps to milliseconds for the browser."""
    if isinstance(value, list):
        return [console_timestamps(item) for item in value]
    if isinstance(value, dict):
        result = {}
        for key, item in value.items():
            if key in ("time", "updated") and isinstance(item, str):
                try:
                    item = int(datetime.strptime(item, "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc).timestamp() * 1000)
                except ValueError:
                    pass
            result[key] = console_timestamps(item)
        return result
    return value


def trade_pnl_window(payload: dict[str, Any], now_ms: int) -> tuple[int, int]:
    if "start_ms" not in payload and "end_ms" not in payload:
        return now_ms - 7 * 86_400_000, now_ms
    start_ms, end_ms = payload.get("start_ms"), payload.get("end_ms")
    if type(start_ms) is not int or type(end_ms) is not int or start_ms < 0:
        raise ValueError("请输入有效的开始和结束日期。")
    if end_ms < start_ms:
        raise ValueError("结束时间不能早于开始时间。")
    return start_ms, end_ms


def load_trade_mids(coins: set[str]) -> dict[str, Decimal]:
    coins_by_dex: dict[str, list[str]] = {}
    for coin in coins:
        coins_by_dex.setdefault(coin_dex(coin), []).append(coin)
    mids = {}
    for dex, dex_coins in coins_by_dex.items():
        request = Request(
            "https://api.hyperliquid.xyz/info",
            data=json.dumps({"type": "allMids", "dex": dex}).encode(),
            headers={"Content-Type": "application/json"},
        )
        try:
            with urlopen(request, timeout=4) as response:
                quotes = json.load(response)
        except (OSError, ValueError):
            continue
        if not isinstance(quotes, dict):
            continue
        for coin in dex_coins:
            try:
                mid = Decimal(str(quotes.get(coin)))
            except InvalidOperation:
                continue
            if mid.is_finite() and mid > 0:
                mids[coin] = mid
    return mids


def load_trade_pnl(start_ms: int, end_ms: int, valuation: str = "last_fill") -> dict[str, Any]:
    db_path = RUNTIME_DIR / "grid-economic-ledger.sqlite3"
    totals: dict[str, TradePnlTotals] = {}
    fill_count = skipped = 0
    try:
        with closing(sqlite3.connect(f"{db_path.resolve().as_uri()}?mode=ro", uri=True, timeout=2)) as db:
            # rowid preserves ingestion order for fills with the same exchange timestamp.
            fills = db.execute(
                """
                SELECT coin, time_ms, side, px, sz, fee,
                       CASE WHEN json_valid(raw_json) THEN json_extract(raw_json, '$.startPosition') END
                FROM fills
                WHERE time_ms BETWEEN ? AND ?
                ORDER BY time_ms, rowid
                """,
                (start_ms, end_ms),
            )
            for coin, time_ms, side, px, sz, fee, start_position in fills:
                if not coin or side not in {"A", "B"}:
                    skipped += 1
                    continue
                price, size, fees = map(Decimal, (px, sz, fee))
                if not all(value.is_finite() for value in (price, size, fees)) or price <= 0 or size <= 0:
                    skipped += 1
                    continue
                item = totals.get(coin)
                if item is None:
                    try:
                        opening_size = Decimal(str(start_position))
                    except InvalidOperation:
                        opening_size = None
                    if opening_size is not None and not opening_size.is_finite():
                        opening_size = None
                    item = totals[coin] = TradePnlTotals(time_ms, time_ms, price, price, opening_size)
                signed_size = size if side == "B" else -size
                item.turnover += price * size
                item.cash_flow -= price * signed_size
                item.net_size += signed_size
                item.fees += fees
                item.last_ms = time_ms
                item.last_px = price
                fill_count += 1
    except (sqlite3.Error, ArithmeticError):
        return {"error": "暂时无法读取成交台账。"}

    mids = load_trade_mids(set(totals)) if valuation == "mid" else {}
    rows = []
    unpriced_coins = []
    unknown_opening_coins = []
    total_pnl = Decimal("0")
    ordered = sorted(totals.items(), key=lambda pair: (pair[1].turnover, pair[0]))
    for index, (coin, item) in enumerate(ordered, 1):
        price = mids.get(coin) if valuation == "mid" else item.last_px
        cash_after_fees = item.cash_flow - item.fees
        trade_pnl = None
        if price is not None or item.net_size == 0:
            trade_pnl = cash_after_fees
            if price is not None:
                trade_pnl += item.net_size * price
        pnl = None
        closing_size = None
        if item.opening_size is None:
            unknown_opening_coins.append(coin)
        else:
            closing_size = item.opening_size + item.net_size
            if price is None and closing_size != 0:
                unpriced_coins.append(coin)
            else:
                pnl = cash_after_fees - item.opening_size * item.opening_px
                if price is not None:
                    pnl += closing_size * price
        if pnl is not None:
            total_pnl += pnl
        rows.append({
            "index": index,
            "coin": coin,
            "turnover": format(item.turnover, "f"),
            "cash_flow": format(item.cash_flow, "f"),
            "net_size": format(item.net_size.normalize(), "f"),
            "opening_size": format(item.opening_size.normalize(), "f") if item.opening_size is not None else None,
            "opening_px": format(item.opening_px, "f"),
            "closing_size": format(closing_size.normalize(), "f") if closing_size is not None else None,
            "fees": format(item.fees, "f"),
            "last_px": format(item.last_px, "f"),
            "valuation_px": format(price, "f") if price is not None else None,
            "trade_pnl": format(trade_pnl, "f") if trade_pnl is not None else None,
            "pnl": format(pnl, "f") if pnl is not None else None,
            "days": format(Decimal(item.last_ms - item.first_ms) / 86_400_000, ".2f"),
        })
    return {
        "rows": rows,
        "valuation": valuation,
        "start_ms": start_ms,
        "end_ms": end_ms,
        "first_ms": min((item.first_ms for item in totals.values()), default=None),
        "last_ms": max((item.last_ms for item in totals.values()), default=None),
        "total_pnl": None if unpriced_coins or unknown_opening_coins else format(total_pnl, "f"),
        "unpriced_coins": unpriced_coins,
        "unknown_opening_coins": unknown_opening_coins,
        "fill_count": fill_count,
        "skipped": skipped,
    }


class SimpleHyperHandler(BaseHTTPRequestHandler):
    server_version = "SimpleHyper/2.0"

    def setup(self) -> None:
        super().setup()
        self.connection.settimeout(CONNECTION_READ_TIMEOUT)

    def log_message(self, fmt: str, *args: Any) -> None:
        sys.stderr.write("%s - - [%s] %s\n" % (self.client_address[0], self.log_date_time_string(), fmt % args))

    def send_headers(
        self,
        status: int,
        content_length: int,
        content_type: str,
        cache_control: str = "no-store",
    ) -> None:
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(content_length))
        self.send_header("Cache-Control", cache_control)
        self.send_header("X-Content-Type-Options", "nosniff")
        self.end_headers()

    def send_payload(
        self,
        status: int,
        body: bytes,
        content_type: str,
        cache_control: str = "no-store",
    ) -> None:
        self.send_headers(status, len(body), content_type, cache_control)
        self.wfile.write(body)

    def send_json(self, payload: dict[str, Any], status: int = HTTPStatus.OK) -> None:
        response_status, body, content_type = json_bytes(payload, status)
        self.send_payload(response_status, body, content_type)

    def do_GET(self) -> None:
        path = urlparse(self.path).path
        if path in {"/", "/grid"}:
            self.send_payload(HTTPStatus.OK, INDEX_HTML.encode("utf-8"), "text/html; charset=utf-8")
            return
        if path == "/manifest.webmanifest":
            self.send_payload(
                HTTPStatus.OK,
                json.dumps(MANIFEST, ensure_ascii=False).encode("utf-8"),
                "application/manifest+json; charset=utf-8",
                "public, max-age=3600",
            )
            return
        if path in ICON_FILES:
            self.send_payload(HTTPStatus.OK, ICON_FILES[path].read_bytes(), "image/png", "public, max-age=86400")
            return
        if path == "/api/health":
            self.send_json({"ok": True, "service": "simple-hyper"})
            return
        self.send_json({"ok": False, "error": "not found"}, HTTPStatus.NOT_FOUND)

    def do_HEAD(self) -> None:
        path = urlparse(self.path).path
        if path in {"/", "/grid"}:
            self.send_headers(HTTPStatus.OK, len(INDEX_HTML.encode("utf-8")), "text/html; charset=utf-8")
            return
        if path == "/manifest.webmanifest":
            body = json.dumps(MANIFEST, ensure_ascii=False).encode("utf-8")
            self.send_headers(
                HTTPStatus.OK,
                len(body),
                "application/manifest+json; charset=utf-8",
                "public, max-age=3600",
            )
            return
        if path in ICON_FILES:
            self.send_headers(
                HTTPStatus.OK,
                ICON_FILES[path].stat().st_size,
                "image/png",
                "public, max-age=86400",
            )
            return
        self.send_headers(HTTPStatus.NOT_FOUND, 0, "application/json; charset=utf-8")

    def do_POST(self) -> None:
        path = urlparse(self.path).path
        try:
            if path == "/api/trade-pnl":
                payload = parse_json_body(self)
                valuation = payload.get("valuation", "mid")
                if valuation not in ("mid", "last_fill"):
                    raise ValueError("请选择有效的估值价。")
                window = trade_pnl_window(payload, int(time.time() * 1000))
                pnl = load_trade_pnl(*window, valuation=valuation)
                status = HTTPStatus.SERVICE_UNAVAILABLE if "error" in pnl else HTTPStatus.OK
                self.send_json(pnl, status)
                return
            if path != "/api/view":
                self.send_json({"ok": False, "error": "not found"}, HTTPStatus.NOT_FOUND)
                return
            parse_json_body(self)
            account_address, secret_key = load_server_credentials()
            result = run_hl_order(["--console-view-json"], account_address, secret_key)
            if not result.get("command_ok"):
                self.send_json(
                    {"ok": False, "error": f"read-only query failed (exit code {result.get('returncode')})"},
                    HTTPStatus.BAD_GATEWAY,
                )
                return
            try:
                view_data = console_timestamps(json.loads(result.get("output", "")))
            except json.JSONDecodeError:
                self.send_json({"ok": False, "error": "read-only query returned invalid data"}, HTTPStatus.BAD_GATEWAY)
                return
            self.send_json(
                {
                    "ok": True,
                    "trade_pnl": load_trade_pnl(*trade_pnl_window({}, int(time.time() * 1000))),
                    "positions": view_data.get("positions", []),
                    "p0_triggers": view_data.get("p0_triggers", []),
                    "p0_pool": pool_view(RUNTIME_DIR / "p0-pool.sqlite3"),
                    "withdrawable": view_data.get("withdrawable"),
                    "raw_deficit": view_data.get("raw_deficit", "-"),
                    "active_orders_by_coin": view_data.get("active_orders_by_coin", []),
                    "p3_queue": view_data.get("p3_queue", []),
                    "p4_view": view_data.get("p4_view", []),
                    "p4_births": view_data.get("p4_births", []),
                    "p5_restructures": view_data.get("p5_restructures", []),
                    "p11_pairs": load_recent_p11_pairs(),
                    "updated_at": int(time.time() * 1000),
                }
            )
        except subprocess.TimeoutExpired:
            self.send_json(
                {"ok": False, "error": f"command timed out after {COMMAND_TIMEOUT:g}s"},
                HTTPStatus.REQUEST_TIMEOUT,
            )
        except CommandCapacityError as exc:
            self.send_json({"ok": False, "error": str(exc)}, HTTPStatus.SERVICE_UNAVAILABLE)
        except (socket.timeout, TimeoutError):
            self.send_json({"ok": False, "error": "request body read timed out"}, HTTPStatus.REQUEST_TIMEOUT)
        except ValueError as exc:
            self.send_json({"ok": False, "error": str(exc)}, HTTPStatus.BAD_REQUEST)


class BoundedThreadingHTTPServer(ThreadingHTTPServer):
    daemon_threads = True

    def __init__(self, server_address: tuple[str, int], handler_class: type[BaseHTTPRequestHandler]) -> None:
        self.connection_slots = BoundedSemaphore(MAX_CONNECTIONS)
        super().__init__(server_address, handler_class)

    def process_request(self, request: socket.socket, client_address: tuple[str, int]) -> None:
        if not self.connection_slots.acquire(blocking=False):
            self.shutdown_request(request)
            return
        try:
            super().process_request(request, client_address)
        except Exception:
            self.connection_slots.release()
            raise

    def process_request_thread(self, request: socket.socket, client_address: tuple[str, int]) -> None:
        try:
            super().process_request_thread(request, client_address)
        finally:
            self.connection_slots.release()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run the Simple-Hyper mobile web server.")
    parser.add_argument("--host", default=os.environ.get("SIMPLE_HYPER_HOST", "127.0.0.1"))
    parser.add_argument("--port", type=int, default=int(os.environ.get("SIMPLE_HYPER_PORT", "8787")))
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    server = BoundedThreadingHTTPServer((args.host, args.port), SimpleHyperHandler)
    scheme = "http"
    if TLS_CERT or TLS_KEY:
        if not TLS_CERT or not TLS_KEY:
            raise SystemExit("SIMPLE_HYPER_TLS_CERT and SIMPLE_HYPER_TLS_KEY must be set together")
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(TLS_CERT, TLS_KEY)
        server.socket = context.wrap_socket(server.socket, server_side=True)
        scheme = "https"
    print(f"Simple-Hyper listening on {scheme}://{args.host}:{args.port}", flush=True)
    server.serve_forever()


if __name__ == "__main__":
    main()
