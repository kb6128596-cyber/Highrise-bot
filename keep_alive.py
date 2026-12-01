"""
keep_alive.py -- the always-on web layer for XFuture Bot.

Provides:
  - A live HTML dashboard at "/" (status, now playing, queue, favorites).
  - A JSON status endpoint at "/api/status" the dashboard polls.
  - The existing "/radio/stream" audio endpoint (unchanged, just relocated
    here so everything web-facing lives in one file).
  - `keep_alive(app, port)` -- starts the Flask app on a background thread
    so it never blocks the bot's own asyncio loop. This is what makes the
    process suitable for an always-on Replit deployment: as long as
    something is hitting the web server, the dashboard reflects live state
    and the deployment's health checks have a "/" to probe.

This module has no dependency on main.py -- it's handed a `radio` object
(anything with add_listener/remove_listener) and a `get_status()` callable
that returns a plain dict snapshot. That keeps it reusable and easy to test
on its own.
"""

from __future__ import annotations

import threading
import time
from urllib.request import urlopen
from queue import Empty, Queue
from typing import Callable

from flask import Flask, Response, jsonify

DASHBOARD_HTML = """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width, initial-scale=1" />
<!-- Publicly this dashboard is only reachable proxied through the API
     Server artifact at "/api/bot/" (see artifacts/api-server). This <base>
     tag makes the relative fetch("api/status") below resolve correctly
     no matter whether the visited URL has a trailing slash. -->
<base href="/api/bot/" />
<title>XFuture Bot -- Dashboard</title>
<style>
  :root {
    --bg: #0b0f14;
    --card: #121a24;
    --border: #223142;
    --accent: #7c5cff;
    --accent-2: #22d3a6;
    --text: #e7edf5;
    --muted: #8ea0b5;
  }
  * { box-sizing: border-box; }
  body {
    margin: 0;
    font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
    background: radial-gradient(circle at top, #131b26, var(--bg) 60%);
    color: var(--text);
    min-height: 100vh;
    padding: 32px 20px 60px;
  }
  .wrap { max-width: 880px; margin: 0 auto; }
  header { display: flex; align-items: center; justify-content: space-between; margin-bottom: 24px; flex-wrap: wrap; gap: 12px; }
  h1 { font-size: 22px; margin: 0; letter-spacing: 0.3px; }
  h1 span { color: var(--accent-2); }
  .status-pill {
    display: inline-flex; align-items: center; gap: 8px;
    padding: 6px 14px; border-radius: 999px; font-size: 13px; font-weight: 600;
    background: rgba(34, 211, 166, 0.12); color: var(--accent-2); border: 1px solid rgba(34,211,166,0.35);
  }
  .status-pill.offline { background: rgba(255, 90, 90, 0.12); color: #ff7a7a; border-color: rgba(255,90,90,0.35); }
  .dot { width: 8px; height: 8px; border-radius: 50%; background: currentColor; box-shadow: 0 0 8px currentColor; }
  .grid { display: grid; grid-template-columns: 1.4fr 1fr; gap: 18px; }
  @media (max-width: 720px) { .grid { grid-template-columns: 1fr; } }
  .card {
    background: var(--card); border: 1px solid var(--border); border-radius: 16px;
    padding: 20px; margin-bottom: 18px;
  }
  .card h2 { font-size: 14px; text-transform: uppercase; letter-spacing: 0.08em; color: var(--muted); margin: 0 0 14px; }
  .np-title { font-size: 19px; font-weight: 700; margin: 0 0 4px; }
  .np-sub { color: var(--muted); font-size: 13px; margin: 0 0 16px; }
  .bar { height: 6px; border-radius: 999px; background: #1c2733; overflow: hidden; margin-bottom: 8px; }
  .bar-fill { height: 100%; background: linear-gradient(90deg, var(--accent), var(--accent-2)); border-radius: 999px; transition: width 0.6s linear; }
  .times { display: flex; justify-content: space-between; font-size: 12px; color: var(--muted); }
  .empty { color: var(--muted); font-size: 14px; padding: 8px 0; }
  ul.queue { list-style: none; margin: 0; padding: 0; display: flex; flex-direction: column; gap: 10px; }
  ul.queue li { display: flex; justify-content: space-between; gap: 10px; font-size: 14px; padding: 10px 12px; background: #0f1621; border-radius: 10px; border: 1px solid var(--border); }
  ul.queue li .pos { color: var(--accent-2); font-weight: 700; margin-right: 8px; }
  .stat-grid { display: grid; grid-template-columns: repeat(2, 1fr); gap: 12px; }
  .stat { background: #0f1621; border: 1px solid var(--border); border-radius: 12px; padding: 12px 14px; }
  .stat .num { font-size: 22px; font-weight: 700; }
  .stat .label { font-size: 12px; color: var(--muted); margin-top: 2px; }
  .link-row { display: flex; gap: 8px; align-items: center; }
  input.stream-url { flex: 1; background: #0f1621; border: 1px solid var(--border); color: var(--text); padding: 10px 12px; border-radius: 10px; font-size: 13px; }
  button.copy { background: var(--accent); border: none; color: white; padding: 10px 14px; border-radius: 10px; font-size: 13px; cursor: pointer; font-weight: 600; }
  button.copy:hover { opacity: 0.9; }
  footer { text-align: center; color: var(--muted); font-size: 12px; margin-top: 28px; }
</style>
</head>
<body>
  <div class="wrap">
    <header>
      <h1>XFuture <span>Bot</span> Dashboard</h1>
      <div id="status-pill" class="status-pill offline"><span class="dot"></span> Connecting...</div>
    </header>

    <div class="grid">
      <div>
        <div class="card">
          <h2>Now Playing</h2>
          <div id="now-playing">
            <div class="empty">Nothing playing right now.</div>
          </div>
        </div>

        <div class="card">
          <h2>Up Next</h2>
          <ul id="queue" class="queue"></ul>
        </div>
      </div>

      <div>
        <div class="card">
          <h2>Room Stats</h2>
          <div class="stat-grid">
            <div class="stat"><div class="num" id="stat-listeners">0</div><div class="label">Listeners</div></div>
            <div class="stat"><div class="num" id="stat-queue">0</div><div class="label">In Queue</div></div>
            <div class="stat"><div class="num" id="stat-favorites">0</div><div class="label">Favorites Saved</div></div>
            <div class="stat"><div class="num" id="stat-uptime">0m</div><div class="label">Uptime</div></div>
          </div>
        </div>

        <div class="card">
          <h2>Radio Stream URL</h2>
          <p class="np-sub" style="margin-top:-6px;">Paste this into the room's PlayMusic component.</p>
          <div class="link-row">
            <input id="stream-url" class="stream-url" readonly value="" />
            <button class="copy" onclick="copyStream()">Copy</button>
          </div>
        </div>

        <div class="card">
          <h2>Room</h2>
          <div class="np-sub" id="room-id" style="margin:0;">--</div>
        </div>
      </div>
    </div>

    <footer>XFuture Bot &middot; auto-refreshes every 4s</footer>
  </div>

<script>
function fmt(s) {
  s = Math.max(0, Math.floor(s || 0));
  const m = Math.floor(s / 60);
  const sec = s % 60;
  return String(m).padStart(2, "0") + ":" + String(sec).padStart(2, "0");
}

function copyStream() {
  const el = document.getElementById("stream-url");
  el.select();
  document.execCommand("copy");
}

async function refresh() {
  try {
    const res = await fetch("api/status");
    const data = await res.json();

    const pill = document.getElementById("status-pill");
    if (data.connected) {
      pill.className = "status-pill";
      pill.innerHTML = '<span class="dot"></span> Online';
    } else {
      pill.className = "status-pill offline";
      pill.innerHTML = '<span class="dot"></span> Reconnecting...';
    }

    document.getElementById("stream-url").value = data.stream_url || "";
    document.getElementById("room-id").textContent = data.room_id || "--";
    document.getElementById("stat-listeners").textContent = data.listeners ?? 0;
    document.getElementById("stat-queue").textContent = (data.queue || []).length;
    document.getElementById("stat-favorites").textContent = data.favorites_count ?? 0;
    document.getElementById("stat-uptime").textContent = Math.floor((data.uptime_seconds || 0) / 60) + "m";

    const npEl = document.getElementById("now-playing");
    if (data.now_playing) {
      const np = data.now_playing;
      const pct = np.duration ? Math.min(100, (np.position / np.duration) * 100) : 0;
      npEl.innerHTML = `
        <div class="np-title">${np.title}</div>
        <div class="np-sub">requested by @${np.requester} &middot; ❤ ${np.likes}</div>
        <div class="bar"><div class="bar-fill" style="width:${pct}%"></div></div>
        <div class="times"><span>${fmt(np.position)}</span><span>${fmt(np.duration)}</span></div>
      `;
    } else {
      npEl.innerHTML = '<div class="empty">Nothing playing right now. Type !play in the room.</div>';
    }

    const queueEl = document.getElementById("queue");
    const queue = data.queue || [];
    if (queue.length === 0) {
      queueEl.innerHTML = '<div class="empty">Queue is empty.</div>';
    } else {
      queueEl.innerHTML = queue
        .map((s, i) => `<li><span><span class="pos">${i + 1}.</span>${s.title}</span><span>${fmt(s.duration)}</span></li>`)
        .join("");
    }
  } catch (err) {
    const pill = document.getElementById("status-pill");
    pill.className = "status-pill offline";
    pill.innerHTML = '<span class="dot"></span> Unreachable';
  }
}

refresh();
setInterval(refresh, 4000);
</script>
</body>
</html>
"""


def create_app(radio, get_status: Callable[[], dict]) -> Flask:
    """Build the Flask app: dashboard + status API + the radio stream."""
    app = Flask("xfuture_bot_web")

    @app.route("/")
    def dashboard():
        return Response(DASHBOARD_HTML, mimetype="text/html")

    @app.route("/api/status")
    def api_status():
        return jsonify(get_status())

    @app.route("/health")
    @app.route("/healthz")
    def health():
        status = get_status()
        return jsonify({
            # Keep HTTP 200 while the service is alive and retrying its room
            # connection; deployment health checks should not restart a bot
            # that is already recovering from a websocket interruption.
            "status": "ok",
            "connection_status": (
                "connected" if status.get("connected", False) else "reconnecting"
            ),
            "bot": status.get("bot"),
            "connected": status.get("connected", False),
            "ping_age_seconds": status.get("ping_age_seconds"),
            "ping_failures": status.get("ping_failures", 0),
            "last_ping_at": status.get("last_ping_at"),
            "last_ping_error": status.get("last_ping_error"),
            "playing": status.get("now_playing") is not None,
            "uptime_seconds": status.get("uptime_seconds", 0),
            "listeners": status.get("listeners", 0),
        }), 200

    @app.route("/radio/stream")
    def radio_stream():
        q: Queue = radio.add_listener()

        def generate():
            try:
                while True:
                    try:
                        chunk = q.get(timeout=5)
                    except Empty:
                        continue
                    yield chunk
            finally:
                radio.remove_listener(q)

        return Response(
            generate(),
            mimetype="audio/mpeg",
            headers={
                "Cache-Control": "no-cache, no-store, must-revalidate",
                "Pragma": "no-cache",
                "Expires": "0",
                "Connection": "keep-alive",
                "X-Accel-Buffering": "no",
                "Accept-Ranges": "none",
            },
            direct_passthrough=True,
        )

    return app


def keep_alive(app: Flask, port: int) -> threading.Thread:
    """Run the Flask app forever on a background daemon thread."""

    def _run():
        app.run(host="0.0.0.0", port=port, threaded=True, debug=False, use_reloader=False)

    thread = threading.Thread(target=_run, daemon=True, name="keep_alive")
    thread.start()

    def _heartbeat():
        # Keep the local health path exercised while the bot workflow remains
        # alive. This is intentionally local: it does not depend on an
        # external service or expose credentials.
        time.sleep(10)
        url = f"http://127.0.0.1:{port}/healthz"
        while True:
            try:
                with urlopen(url, timeout=5) as response:
                    response.read(1)
            except Exception:
                # The Flask thread may be restarting; the next heartbeat will
                # retry without disturbing the bot or audio loop.
                pass
            time.sleep(30)

    heartbeat_thread = threading.Thread(
        target=_heartbeat,
        daemon=True,
        name="health_heartbeat",
    )
    heartbeat_thread.start()
    return thread
