"""
XFuture Bot -- a Highrise music + emote bot built on highrise-bot-sdk.

Run with:
    python main.py

The Flask "radio" server and the Highrise bot both start from this single
entrypoint. On startup the console prints the public stream URL -- paste
that into the room's PlayMusic component so the room actually plays the
audio this bot is queueing.
"""

from __future__ import annotations

import aiohttp
import asyncio
import datetime
import io
import json
import logging
import os
import random
import re
import shutil
import subprocess
import threading
import time
from dataclasses import dataclass, field, asdict
from collections import deque
from queue import Empty, Full, Queue
from typing import Callable, Optional
from urllib.parse import urlsplit

# fcntl is Unix-only; Windows uses msvcrt for the single-instance lock below.
if os.name == "nt":
    import msvcrt
else:
    import fcntl

from keep_alive import create_app, keep_alive

from highrise import BaseBot, Item, Position, User, converter
from highrise.__main__ import BotDefinition, main as highrise_main
from highrise.models import Error

import yt_dlp

# ============================================================================
# CONFIG -- every bot (bot api + room id) and the icecast stream URL live in
# config.json next to this file. Nothing here is hard-coded anymore.
# ============================================================================

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
CONFIG_FILE = os.path.join(BASE_DIR, "config.json")

# Saved outfits the bot can wear with `!loadfit <name|number>`.
FIT_FILE = os.path.join(BASE_DIR, "fit.json")

# Emote catalog used by `!botemote` / `!botstop`.
BOT_EMOTE_FILE = os.path.join(BASE_DIR, "botemote.json")

# Used when config.json has no "owner" field.
DEFAULT_OWNER = "elphantom"

# Where the bot stands when it joins/reconnects.
BOT_POSITION = Position(x=15.0, y=1.5, z=27.0, facing="FrontRight")

ROLE_RANK = {"user": 0, "vip": 1, "mod": 2, "owner": 3}

# ============================================================================
# WELCOME MESSAGE
# ============================================================================
ROLE_TITLE: dict[str, str] = {
    "owner": "Principal 👨‍⚖️",
    "mod":   "Teacher 👨‍💼",
    "vip":   "Monitors 🧑‍💻",
    "user":  "Student 🧑‍🏫",
}

NEWCOMER_TITLES = (
    "Freshman",
    "Explorer",
    "Angler",
    "Crafter",
)


def _welcome(username: str, role: str, custom_title: Optional[str] = None) -> str:
    return (
        f"<#E0B0FF>🎶<#FFFFFF> Welcome <#FFC0CB>@{username}<#FFFFFF> to the Room! Enjoy unlimited songs, "
        "& nonstop music vibes. 🔥\n"
        "<#FFC0CB>💜<#FFFFFF> Type <#87CEFA>!help<#FFFFFF> for commands and let the music begin! 🎧"
    )


# --- Ticket / VIP economy -------------------------------------------------
GOLD_TIP_UNIT = 5                 # each 5g tip earns the next ticket tier
TICKETS_PER_GOLD_UNIT = 2         # each 5g tip earns 2 tickets
VIP_TIP_THRESHOLD = 500           # gold tipped at once -> instant VIP + unlimited
SUBSCRIBE_FREE_TICKETS = 3        # tickets granted when a user runs !sub

# --- Music / radio ----------------------------------------------------------
# Default stream-server port; each bot in config.json may override it.
DEFAULT_PORT = int(os.environ.get("BOT_PORT", "5000"))
# Root data folder. Each bot keeps its own users/favorites/queue files under
# its configured data_dir (see BotContext below), so nothing is shared.
DATA_DIR = os.path.join(BASE_DIR, "data")
HISTORY_DIR = os.path.join(BASE_DIR, "history")
PLAYLISTS_DIR = os.path.join(BASE_DIR, "playlists")
# Default AutoDJ seed playlist copied into playlists/<bot>.json on first run.
AUTODJ_PLAYLIST_FILE = os.path.join(BASE_DIR, "autodj_playlist.json")
# Bundled fallback seed used only to bootstrap autodj_playlist.json if missing.
PLAYLIST_SEED_FILE = os.path.join(BASE_DIR, "attached_assets", "playlist_seed.json")

EMPTY_QUEUE_REMINDER_SECONDS = 30 * 60  # remind every ~30 minutes while idle
NOW_PLAYING_ANNOUNCE_SECONDS = 80  # re-announce the current song every 80s
QUEUE_DM_COOLDOWN_SECONDS = 15  # throttle the queued-song DM per user so it can't spam
NOWPLAYING_DM_COOLDOWN_SECONDS = 30  # throttle the "your song is playing" DM per user

# Automatic room announcements: (interval_seconds, message)
AUTO_ANNOUNCEMENTS: tuple[tuple[int, str], ...] = (
    (5 * 60, "<#FFFFFF>💖 You can dedicate songs now · !dedicate @user song name"),
    (9 * 60, "<#FFFFFF>🎰 Daily spin is ready! Type !spin and win up to 5 tickets. 🍀"),
    (12 * 60, "<#FFFFFF>🎟 Claimed today's prize yet? Use !spin and try your luck."),
    (15 * 60, "<#FFFFFF>🎧 The radio never stops · !np · !q · free tickets:"),
    (19 * 60, "<#FFFFFF>🎵 Want to play a song? · !play  · tip 10g → 4 tickets"),
    (7 * 60, "<#FFFFFF>💌 DM me !sub in private chat · I gift you 3 tickets to request songs"),
    (11 * 60, "<#FFFFFF>👑 Support me with !sub in DM · get 3 tickets and a thank-you"),
)

# Automatic invite DM broadcast sent to subscribed users.
INVITE_DM_INTERVAL_SECONDS = 45 * 60  # how often the broadcast runs
INVITE_DM_PER_USER_COOLDOWN_SECONDS = 45 * 60  # never DM the same user more often
INVITE_DM_STAGGER_SECONDS = 2.0  # pause between recipients so inboxes don't flood
STREAM_START_TIMEOUT_SECONDS = 20.0  # abort ffmpeg if no audio starts arriving
STREAM_STALL_TIMEOUT_SECONDS = 25.0  # abort ffmpeg if live audio stalls mid-song
MAX_TRACK_OVERPLAY_SECONDS = 30.0  # cap playback slightly past reported duration
HIGHRISE_NP_TITLE_MAX = 60
HIGHRISE_NP_ARTIST_MAX = 26
HIGHRISE_NP_REQUESTER_MAX = 24
ICECAST_RECONNECT_SECONDS = 5  # first retry delay after a push drops
ICECAST_MAX_BACKOFF_SECONDS = 120  # cap for the retry delay
ICECAST_HEALTHY_SECONDS = 20  # pushed this long => connection is good, reset delay
ICECAST_BUFFER_CHUNKS = 64  # max queued chunks (~40s) before ffmpeg is restarted
# After a refused source login (401/403) the bot waits this long before
# retrying, and before each retry it re-reads the icecast URL from config.json.
# A slow retry keeps the console quiet while still letting a corrected
# password/mount come back without restarting the whole bot.
ICECAST_AUTH_RETRY_SECONDS = 300
PROGRESS_BAR_WIDTH = 12
# Larger frame-aligned chunks give the room's remote player more data per
# network write and reduce underruns caused by small proxy scheduling gaps.
STREAM_CHUNK_BYTES = 16 * 1024
STREAM_REPLAY_BUFFER_SECONDS = 5.0
READAHEAD_CHUNKS = 30  # ~10s of 192k MP3 buffered ahead (8 KB chunks)
PRELOAD_LEAD_SECONDS = 15  # start warming the next song this long before the current ends
STREAM_SAMPLE_RATE = 44_100
STREAM_CHANNELS = 2
MAX_REQUEST_DURATION_SECONDS = 7 * 60
RECONNECT_INITIAL_DELAY_SECONDS = 5
RECONNECT_MAX_DELAY_SECONDS = 60
ROOM_PING_INTERVAL_SECONDS = 45
ROOM_PING_TIMEOUT_SECONDS = 12
ROOM_PING_FAILURES_TO_MARK_OFFLINE = 2
ROOM_HEALTH_STALE_SECONDS = 105

logging.basicConfig(
    level=logging.INFO,
    format="[%(asctime)s] %(levelname)s %(name)s: %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("xfuture-bot")


# ============================================================================
# PERSISTENCE -- tiny JSON-file "database", auto-creates data/ on first run
# ============================================================================

_storage_lock = threading.Lock()


def _ensure_data_dir() -> None:
    os.makedirs(DATA_DIR, exist_ok=True)
    os.makedirs(HISTORY_DIR, exist_ok=True)


def _try_lock_nonblocking(handle) -> bool:
    """Take an exclusive, non-blocking lock on an open file handle.

    Returns False if another process already holds the lock.
    """
    try:
        if os.name == "nt":
            handle.seek(0)
            if not handle.read(1):
                handle.seek(0)
                handle.write(" ")
                handle.flush()
            handle.seek(0)
            msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        return False
    return True


def _acquire_bot_instance_lock(lock_file: str):
    os.makedirs(os.path.dirname(lock_file), exist_ok=True)
    handle = open(lock_file, "a+", encoding="utf-8")
    if not _try_lock_nonblocking(handle):
        # On Windows the byte range held by the other process cannot be read
        # back, so msvcrt raises PermissionError here. Treat that as simply
        # "another instance is running" instead of crashing.
        try:
            handle.seek(0)
            existing_pid = handle.read().strip() or "unknown"
        except OSError:
            existing_pid = "unknown"
        log.error(
            "Another XFuture Bot process (PID %s) already owns this bot. "
            "This duplicate will exit without connecting.",
            existing_pid,
        )
        handle.close()
        return None

    handle.seek(0)
    handle.truncate()
    handle.write(str(os.getpid()))
    handle.flush()
    log.info("Single-instance lock acquired for %s (PID %s).", lock_file, os.getpid())
    return handle


def _load_json(path: str, default):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    if not os.path.exists(path):
        _save_json(path, default)
        return default
    try:
        with open(path, "r", encoding="utf-8") as fh:
            return json.load(fh)
    except (json.JSONDecodeError, OSError):
        log.warning("Could not read %s, recreating with defaults.", path)
        _save_json(path, default)
        return default


def _save_json(path: str, value) -> None:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp_path = f"{path}.tmp"
    with open(tmp_path, "w", encoding="utf-8") as fh:
        json.dump(value, fh, indent=2, ensure_ascii=False)
    os.replace(tmp_path, path)


_config_lock = threading.RLock()


def _find_bot_entry(entries: list, token: str, index: int) -> Optional[dict]:
    target = next(
        (
            entry
            for entry in entries
            if isinstance(entry, dict)
            and entry.get("api_token", entry.get("bot_token")) == token
        ),
        None,
    )
    if target is None and 0 <= index < len(entries) and isinstance(entries[index], dict):
        target = entries[index]
    return target


def _load_bot_entry_value(token: str, index: int, key: str):
    with _config_lock:
        try:
            with open(CONFIG_FILE, "r", encoding="utf-8") as fh:
                config = json.load(fh)
        except (OSError, ValueError):
            return None
    entries = config.get("bots") if isinstance(config, dict) else config
    if not isinstance(entries, list):
        return None
    target = _find_bot_entry(entries, token, index)
    if target is None:
        return None
    return target.get(key)


def _update_bot_entry(token: str, index: int, apply) -> None:
    """Re-read config.json, run `apply` on this bot's entry, then write it back.

    Reading first keeps hand edits, other bots' entries and secrets intact;
    the write itself is atomic (`os.replace`).
    """
    with _config_lock:
        try:
            with open(CONFIG_FILE, "r", encoding="utf-8") as fh:
                config = json.load(fh)
        except (OSError, ValueError) as exc:
            log.warning("Could not re-read config.json to update a bot entry: %s", exc)
            return
        entries = config.get("bots") if isinstance(config, dict) else config
        if not isinstance(entries, list):
            return
        target = _find_bot_entry(entries, token, index)
        if target is None:
            log.warning("Could not locate this bot's entry in config.json to update it.")
            return
        apply(target)
        try:
            tmp_path = f"{CONFIG_FILE}.tmp"
            with open(tmp_path, "w", encoding="utf-8") as fh:
                json.dump(config, fh, indent=2, ensure_ascii=False)
                fh.write("\n")
            os.replace(tmp_path, CONFIG_FILE)
        except OSError as exc:
            log.warning("Could not write config.json: %s", exc)


def save_bot_outfit(token: str, index: int, outfit: list[dict]) -> None:
    """Persist a bot's equipped outfit inside its own config.json entry."""
    _update_bot_entry(token, index, lambda entry: entry.update({"bot_outfit": outfit}))


def load_bot_outfit(token: str, index: int) -> Optional[list[Item]]:
    """Read this bot's saved `bot_outfit` from config.json, if configured."""
    raw_outfit = _load_bot_entry_value(token, index, "bot_outfit")
    if not raw_outfit:
        return None
    return normalize_outfit(raw_outfit)


def save_bot_promos(token: str, index: int, promos: dict[str, dict]) -> None:
    """Persist a bot's promo loops inside its own config.json entry."""
    _update_bot_entry(token, index, lambda entry: entry.update({"PROMOS": promos}))


def load_bot_promos(token: str, index: int) -> dict[str, dict]:
    """Read this bot's saved `PROMOS` from config.json."""
    raw_promos = _load_bot_entry_value(token, index, "PROMOS")
    if not isinstance(raw_promos, dict):
        return {}
    result: dict[str, dict] = {}
    for promo_id, data in raw_promos.items():
        if not isinstance(data, dict):
            continue
        msg = str(data.get("message") or "").strip()
        try:
            secs = int(data.get("seconds") or 0)
        except (TypeError, ValueError):
            secs = 0
        if msg and secs >= 5:
            result[str(promo_id)] = {"message": msg, "seconds": secs}
    return result


def _room_id_for_token(token: str) -> str:
    """Look up the room a bot should be in, straight from config.json."""
    try:
        with open(CONFIG_FILE, "r", encoding="utf-8") as fh:
            config = json.load(fh)
    except (OSError, ValueError):
        return ""
    entries = config.get("bots") if isinstance(config, dict) else config
    if not isinstance(entries, list):
        return ""
    for entry in entries:
        if isinstance(entry, dict) and entry.get("api_token", entry.get("bot_token")) == token:
            return str(entry.get("room_id") or "").strip()
    return ""


def _icecast_push_url_for_token(token: str) -> str:
    """Re-read this bot's icecast *source* URL from config.json.

    Used by the icecast push so a corrected password/mount in config.json is
    picked up on the next retry without restarting the bot.
    """
    try:
        with open(CONFIG_FILE, "r", encoding="utf-8") as fh:
            config = json.load(fh)
    except (OSError, ValueError):
        return ""
    entries = config.get("bots") if isinstance(config, dict) else config
    if not isinstance(entries, list):
        return ""
    for entry in entries:
        if isinstance(entry, dict) and entry.get("api_token", entry.get("bot_token")) == token:
            push, _listen = icecast_urls(str(entry.get("icecast_url") or ""))
            return push
    return ""


def install_room_switch_hotfix() -> None:
    """Let !room move a single bot to another room without restarting the app.

    The SDK always reconnects with the room_id it was started with, so we
    override the websocket `room-id` header from config.json on every connect.
    The write from !room lands in config.json first, so the SDK's own
    reconnect loop picks up the new room on its next attempt.
    """
    if getattr(aiohttp.ClientSession, "_xfuture_room_switch", False):
        return
    original_ws_connect = aiohttp.ClientSession.ws_connect

    def ws_connect_with_latest_room(session, url, **kwargs):
        headers = dict(kwargs.get("headers") or {})
        token = headers.get("api-token")
        if token:
            room_id = _room_id_for_token(token)
            if room_id:
                headers["room-id"] = room_id
        kwargs["headers"] = headers
        return original_ws_connect(session, url, **kwargs)

    aiohttp.ClientSession.ws_connect = ws_connect_with_latest_room
    aiohttp.ClientSession._xfuture_room_switch = True


def install_sdk_reconnect_patch() -> None:
    """Make `!restart` safe against aiohttp returning frames with no payload.

    When the bot closes its own websocket (`ws.close()` inside `!restart` /
    `!room`), aiohttp can hand the SDK's receive loop a frame whose `data` is
    ``None``. The SDK only guards against ``WSMsgType.CLOSE``/``CLOSED`` and
    ``WebSocketError``, so ``converter.loads(None, ...)`` raises ``TypeError``
    and tears down the whole TaskGroup. Wrapping ``loads`` to turn a ``None``
    payload into ``ConnectionResetError`` reuses the SDK's own reconnect path
    instead of crashing the process.
    """
    if getattr(converter, "_xfuture_reconnect_patch", False):
        return
    original_loads = converter.loads

    def safe_loads(data, cl):
        if data is None:
            raise ConnectionResetError("websocket payload was None (socket closing)")
        return original_loads(data, cl)

    converter.loads = safe_loads
    converter._xfuture_reconnect_patch = True


class RoleConfig:
    """Per-bot role assignments persisted inside config.json.

    Each bot owns three lists inside its own entry, e.g.

        [{"name": "...", "api_token": "...", "owners": ["alex"],
          "moderators": [], "vips": ["sam"]}]

    Every write re-reads the file first, so hand edits and other bots' entries
    are never clobbered, and the update is atomic (`os.replace`).
    """

    ROLES = ("owner", "mod", "vip")
    KEYS = {
        "owner": "owners",
        "mod": "moderators",
        "vip": "vips",
    }

    def __init__(self, bot_token: str, bot_index: int, initial: dict) -> None:
        self._bot_token = bot_token
        self._index = bot_index
        self._roles: dict[str, list[str]] = {role: [] for role in self.ROLES}
        if isinstance(initial, dict):
            for role, key in self.KEYS.items():
                names = initial.get(key)
                if isinstance(names, list):
                    self._roles[role] = [
                        str(name).strip() for name in names if str(name).strip()
                    ]

    def snapshot(self) -> dict[str, list[str]]:
        with _config_lock:
            return {role: list(names) for role, names in self._roles.items()}

    def role_of(self, username: str) -> Optional[str]:
        """Highest role this username holds in config.json, or None."""
        name = (username or "").strip().lower()
        if not name:
            return None
        with _config_lock:
            for role in self.ROLES:
                if any(existing.lower() == name for existing in self._roles[role]):
                    return role
        return None

    def add(self, username: str, role: str) -> None:
        if role not in self.ROLES:
            return
        self._update(role, username, add=True)

    def remove(self, username: str) -> None:
        for role in self.ROLES:
            self._update(role, username, add=False)

    def _update(self, role: str, username: str, add: bool) -> None:
        username = (username or "").strip()
        if not username:
            return
        with _config_lock:
            names = self._roles[role]
            if add:
                if not any(existing.lower() == username.lower() for existing in names):
                    names.append(username)
            else:
                self._roles[role] = [
                    existing for existing in names if existing.lower() != username.lower()
                ]
            self._persist()

    def _persist(self) -> None:
        def _write(entry: dict) -> None:
            entry.pop("admins", None)
            for role, key in self.KEYS.items():
                entry[key] = list(self._roles[role])

        _update_bot_entry(self._bot_token, self._index, _write)


def _ensure_autodj_playlist_file(path: str = AUTODJ_PLAYLIST_FILE) -> None:
    """Create a bot's AutoDJ playlist file from the default playlist if missing."""
    if os.path.exists(path):
        return
    seed: list = []
    for source in (AUTODJ_PLAYLIST_FILE, PLAYLIST_SEED_FILE):
        if os.path.abspath(source) == os.path.abspath(path) or not os.path.exists(source):
            continue
        try:
            with open(source, "r", encoding="utf-8") as fh:
                loaded = json.load(fh)
            if isinstance(loaded, list):
                seed = loaded
                break
        except (OSError, ValueError) as exc:
            log.warning("Could not read playlist seed %s: %s", source, exc)
    _save_json(path, seed)


def load_autodj_playlist(path: str = AUTODJ_PLAYLIST_FILE) -> list[dict]:
    """Read a bot's AutoDJ playlist file into normalized track entries."""
    with _storage_lock:
        _ensure_autodj_playlist_file(path)
        raw = _load_json(path, [])
    if not isinstance(raw, list):
        return []
    entries: list[dict] = []
    for index, item in enumerate(raw, start=1):
        if isinstance(item, str):
            query = item.strip()
            title = query
            video_id = ""
            duration = 0
            added_by = "AutoDJ"
        elif isinstance(item, dict):
            query = str(
                item.get("query") or item.get("webpage_url") or item.get("url") or ""
            ).strip()
            title = str(item.get("title") or query).strip()
            video_id = str(item.get("video_id") or "").strip()
            try:
                duration = int(item.get("duration") or 0)
            except (TypeError, ValueError):
                duration = 0
            added_by = str(item.get("added_by") or "AutoDJ").strip()
        else:
            continue
        if not query:
            continue
        entries.append(
            {
                "video_id": video_id or f"autodj-{index:03d}-{query}",
                "title": title,
                "webpage_url": query,
                "duration": duration,
                "added_by": added_by,
            }
        )
    return entries


def add_autodj_song(song: "Song", path: str = AUTODJ_PLAYLIST_FILE) -> bool:
    """Append a resolved Song to a bot's AutoDJ playlist unless already present."""
    with _storage_lock:
        _ensure_autodj_playlist_file(path)
        raw = _load_json(path, [])
        if not isinstance(raw, list):
            raw = []
        for entry in raw:
            if isinstance(entry, str) and entry.strip() == song.webpage_url:
                return False
            if isinstance(entry, dict):
                existing_query = str(
                    entry.get("query") or entry.get("webpage_url") or entry.get("url") or ""
                ).strip()
                existing_vid = str(entry.get("video_id") or "").strip()
                if existing_query == song.webpage_url or (song.video_id and existing_vid == song.video_id):
                    return False
        raw.append(
            {
                "title": song.title,
                "query": song.webpage_url,
                "video_id": song.video_id,
                "duration": song.duration,
                "added_by": song.requester,
            }
        )
        _save_json(path, raw)
        return True


def remove_autodj_song(index: int, path: str = AUTODJ_PLAYLIST_FILE) -> Optional[dict]:
    """Remove 1-based track index (matching !playlist numbering) from a bot's AutoDJ playlist."""
    with _storage_lock:
        _ensure_autodj_playlist_file(path)
        raw = _load_json(path, [])
        if not isinstance(raw, list) or index < 1:
            return None
        valid_positions: list[tuple[int, dict]] = []
        for raw_idx, item in enumerate(raw):
            if isinstance(item, str):
                query = item.strip()
                title = query
            elif isinstance(item, dict):
                query = str(
                    item.get("query") or item.get("webpage_url") or item.get("url") or ""
                ).strip()
                title = str(item.get("title") or query).strip()
            else:
                continue
            if not query:
                continue
            valid_positions.append((raw_idx, {"title": title, "query": query}))
        if index > len(valid_positions):
            return None
        raw_idx, entry = valid_positions[index - 1]
        raw.pop(raw_idx)
        _save_json(path, raw)
        return entry


def clear_autodj_playlist(path: str = AUTODJ_PLAYLIST_FILE) -> int:
    """Remove all songs from a bot's AutoDJ playlist and return how many valid songs were removed."""
    with _storage_lock:
        _ensure_autodj_playlist_file(path)
        raw = _load_json(path, [])
        count = 0
        if isinstance(raw, list):
            for item in raw:
                if isinstance(item, str) and item.strip():
                    count += 1
                elif isinstance(item, dict) and str(
                    item.get("query") or item.get("webpage_url") or item.get("url") or ""
                ).strip():
                    count += 1
        _save_json(path, [])
        return count


class Store:
    """Thread-safe JSON persistence for users, favorites and settings."""

    def __init__(self, data_dir: str, autodj_file: Optional[str] = None) -> None:
        # Each bot owns its own data_dir and autodj_file, so two bots in one
        # process never share users / favorites / settings / AutoDJ playlists.
        os.makedirs(data_dir, exist_ok=True)
        self.data_dir = data_dir
        self.autodj_file = autodj_file or os.path.join(data_dir, "autodj_playlist.json")
        self.users_file = os.path.join(data_dir, "users.json")
        self.favorites_file = os.path.join(data_dir, "favorites.json")
        self.settings_file = os.path.join(data_dir, "settings.json")
        with _storage_lock:
            self.users: dict = _load_json(self.users_file, {})
            self.favorites: list = _load_json(self.favorites_file, [])
            self.settings: dict = _load_json(
                self.settings_file,
                {"flist_enabled": True, "flist_index": 0, "free_mode": False},
            )
            updated_users = False
            for record in self.users.values():
                if not isinstance(record, dict):
                    continue
                if record.get("title") == "Animal Friend":
                    record.pop("title", None)
                    updated_users = True
                if record.get("role") == "admin":
                    record["role"] = "user"
                    updated_users = True
            if updated_users:
                _save_json(self.users_file, self.users)
        _ensure_autodj_playlist_file(self.autodj_file)

    # -- users --------------------------------------------------------------
    def get_user(self, user_id: str, username: str) -> dict:
        with _storage_lock:
            record = self.users.get(user_id)
            if record is None:
                record = {
                    "username": username,
                    "role": "user",
                    "tickets": 0,
                    "total_tipped": 0,
                }
                self.users[user_id] = record
                _save_json(self.users_file, self.users)
            else:
                # keep the display name fresh
                if record.get("username") != username:
                    record["username"] = username
                    _save_json(self.users_file, self.users)
            return record

    def save_users(self) -> None:
        with _storage_lock:
            _save_json(self.users_file, self.users)

    def find_user_id(self, username: str) -> Optional[str]:
        """Return the stored user id for a username, or None if never seen."""
        target = (username or "").strip().lower()
        if not target:
            return None
        with _storage_lock:
            for user_id, record in self.users.items():
                if not isinstance(record, dict):
                    continue
                if str(record.get("username", "")).strip().lower() == target:
                    return user_id
        return None

    def set_role(self, user_id: str, username: str, role: str) -> None:
        record = self.get_user(user_id, username)
        record["role"] = role
        self.save_users()

    def set_title(self, user_id: str, username: str, title: str) -> None:
        record = self.get_user(user_id, username)
        record["title"] = title
        self.save_users()

    def consume_ticket(self, user_id: str, username: str) -> bool:
        record = self.get_user(user_id, username)
        if record["tickets"] > 0:
            record["tickets"] -= 1
            self.save_users()
            return True
        return False

    def add_tickets(self, user_id: str, username: str, amount: int) -> int:
        with _storage_lock:
            record = self.users.get(user_id)
            if record is None:
                record = {
                    "username": username,
                    "role": "user",
                    "tickets": 0,
                    "total_tipped": 0,
                }
                self.users[user_id] = record
            else:
                record["username"] = username
                record["tickets"] = int(record.get("tickets", 0))
            record["tickets"] += amount
            _save_json(self.users_file, self.users)
            return record["tickets"]

    def is_subscribed(self, user_id: str) -> bool:
        with _storage_lock:
            record = self.users.get(user_id)
            return bool(record and record.get("subscribed"))

    def username_for(self, user_id: str) -> Optional[str]:
        """Return the cached display name for a user id, or None if unknown."""
        with _storage_lock:
            record = self.users.get(user_id)
        if isinstance(record, dict):
            name = record.get("username")
            if name:
                return str(name)
        return None

    def subscribed_users(self) -> list[tuple[str, str]]:
        """Return (user_id, username) for every currently subscribed user."""
        with _storage_lock:
            return [
                (uid, str(record.get("username", "")))
                for uid, record in self.users.items()
                if isinstance(record, dict) and record.get("subscribed")
            ]

    def subscribe(self, user_id: str, username: str) -> tuple[dict, bool]:
        """Create/reactivate a profile and grant the welcome tickets once."""
        record = self.get_user(user_id, username)
        granted = False
        if not record.get("subscribed"):
            record["subscribed"] = True
            record["tickets"] = int(record.get("tickets", 0)) + SUBSCRIBE_FREE_TICKETS
            granted = True
            self.save_users()
        return record, granted

    def unsubscribe(self, user_id: str) -> bool:
        with _storage_lock:
            if self.users.pop(user_id, None) is not None:
                _save_json(self.users_file, self.users)
                return True
            return False

    def register_tip(self, user_id: str, username: str, gold: int) -> dict:
        record = self.get_user(user_id, username)
        record["total_tipped"] += gold
        became_vip = False
        tickets_added = 0
        if gold >= VIP_TIP_THRESHOLD and record["role"] not in ("owner", "mod", "vip"):
            record["role"] = "vip"
            became_vip = True
        elif record["role"] == "user":
            tickets_added = (gold // GOLD_TIP_UNIT) * TICKETS_PER_GOLD_UNIT
            record["tickets"] += tickets_added
        self.save_users()
        return {
            "record": record,
            "became_vip": became_vip,
            "tickets_added": tickets_added,
        }

    # -- favorites ------------------------------------------------------------
    def add_favorite(self, song: "Song") -> bool:
        with _storage_lock:
            for entry in self.favorites:
                if entry["webpage_url"] == song.webpage_url:
                    return False
            self.favorites.append(
                {
                    "video_id": song.video_id,
                    "title": song.title,
                    "webpage_url": song.webpage_url,
                    "duration": song.duration,
                    "added_by": song.requester,
                }
            )
            _save_json(self.favorites_file, self.favorites)
            return True

    def _pick_shuffled(self, items_by_id: dict[str, dict], prefix: str) -> Optional[dict]:
        """Return the next item from a shuffled bag without repeats."""
        with _storage_lock:
            if not items_by_id:
                return None
            item_ids = list(items_by_id)
            order_key = f"{prefix}_order"
            index_key = f"{prefix}_index"
            last_key = f"{prefix}_last"

            order = self.settings.get(order_key)
            if (
                not isinstance(order, list)
                or len(order) != len(item_ids)
                or set(map(str, order)) != set(item_ids)
            ):
                order = item_ids[:]
                random.shuffle(order)
                self.settings[order_key] = order
                self.settings[index_key] = 0

            index = int(self.settings.get(index_key, 0))
            if index >= len(order):
                order = item_ids[:]
                random.shuffle(order)
                if len(order) > 1 and order[0] == self.settings.get(last_key):
                    order[0], order[1] = order[1], order[0]
                self.settings[order_key] = order
                self.settings[index_key] = 0
                index = 0

            selected_id = str(order[index])
            last_id = self.settings.get(last_key)
            if len(order) > 1 and selected_id == last_id:
                swap_index = index + 1 if index + 1 < len(order) else 0
                order[index], order[swap_index] = order[swap_index], order[index]
                selected_id = str(order[index])

            self.settings[index_key] = index + 1
            self.settings[last_key] = selected_id
            _save_json(self.settings_file, self.settings)
            return items_by_id.get(selected_id)

    def next_favorite(self) -> Optional[dict]:
        """Return the next favorite from a shuffled bag without repeats."""
        with _storage_lock:
            if not self.favorites:
                return None
            favorite_by_id = {str(item["video_id"]): item for item in self.favorites}
        return self._pick_shuffled(favorite_by_id, "flist")

    def next_autodj(self) -> Optional[dict]:
        """Return the next song from this bot's AutoDJ playlist without repeats."""
        entries = load_autodj_playlist(self.autodj_file)
        if not entries:
            return None
        by_id = {str(item["video_id"]): item for item in entries}
        return self._pick_shuffled(by_id, "autodj")

    def favorites_snapshot(self) -> list[dict]:
        with _storage_lock:
            return list(self.favorites)

    def update_favorite_media(self, entry: dict, data: dict) -> None:
        """Remember a seed favourite's real video id once it has been resolved.

        Seeded entries only carry a search query and a placeholder id. After the
        first download we store the resolved id/duration so the next rotation
        plays straight from the shared cache instead of downloading again.
        """
        video_id = str(data.get("video_id") or "").strip()
        if not video_id or video_id == entry.get("video_id"):
            return
        with _storage_lock:
            entry["video_id"] = video_id
            entry["duration"] = int(data.get("duration") or 0)
            _save_json(self.favorites_file, self.favorites)

    def roles_snapshot(self) -> dict[str, list[str]]:
        """Map each assignable role to the usernames that currently hold it."""
        groups: dict[str, list[str]] = {"owner": [], "mod": [], "vip": []}
        with _storage_lock:
            for record in self.users.values():
                if not isinstance(record, dict):
                    continue
                role = str(record.get("role") or "").lower()
                username = str(record.get("username") or "").strip()
                if username and role in groups:
                    groups[role].append(username)
        return groups

    def remove_favorite(self, index: int) -> Optional[dict]:
        with _storage_lock:
            if index < 1 or index > len(self.favorites):
                return None
            removed = self.favorites.pop(index - 1)
            _save_json(self.favorites_file, self.favorites)
            return removed

    # -- settings -------------------------------------------------------------
    def toggle_flist(self) -> bool:
        with _storage_lock:
            self.settings["flist_enabled"] = not self.settings.get("flist_enabled", True)
            _save_json(self.settings_file, self.settings)
            return self.settings["flist_enabled"]

    @property
    def flist_enabled(self) -> bool:
        return self.settings.get("flist_enabled", True)

    def set_free_mode(self, enabled: bool) -> None:
        with _storage_lock:
            self.settings["free_mode"] = enabled
            _save_json(self.settings_file, self.settings)

    @property
    def free_mode(self) -> bool:
        return self.settings.get("free_mode", False)

    def set_bot_emote(self, value: Optional[object]) -> None:
        with _storage_lock:
            if value is None:
                self.settings.pop("bot_emote", None)
            else:
                self.settings["bot_emote"] = value
            _save_json(self.settings_file, self.settings)

    @property
    def bot_emote(self) -> Optional[object]:
        value = self.settings.get("bot_emote")
        if value == "all":
            return "all"
        if isinstance(value, dict) and value.get("id"):
            return dict(value)
        return None


def has_unlimited_requests(role: str) -> bool:
    return role in ("owner", "mod", "vip")


def is_staff(role: str) -> bool:
    return role in ("owner", "mod")


# ============================================================================
# MUSIC -- yt-dlp metadata resolver (songs are streamed, never downloaded)
# ============================================================================


@dataclass
class Song:
    video_id: str
    title: str
    webpage_url: str
    stream_url: str  # direct, playable audio URL handed straight to ffmpeg
    duration: int  # seconds
    requester: str
    likes: int = 0
    uploader: str = ""  # YouTube channel name shown on the request card
    http_headers: dict = field(default_factory=dict)
    gifted_to: str = ""
    gifted_by: str = ""


def _stream_headers(info: dict) -> dict:
    """HTTP headers ffmpeg needs to fetch the CDN audio URL directly."""
    headers = dict(info.get("http_headers") or {})
    # Let ffmpeg negotiate transport encoding itself; passing yt-dlp's value
    # can make it wait for a gzip/br response it does not decode.
    headers.pop("Accept-Encoding", None)
    return headers


_YOUTUBE_CLIENT_PROFILES: tuple[Optional[list[str]], ...] = (
    None,
    ["web_safari", "mweb", "web"],
    ["tv_simply", "android", "ios", "tv"],
)


def _available_js_runtimes() -> dict[str, dict]:
    """Return yt-dlp js_runtimes config for installed JavaScript engines."""
    candidates = (("deno", "deno"), ("node", "node"), ("bun", "bun"), ("quickjs", "qjs"))
    runtimes: dict[str, dict] = {}
    for name, binary in candidates:
        path = shutil.which(binary)
        if path:
            runtimes[name] = {"path": path}
    return runtimes or {"deno": {}}


def _extract_stream_target(candidate: dict) -> tuple[Optional[str], dict]:
    """Extract (stream_url, http_headers) from a yt-dlp entry or its formats."""
    stream_url = candidate.get("url")
    if stream_url:
        return stream_url, _stream_headers(candidate)
    for fmt in candidate.get("requested_formats") or ():
        if not isinstance(fmt, dict):
            continue
        if fmt.get("acodec") != "none" and fmt.get("url"):
            return fmt["url"], (_stream_headers(fmt) or _stream_headers(candidate))
    return None, {}


def _run_ytdlp(query: str) -> dict:
    """Blocking yt-dlp metadata lookup. Runs on a worker thread.

    Nothing is written to disk: yt-dlp resolves the best audio format and the
    direct CDN stream URL, which ffmpeg then reads and encodes live.
    """
    is_url = bool(re.match(r"^https?://", query))
    # Prefer YouTube search results (single then multi-result fallback) before
    # falling back to SoundCloud when YouTube blocks or lacks a playable entry.
    search_terms = (
        [query]
        if is_url
        else [
            f"ytsearch1:{query}",
            f"ytsearch5:{query}",
            f"scsearch1:{query}",
            f"scsearch5:{query}",
        ]
    )
    ydl_opts = {
        "format": "bestaudio/best",
        "noplaylist": True,
        "quiet": True,
        "no_warnings": True,
        "socket_timeout": 15,
        "retries": 6,
        "extractor_retries": 3,
        "retry_sleep": {"http": 1.5, "extractor": 2},
        "default_search": "ytsearch1",
        "geo_bypass": True,
        "nocheckcertificate": True,
        "js_runtimes": _available_js_runtimes(),
        "remote_components": ["ejs:github"],
    }
    last_error: Optional[Exception] = None
    for search_term in search_terms:
        is_soundcloud = search_term.startswith(("scsearch1:", "scsearch5:")) or "soundcloud.com" in search_term.lower()
        client_profiles: tuple[Optional[list[str]], ...] = (None,) if is_soundcloud else _YOUTUBE_CLIENT_PROFILES
        for profile in client_profiles:
            # Retry transient network/extractor hiccups on the primary client
            # for direct URLs, and fail over rapidly through fallback profiles.
            attempts = 2 if (is_url and profile is None) else 1
            for attempt in range(attempts):
                try:
                    options = dict(ydl_opts)
                    if not is_url:
                        options.update(
                            {
                                "retries": 3,
                                "extractor_retries": 2,
                                "retry_sleep": {"http": 0.5, "extractor": 1},
                            }
                        )
                    if profile is not None:
                        options["extractor_args"] = {"youtube": {"player_client": profile}}
                    # Allow multi-result searches to skip unavailable entries
                    # and pick the first playable match.
                    if search_term.startswith(("ytsearch5:", "scsearch5:")):
                        options["ignoreerrors"] = True
                        options["playlistend"] = 5
                    with yt_dlp.YoutubeDL(options) as ydl:
                        info = ydl.extract_info(search_term, download=False)

                    entries = [e for e in info.get("entries", []) if e] if isinstance(info, dict) else []
                    candidates = entries or ([info] if isinstance(info, dict) else [])
                    for candidate in candidates:
                        if candidate.get("is_live"):
                            continue
                        video_id = candidate.get("id")
                        stream_url, stream_headers = _extract_stream_target(candidate)
                        if not video_id or not stream_url:
                            continue
                        return {
                            "video_id": video_id,
                            "title": candidate.get("title", "Unknown title"),
                            "webpage_url": candidate.get("webpage_url")
                            or f"https://www.youtube.com/watch?v={video_id}",
                            "stream_url": stream_url,
                            "duration": int(candidate.get("duration") or 0),
                            "uploader": candidate.get("uploader")
                            or candidate.get("channel")
                            or "YouTube",
                            "http_headers": stream_headers,
                        }
                    raise ValueError("No playable result found.")
                except Exception as exc:
                    last_error = exc
                    if attempt < attempts - 1:
                        time.sleep(1)

    raise last_error or ValueError("No playable result found.")


async def resolve_song(
    query: str,
    requester: str,
    gifted_to: str = "",
    gifted_by: str = "",
) -> Song:
    data = await asyncio.to_thread(_run_ytdlp, query)
    return Song(
        video_id=data["video_id"],
        title=data["title"],
        webpage_url=data["webpage_url"],
        stream_url=data["stream_url"],
        duration=data["duration"],
        requester=requester,
        uploader=data.get("uploader") or "",
        http_headers=data.get("http_headers") or {},
        gifted_to=gifted_to,
        gifted_by=gifted_by,
    )


def _ffmpeg_stream_args(song: Song) -> list[str]:
    """ffmpeg command that reads the song's direct URL and emits CBR MP3 frames.

    Provider CDN URLs are short-lived and can drop mid-song, so the HTTP
    reconnect options let ffmpeg resume instead of ending the track early.
    """
    args = [
        "ffmpeg",
        "-hide_banner",
        "-loglevel",
        "error",
        "-nostdin",
        "-rw_timeout",
        "15000000",
        "-reconnect",
        "1",
        "-reconnect_streamed",
        "1",
        "-reconnect_delay_max",
        "10",
    ]
    headers = song.http_headers or {}
    if headers:
        args += [
            "-headers",
            "".join(f"{name}: {value}\r\n" for name, value in headers.items()),
        ]
    args += [
        "-i",
        song.stream_url,
        "-vn",
        "-ac",
        str(STREAM_CHANNELS),
        "-ar",
        str(STREAM_SAMPLE_RATE),
        "-c:a",
        "libmp3lame",
        "-b:a",
        "192k",
        "-write_xing",
        "0",
        "-id3v2_version",
        "0",
        "-map_metadata",
        "-1",
        "-f",
        "mp3",
        "pipe:1",
    ]
    return args


def _mp3_frame_info(header: bytes) -> Optional[tuple[int, float]]:
    """Return (frame_bytes, frame_seconds) for an MPEG Layer III header."""
    if len(header) < 4:
        return None

    first, second, third, _fourth = header[:4]
    if first != 0xFF or (second & 0xE0) != 0xE0:
        return None

    version_id = (second >> 3) & 0x03
    layer = (second >> 1) & 0x03
    if version_id == 1 or layer != 1:  # reserved version or not Layer III
        return None

    bitrate_index = (third >> 4) & 0x0F
    sample_rate_index = (third >> 2) & 0x03
    padding = (third >> 1) & 0x01
    bitrates = {
        3: (None, 32, 40, 48, 56, 64, 80, 96, 112, 128, 160, 192, 224, 256, 320, None),
        2: (None, 8, 16, 24, 32, 40, 48, 56, 64, 80, 96, 112, 128, 144, 160, None),
        0: (None, 8, 16, 24, 32, 40, 48, 56, 64, 80, 96, 112, 128, 144, 160, None),
    }
    sample_rates = {
        3: (44_100, 48_000, 32_000, None),
        2: (22_050, 24_000, 16_000, None),
        0: (11_025, 12_000, 8_000, None),
    }
    bitrate = bitrates[version_id][bitrate_index]
    sample_rate = sample_rates[version_id][sample_rate_index]
    if bitrate is None or sample_rate is None:
        return None

    coefficient = 144 if version_id == 3 else 72
    frame_size = (coefficient * bitrate * 1000) // sample_rate + padding
    samples_per_frame = 1152 if version_id == 3 else 576
    return frame_size, samples_per_frame / sample_rate


def _iter_mp3_frames(read: Callable[[int], bytes]):
    """Yield complete MP3 frames from a file-like reader.

    A listener can connect between any two broadcasts, so the broadcaster must
    never send a partial frame as the first chunk. The normalized files should
    contain only CBR MPEG Layer III frames; scanning also tolerates a small
    leading header if one is encountered.

    When ffmpeg exits or crashes the stdout pipe closes and ``read`` raises
    ``ValueError``; treat that as a clean end-of-stream.
    """
    buffer = bytearray()
    eof = False

    def _safe_read(n):
        nonlocal eof
        if eof:
            return b""
        try:
            return read(n)
        except ValueError:
            eof = True
            return b""

    while True:
        while len(buffer) < 4 and not eof:
            chunk = _safe_read(8192)
            if chunk:
                buffer.extend(chunk)
            else:
                eof = True
        if not buffer or (len(buffer) < 4 and eof):
            return

        info = _mp3_frame_info(buffer[:4])
        while info is None:
            del buffer[0]
            while len(buffer) < 4 and not eof:
                chunk = _safe_read(8192)
                if chunk:
                    buffer.extend(chunk)
                else:
                    eof = True
            if len(buffer) < 4 and eof:
                return
            info = _mp3_frame_info(buffer[:4])

        frame_size, frame_seconds = info
        while len(buffer) < frame_size and not eof:
            chunk = _safe_read(8192)
            if chunk:
                buffer.extend(chunk)
            else:
                eof = True
        if len(buffer) < frame_size:
            raise RuntimeError("truncated MP3 frame in normalized stream")

        frame = bytes(buffer[:frame_size])
        del buffer[:frame_size]
        yield frame, frame_seconds


def _group_mp3_frames(frames):
    """Group complete frames into network-sized chunks without splitting one."""
    pending = bytearray()
    pending_seconds = 0.0
    for frame, frame_seconds in frames:
        if pending and len(pending) + len(frame) > STREAM_CHUNK_BYTES:
            yield bytes(pending), pending_seconds
            pending.clear()
            pending_seconds = 0.0
        pending.extend(frame)
        pending_seconds += frame_seconds
    if pending:
        yield bytes(pending), pending_seconds


class ReadAhead:
    """One song's ffmpeg, read in the background so audio is buffered before it is needed."""

    def __init__(self, song: Song) -> None:
        self.song = song
        self.errors: deque[str] = deque(maxlen=4)
        self.proc = subprocess.Popen(
            _ffmpeg_stream_args(song),
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        self._chunks: Queue = Queue(maxsize=READAHEAD_CHUNKS)
        self._closed = False
        threading.Thread(
            target=RadioPlayer._collect_ffmpeg_errors,
            args=(self.proc, self.errors),
            daemon=True,
            name="radio-song-errors",
        ).start()
        threading.Thread(target=self._fill, daemon=True, name="radio-readahead").start()

    def _put(self, data: bytes) -> None:
        while not self._closed:
            try:
                self._chunks.put(data, timeout=1)
                return
            except Full:
                pass

    def _fill(self) -> None:
        try:
            while data := self.proc.stdout.read1(8192):
                self._put(data)
        except (OSError, ValueError):
            pass
        self._put(b"")  # end-of-stream marker

    def read(self, _size: int) -> bytes:
        return self._chunks.get()

    def close(self) -> None:
        self._closed = True
        RadioPlayer._stop_process(self.proc)


# ============================================================================
# RADIO -- background player thread + Flask broadcast endpoint
# ============================================================================


class RadioPlayer:
    """
    Owns the play queue, the currently-playing song, and a real-time audio
    broadcaster so Highrise's PlayMusic component (pointed at /radio/stream)
    always hears whatever XFuture Bot is currently playing.
    """

    def __init__(self, store: "Store", data_dir: str) -> None:
        # Each bot gets its own RadioPlayer with its own queue and its own
        # persisted files, so two bots never share songs or stream audio.
        self.store = store
        self.data_dir = data_dir
        self.queue_file = os.path.join(data_dir, "queue.json")
        self.now_playing_file = os.path.join(data_dir, "now_playing.json")
        self.history_file = ""
        self.room_id = ""
        # Owner-set room invite link (config.json "room_link"); shown in DMs.
        self.room_link = ""
        self.queue: list[Song] = []
        self.current: Optional[Song] = None
        self.position_seconds: float = 0.0
        self.playing: bool = False
        self._skip_event = threading.Event()
        self._lock = threading.Lock()
        self._listeners: list[Queue] = []
        self._recent_chunks: deque[tuple[bytes, float]] = deque()
        self._recent_seconds = 0.0
        self._prefetched_song: Optional[Song] = None
        self._prefetch_in_progress = False
        self._prefetch_done = threading.Event()
        # ffmpeg process currently encoding the playing song, so a skip can
        # stop it immediately instead of waiting for the next chunk.
        self._active_proc: Optional[subprocess.Popen] = None
        self._preload: Optional[ReadAhead] = None
        self._chat_loop: Optional[asyncio.AbstractEventLoop] = None
        self._bot: Optional["XFutureBot"] = None
        self._last_empty_notice = 0.0
        # Last time each requester was DM'd a "now playing" notice (monotonic),
        # so the same user's inbox cannot be flooded.
        self._nowplaying_dm_last: dict[str, float] = {}
        self._silence_frames = self._make_silence_frames()
        # When an icecast source URL is configured, live chunks are mirrored to
        # a pump thread that pushes the same audio to the icecast server.
        self._icecast_sink: Optional[Queue] = None
        self._icecast_stop = threading.Event()
        self._icecast_thread: Optional[threading.Thread] = None
        self._icecast_push_url = ""
        self._icecast_refresh: Optional[Callable[[], str]] = None
        self._restore_state()

    # -- queue persistence -------------------------------------------------------
    @staticmethod
    def _song_to_dict(song: Song) -> dict:
        return asdict(song)

    @staticmethod
    def _song_from_dict(d: dict) -> Optional[Song]:
        try:
            return Song(**d)
        except Exception:
            return None

    def _save_queue(self) -> None:
        """Persist queue to disk (called under self._lock already held or not — safe either way)."""
        try:
            data = [self._song_to_dict(s) for s in self.queue]
            _save_json(self.queue_file, data)
        except Exception as exc:
            log.warning("Could not save queue: %s", exc)

    def _save_now_playing(self, song: Optional[Song]) -> None:
        try:
            _save_json(self.now_playing_file, self._song_to_dict(song) if song else None)
        except Exception as exc:
            log.warning("Could not save now_playing: %s", exc)

    def _save_history(self, song: Song) -> None:
        """Append a finished song to this bot's history JSON (last 50 kept)."""
        if not self.history_file:
            return
        try:
            history = _load_json(self.history_file, [])
            if not isinstance(history, list):
                history = []
            entry = {
                "title": song.title,
                "requester": song.requester,
                "duration": song.duration,
                "played_at": datetime.datetime.now().isoformat(),
            }
            if song.gifted_to:
                entry["gifted_to"] = song.gifted_to
            if song.gifted_by:
                entry["gifted_by"] = song.gifted_by
            history.append(entry)
            # Keep only the most recent 50 entries.
            if len(history) > 50:
                history = history[-50:]
            _save_json(self.history_file, history)
        except Exception as exc:
            log.warning("Could not save history: %s", exc)

    def load_history(self, limit: int = 10) -> list[dict]:
        """Return the last *limit* played songs (newest first)."""
        if not self.history_file:
            return []
        try:
            history = _load_json(self.history_file, [])
            if not isinstance(history, list):
                return []
            return list(reversed(history))[:limit]
        except Exception:
            return []

    def _restore_state(self) -> None:
        """On startup, reload the queue and re-prepend any song that was mid-play."""
        try:
            raw_queue = _load_json(self.queue_file, [])
            songs = [self._song_from_dict(d) for d in raw_queue if isinstance(d, dict)]
            self.queue = [s for s in songs if s is not None]
        except Exception as exc:
            log.warning("Could not restore queue: %s", exc)
            self.queue = []

        try:
            raw_np = _load_json(self.now_playing_file, None)
            if raw_np and isinstance(raw_np, dict):
                # Do not replay a song from the beginning after a restart. The
                # live stream resumes with the queue/favorites rotation instead
                # of repeating the interrupted song.
                log.info("Skipping interrupted song on restart: %s", raw_np.get("title"))
            _save_json(self.now_playing_file, None)
        except Exception as exc:
            log.warning("Could not restore now_playing: %s", exc)

        if self.queue:
            log.info("Queue restored with %d song(s).", len(self.queue))
            _save_json(self.queue_file, [self._song_to_dict(s) for s in self.queue])

    # -- wiring back to the async bot ---------------------------------------
    def bind_bot(self, bot: "XFutureBot", loop: asyncio.AbstractEventLoop) -> None:
        self._bot = bot
        self._chat_loop = loop

    def _bot_ready(self) -> bool:
        return (
            self._chat_loop is not None
            and not self._chat_loop.is_closed()
            and self._bot is not None
            and getattr(self._bot, "highrise", None) is not None
        )

    @staticmethod
    def _log_announce_error(future) -> None:
        try:
            future.result()
        except asyncio.CancelledError:
            pass
        except Exception as exc:
            log.warning("Could not announce in room: %s", exc)

    def announce(self, message: str) -> None:
        if not self._bot_ready():
            log.info("[chat suppressed, bot not ready] %s", message)
            return
        try:
            future = asyncio.run_coroutine_threadsafe(
                self._bot.highrise.chat(message), self._chat_loop
            )
            future.add_done_callback(self._log_announce_error)
        except Exception as exc:
            # A reconnect can close the old asyncio loop between the readiness
            # check and this call. Chat failure must never stop the radio thread.
            log.warning("Could not announce in room: %s", exc)

    def whisper(self, user_id: str, message: str) -> None:
        if not self._bot_ready():
            return
        asyncio.run_coroutine_threadsafe(
            self._bot.highrise.send_whisper(user_id, message), self._chat_loop
        )

    def dm(self, user_id: str, message: str) -> None:
        """Send a direct (conversation) message to a user, not a room whisper."""
        if not self._bot_ready():
            return
        try:
            asyncio.run_coroutine_threadsafe(
                self._bot.highrise.send_message_bulk([user_id], message),
                self._chat_loop,
            )
        except Exception as exc:
            log.warning("Could not DM user: %s", exc)

    def _notify_requester_now_playing(self, song: Song) -> None:
        """DM the requester when their song starts, throttled per user."""
        requester = (song.requester or "").strip()
        if not requester or requester.lower() == "autoplay":
            return
        user_id = self.store.find_user_id(requester)
        if not user_id:
            return
        now = time.monotonic()
        last = self._nowplaying_dm_last.get(user_id)
        if last is not None and now - last < NOWPLAYING_DM_COOLDOWN_SECONDS:
            return
        self._nowplaying_dm_last[user_id] = now
        room_link = self.room_link or (
            f"https://high.rs/world?ownedRoomId={self.room_id}" if self.room_id else ""
        )
        self.dm(user_id, format_nowplaying_dm(song, room_link))

    # -- queue management -----------------------------------------------------
    def enqueue(self, song: Song) -> int:
        with self._lock:
            self.queue.append(song)
            position = len(self.queue)
        self._save_queue()
        return position

    def queue_snapshot(self) -> list[Song]:
        with self._lock:
            return list(self.queue)

    def clear_queue(self) -> int:
        """Drop every queued song; returns how many were removed."""
        with self._lock:
            removed = len(self.queue)
            self.queue.clear()
        if removed:
            self._save_queue()
        return removed

    def remove_at(self, index: int) -> Optional[Song]:
        """Remove the queued song at a 0-based index, or None when out of range."""
        with self._lock:
            if not 0 <= index < len(self.queue):
                return None
            song = self.queue.pop(index)
        self._save_queue()
        return song

    def move_to_top(self, index: int) -> Optional[Song]:
        """Move the queued song at a 0-based index to the front; None when out of range."""
        with self._lock:
            if not 0 <= index < len(self.queue):
                return None
            song = self.queue.pop(index)
            self.queue.insert(0, song)
        self._save_queue()
        return song

    def skip(self) -> None:
        self._skip_event.set()
        with self._lock:
            proc = self._active_proc
        # Kill only the child process here without closing proc.stdout from the
        # event loop thread; _play's finally block reaps and closes the pipes
        # once the radio thread unblocks from read().
        if proc is not None:
            try:
                if proc.poll() is None:
                    proc.kill()
            except OSError:
                pass

    def now_playing_snapshot(self) -> tuple[Optional[Song], float]:
        with self._lock:
            return self.current, self.position_seconds

    @staticmethod
    def _stop_process(proc: Optional[subprocess.Popen]) -> None:
        """Terminate an ffmpeg process and release its pipes."""
        if proc is None:
            return
        try:
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    proc.kill()
        except OSError:
            pass
        for stream in (proc.stdout, proc.stderr):
            try:
                if stream is not None:
                    stream.close()
            except OSError:
                pass

    def listener_count(self) -> int:
        with self._lock:
            return len(self._listeners)

    # -- broadcaster -----------------------------------------------------------
    def _make_silence_frames(self) -> list[tuple[bytes, float]]:
        """Create one second of clean, frame-aligned CBR silence."""
        bundled_silence = os.path.join(
            os.path.dirname(os.path.abspath(__file__)),
            "attached_assets",
            "generated_audio",
            "radio-silence-192k.mp3",
        )
        try:
            with open(bundled_silence, "rb") as silence_file:
                frames = list(_iter_mp3_frames(silence_file.read))
            if frames:
                return frames
            log.warning("Bundled radio silence file contains no complete MP3 frames.")
        except OSError:
            # Deployments may ship without the pre-generated asset; make it once
            # and cache it, so only the very first start pays for the encode.
            log.info("Bundled radio silence missing; generating and caching it with FFmpeg.")
        except RuntimeError as exc:
            log.warning("Could not parse bundled radio silence; regenerating: %s", exc)

        result = subprocess.run(
            [
                "ffmpeg",
                "-hide_banner",
                "-loglevel",
                "error",
                "-f",
                "lavfi",
                "-i",
                f"anullsrc=r={STREAM_SAMPLE_RATE}:cl=stereo",
                "-t",
                "1",
                "-ac",
                str(STREAM_CHANNELS),
                "-ar",
                str(STREAM_SAMPLE_RATE),
                "-c:a",
                "libmp3lame",
                "-b:a",
                "192k",
                "-write_xing",
                "0",
                "-id3v2_version",
                "0",
                "-map_metadata",
                "-1",
                "-f",
                "mp3",
                "pipe:1",
            ],
            check=True,
            capture_output=True,
            timeout=30,
        )
        frames = list(_iter_mp3_frames(io.BytesIO(result.stdout).read))
        if not frames:
            raise RuntimeError("ffmpeg produced no silence frames")
        # Cache the freshly encoded silence so later restarts (and the other
        # bot instances) load the file instead of re-running ffmpeg.
        try:
            os.makedirs(os.path.dirname(bundled_silence), exist_ok=True)
            with open(bundled_silence, "wb") as silence_file:
                silence_file.write(result.stdout)
        except OSError as exc:
            log.info("Could not cache radio silence file: %s", exc)
        return frames

    def add_listener(self) -> Queue:
        # Start reconnecting listeners a few seconds behind the live edge. This
        # gives Highrise a small cushion against proxy/network jitter instead
        # of making the first underrun audible immediately.
        q: Queue = Queue()
        with self._lock:
            for chunk, _chunk_seconds in self._recent_chunks:
                q.put(chunk)
            self._listeners.append(q)
        return q

    def remove_listener(self, q: Queue) -> None:
        with self._lock:
            if q in self._listeners:
                self._listeners.remove(q)

    def _broadcast(self, chunk: bytes) -> None:
        with self._lock:
            # Retain only a short rolling replay buffer. This is intentionally
            # separate from listener queues: every listener receives all live
            # chunks, while a reconnecting listener gets a small head start.
            chunk_seconds = len(chunk) / (192_000 / 8)
            self._recent_chunks.append((chunk, chunk_seconds))
            self._recent_seconds += chunk_seconds
            while (
                self._recent_chunks
                and self._recent_seconds > STREAM_REPLAY_BUFFER_SECONDS
            ):
                _old_chunk, old_seconds = self._recent_chunks.popleft()
                self._recent_seconds -= old_seconds
            listeners = list(self._listeners)
        for q in listeners:
            q.put(chunk)
        sink = self._icecast_sink
        if sink is not None:
            try:
                sink.put_nowait(chunk)
            except Full:
                # The push is behind: drop the oldest audio so latency stays
                # low instead of stalling the radio thread.
                try:
                    sink.get_nowait()
                    sink.put_nowait(chunk)
                except (Empty, Full):
                    pass

    # -- icecast source push -----------------------------------------------------
    def start_icecast(self, push_url: str, refresh_url: Optional[Callable[[], str]] = None) -> None:
        """Mirror the live stream to an icecast server through ffmpeg.

        `push_url` is an ffmpeg icecast source target, e.g.
        `icecast://source:PASSWORD@host:port/mount.mp3`. Every chunk already
        sent to the room is forwarded unchanged, so icecast listeners hear the
        exact same music (and silence while the bot is idle).

        `refresh_url` (optional) is re-called before each reconnect so a
        password/mount corrected in config.json is picked up automatically.
        """
        if not push_url or self._icecast_thread is not None:
            return
        self._icecast_push_url = push_url
        self._icecast_refresh = refresh_url
        self._icecast_sink = Queue(maxsize=ICECAST_BUFFER_CHUNKS)
        self._icecast_stop.clear()
        self._icecast_thread = threading.Thread(
            target=self._icecast_loop, daemon=True, name="radio-icecast-push"
        )
        self._icecast_thread.start()
        log.info("Icecast push enabled -> %s", _redact_url(push_url))

    def _icecast_ffmpeg_args(self, legacy: bool) -> list[str]:
        """ffmpeg arguments used to relay the stream to the icecast mount."""
        args = [
            "ffmpeg", "-hide_banner", "-loglevel", "error",
            # The room stream is already valid MP3 frames, so it is relayed
            # without re-encoding straight to the icecast source mount.
            "-f", "mp3",
            "-i", "pipe:0",
            "-c:a", "copy",
            "-f", "mp3",
        ]
        if legacy:
            # Icecast < 2.4 only understands the old SOURCE method; servers on
            # 2.4+ accept it too, so this is a safe fallback when the default
            # PUT handshake is dropped with a broken pipe.
            args += ["-legacy_icecast", "1"]
        args.append(self._icecast_push_url)
        return args

    def _icecast_loop(self) -> None:
        backoff = ICECAST_RECONNECT_SECONDS
        # Modern icecast wants PUT; a legacy server drops it and makes ffmpeg
        # report a broken pipe. The first drop flips us to the SOURCE method so
        # both server generations work instead of retrying the same dialect.
        legacy = False
        # A refused login is reported only once, then silently rechecked at a
        # slow interval so a corrected password does not spam the console.
        auth_warned = False
        while not self._icecast_stop.is_set():
            sink = self._icecast_sink
            if sink is None:
                break

            # Pick up a corrected icecast URL from config.json before retrying
            # so fixing the source password/mount takes effect without a restart.
            if self._icecast_refresh is not None:
                try:
                    latest = (self._icecast_refresh() or "").strip()
                except Exception:
                    latest = ""
                if latest and latest != self._icecast_push_url:
                    log.info(
                        "Icecast push URL updated; reconnecting -> %s",
                        _redact_url(latest),
                    )
                    self._icecast_push_url = latest
                    legacy = False
                    auth_warned = False
                    backoff = ICECAST_RECONNECT_SECONDS

            # An idle room has nothing worth relaying: opening a source
            # connection we cannot feed is what made ffmpeg drop and retry
            # forever, so wait for the first real audio chunk instead.
            if not self._wait_for_audio(sink):
                break

            proc = None
            errors: deque[str] = deque(maxlen=4)
            started = time.monotonic()
            try:
                proc = subprocess.Popen(
                    self._icecast_ffmpeg_args(legacy),
                    stdin=subprocess.PIPE,
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.PIPE,
                )
                threading.Thread(
                    target=self._collect_ffmpeg_errors,
                    args=(proc, errors),
                    daemon=True,
                    name="radio-icecast-errors",
                ).start()
                while not self._icecast_stop.is_set():
                    try:
                        chunk = sink.get(timeout=1.0)
                    except Empty:
                        if proc.poll() is not None:
                            break
                        continue
                    try:
                        proc.stdin.write(chunk)
                        proc.stdin.flush()
                    except (BrokenPipeError, OSError):
                        break
            except Exception as exc:
                errors.append(str(exc))
            finally:
                if proc is not None:
                    try:
                        if proc.stdin:
                            proc.stdin.close()
                    except OSError:
                        pass
                    if proc.poll() is None:
                        proc.terminate()
                        try:
                            proc.wait(timeout=5)
                        except subprocess.TimeoutExpired:
                            proc.kill()
                # Drop whatever piled up so a reconnect never replays stale audio.
                self._drain_icecast_sink(sink)

            if self._icecast_stop.is_set():
                break

            reason = " | ".join(errors) or f"ffmpeg exited (code {getattr(proc, 'returncode', '?')})"
            if _icecast_auth_error(reason):
                # Bad source password / banned mount. Retrying with the same
                # credentials cannot work, so report it once and then recheck
                # slowly -- each retry re-reads config.json (see the top of the
                # loop), so fixing the password brings the audio back without a
                # full bot restart.
                if not auth_warned:
                    log.error(
                        "Icecast push to %s was refused by the server (%s). "
                        "Fix the source password/mount in config.json; the bot "
                        "will keep rechecking and reconnect automatically.",
                        _redact_url(self._icecast_push_url),
                        reason,
                    )
                    auth_warned = True
                backoff = ICECAST_AUTH_RETRY_SECONDS
                time.sleep(backoff)
                continue
            if _icecast_dropped_connection(reason) and not legacy:
                # The server hung up on our first write. Retry once with the
                # legacy SOURCE method, which is what older icecast servers
                # (and some hosted radios) expect; a couple of seconds is
                # enough, no need for the full backoff yet.
                legacy = True
                backoff = ICECAST_RECONNECT_SECONDS
                log.info(
                    "Icecast push to %s was dropped (%s); retrying with the "
                    "legacy SOURCE method.",
                    _redact_url(self._icecast_push_url),
                    reason,
                )
                time.sleep(backoff)
                continue
            if time.monotonic() - started >= ICECAST_HEALTHY_SECONDS:
                backoff = ICECAST_RECONNECT_SECONDS
                auth_warned = False
            log.warning(
                "Icecast push to %s dropped after %.0fs: %s -- retrying in %ss.",
                _redact_url(self._icecast_push_url),
                time.monotonic() - started,
                reason,
                backoff,
            )
            time.sleep(backoff)
            backoff = min(backoff * 2, ICECAST_MAX_BACKOFF_SECONDS)

        self._icecast_sink = None
        self._icecast_thread = None

    def _wait_for_audio(self, sink: Queue) -> bool:
        """Block until there is audio to relay; False when the push is stopped."""
        while not self._icecast_stop.is_set():
            if not sink.empty():
                return True
            time.sleep(0.5)
        return False

    @staticmethod
    def _collect_ffmpeg_errors(proc: subprocess.Popen, errors: deque) -> None:
        """Keep the last few ffmpeg error lines so drops explain themselves."""
        stream = proc.stderr
        if stream is None:
            return
        try:
            for raw in stream:
                # ffmpeg echoes the target URL, source password included.
                line = _redact_url(raw.decode("utf-8", "replace").strip())
                if line:
                    errors.append(line)
        except (OSError, ValueError):
            pass

    def _drain_icecast_sink(self, sink: Optional[Queue] = None) -> None:
        sink = self._icecast_sink if sink is None else sink
        if sink is None:
            return
        while True:
            try:
                sink.get_nowait()
            except Empty:
                return

    def _resolve_autoplay_song(self) -> Optional[Song]:
        """Pick and resolve the next AutoDJ track from autodj_playlist.json (or favorites fallback)."""
        entry = self.store.next_autodj()
        from_favorites = False
        if entry is None:
            entry = self.store.next_favorite()
            from_favorites = True
        if not entry:
            return None
        data = _run_ytdlp(entry["webpage_url"])
        if from_favorites:
            self.store.update_favorite_media(entry, data)
        return Song(
            video_id=data["video_id"],
            title=data["title"],
            webpage_url=data["webpage_url"],
            stream_url=data["stream_url"],
            duration=data["duration"] or int(entry.get("duration") or 0),
            requester="Autoplay",
            http_headers=data.get("http_headers") or {},
        )

    def _start_prefetch(self) -> None:
        """Prepare one AutoDJ song while the current song is playing."""
        with self._lock:
            if (
                self._prefetch_in_progress
                or self._prefetched_song is not None
                or self.queue
                or not self.store.flist_enabled
            ):
                return
            self._prefetch_in_progress = True
            self._prefetch_done.clear()

        def worker() -> None:
            prepared: Optional[Song] = None
            try:
                prepared = self._resolve_autoplay_song()
            except Exception as exc:
                log.warning("Could not prefetch AutoDJ audio: %s", exc)
            finally:
                with self._lock:
                    self._prefetched_song = prepared
                    self._prefetch_in_progress = False
                self._prefetch_done.set()

        threading.Thread(
            target=worker,
            daemon=True,
            name="radio-prefetch",
        ).start()

    def _start_preload(self) -> None:
        """Warm up ffmpeg for the next song so its first seconds are ready."""
        with self._lock:
            nxt = self.queue[0] if self.queue else self._prefetched_song
        if nxt is None or (self._preload and self._preload.song is nxt):
            return
        self._drop_preload()
        try:
            self._preload = ReadAhead(nxt)
        except OSError as exc:
            log.warning("Could not preload %s: %s", nxt.title, exc)

    def _drop_preload(self) -> None:
        stream, self._preload = self._preload, None
        if stream is not None:
            stream.close()

    def _take_preload(self, song: Song) -> Optional[ReadAhead]:
        stream, self._preload = self._preload, None
        if stream is not None and stream.song is not song:
            stream.close()
            return None
        return stream

    # -- main player loop (runs on its own thread) ------------------------------
    def run_forever(self) -> None:
        while True:
            try:
                if not self._bot_ready():
                    # Don't pull a queued/favorite song until the bot has
                    # actually connected -- otherwise startup would burn through
                    # the favorites rotation (or crash trying to announce) before
                    # there's a room to play into.
                    frame, frame_seconds = self._silence_frames[0]
                    self._broadcast(frame)
                    time.sleep(frame_seconds)
                    continue
                song = self._next_song()
                if song is None:
                    self._idle_tick()
                    continue
                self._start_prefetch()
                self._play(song)
            except Exception:
                # The player is a permanent service. One bad download, closed
                # Highrise loop, or filesystem hiccup must not kill music.
                log.exception("Radio loop recovered from an unexpected error")
                with self._lock:
                    self.playing = False
                    self.current = None
                    self.position_seconds = 0.0
                time.sleep(2)

    def _next_song(self) -> Optional[Song]:
        with self._lock:
            if self.queue:
                song = self.queue.pop(0)
                self._save_queue()
                return song
            if self._prefetched_song is not None:
                song = self._prefetched_song
                self._prefetched_song = None
                return song
            prefetching = self._prefetch_in_progress

        # Do not select a second favorite while the background worker is
        # downloading/preparing the already-selected next song.
        if prefetching:
            self._prefetch_done.wait()
            with self._lock:
                if self._prefetched_song is not None:
                    song = self._prefetched_song
                    self._prefetched_song = None
                    return song

        if self.store.flist_enabled:
            try:
                return self._resolve_autoplay_song()
            except Exception as exc:
                log.warning("Could not resolve AutoDJ song: %s", exc)
                return None
        return None

    def _idle_tick(self) -> None:
        now = time.time()
        if now - self._last_empty_notice > EMPTY_QUEUE_REMINDER_SECONDS:
            self.announce("<#E0B0FF>🎵<#FFFFFF> Queue is empty! Type <#87CEFA>!play<#FFFFFF> to request one ✨")
            self._last_empty_notice = now
        # Keep the stream alive with frame-aligned silence so listeners do not
        # have to recover from a container/header boundary while idle.
        next_deadline = time.monotonic()
        for chunk, chunk_seconds in _group_mp3_frames(self._silence_frames):
            self._broadcast(chunk)
            next_deadline += chunk_seconds
            delay = next_deadline - time.monotonic()
            if delay > 0:
                time.sleep(delay)

    def _play(self, song: Song) -> None:
        self._skip_event.clear()
        proc: Optional[subprocess.Popen] = None
        errors: deque[str] = deque(maxlen=4)
        try:
            # The direct CDN URL resolved a while ago may have expired by the
            # time the song's turn comes (a queue restored after a restart, for
            # example), so a silent first attempt is retried once with a freshly
            # resolved URL before the song is given up on.
            for attempt in range(2):
                stream = (attempt == 0 and self._take_preload(song)) or ReadAhead(song)
                proc, errors = stream.proc, stream.errors
                with self._lock:
                    self._active_proc = proc
                try:
                    if self._pump_song(song, stream):
                        return
                finally:
                    stream.close()
                    with self._lock:
                        if self._active_proc is proc:
                            self._active_proc = None

                if attempt or self._skip_event.is_set():
                    break
                if self._refresh_stream_song(song) is None:
                    break

            reason = " | ".join(errors) or "no audio produced"
            log.error("Could not stream %s: %s", song.title, reason)
        except (OSError, subprocess.SubprocessError, RuntimeError) as exc:
            log.error("Error streaming %s: %s", song.title, exc)
        finally:
            with self._lock:
                self._active_proc = None
            # Song finished or was skipped — clear the crash-recovery record.
            self._save_now_playing(None)
            song_played = False
            with self._lock:
                if self.current is song:
                    song_played = True
                    self.playing = False
                    self.current = None
                    self.position_seconds = 0.0
            if song_played:
                self._save_history(song)

    @staticmethod
    def _refresh_stream_song(song: Song) -> Optional[Song]:
        """Re-resolve an expired stream URL in place; None when that fails."""
        try:
            data = _run_ytdlp(song.webpage_url)
        except Exception as exc:
            log.warning("Could not refresh stream URL for %s: %s", song.title, exc)
            return None
        song.stream_url = data["stream_url"]
        song.http_headers = data.get("http_headers") or {}
        if data.get("duration"):
            song.duration = int(data["duration"])
        return song

    def _pump_song(self, song: Song, stream: ReadAhead) -> bool:
        """Relay one song's live MP3 frames to the room.

        Returns True once the song actually started streaming (even if it was
        skipped or cut short); False when ffmpeg produced no audio at all.
        """
        proc = stream.proc
        raw_read = stream.read
        activity_lock = threading.Lock()
        read_started_at: Optional[float] = None
        eof_reached = False
        started_streaming = False
        pump_done = threading.Event()
        stalled = False

        def _tracked_read(n: int) -> bytes:
            nonlocal read_started_at, eof_reached
            with activity_lock:
                read_started_at = time.monotonic()
            try:
                data = raw_read(n)
            finally:
                with activity_lock:
                    read_started_at = None
            if not data:
                with activity_lock:
                    eof_reached = True
            return data

        def _watchdog() -> None:
            nonlocal stalled
            while not pump_done.wait(1.0):
                if self._skip_event.is_set():
                    break
                with activity_lock:
                    if eof_reached:
                        break
                    started_at = read_started_at
                    timeout = (
                        STREAM_STALL_TIMEOUT_SECONDS
                        if started_streaming
                        else STREAM_START_TIMEOUT_SECONDS
                    )
                if started_at is not None and (time.monotonic() - started_at) >= timeout:
                    stalled = True
                    log.warning(
                        "Stream stalled for %s (%.0fs without audio); stopping ffmpeg.",
                        song.title,
                        time.monotonic() - started_at,
                    )
                    try:
                        if proc.poll() is None:
                            proc.kill()
                    except OSError:
                        pass
                    break

        watchdog = threading.Thread(
            target=_watchdog, daemon=True, name="radio-stream-watchdog"
        )
        watchdog.start()

        try:
            frames = _group_mp3_frames(_iter_mp3_frames(_tracked_read))
            first_chunk = next(frames, None)
            if first_chunk is None:
                return False

            with activity_lock:
                started_streaming = True

            # Clear the previous track's replay data so a new room listener cannot
            # hear the old song under this title.
            with self._lock:
                self._recent_chunks.clear()
                self._recent_seconds = 0.0
                self.current = song
                self.position_seconds = 0.0
                self.playing = True

            # Persist and announce after the first chunk is actually sent, keeping
            # the status/chat title aligned with the stream.
            next_deadline = time.monotonic() + first_chunk[1]
            self._broadcast(first_chunk[0])
            with self._lock:
                self.position_seconds += first_chunk[1]
            self._save_now_playing(song)
            # Show the "requested by" card when the song starts. The full
            # now-playing panel is only used for the periodic 80-second updates.
            self.announce(format_request_card(song))
            self._notify_requester_now_playing(song)
            last_announce = time.monotonic()
            up_next_announced = False
            log.info("Now playing: %s (%ss)", song.title, song.duration)

            max_playback_seconds = (
                float(song.duration) + MAX_TRACK_OVERPLAY_SECONDS
                if song.duration > 0
                else float(MAX_REQUEST_DURATION_SECONDS) + MAX_TRACK_OVERPLAY_SECONDS
            )

            delay = next_deadline - time.monotonic()
            if delay > 0:
                self._skip_event.wait(delay)
            try:
                for chunk, chunk_seconds in frames:
                    if self._skip_event.is_set() or stalled:
                        break
                    self._broadcast(chunk)
                    with self._lock:
                        self.position_seconds += chunk_seconds
                        elapsed_pos = self.position_seconds
                    if elapsed_pos >= max_playback_seconds:
                        log.info(
                            "Stopping %s after %.0fs (reached max duration cap).",
                            song.title,
                            elapsed_pos,
                        )
                        break
                    if song.duration and elapsed_pos >= song.duration - PRELOAD_LEAD_SECONDS:
                        self._start_preload()
                    if (
                        not up_next_announced
                        and song.duration > 0
                        and elapsed_pos >= song.duration * 0.5
                    ):
                        with self._lock:
                            next_song = self.queue[0] if self.queue else None
                        if next_song is not None:
                            self.announce(format_up_next(next_song))
                            up_next_announced = True
                    if time.monotonic() - last_announce >= NOW_PLAYING_ANNOUNCE_SECONDS:
                        self.announce(format_now_playing(song, self.listener_count(), self))
                        last_announce = time.monotonic()
                    next_deadline += chunk_seconds
                    delay = next_deadline - time.monotonic()
                    if delay > 0:
                        self._skip_event.wait(delay)
            except (RuntimeError, ValueError) as exc:
                # ffmpeg stopped mid-frame (network drop / pipe closed); treat as song end.
                log.info("Song stream ended early: %s", exc)
            return True
        finally:
            pump_done.set()
            watchdog.join(timeout=1.0)


def _clean_np_text(text: str, max_len: int) -> str:
    """Normalize whitespace, avoid '<'/'>' rich-text tag conflicts, and cap length."""
    cleaned = " ".join((text or "").split()).replace("<", "‹").replace(">", "›")
    if len(cleaned) <= max_len:
        return cleaned
    return cleaned[: max(1, max_len - 1)].rstrip() + "…"


def mmss(seconds: float) -> str:
    seconds = max(0, int(seconds))
    return f"{seconds // 60:02d}:{seconds % 60:02d}"


def progress_bar(position: float, duration: int, width: int = PROGRESS_BAR_WIDTH) -> str:
    if duration <= 0:
        filled = 0
    else:
        filled = min(width, int((position / duration) * width))
    return "[" + "▬" * filled + "🔘" + "▬" * max(0, width - filled) + "]"


def format_request_card(song: Song) -> str:
    """Short card flashed for a second when a new song starts, before the
    full now-playing panel replaces it."""
    channel = _clean_np_text(song.uploader or "YouTube", HIGHRISE_NP_ARTIST_MAX)
    title = _clean_np_text(song.title, HIGHRISE_NP_TITLE_MAX)
    requester = _clean_np_text(song.requester, HIGHRISE_NP_REQUESTER_MAX)
    if song.gifted_to and song.gifted_by:
        gifted_to = _clean_np_text(song.gifted_to, HIGHRISE_NP_REQUESTER_MAX)
        gifted_by = _clean_np_text(song.gifted_by, HIGHRISE_NP_REQUESTER_MAX)
        return (
            f"<#00CED1>🎁 Dedicated to <#FF69B4>@{gifted_to}<#FFFFFF> by <#FFD700>@{gifted_by}\n"
            f"<#9370DB>\u266b Now Playing\n"
            f"<#FF69B4>\U0001f3b5 {title}\n"
            f"<#E6E6FA>\U0001f464 {channel} <#87CEEB>\u23f1 {mmss(song.duration)}"
        )
    return (
        f"<#00CED1>\U0001f3a4 Requested by <#FF69B4>@{requester}\n"
        f"<#9370DB>\u266b Now Playing\n"
        f"<#FF69B4>\U0001f3b5 {title}\n"
        f"<#E6E6FA>\U0001f464 {channel} <#87CEEB>\u23f1 {mmss(song.duration)}"
    )


def format_up_next(song: Song) -> str:
    """Room announcement shown shortly before the next queued song starts."""
    title = _clean_np_text(song.title, HIGHRISE_NP_TITLE_MAX)
    requester = _clean_np_text(song.requester, HIGHRISE_NP_REQUESTER_MAX)
    return (
        f"<#FFD700>🔔 <#E0B0FF>Up next:\n"
        f"<#00FFCD>🎵 <#FFFFFF>{title}\n"
        f"<#00BFFF>👤 <#E0B0FF>@{requester} <#FFFFFF>• <#87CEFA>⏱️ <#AAFFAA>{mmss(song.duration)}"
    )


def format_queued_song_dm(song: Song) -> str:
    """Detailed queued-song card DM'd to the requester after `!play`."""
    title = _clean_np_text(song.title, HIGHRISE_NP_TITLE_MAX)
    artist = _clean_np_text(song.uploader or "YouTube", HIGHRISE_NP_ARTIST_MAX)
    requester = _clean_np_text(song.requester, HIGHRISE_NP_REQUESTER_MAX)
    return (
        f"<#D8BFD8>🎶 QUEUED SONG 🎶\n\n"
        f"<#FFFFFF>📌 {title}\n"
        f"<#00FFCD>🎙️ {artist}\n\n"
        f"<#FFD700>👤 {requester}\n"
        f"<#FF69B4>⏱️ {mmss(song.duration)}\n"
        f"<#88FFF7>Wrong song? Use !q, then !clear (num) .\n"
        f"Refund applies if removed before it plays."
    )


def format_nowplaying_dm(song: Song, room_link: str) -> str:
    """DM'd to the requester the moment their song starts playing."""
    title = _clean_np_text(song.title, HIGHRISE_NP_TITLE_MAX)
    return (
        f"<#D8BFD8>🎵 Your requested song is now playing!\n\n"
        f"<#FFFFFF>Song: \"{title}\"\n"
        f"<#FF69B4>Duration: {mmss(song.duration)}\n\n"
        f"<#88FFF7>Join to listen 🎧 {room_link}"
    )


def format_now_playing(
    song: Song,
    listeners: int,
    radio: "RadioPlayer",
    position: Optional[float] = None,
) -> str:
    if position is None:
        current, current_pos = radio.now_playing_snapshot()
        position = current_pos if current is song else 0.0
    if song.duration > 0:
        position = min(max(0.0, position), float(song.duration))
    else:
        position = max(0.0, position)
    bar = progress_bar(position, song.duration)
    title = _clean_np_text(song.title, HIGHRISE_NP_TITLE_MAX)
    artist = _clean_np_text(song.uploader or "YouTube", HIGHRISE_NP_ARTIST_MAX)
    requester = _clean_np_text(song.requester, HIGHRISE_NP_REQUESTER_MAX)
    if song.gifted_to and song.gifted_by:
        gifted_to = _clean_np_text(song.gifted_to, HIGHRISE_NP_REQUESTER_MAX)
        gifted_by = _clean_np_text(song.gifted_by, HIGHRISE_NP_REQUESTER_MAX)
        req_line = f"<#FFD700>🎁 To: @{gifted_to} <#FF69B4>• By: @{gifted_by}\n"
    else:
        req_line = f"<#FFD700>\U0001f464 Requestor: {requester}\n"
    return (
        f"<#E0B0FF>\U0001f3b6 NOW PLAYING \U0001f3b6\n"
        f"<#FFFFFF>\U0001f4cc Title: {title}\n"
        f"<#00FFCD>\U0001f3a4 Artist: {artist}\n"
        f"{req_line}"
        f"<#FFC0CB>{bar} <#FFFFFF>{mmss(position)} / {mmss(song.duration)}"
    )


# ============================================================================
# WEB -- each bot runs its own Flask app (dashboard + status API + live radio
# stream) on its own port via keep_alive.py.
# ============================================================================


def icecast_urls(raw: str) -> tuple[str, str]:
    """Split the config icecast value into (push_url, listen_url).

    `icecast://source:PASS@HOST:PORT/MOUNT` is an ffmpeg *source* target: the
    bot pushes its own audio there, while the room/listeners use the matching
    public http URL. A plain http(s) URL is treated as a ready to play listen
    URL (nothing is pushed).
    """
    raw = (raw or "").strip()
    if not raw:
        return "", ""
    if raw.startswith("icecast://"):
        parsed = urlsplit(raw)
        host = parsed.hostname or ""
        if not host:
            return "", ""
        port = f":{parsed.port}" if parsed.port else ""
        mount = parsed.path or "/"
        return raw, f"http://{host}{port}{mount}"
    return "", raw


def _redact_url(url: str) -> str:
    """Hide the source password before a push URL ever reaches the logs."""
    return re.sub(r"://([^:/@]+):[^@]*@", r"://\1:***@", url)


# ffmpeg/icecast wording for "your source login was refused".
_ICECAST_AUTH_ERROR_MARKERS = (
    "unauthorized",
    "forbidden",
    "authorization failed",
    "authentication failed",
)


def _icecast_auth_error(reason: str) -> bool:
    """True when icecast refused this source login/mount.

    A rejected source password (or a banned mount) can never be fixed by
    reconnecting with the same URL, so the push should stop instead of
    retrying forever with a growing backoff.
    """
    lowered = (reason or "").lower()
    return any(marker in lowered for marker in _ICECAST_AUTH_ERROR_MARKERS)


# ffmpeg/icecast wording for "the server hung up while we were writing".
_ICECAST_DROP_MARKERS = (
    "broken pipe",
    "connection reset",
    "connection aborted",
)


def _icecast_dropped_connection(reason: str) -> bool:
    """True when the icecast server closed the socket while we were pushing.

    Some servers (e.g. legacy Icecast < 2.4) only accept the old SOURCE
    method and drop the modern PUT handshake straight away, which ffmpeg
    reports as a broken pipe. That is worth one retry with `-legacy_icecast`,
    unlike a rejected login which can never recover.
    """
    lowered = (reason or "").lower()
    return any(marker in lowered for marker in _ICECAST_DROP_MARKERS)


def _position_from_dict(data) -> Optional[Position]:
    """Rebuild a saved bot position, or None when it is missing/corrupt."""
    if not isinstance(data, dict):
        return None
    try:
        return Position(
            x=float(data["x"]),
            y=float(data["y"]),
            z=float(data["z"]),
            facing=str(data.get("facing") or "FrontRight"),
        )
    except (KeyError, TypeError, ValueError):
        return None


def normalize_outfit(outfit_data) -> Optional[list[Item]]:
    """Convert a Highrise outfit response or serialized item list into Items."""
    if outfit_data is None or isinstance(outfit_data, Error):
        return None
    if hasattr(outfit_data, "outfit"):
        outfit_data = outfit_data.outfit
    if outfit_data is None:
        return None
    if not isinstance(outfit_data, (list, tuple)):
        return []

    normalized: list[Item] = []
    for item in outfit_data:
        if isinstance(item, Item):
            normalized.append(item)
        elif isinstance(item, dict):
            item_id = str(item.get("id") or "").strip()
            if not item_id:
                continue
            palette = item.get("active_palette")
            if palette is None:
                palette = item.get("palette", -1)
            try:
                palette_val = int(palette) if palette is not None else -1
            except (TypeError, ValueError):
                palette_val = -1
            try:
                amount_val = int(item.get("amount", 1) or 1)
            except (TypeError, ValueError):
                amount_val = 1
            normalized.append(
                Item(
                    type=item.get("type", "clothing"),
                    amount=amount_val,
                    id=item_id,
                    account_bound=bool(item.get("account_bound", False)),
                    active_palette=palette_val,
                )
            )
    return normalized


def _serialize_outfit(items: list[Item]) -> list[dict]:
    return [
        {
            "type": getattr(i, "type", "clothing"),
            "id": getattr(i, "id", ""),
            "amount": 1,
            "account_bound": bool(getattr(i, "account_bound", False)),
            "palette": getattr(i, "active_palette", -1),
        }
        for i in items
    ]


def load_fit_sets() -> dict[str, list[Item]]:
    """Read fit.json into {name: [Item, ...]} for the `!loadfit <name>` command."""
    try:
        with open(FIT_FILE, "r", encoding="utf-8") as fh:
            raw = json.load(fh)
    except (OSError, ValueError) as exc:
        log.warning("Could not read fit.json: %s", exc)
        return {}
    if not isinstance(raw, dict):
        return {}

    sets: dict[str, list[Item]] = {}
    for name, entries in raw.items():
        if not isinstance(entries, list):
            continue
        outfit: list[Item] = []
        for entry in entries:
            if not isinstance(entry, dict) or not entry.get("id"):
                continue
            palette = entry.get("palette")
            outfit.append(
                Item(
                    type="clothing",
                    amount=1,
                    id=str(entry["id"]),
                    active_palette=palette if isinstance(palette, int) else None,
                )
            )
        if outfit:
            sets[str(name)] = outfit
    return sets


def load_bot_emotes() -> tuple[dict[str, dict], list[dict]]:
    """Read botemote.json into (lookup_by_key_or_id, all_ordered_emotes).

    Includes every entry (all 313 numbered emotes regardless of `is_free`) so
    both free and legendary/paid emotes work on the bot.
    """
    try:
        with open(BOT_EMOTE_FILE, "r", encoding="utf-8") as fh:
            raw = json.load(fh)
    except (OSError, ValueError) as exc:
        log.warning("Could not read botemote.json: %s", exc)
        return {}, []
    if not isinstance(raw, dict):
        return {}, []

    lookup: dict[str, dict] = {}
    numbered: list[tuple[int, dict]] = []
    named_only: list[dict] = []
    numbered_ids: set[str] = set()

    for raw_key, entry in raw.items():
        if not isinstance(entry, dict):
            continue
        emote_id = str(entry.get("id") or "").strip()
        if not emote_id:
            continue
        try:
            duration = float(entry.get("duration") or 0)
        except (TypeError, ValueError):
            duration = 0.0
        key = str(raw_key).strip()
        if not key:
            continue

        item = {
            "name": key,
            "id": emote_id,
            "duration": duration if duration > 0 else 5.0,
        }
        lookup[key.lower()] = item
        lookup.setdefault(emote_id.lower(), item)

        if key.isdigit():
            numbered.append((int(key), dict(item)))
            numbered_ids.add(emote_id)
        else:
            named_only.append(dict(item))

    numbered.sort(key=lambda pair: pair[0])
    all_emotes = [item for _, item in numbered]
    seen_extra_ids: set[str] = set()
    for item in named_only:
        if item["id"] not in numbered_ids and item["id"] not in seen_extra_ids:
            seen_extra_ids.add(item["id"])
            all_emotes.append(item)

    return lookup, all_emotes


@dataclass
class BotContext:
    """Everything a single bot needs, fully isolated from every other bot."""

    name: str
    slug: str
    token: str
    room_id: str
    owner: str
    port: int
    icecast_url: str
    data_dir: str
    position: Position
    lock_file: str
    index: int
    store: Store
    radio: "RadioPlayer"
    roles: RoleConfig
    status: dict = field(
        default_factory=lambda: {
            "connected": False,
            "connected_since": None,
            "last_contact_monotonic": None,
            "last_ping_at": None,
            "ping_failures": 0,
            "last_ping_error": None,
        }
    )
    status_lock: threading.Lock = field(default_factory=threading.Lock)
    start_time: float = field(default_factory=time.time)
    lock_handle: object = None

    def stream_url(self) -> str:
        # A configured icecast source is pushed to; the room plays its public
        # http listen URL instead of this bot's own endpoint.
        _push, listen = icecast_urls(self.icecast_url)
        if listen:
            return listen
        # Otherwise fall back to the Replit proxy path, or localhost.
        domain = os.environ.get("REPLIT_DOMAINS", "").split(",")[0].strip() or os.environ.get(
            "REPLIT_DEV_DOMAIN", ""
        )
        if domain:
            suffix = "" if self.index == 0 else f"/{self.slug}"
            return f"https://{domain}/api/bot/radio/stream{suffix}"
        return f"http://localhost:{self.port}/radio/stream"

    def icecast_push_url(self) -> str:
        push, _listen = icecast_urls(self.icecast_url)
        return push


def get_status(ctx: BotContext) -> dict:
    radio = ctx.radio
    current = radio.current
    now_playing = None
    if current is not None:
        now_playing = {
            "title": current.title,
            "webpage_url": current.webpage_url,
            "duration": current.duration,
            "position": radio.position_seconds,
            "requester": current.requester,
            "likes": current.likes,
            "gifted_to": current.gifted_to,
            "gifted_by": current.gifted_by,
        }
    with ctx.status_lock:
        connection = dict(ctx.status)
    last_contact = connection["last_contact_monotonic"]
    ping_age = (
        round(max(0.0, time.monotonic() - last_contact), 1)
        if last_contact is not None
        else None
    )
    connected = bool(
        connection["connected"]
        and ping_age is not None
        and ping_age <= ROOM_HEALTH_STALE_SECONDS
    )
    return {
        "bot": ctx.name,
        "connected": connected,
        "ping_age_seconds": ping_age,
        "ping_failures": connection["ping_failures"],
        "last_ping_at": connection["last_ping_at"],
        "last_ping_error": connection["last_ping_error"],
        "connected_since": connection["connected_since"],
        "room_id": ctx.room_id,
        "now_playing": now_playing,
        "queue": [
            {
                "title": s.title,
                "duration": s.duration,
                "requester": s.requester,
                "gifted_to": s.gifted_to,
                "gifted_by": s.gifted_by,
            }
            for s in radio.queue_snapshot()
        ],
        "listeners": radio.listener_count(),
        "favorites_count": len(ctx.store.favorites),
        "autodj_count": len(load_autodj_playlist(ctx.store.autodj_file)),
        "flist_enabled": ctx.store.flist_enabled,
        "stream_url": ctx.stream_url(),
        "uptime_seconds": time.time() - ctx.start_time,
    }


# ============================================================================
# BOT -- command handling
# ============================================================================

HELP_DIVIDER = "<#E0B0FF>----------"

HELP_SECTIONS: tuple[tuple[str, tuple[str, ...]], ...] = (
    (
        "<#FFD700>🎶 MUSIC",
        (
            f"<#00BFFF>■ <#FFFFFF>!play / !p <song> - queue ({MAX_REQUEST_DURATION_SECONDS // 60}m max)",
            "<#00BFFF>■ <#FFFFFF>!np - now playing",
            "<#00BFFF>■ <#FFFFFF>!queue / !q - full queue",
            "<#00BFFF>■ <#FFFFFF>!myq - your queued songs",
            "<#00BFFF>■ <#FFFFFF>!next - next song in queue",
            "<#00BFFF>■ <#FFFFFF>!skip / !s - skip your song",
            "<#00BFFF>■ <#FFFFFF>!clear <num> - remove your song",
            "<#00BFFF>■ <#FFFFFF>!history - last 10 played songs",
        ),
    ),
    (
        "<#FFD700>💰 ECONOMY",
        (
            "<#00BFFF>■ <#FFFFFF>!sub - subscribe & claim free tickets",
            "<#00BFFF>■ <#FFFFFF>!unsub - unsubscribe",
            "<#00BFFF>■ <#FFFFFF>!tickets - check ticket balance",
            "<#00BFFF>■ <#FFFFFF>!spin - daily free tickets wheel",
            "<#00BFFF>■ <#FFFFFF>!ticketprice - ticket prices",
            "<#00BFFF>■ <#FFFFFF>!buyvisa - get tickets / VIP",
        ),
    ),
    (
        "<#FFD700>⭐ FAVOURITE",
        (
            "<#00BFFF>■ <#FFFFFF>!fav - add current song to AutoDJ (VIP/mod/owner)",
            "<#00BFFF>■ <#FFFFFF>!playlist - AutoDJ list",
        ),
    ),
    (
        "<#FFD700>💎 VIP",
        (
            "<#00BFFF>■ <#FFFFFF>!dedicate @user <song> - gift song",
            "<#00BFFF>■ <#FFFFFF>!addplay <song> - add to AutoDJ",
        ),
    ),
    (
        "<#FFD700>🛡️ MOD",
        (
            "<#00BFFF>■ <#FFFFFF>!give @user <amt> - give tickets",
            "<#00BFFF>■ <#FFFFFF>!top <num> - move song to top",
            "<#00BFFF>■ <#FFFFFF>!clear - clear whole queue",
            "<#00BFFF>■ <#FFFFFF>!rfav <num|all> - remove AutoDJ song",
            "<#00BFFF>■ <#FFFFFF>!vip / !addvip @user - give VIP",
            "<#00BFFF>■ <#FFFFFF>!remvip @user - remove VIP",
            "<#00BFFF>■ <#FFFFFF>!roles - list owners/mods/VIPs",
        ),
    ),
    (
        "<#FFD700>👑 OWNER",
        (
            "<#00BFFF>■ <#FFFFFF>!flist - toggle AutoDJ autoplay",
            "<#00BFFF>■ <#FFFFFF>!free - free mode for everyone",
            "<#00BFFF>■ <#FFFFFF>!charge - enable ticket system",
            "<#00BFFF>■ <#FFFFFF>!addmod @user - give mod access",
            "<#00BFFF>■ <#FFFFFF>!removemod @user - remove mod",
            "<#00BFFF>■ <#FFFFFF>!owner / !addowner @user - add owner",
            "<#00BFFF>■ <#FFFFFF>!remowner @user - remove owner",
            "<#00BFFF>■ <#FFFFFF>!wallet - check bot gold balance",
            "<#00BFFF>■ <#FFFFFF>!cashout <amt> - withdraw bot gold",
            "<#00BFFF>■ <#FFFFFF>!equip @user - wear player outfit",
            "<#00BFFF>■ <#FFFFFF>!loadfit <num> - wear fit.json set",
            "<#00BFFF>■ <#FFFFFF>!botemote all|<name|num> - loop",
            "<#00BFFF>■ <#FFFFFF>!botstop - stop bot emote loop",
            "<#00BFFF>■ <#FFFFFF>!promo <id> <msg> <sec> - promo",
            "<#00BFFF>■ <#FFFFFF>!cpromo <id|all> - clear promo",
            "<#00BFFF>■ <#FFFFFF>!setbot - save bot position",
            "<#00BFFF>■ <#FFFFFF>!room <link|ID> - switch room",
            "<#00BFFF>■ <#FFFFFF>!restart - restart the bot",
        ),
    ),
)

HELP_TEXT = "\n".join(
    f"{header}\n{HELP_DIVIDER}\n" + "\n".join(commands)
    for header, commands in HELP_SECTIONS
)


# Rotating invite messages used by !invite for a mass invite run. "@username"
# is replaced with the recipient's name before sending.
INVITE_MESSAGES: tuple[str, ...] = (
    "<#FFFFFF>Hey! @username 👋 Hope you're having an amazing day!\n\n<#FFFFFF>We'd love to have you in our room. Come chill, enjoy beautiful music and make some lovely memories! 💞",
    "<#FFFFFF>Heyy @username! 💗 How are you doing?\n\n<#FFFFFF>Our room is full of music, positive vibes and friendly people. Come join us and spend some quality time! 🎶",
    "<#FFFFFF>Hello @username! 🌸 Sending you good vibes!\n\n<#FFFFFF>You're always welcome in our little music corner. Come relax, hang out and enjoy the atmosphere! 💜",
    "<#FFFFFF>Hey @username! 🎧 Got some free time?\n\n<#FFFFFF>Come join our music hangout! Let's enjoy great songs, fun conversations and positive energy together! ✨",
    "<#FFFFFF>Hi @username! 💞 We'd be happy to see you!\n\n<#FFFFFF>Our room is waiting for you with good music, friendly conversations and endless vibes. Come hang out! 🎵",
    "<#FFFFFF>Hey there @username! 👋\n\n<#FFFFFF>Looking for a place to chill? Join us for music, laughter and lovely company. We'd love to have you! 💕",
    "<#FFFFFF>Hello @username! 🦋\n\n<#FFFFFF>A little invitation to brighten your day! Come enjoy music, meet new people and have a wonderful time with us! 🎶",
    "<#FFFFFF>Hey @username! 💜\n\n<#FFFFFF>Good music makes everything better! Come spend some time with us and enjoy the beautiful vibes of our room! 🎧",
    "<#FFFFFF>Hi @username! 🌷\n\n<#FFFFFF>We'd love to welcome you to our hangout room. Bring your positive energy and enjoy some amazing music! 💗",
    "<#FFFFFF>Heyy @username! ✨\n\n<#FFFFFF>Our doors are always open for good people and good vibes. Come relax, chat and enjoy your favourite tunes! 🎵",
    "<#FFFFFF>Hey @username! 💫 Hope everything is going great!\n\n<#FFFFFF>Come join our little music family and enjoy a peaceful, fun-filled hangout with us! 💜",
    "<#FFFFFF>Hello @username! 🎶\n\n<#FFFFFF>Your presence would make our room even more special. Come enjoy music and connect with some lovely people! 💞",
    "<#FFFFFF>Hey there @username! 🌈\n\n<#FFFFFF>Take a break from your day and come vibe with us! Great music and friendly people are waiting! 🎧",
    "<#FFFFFF>Hi @username! 💖\n\n<#FFFFFF>We have a lovely place for music lovers and chill souls. Come say hello and enjoy the vibe! 🦋",
    "<#FFFFFF>Hey @username! 👋\n\n<#FFFFFF>Music, friendship and positive energy – that's our vibe! We'd be excited to have you in our room! 💜",
    "<#FFFFFF>Hey @username! 🌙\n\n<#FFFFFF>Ready for a relaxing hangout? Come enjoy some beautiful songs and peaceful vibes with us! 🎵",
    "<#FFFFFF>Hello @username! 💕\n\n<#FFFFFF>Just dropping by with an invitation! Come join our room and make your day a little more musical! 🎶",
    "<#FFFFFF>Heyy @username! 🎀\n\n<#FFFFFF>We believe good vibes are better when shared. Come hang out, enjoy music and have fun with us! 💗",
    "<#FFFFFF>Hi @username! ✨\n\n<#FFFFFF>Our music room is a place to relax, connect and enjoy. We'd love for you to be part of the vibe! 💜",
    "<#FFFFFF>Hey @username! 🎧\n\n<#FFFFFF>Come escape the boring moments with great music and friendly conversations. You're invited! 💞",
    "<#FFFFFF>Hey @username! 💜 Come vibe with us, enjoy amazing music and meet some wonderful people!",
    "<#FFFFFF>Hi @username! 🌸 Our music room is waiting for you. Come relax and enjoy the good vibes!",
    "<#FFFFFF>Heyy @username! 🎶 Let's make some musical memories together. We'd love to see you!",
    "<#FFFFFF>Hello @username! 💗 Come spend your free time with us. Music and friendly vibes await!",
    "<#FFFFFF>Hey @username! 🦋 A warm invitation to our hangout room. Come chill and enjoy the atmosphere!",
    "<#FFFFFF>Hi @username! 🎧 If you love music and good company, our room is the place to be!",
    "<#FFFFFF>Hey there @username! 💞 Come join our little community and enjoy some lovely moments!",
    "<#FFFFFF>Hello @username! ✨ Good songs, good people and good vibes. You're invited!",
    "<#FFFFFF>Hey @username! 🌷 Let's turn an ordinary day into a beautiful one with music!",
    "<#FFFFFF>Hi @username! 💜 Come relax, chat and enjoy your favourite music with us!",
    "<#FFFFFF>Hey @username! 🎵 Sending you an invitation filled with music and positive energy!",
    "<#FFFFFF>Hello @username! 💕 Come join our hangout and make some new friends!",
    "<#FFFFFF>Heyy @username! 🌙 A peaceful room, beautiful music and lovely people are waiting!",
    "<#FFFFFF>Hi @username! 🎀 Your vibe belongs with our music-loving community! Come join us!",
    "<#FFFFFF>Hey @username! 💫 Let's share smiles, songs and unforgettable moments!",
    "<#FFFFFF>Hello @username! 🎶 Come enjoy a relaxing music session with our lovely community!",
    "<#FFFFFF>Hey there @username! 💗 We'd love to have your energy in our room today!",
    "<#FFFFFF>Hi @username! 🦋 Join us for music, conversations and a whole lot of positivity!",
    "<#FFFFFF>Hey @username! 💜 Life sounds better with music. Come vibe with us!",
    "<#FFFFFF>Hello @username! 🌈 Come discover a cozy place to chill and connect!",
    "<#FFFFFF>Hey @username! 🎧 Our room is open for music lovers like you! Come join!",
    "<#FFFFFF>Hi @username! 💞 Let's enjoy some beautiful tunes and good conversations together!",
    "<#FFFFFF>Heyy @username! 🌸 Your presence would make our hangout even better!",
    "<#FFFFFF>Hello @username! 🎵 Come join the vibe and let the music speak!",
    "<#FFFFFF>Hey @username! 💖 A little music, a little fun and lots of positive energy await you!",
    "<#FFFFFF>Hi @username! ✨ Looking for good vibes? Come hang out with us!",
    "<#FFFFFF>Hey there @username! 💜 Join our music family and enjoy every moment!",
    "<#FFFFFF>Hello @username! 🎶 Let's make this day more fun with music and friendship!",
    "<#FFFFFF>Hey @username! 🌷 Come take a musical break and relax with us!",
    "<#FFFFFF>Hi @username! 💗 You're invited to our cozy corner of music and friendship!",
    "<#FFFFFF>Hey @username! 🎧 Let's vibe together and enjoy some wonderful songs!",
    "<#FFFFFF>Hello @username! 🦋 Come meet new friends and enjoy our beautiful atmosphere!",
    "<#FFFFFF>Heyy @username! 💞 Good music is calling. Come join our room!",
    "<#FFFFFF>Hi @username! 🌙 Spend a little time with us and enjoy a peaceful hangout!",
    "<#FFFFFF>Hey @username! 💜 Our room is full of positive energy. We'd love to welcome you!",
    "<#FFFFFF>Hello @username! 🎀 Come chill with us and make your evening special!",
    "<#FFFFFF>Hey @username! ✨ Let's connect through music and friendship!",
    "<#FFFFFF>Hi @username! 🎵 Come enjoy a place where music and good vibes meet!",
    "<#FFFFFF>Hey there @username! 💕 We'd be delighted to have you around!",
    "<#FFFFFF>Hello @username! 🌸 Come join the fun and enjoy some amazing music!",
    "<#FFFFFF>Hey @username! 💫 A warm welcome awaits you in our music hangout!",
    "<#FFFFFF>Hi @username! 🎶 Come relax your mind and enjoy some lovely tunes!",
    "<#FFFFFF>Heyy @username! 💗 Let's make new memories with music and laughter!",
    "<#FFFFFF>Hello @username! 💜 Join our room for friendly chats and beautiful vibes!",
    "<#FFFFFF>Hey @username! 🌈 Your next favourite hangout might be right here!",
    "<#FFFFFF>Hi @username! 🦋 Music lovers are always welcome here. Come join us!",
    "<#FFFFFF>Hey there @username! 🎧 Let's share some good songs and positive moments!",
    "<#FFFFFF>Hello @username! 💞 Come spend some fun time in our music room!",
    "<#FFFFFF>Hey @username! 🌷 Sending good vibes and a special invitation your way!",
    "<#FFFFFF>Hi @username! ✨ Join our room and let the good times begin!",
    "<#FFFFFF>Hey @username! 💜 Come enjoy a friendly space filled with music and happiness!",
    "<#FFFFFF>Hello @username! 🎶 We'd love to have you join our daily hangout!",
    "<#FFFFFF>Heyy @username! 💕 Come say hello and enjoy some wonderful music!",
    "<#FFFFFF>Hi @username! 🌙 A little chill, a little music and lots of fun await!",
    "<#FFFFFF>Hey @username! 🎵 Join us and become part of our positive vibe!",
    "<#FFFFFF>Hello @username! 💗 Our doors are open. Come enjoy the music with us!",
    "<#FFFFFF>Hey there @username! 🦋 Let's make some beautiful memories together!",
    "<#FFFFFF>Hi @username! 💫 Come join a room where everyone can relax and vibe!",
    "<#FFFFFF>Hey @username! 🎧 Your music journey starts with a little visit!",
    "<#FFFFFF>Hello @username! 💜 Come hang out and enjoy the company of lovely people!",
    "<#FFFFFF>Hey @username! 🌸 A musical invitation just for you! Come join us!",
    "<#FFFFFF>Hi @username! 💞 Let's enjoy great music and even better conversations!",
    "<#FFFFFF>Heyy @username! 🎶 Come bring your favourite vibes to our room!",
    "<#FFFFFF>Hello @username! ✨ We'd love to see you chilling with us today!",
    "<#FFFFFF>Hey @username! 💗 Find your vibe, enjoy the music and meet new friends!",
    "<#FFFFFF>Hi @username! 🌷 Come join our little world of music and happiness!",
    "<#FFFFFF>Hey there @username! 💜 Music sounds sweeter when enjoyed together!",
    "<#FFFFFF>Hello @username! 🎀 You're welcome to chill with us anytime!",
    "<#FFFFFF>Hey @username! 🎧 Come enjoy a fun atmosphere and some great tracks!",
    "<#FFFFFF>Hi @username! 💫 Let's fill the room with music and positive energy!",
    "<#FFFFFF>Hey @username! 💕 Come join us for a relaxing and fun hangout!",
    "<#FFFFFF>Hello @username! 🌈 Our community would love to welcome you!",
    "<#FFFFFF>Heyy @username! 🎵 Come vibe, chat and enjoy the music!",
    "<#FFFFFF>Hi @username! 🦋 Sending you a little invitation to our happy place!",
    "<#FFFFFF>Hey @username! 💜 Join us and make your free time more enjoyable!",
    "<#FFFFFF>Hello @username! 🌙 Beautiful songs and friendly vibes are waiting for you!",
    "<#FFFFFF>Hey there @username! 🎶 Come join the music and enjoy the moment!",
    "<#FFFFFF>Hi @username! 💗 We have a seat waiting for you in our hangout!",
    "<#FFFFFF>Hey @username! ✨ Let's share positive energy and wonderful music!",
    "<#FFFFFF>Hello @username! 💞 Come be part of our music-loving community!",
    "<#FFFFFF>Hey @username! 🎧 Need a little music break? Come join us!",
    "<#FFFFFF>Hi @username! 💜 Our room is all about good songs and good company!",
    "<#FFFFFF>Heyy @username! 🌸 Come make new connections and enjoy beautiful music!",
    "<#FFFFFF>Hello @username! 🎵 Join us for a lovely time filled with music!",
    "<#FFFFFF>Hey @username! 🦋 Let's make this hangout a little more special together!",
    "<#FFFFFF>Hi @username! 💕 You're invited to enjoy our music and friendly atmosphere!",
    "<#FFFFFF>Hey there @username! 🌷 Come relax and let the good vibes flow!",
    "<#FFFFFF>Hello @username! 💫 Join our room and enjoy a wonderful musical escape!",
    "<#FFFFFF>Hey @username! 🎶 A room full of vibes is waiting for your visit!",
    "<#FFFFFF>Hi @username! 💗 Come hang out and enjoy some memorable moments!",
    "<#FFFFFF>Hey @username! 💜 Music, friendship and happiness are better together! Join us!",
    "<#FFFFFF>Hello @username! 🎀 We'd love to share our beautiful room vibes with you!",
    "<#FFFFFF>Heyy @username! 🌙 Come enjoy a cozy atmosphere and amazing music!",
    "<#FFFFFF>Hi @username! 🎧 Let's make some noise with good music and great vibes!",
    "<#FFFFFF>Hey there @username! 💞 Your visit would mean a lot to our community!",
    "<#FFFFFF>Hello @username! 🌸 Come join our music hangout and enjoy the vibe!",
    "<#FFFFFF>Hey @username! ✨ Take a little break and come chill with us!",
    "<#FFFFFF>Hi @username! 💜 A lovely music experience is waiting for you here!",
    "<#FFFFFF>Heyy @username! 🎵 Come share your favourite songs and meet new friends!",
    "<#FFFFFF>Hello @username! 💗 We'd be happy to have you in our room!",
    "<#FFFFFF>Hey @username! 🦋 Let's create a happy space with music and friendship!",
    "<#FFFFFF>Hi @username! 💫 Come enjoy the rhythm, relax and have fun!",
    "<#FFFFFF>Hey there @username! 🎶 Our hangout is better with wonderful people like you!",
    "<#FFFFFF>Hello @username! 💞 Join us for some music and lovely conversations!",
    "<#FFFFFF>Hey @username! 🌷 Come experience the peaceful and positive side of music!",
    "<#FFFFFF>Hi @username! 💜 We have good music and good vibes ready for you!",
    "<#FFFFFF>Heyy @username! 🎧 Let's turn your free time into a musical moment!",
    "<#FFFFFF>Hello @username! ✨ Come meet our community and enjoy the atmosphere!",
    "<#FFFFFF>Hey @username! 💕 You're invited to our little paradise of music and chill!",
    "<#FFFFFF>Hi @username! 🎵 Come join us and let the music bring us together!",
    "<#FFFFFF>Hey there @username! 🌈 A friendly room and beautiful songs await your visit!",
    "<#FFFFFF>Hello @username! 💗 Come enjoy the vibe and make yourself at home!",
    "<#FFFFFF>Hey @username! 💜 Let's connect, laugh and enjoy some amazing music!",
    "<#FFFFFF>Hi @username! 🦋 We'd love to welcome you into our music world!",
    "<#FFFFFF>Heyy @username! 🎶 Come spend some quality time with our lovely community!",
    "<#FFFFFF>Hello @username! 💫 Music makes moments special. Come create some with us!",
    "<#FFFFFF>Hey @username! 🌸 Come join our room for a little happiness and relaxation!",
    "<#FFFFFF>Hi @username! 🎧 Good people, great music and positive vibes are waiting!",
    "<#FFFFFF>Hey there @username! 💞 Let's make the room brighter with your presence!",
    "<#FFFFFF>Hello @username! 💜 Come join us and enjoy the beauty of music!",
    "<#FFFFFF>Hey @username! ✨ Your invitation to relax, connect and vibe is here!",
    "<#FFFFFF>Hi @username! 🎵 Come explore our music hangout and meet lovely people!",
    "<#FFFFFF>Heyy @username! 💗 A little music can make a big difference. Come vibe!",
    "<#FFFFFF>Hello @username! 🌙 Come join our peaceful hangout and enjoy the songs!",
    "<#FFFFFF>Hey @username! 🎀 We'd love to share some beautiful moments with you!",
    "<#FFFFFF>Hi @username! 💕 Bring your good energy and join our music family!",
    "<#FFFFFF>Hey there @username! 🎶 Let's enjoy music, friendship and unforgettable vibes!",
    "<#FFFFFF>Hello @username! 🦋 You're always welcome to join our music hangout!",
    "<#FFFFFF>Hey @username! 💜 Come join the room, relax and enjoy every beat!",
    "<#FFFFFF>Hey! @username 👋 Hope you're having a wonderful day!\n\n<#FFFFFF>We'd love to see you in our room. Come join us, enjoy some beautiful music, meet amazing people and share some positive vibes! 💞",
)


class XFutureBot(BaseBot):
    def __init__(self, ctx: "BotContext") -> None:
        super().__init__()
        self.ctx = ctx
        # Convenience aliases so command code keeps reading naturally while
        # every bot stays bound to its own store / radio / status.
        self.store = ctx.store
        self.radio = ctx.radio
        self.roles = ctx.roles
        self.room_id = ctx.room_id
        self.owner = ctx.owner
        self.status = ctx.status
        self.status_lock = ctx.status_lock
        self.position = ctx.position
        self.pos_file = os.path.join(ctx.data_dir, "permanent_position.json")
        self.my_user_id: Optional[str] = None
        self._health_task: Optional[asyncio.Task] = None
        self._emote_task: Optional[asyncio.Task] = None
        self._active_emote: Optional[object] = self.store.bot_emote
        self.promos: dict[str, dict] = load_bot_promos(ctx.token, ctx.index)
        self.promo_tasks: dict[str, asyncio.Task] = {}
        self._auto_announce_tasks: list[asyncio.Task] = []
        self._auto_invite_task: Optional[asyncio.Task] = None
        # Last time each user was auto-DM'd an invite (monotonic), used to
        # throttle so the periodic broadcast never spams a user's inbox.
        self._invite_dm_last: dict[str, float] = {}
        # Last time each user was DM'd a queued-song card (monotonic), used to
        # throttle the DM so rapid !play requests cannot spam their inbox.
        self._queued_dm_last: dict[str, float] = {}

    def _role_of(self, user_id: str, username: str) -> str:
        # Roles assigned through commands live in config.json and win over the
        # older per-bot record (which still handles tip-based VIPs).
        configured = self.roles.role_of(username)
        if configured:
            return configured
        if username.lower() == self.owner.lower():
            return "owner"
        stored_role = self.store.get_user(user_id, username).get("role", "user")
        return stored_role if stored_role in ROLE_RANK else "user"

    async def before_start(self, tg) -> None:
        self.radio.bind_bot(self, asyncio.get_event_loop())

    async def on_start(self, session_metadata) -> None:
        self.my_user_id = session_metadata.user_id
        self.radio.bind_bot(self, asyncio.get_event_loop())
        connected_at = time.time()
        with self.status_lock:
            self.status.update(
                {
                    "connected": True,
                    "connected_since": connected_at,
                    "last_contact_monotonic": time.monotonic(),
                    "last_ping_at": None,
                    "ping_failures": 0,
                    "last_ping_error": None,
                }
            )
        if self._health_task is None or self._health_task.done():
            self._health_task = asyncio.create_task(
                self._room_health_loop(),
                name="highrise-room-health",
            )
        # Load permanent position if permanent_position.json exists.
        if os.path.exists(self.pos_file):
            try:
                with open(self.pos_file, "r", encoding="utf-8") as f:
                    content = f.read().strip()
                if content:
                    pos_data = json.loads(content)
                    loaded_pos = _position_from_dict(pos_data)
                    if loaded_pos is not None:
                        self.position = loaded_pos
                        self.ctx.position = loaded_pos
            except Exception as exc:
                log.warning("Error loading position: %s", exc)

        # Teleport the bot back to its saved permanent position.
        # A short delay lets the room connection stabilise before we teleport.
        await asyncio.sleep(3)
        for attempt in range(3):
            try:
                await self.highrise.teleport(session_metadata.user_id, self.position)
                log.info("Teleported to saved position: %s", self.position)
                break
            except Exception as exc:
                if attempt < 2:
                    await asyncio.sleep(1)
                else:
                    log.warning("Could not teleport to saved position: %s", exc)
        saved_outfit = load_bot_outfit(self.ctx.token, self.ctx.index)
        if saved_outfit:
            try:
                resp = await self.highrise.set_outfit(saved_outfit)
                if isinstance(resp, Error):
                    await self.highrise.set_outfit(
                        [i for i in saved_outfit if getattr(i, "type", "") == "clothing"]
                    )
            except Exception as exc:
                log.warning("Could not restore saved outfit: %s", exc)
        saved_emote = self._active_emote if self._active_emote is not None else self.store.bot_emote
        if saved_emote is not None:
            await self._start_emote_loop(saved_emote, persist=False)
        for promo_id, data in self.promos.items():
            self.start_promo_loop(promo_id, data["message"], data["seconds"])
        self._start_auto_announcements()
        self._start_auto_invites()
        log.info("%s connected to room %s", self.ctx.name, self.room_id)

    async def _room_health_loop(self) -> None:
        """Periodically confirm the bot can still exchange requests with its room."""
        while True:
            await asyncio.sleep(ROOM_PING_INTERVAL_SECONDS)
            try:
                response = await asyncio.wait_for(
                    self.highrise.get_room_users(),
                    timeout=ROOM_PING_TIMEOUT_SECONDS,
                )
                if isinstance(response, Error):
                    raise RuntimeError(str(response))
                with self.status_lock:
                    self.status.update(
                        {
                            "connected": True,
                            "last_contact_monotonic": time.monotonic(),
                            "last_ping_at": time.time(),
                            "ping_failures": 0,
                            "last_ping_error": None,
                        }
                    )
                log.debug("Highrise room health ping succeeded.")
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                message = str(exc) or exc.__class__.__name__
                with self.status_lock:
                    self.status["ping_failures"] += 1
                    failures = self.status["ping_failures"]
                    self.status["last_ping_error"] = message[:240]
                    if failures >= ROOM_PING_FAILURES_TO_MARK_OFFLINE:
                        self.status["connected"] = False
                if failures >= ROOM_PING_FAILURES_TO_MARK_OFFLINE:
                    log.warning(
                        "Highrise room ping failed %d times; marking connection unhealthy: %s",
                        failures,
                        message,
                    )
                else:
                    log.warning("Highrise room ping failed; will retry: %s", message)

    async def on_user_join(self, user: User, position) -> None:
        # Don't welcome the bot itself
        if self.my_user_id and user.id == self.my_user_id:
            return
        try:
            role = self._role_of(user.id, user.username)
            record = self.store.get_user(user.id, user.username)
            custom_title = record.get("title")
            if not custom_title:
                custom_title = random.choice(NEWCOMER_TITLES)
                record["title"] = custom_title
                self.store.save_users()
            await self.highrise.send_whisper(
                user.id, _welcome(user.username, role, custom_title)
            )
        except Exception as exc:
            log.warning("Could not send welcome message: %s", exc)

    async def on_chat(self, user: User, message: str) -> None:
        text = message.strip()
        if not text.startswith("!"):
            return
        parts = text.split()
        command = parts[0].lower()
        args = parts[1:]
        # Accept both "!removemod @name" and the more natural
        # "! remove mod @name" form.
        if command == "!" and len(args) >= 2 and args[0].lower() == "remove" and args[1].lower() == "mod":
            command = "!removemod"
            args = args[2:]
        elif command == "!remove" and args and args[0].lower() == "mod":
            command = "!removemod"
            args = args[1:]
        role = self._role_of(user.id, user.username)

        handlers = {
            "!play": self._cmd_play,
            "!p": self._cmd_play,
            "!dedicate": self._cmd_dedicate,
            "!tickets": self._cmd_tickets,
            "!ticket": self._cmd_tickets,
            "!spin": self._cmd_spin,
            "!give": self._cmd_give_tickets,
            "!ticketprice": self._cmd_ticketprice,
            "!buyvisa": self._cmd_buyvisa,
            "!sub": self._cmd_sub,
            "!unsub": self._cmd_unsub,
            "!np": self._cmd_now_playing,
            "!nowplaying": self._cmd_now_playing,
            "!queue": self._cmd_queue,
            "!q": self._cmd_queue,
            "!myq": self._cmd_myq,
            "!addplay": self._cmd_addplay,
            "!next": self._cmd_next,
            "!top": self._cmd_top,
            "!skip": self._cmd_skip,
            "!s": self._cmd_skip,
            "!clear": self._cmd_clear,
            "!fav": self._cmd_favorite,
            "!playlist": self._cmd_autodj_list,
            "!rfav": self._cmd_rfav,
            "!flist": self._cmd_flist,
            "!free": self._cmd_free,
            "!charge": self._cmd_charge,
            "!removemod": self._cmd_remove_mod,
            "!remove": self._cmd_remove_mod,
            "!help": self._cmd_help,
            "!addmod": self._cmd_add_role_factory("mod"),
            "!addowner": self._cmd_add_role_factory("owner"),
            "!addvip": self._cmd_add_role_factory("vip", staff_allowed=True, usage="!addvip"),
            "!equip": self._cmd_equip,
            "!loadfit": self._cmd_fit,
            "!botemote": self._cmd_botemote,
            "!botstop": self._cmd_botstop,
            "!promo": self._cmd_promo,
            "!cpromo": self._cmd_cpromo,
            "!setbot": self._cmd_setbot,
            "!room": self._cmd_room,
            "!roominv": self._cmd_roominv,
            "!invite": self._cmd_invite,
            "!restart": self._cmd_restart,
            "!roles": self._cmd_roles,
            "!owner": self._cmd_add_role_factory("owner"),
            "!remowner": self._cmd_rem_owner,
            "!vip": self._cmd_add_role_factory("vip", staff_allowed=True, usage="!vip"),
            "!remvip": self._cmd_rem_vip,
            "!wallet": self._cmd_wallet,
            "!cashout": self._cmd_cashout,
            "!history": self._cmd_history,
        }

        handler = handlers.get(command)
        if handler is None:
            return
        # Subscription gate: non-staff users must subscribe (via DM !sub) first.
        if command not in ("!sub", "!unsub") and not has_unlimited_requests(role):
            if not self.store.is_subscribed(user.id):
                await self.highrise.send_whisper(
                    user.id,
                    "<#FFFFFF>🔒 Please send <#FFD700>!sub<#FFFFFF> to my inbox (DM) to subscribe "
                    f"and get <#FFD700>{SUBSCRIBE_FREE_TICKETS}<#FFFFFF> free music tickets. 🎟️",
                )
                return
        try:
            await handler(user, role, args)
        except Exception:
            log.exception("Error handling command %s", command)
            await self.highrise.send_whisper(
                user.id, "<#FFC0CB>⚠️<#FFFFFF> Something went wrong running that command."
            )

    async def on_message(
        self, user_id: str, conversation_id: str, is_new_conversation: bool
    ) -> None:
        """Handle inbox (DM) commands -- !sub and !unsub live here, not in the room."""
        try:
            res = await self.highrise.get_messages(conversation_id)
        except Exception:
            log.exception("Could not read DM conversation %s", conversation_id)
            return
        if isinstance(res, Error):
            log.warning("Could not read DM conversation %s: %s", conversation_id, res)
            return
        # get_messages returns messages newest-first, so the first message from
        # the user is the one that just triggered this event.
        content = None
        for msg in res.messages:
            if msg.sender_id == user_id and (msg.content or "").strip():
                content = (msg.content or "").strip()
                break
        if not content or not content.startswith("!"):
            return
        command = content.split()[0].lower()
        if command not in ("!sub", "!unsub"):
            return

        username = await self._dm_username(user_id)

        if command == "!sub":
            if not username:
                log.warning("Could not resolve username for DM from %s", user_id)
                return
            record, granted = self.store.subscribe(user_id, username)
            if not granted:
                await self._send_dm(
                    conversation_id, "<#FFFFFF>✅ You are already subscribed."
                )
                return
            balance = record.get("tickets", 0)
            await self._send_dm(
                conversation_id,
                f"<#FFFFFF>Hey @{username} 👋 Welcome! You are now subscribed ✅\n"
                f"<#FFFFFF>🎟️ You received {SUBSCRIBE_FREE_TICKETS} FREE music tickets to play songs! "
                f"Your ticket balance is now {balance} 🎟️ (Use !play  in the room 🎶)",
            )
        else:
            self.store.unsubscribe(user_id)
            mention = f"@{username} " if username else ""
            await self._send_dm(
                conversation_id,
                f"<#FFFFFF>Hey {mention}❌ You are now unsubscribed. "
                "If you want to join again anytime, just type !sub",
            )

    async def _dm_username(self, user_id: str) -> Optional[str]:
        name = self.store.username_for(user_id)
        if name:
            return name
        try:
            res = await self.webapi.get_user(user_id)
            return getattr(getattr(res, "user", None), "username", None)
        except Exception:
            log.exception("Could not look up username for %s", user_id)
            return None

    async def _send_dm(self, conversation_id: str, message: str) -> None:
        try:
            result = await self.highrise.send_message(conversation_id, message)
            if isinstance(result, Error):
                log.warning("DM send to %s failed: %s", conversation_id, result)
        except Exception:
            log.exception("Could not send DM to conversation %s", conversation_id)

    def _room_invite_url(self) -> str:
        link = str(getattr(self.radio, "room_link", "") or "").strip()
        if link:
            return link
        if self.room_id:
            return f"https://high.rs/world?ownedRoomId={self.room_id}"
        return ""

    async def _resolve_user_id(self, username: str) -> Optional[str]:
        target = username.lstrip("@").strip().lower()
        if not target:
            return None
        # 1) someone standing in the room right now
        try:
            res = await self.highrise.get_room_users()
            if not isinstance(res, Error):
                for room_user, _ in res.content:
                    if room_user.username.lower() == target:
                        return room_user.id
        except Exception:
            log.exception("Room lookup failed for %s", username)
        # 2) a user we have already seen
        cached = self.store.find_user_id(target)
        if cached:
            return cached
        # 3) fall back to the public web API
        try:
            res = await self.webapi.get_users(username=target, limit=1)
            users = getattr(res, "users", None) or []
            if users:
                return users[0].user_id
        except Exception:
            log.exception("WebAPI lookup failed for %s", username)
        return None

    async def _cmd_invite(self, user: User, role: str, args: list[str]) -> None:
        if not is_staff(role):
            await self.highrise.send_whisper(
                user.id, "<#FFC0CB>🚫<#FFFFFF> Only owners and mods can use !invite."
            )
            return
        room_url = self._room_invite_url()
        mentions = [a[1:] for a in args if a.startswith("@")]
        invite_msg = " ".join(a for a in args if not a.startswith("@")).strip()
        if mentions:
            await self._invite_users(user, mentions, invite_msg, room_url)
        else:
            await self._invite_recent(user, invite_msg, room_url)

    async def _invite_users(
        self, user: User, usernames: list[str], invite_msg: str, room_url: str
    ) -> None:
        await self.highrise.send_whisper(
            user.id, f"<#87CEFA>🔍<#FFFFFF> Resolving {len(usernames)} user(s)..."
        )
        target_ids: list[str] = []
        for name in usernames:
            uid = await self._resolve_user_id(name)
            # Only subscribed users receive invites; unsubscribed users are skipped.
            if uid and uid not in target_ids and self.store.is_subscribed(uid):
                target_ids.append(uid)
            else:
                log.info(
                    "Invite target %s skipped (not found or unsubscribed)", name
                )
        if not target_ids:
            await self.highrise.send_whisper(
                user.id, "<#FFC0CB>❌<#FFFFFF> No valid users found to invite."
            )
            return
        if invite_msg and room_url:
            text = f"{invite_msg}\n<#FFFFFF>👉 {room_url}"
        elif invite_msg:
            text = invite_msg
        elif room_url:
            text = f"<#FFFFFF>👉 Join our room: {room_url}"
        else:
            text = ""
        try:
            if text:
                await self.highrise.send_message_bulk(target_ids, text)
                await asyncio.sleep(0.5)
            await self.highrise.send_message_bulk(
                target_ids, "Join our room!", "invite", self.room_id
            )
            await self.highrise.send_whisper(
                user.id,
                f"<#00FFCD>✅<#FFFFFF> Created invites for "
                f"<#FFD700>{len(target_ids)}<#FFFFFF> user(s)!",
            )
        except Exception:
            log.exception("Bulk invite failed")
            await self.highrise.send_whisper(
                user.id, "<#FFC0CB>❌<#FFFFFF> Error sending bulk invites."
            )

    async def _invite_recent(self, user: User, custom_msg: str, room_url: str) -> None:
        await self.highrise.send_whisper(
            user.id, "<#87CEFA>📨<#FFFFFF> Sending invites to all recent conversations..."
        )
        try:
            res = await self.highrise.get_conversations()
        except Exception:
            log.exception("get_conversations failed")
            await self.highrise.send_whisper(
                user.id, "<#FFC0CB>❌<#FFFFFF> Failed to fetch conversations."
            )
            return
        if isinstance(res, Error):
            await self.highrise.send_whisper(
                user.id,
                f"<#FFC0CB>❌<#FFFFFF> Failed to fetch conversations: {res.message}",
            )
            return
        count = 0
        for conv in res.conversations:
            try:
                recipient_id = None
                for member_id in (getattr(conv, "member_ids", None) or []):
                    if member_id != self.my_user_id:
                        recipient_id = member_id
                        break
                if not recipient_id:
                    recipient_id = getattr(conv, "owner_id", None)
                # Only subscribed users receive invite messages; unsubscribed
                # users (and users with no resolved id) are skipped entirely.
                if not recipient_id or not self.store.is_subscribed(recipient_id):
                    continue
                recipient_name = (
                    await self._dm_username(recipient_id) if recipient_id else None
                )
                if custom_msg:
                    current = (
                        custom_msg
                        if custom_msg.startswith("<#FFFFFF>")
                        else f"<#FFFFFF>{custom_msg}"
                    )
                else:
                    current = random.choice(INVITE_MESSAGES)
                if recipient_name:
                    current = current.replace("@username", f"@{recipient_name}")
                else:
                    current = current.replace("@username", "").strip()
                if room_url:
                    current = f"{current}\n<#FFFFFF>👉 {room_url}"
                await self.highrise.send_message(conv.id, current)
                await self.highrise.send_message(
                    conv.id, "Join our room!", "invite", self.room_id
                )
                count += 1
                await asyncio.sleep(1.2)
            except Exception:
                log.exception(
                    "Failed to invite conversation %s", getattr(conv, "id", "?")
                )
        await self.highrise.send_whisper(
            user.id,
            f"<#00FFCD>✅<#FFFFFF> Sent invites to <#FFD700>{count}<#FFFFFF> user(s)!",
        )

    async def on_tip(self, sender: User, receiver: User, tip) -> None:
        tip_type = str(getattr(tip, "type", "")).lower()
        raw_amount = getattr(tip, "amount", 0)
        log.info(
            "Tip event: sender=%s receiver=%s type=%s amount=%s class=%s",
            sender.username,
            receiver.id,
            tip_type,
            raw_amount,
            type(tip).__name__,
        )
        if self.my_user_id is not None and receiver.id != self.my_user_id:
            return
        # Highrise reports regular gold tips as "earned_gold" in the live
        # event payload (older SDK payloads used "gold").
        if tip_type not in ("gold", "earned_gold"):
            return
        try:
            amount = int(raw_amount)
            if amount <= 0:
                raise ValueError("tip amount must be positive")
            result = self.store.register_tip(sender.id, sender.username, amount)
            if result["became_vip"]:
                await self.highrise.send_whisper(
                    sender.id,
                    "<#00FFCD>🎉<#FFFFFF> You're now a VIP! Unlimited song requests, forever. "
                    "Thank you for the support!",
                )
                await self.highrise.chat(f"<#E0B0FF>💎<#FFFFFF> <#FFC0CB>{sender.username}<#FFFFFF> just became a VIP! <#00FFCD>🎉<#FFFFFF>")
            else:
                tickets = result["record"]["tickets"]
                tickets_added = result["tickets_added"]
                tier_text = (
                    f"You earned <#FFD700>{tickets_added}<#FFFFFF> ticket(s)."
                    if tickets_added
                    else f"Tip at least <#FFD700>{GOLD_TIP_UNIT}g<#FFFFFF> to earn tickets."
                )
                await self.highrise.send_whisper(
                    sender.id,
                    f"<#FFC0CB>🙏<#FFFFFF> Thanks for the <#FFD700>{amount}<#FFFFFF> gold! {tier_text} "
                    f"You now have <#FFD700>{tickets}<#FFFFFF> ticket(s). "
                    f"Tip <#FFD700>{VIP_TIP_THRESHOLD}g<#FFFFFF> at once for instant VIP and unlimited requests.",
                )
        except Exception:
            log.exception("Could not process tip from %s", sender.username)
            try:
                await self.highrise.send_whisper(
                    sender.id,
                    "<#FFC0CB>⚠️<#FFFFFF> Your tip was received, but I couldn't update the ticket balance. "
                    "Please contact a mod.",
                )
            except Exception:
                log.exception("Could not send tip error whisper to %s", sender.username)

    # -- command implementations --------------------------------------------

    async def _cmd_help(self, user: User, role: str, args: list[str]) -> None:
        max_len = 250
        messages: list[str] = []
        for header, commands in HELP_SECTIONS:
            current = f"{header}\n{HELP_DIVIDER}"
            has_commands = False
            for line in commands:
                candidate = f"{current}\n{line}" if current else line
                if len(candidate) > max_len and has_commands:
                    messages.append(current)
                    current = line
                else:
                    current = candidate
                    has_commands = True
            if current:
                messages.append(current)
        for i, message in enumerate(messages):
            if i:
                await asyncio.sleep(1)
            await self.highrise.send_whisper(user.id, message)

    async def _cmd_play(self, user: User, role: str, args: list[str]) -> None:
        if not args:
            await self.highrise.send_whisper(user.id, "<#87CEFA>Usage: !play <song name or link>")
            return

        record = self.store.get_user(user.id, user.username)
        requires_ticket = not self.store.free_mode and not has_unlimited_requests(role)
        if requires_ticket and record.get("tickets", 0) <= 0:
            await self.highrise.send_whisper(
                user.id,
                "<#FFD700>🎫<#FFFFFF> You're out of tickets! Type <#87CEFA>!buyvisa<#FFFFFF> to see how to get more. "
                f"Tip <#FFD700>{VIP_TIP_THRESHOLD}g<#FFFFFF> at once for VIP and unlimited requests.",
            )
            return

        query = " ".join(args)
        await self.highrise.send_whisper(user.id, f"<#87CEFA>🔎<#FFFFFF> Searching for \"{query}\"...")
        try:
            song = await resolve_song(query, user.username)
        except Exception as exc:
            log.warning("Could not resolve %s: %s", query, exc)
            await self.highrise.send_whisper(
                user.id,
                "<#FFC0CB>⚠️<#FFFFFF> That song is temporarily unavailable from the music provider. "
                "Please try the same command again in a moment.",
            )
            return

        if song.duration > MAX_REQUEST_DURATION_SECONDS:
            await self.highrise.send_whisper(
                user.id,
                f"<#FFD700>⏱️<#FFFFFF> Each requested song must be {MAX_REQUEST_DURATION_SECONDS // 60} minutes "
                f"or shorter. That song is {mmss(song.duration)} long.",
            )
            return

        # Charge only after the provider returned a playable song that passed
        # the duration check. Failed requests are free.
        if requires_ticket and not self.store.consume_ticket(user.id, user.username):
            await self.highrise.send_whisper(
                user.id,
                "<#FFD700>🎫<#FFFFFF> Your ticket balance changed while searching. Please try again after "
                f"tipping <#FFD700>{GOLD_TIP_UNIT}g<#FFFFFF> or more.",
            )
            return

        # Queue the resolved song and confirm right away: the audio is streamed
        # live when its turn comes, so there is nothing else to prepare.
        position = self.radio.enqueue(song)

        remaining_tickets = self.store.get_user(user.id, user.username).get("tickets", 0)
        ticket_note = (
            f" <#FFD700>🎫<#FFFFFF> <#FFD700>1<#FFFFFF> ticket used; <#FFD700>{remaining_tickets}<#FFFFFF> left."
            if requires_ticket
            else ""
        )
        if position == 1 and self.radio.current is None:
            await self.highrise.send_whisper(
                user.id, f"<#00FFCD>✅<#FFFFFF> Added <#00FFCD>\"{song.title}\"<#FFFFFF> - up next!{ticket_note}"
            )
        else:
            await self.highrise.send_whisper(
                user.id,
                f"<#00FFCD>✅<#FFFFFF> Added <#00FFCD>\"{song.title}\"<#FFFFFF> to the queue (position <#FFD700>{position}<#FFFFFF>).{ticket_note}",
            )

        await self._send_queued_song_dm(user, song)

    async def _send_queued_song_dm(self, user: User, song: Song) -> None:
        """DM the detailed queued-song card, throttled per user to avoid spam.

        The whisper confirmation above always fires; this DM is best-effort and
        skipped when the same user was DM'd within the cooldown window.
        """
        now = time.monotonic()
        last = self._queued_dm_last.get(user.id)
        if last is not None and now - last < QUEUE_DM_COOLDOWN_SECONDS:
            return
        self._queued_dm_last[user.id] = now
        try:
            result = await self.highrise.send_message_bulk(
                [user.id], format_queued_song_dm(song)
            )
            if isinstance(result, Error):
                log.warning("Queued-song DM to %s failed: %s", user.username, result)
        except Exception:
            log.exception("Could not DM queued-song card to %s", user.username)

    async def _cmd_dedicate(self, user: User, role: str, args: list[str]) -> None:
        if role not in ("owner", "mod", "vip"):
            await self.highrise.send_whisper(
                user.id,
                "<#FFC0CB>🚫<#FFFFFF> Only VIP, owners and mods can use !dedicate.",
            )
            return

        if len(args) < 2 or not args[0].lstrip("@").strip():
            await self.highrise.send_whisper(
                user.id, "<#87CEFA>Usage: !dedicate @username <song name>"
            )
            return

        target = await resolve_room_user(self.highrise, args[0])
        if target is None:
            await self.highrise.send_whisper(
                user.id,
                f"<#FFFFFF>Couldn't find <#FFC0CB>@{args[0].lstrip('@')}<#FFFFFF> in the room.",
            )
            return

        query = " ".join(args[1:]).strip()
        if not query:
            await self.highrise.send_whisper(
                user.id, "<#87CEFA>Usage: !dedicate @username <song name>"
            )
            return

        await self.highrise.send_whisper(
            user.id,
            f"<#87CEFA>🔎<#FFFFFF> Searching for \"{query}\" to dedicate to <#FFD700>@{target.username}<#FFFFFF>...",
        )
        try:
            song = await resolve_song(
                query,
                requester=target.username,
                gifted_to=target.username,
                gifted_by=user.username,
            )
        except Exception as exc:
            log.warning("Could not resolve dedicated song %s: %s", query, exc)
            await self.highrise.send_whisper(
                user.id,
                "<#FFC0CB>⚠️<#FFFFFF> That song is temporarily unavailable from the music provider. "
                "Please try the same command again in a moment.",
            )
            return

        if song.duration > MAX_REQUEST_DURATION_SECONDS:
            await self.highrise.send_whisper(
                user.id,
                f"<#FFD700>⏱️<#FFFFFF> Each requested song must be {MAX_REQUEST_DURATION_SECONDS // 60} minutes "
                f"or shorter. That song is {mmss(song.duration)} long.",
            )
            return

        position = self.radio.enqueue(song)
        if position == 1 and self.radio.current is None:
            await self.highrise.send_whisper(
                user.id,
                f"<#00FFCD>🎁<#FFFFFF> Dedicated <#00FFCD>\"{song.title}\"<#FFFFFF> to <#FFD700>@{target.username}<#FFFFFF> - up next!",
            )
        else:
            await self.highrise.send_whisper(
                user.id,
                f"<#00FFCD>🎁<#FFFFFF> Dedicated <#00FFCD>\"{song.title}\"<#FFFFFF> to <#FFD700>@{target.username}<#FFFFFF> (position <#FFD700>{position}<#FFFFFF>).",
            )

        try:
            await self.highrise.chat(
                f"<#FF69B4>🎁 <#FFC0CB>@{user.username}<#FFFFFF> dedicated "
                f"<#00FFCD>\"{song.title}\"<#FFFFFF> to <#FFD700>@{target.username}<#FFFFFF>! "
                f"<#87CEFA>(Queue #{position} • ⏱️ {mmss(song.duration)})"
            )
        except Exception as exc:
            log.warning("Could not announce dedicated song in room: %s", exc)

    async def _cmd_tickets(self, user: User, role: str, args: list[str]) -> None:
        record = self.store.get_user(user.id, user.username)
        tickets = record.get("tickets", 0)
        if has_unlimited_requests(role):
            await self.highrise.send_whisper(
                user.id,
                f"<#FFD700>🎫<#FFFFFF> You have <#FFD700>{tickets}<#FFFFFF> ticket(s), and your <#E0B0FF>{role}<#FFFFFF> role gives you unlimited free requests.",
            )
            return
        await self.highrise.send_whisper(
            user.id,
            f"<#FFD700>🎫<#FFFFFF> You have <#FFD700>{tickets}<#FFFFFF> ticket(s). Tip <#FFD700>5g<#FFFFFF> for <#FFD700>2<#FFFFFF> more tickets, "
            f"or tip <#FFD700>{VIP_TIP_THRESHOLD}g<#FFFFFF> at once for VIP and unlimited requests.",
        )

    async def _cmd_spin(self, user: User, role: str, args: list[str]) -> None:
        uid_str = str(user.id)
        profile = self.store.get_user(uid_str, user.username)
        now = time.time()
        cooldown = 24 * 60 * 60
        last_spin = float(profile.get("last_spin_time", 0) or 0)
        elapsed = now - last_spin
        if last_spin > 0 and elapsed < cooldown:
            remaining = cooldown - elapsed
            total_mins = max(1, int((remaining + 59) // 60))
            hours, minutes = divmod(total_mins, 60)
            await self.highrise.send_whisper(
                user.id,
                f"<#FFFFFF>⏳ You already used your daily spin. | Come back in: | {hours:02d}h {minutes:02d}m",
            )
            return

        # Roulette wheel slots (1 to 5 tickets, weighted like a prize wheel)
        roulette_slots = [1, 2, 3, 4, 5]
        roulette_weights = [28, 24, 20, 16, 12]
        won = random.SystemRandom().choices(roulette_slots, weights=roulette_weights, k=1)[0]
        self.store.add_tickets(uid_str, user.username, won)
        profile["last_spin_time"] = now
        self.store.save_users()
        await self.highrise.send_whisper(
            user.id,
            f"<#FFFFFF>🎰 The wheel has spun! | 🍀 You won {won} tickets. | Come back tomorrow for another chance!",
        )

    async def _cmd_give_tickets(self, user: User, role: str, args: list[str]) -> None:
        if not is_staff(role):
            await self.highrise.send_whisper(
                user.id, "<#FFC0CB>🚫<#FFFFFF> Only owners or mods can give tickets."
            )
            return
        if len(args) != 2 or not args[1].isdigit():
            await self.highrise.send_whisper(
                user.id, "<#87CEFA>Usage: !give @username <positive ticket amount>"
            )
            return

        amount = int(args[1])
        if amount <= 0:
            await self.highrise.send_whisper(user.id, "<#FFFFFF>Ticket amount must be greater than zero.")
            return

        target = await resolve_room_user(self.highrise, args[0])
        if target is None:
            await self.highrise.send_whisper(
                user.id, f"<#FFFFFF>Couldn't find <#FFC0CB>@{args[0].lstrip('@')}<#FFFFFF> in the room."
            )
            return

        new_balance = self.store.add_tickets(target.id, target.username, amount)
        await self.highrise.send_whisper(
            target.id,
            f"<#FFD700>🎫<#FFFFFF> <#FFD700>{amount}<#FFFFFF> ticket(s) were added to your balance. You now have <#FFD700>{new_balance}<#FFFFFF>.",
        )
        await self.highrise.chat(
            f"<#FFD700>🎫<#FFFFFF> <#FFC0CB>{user.username}<#FFFFFF> gave <#FFD700>{amount}<#FFFFFF> ticket(s) to <#FFC0CB>{target.username}<#FFFFFF>."
        )

    async def _cmd_ticketprice(self, user: User, role: str, args: list[str]) -> None:
        await self.highrise.send_whisper(
            user.id,
            f"<#FFD700>🎫<#FFFFFF> Ticket prices:\n"
            f"<#FFFFFF>• <#FFD700>5g<#FFFFFF> = <#FFD700>2<#FFFFFF> tickets\n"
            f"<#FFFFFF>• <#FFD700>10g<#FFFFFF> = <#FFD700>4<#FFFFFF> tickets\n"
            f"<#FFFFFF>• Every additional <#FFD700>5g<#FFFFFF> = <#FFD700>2<#FFFFFF> more tickets\n"
            f"<#FFFFFF>• <#FFD700>{VIP_TIP_THRESHOLD}g<#FFFFFF> at once = VIP + unlimited requests\n",
        )

    async def _cmd_buyvisa(self, user: User, role: str, args: list[str]) -> None:
        await self.highrise.send_whisper(
            user.id,
            "<#FFD700>💳<#FFFFFF> Buy tickets/VIP by tipping the bot:\n"
            "Tip <#FFD700>5g<#FFFFFF> for <#FFD700>2<#FFFFFF> tickets, <#FFD700>10g<#FFFFFF> for <#FFD700>4<#FFFFFF> tickets, or use <#87CEFA>!ticketprice<#FFFFFF> "
            f"for all prices. Tip <#FFD700>{VIP_TIP_THRESHOLD}g<#FFFFFF> at once for VIP and unlimited requests.",
        )

    async def _cmd_sub(self, user: User, role: str, args: list[str]) -> None:
        await self.highrise.send_whisper(
            user.id,
            "<#FFFFFF>📩 To subscribe, send <#FFD700>!sub<#FFFFFF> to my inbox (DM) "
            f"and get <#FFD700>{SUBSCRIBE_FREE_TICKETS}<#FFFFFF> free music tickets! 🎟️",
        )

    async def _cmd_unsub(self, user: User, role: str, args: list[str]) -> None:
        await self.highrise.send_whisper(
            user.id,
            "<#FFFFFF>📩 To unsubscribe, send <#FFD700>!unsub<#FFFFFF> to my inbox (DM).",
        )

    async def _cmd_now_playing(self, user: User, role: str, args: list[str]) -> None:
        song, position = self.radio.now_playing_snapshot()
        if song is None:
            await self.highrise.send_whisper(
                user.id, "<#E0B0FF>🎵<#FFFFFF> Nothing is playing right now. Type <#87CEFA>!play<#FFFFFF> to request one ✨"
            )
            return
        await self.highrise.send_whisper(
            user.id,
            format_now_playing(song, self.radio.listener_count(), self.radio, position=position),
        )

    async def _cmd_queue(self, user: User, role: str, args: list[str]) -> None:
        snapshot = self.radio.queue_snapshot()
        if not snapshot:
            await self.highrise.send_whisper(user.id, "<#87CEFA>📭<#FFFFFF> The queue is empty. Type <#87CEFA>!play<#FFFFFF> to add a song!")
            return
        count = len(snapshot)
        total = sum(song.duration for song in snapshot)
        mins, secs = divmod(total, 60)
        divider = "<#444444>" + "\u2500" * 10
        # Keep the header on the first message and send songs one-by-one.
        for i, song in enumerate(snapshot, start=1):
            message = ""
            if i == 1:
                message = (
                    f"<#E0B0FF>\U0001f3b5 \u2501\u2501 QUEUE (1/{count}) "
                    f"[{count} songs] \u2501\u2501\n"
                )
            gift_info = (
                f" <#FFD700>(🎁 by @{song.gifted_by})"
                if song.gifted_to and song.gifted_by
                else ""
            )
            message += (
                f"<#FFD700>#{i}.<#00FFFF>{song.title}"
                f"<#888888>\u2022<#FFFFFF>{mmss(song.duration)}"
                f"<#888888>\u2022<#FF69B4>@{song.requester}{gift_info}"
                f"\n{divider}"
            )
            if i == count:
                message += (
                    f"\n<#FFD700>\u23f1 Total: <#FFFFFF>{mins}m {secs:02d}s"
                )
            await self.highrise.send_whisper(user.id, message)
            # Space the messages out so the queue appears one-by-one instead
            # of all at once.
            if i < count:
                await asyncio.sleep(1)

    async def _cmd_myq(self, user: User, role: str, args: list[str]) -> None:
        """Show only the requesting user's songs in the queue."""
        snapshot = [s for s in self.radio.queue_snapshot()
                    if s.requester.lower() == user.username.lower()]
        if not snapshot:
            await self.highrise.send_whisper(
                user.id, "<#87CEFA>📭<#FFFFFF> You have no songs in the queue. Type <#87CEFA>!play<#FFFFFF> to add one!"
            )
            return
        count = len(snapshot)
        total = sum(song.duration for song in snapshot)
        mins, secs = divmod(total, 60)
        divider = "<#444444>" + "\u2500" * 10
        for i, song in enumerate(snapshot, start=1):
            message = ""
            if i == 1:
                message = (
                    f"<#E0B0FF>\U0001f3b5 \u2501\u2501 MY QUEUE (1/{count}) "
                    f"[{count} songs] \u2501\u2501\n"
                )
            gift_info = (
                f" <#FFD700>(🎁 by @{song.gifted_by})"
                if song.gifted_to and song.gifted_by
                else ""
            )
            message += (
                f"<#FFD700>#{i}.<#00FFFF>{song.title}"
                f"<#888888>\u2022<#FFFFFF>{mmss(song.duration)}"
                f"<#888888>\u2022<#FF69B4>@{song.requester}{gift_info}"
                f"\n{divider}"
            )
            if i == count:
                message += (
                    f"\n<#FFD700>\u23f1 Total: <#FFFFFF>{mins}m {secs:02d}s"
                )
            await self.highrise.send_whisper(user.id, message)
            if i < count:
                await asyncio.sleep(1)

    async def _cmd_addplay(self, user: User, role: str, args: list[str]) -> None:
        if role not in ("owner", "mod", "vip"):
            await self.highrise.send_whisper(
                user.id, "<#FFC0CB>🚫<#FFFFFF> Only VIP, owners and mods can add to the autoplay playlist."
            )
            return
        if not args:
            await self.highrise.send_whisper(user.id, "<#87CEFA>Usage: !addplay <song name or link>")
            return
        query = " ".join(args)
        await self.highrise.send_whisper(user.id, f"<#87CEFA>🔎<#FFFFFF> Searching for \"{query}\"...")
        try:
            song = await resolve_song(query, user.username)
        except Exception as exc:
            log.warning("!addplay resolve failed for %s: %s", query, exc)
            await self.highrise.send_whisper(
                user.id,
                "<#FFC0CB>⚠️<#FFFFFF> That song is temporarily unavailable from the music provider. "
                "Please try again in a moment.",
            )
            return
        added = add_autodj_song(song, self.store.autodj_file)
        if added:
            await self.highrise.send_whisper(
                user.id,
                f"<#E0B0FF>\U0001f3b6<#FFFFFF> Added to AutoDJ: <#00FFCD>{song.title}<#FFFFFF> "
                f"<#FFD700>\U0001f553 duration {mmss(song.duration)}<#FFFFFF>",
            )
        else:
            await self.highrise.send_whisper(
                user.id, f"<#87CEFA>\u2139\ufe0f<#FFFFFF> <#00FFCD>\"{song.title}\"<#FFFFFF> is already in the AutoDJ playlist."
            )

    async def _cmd_next(self, user: User, role: str, args: list[str]) -> None:
        snapshot = self.radio.queue_snapshot()
        if not snapshot:
            await self.highrise.send_whisper(user.id, "<#87CEFA>📭<#FFFFFF> The queue is empty. Type <#87CEFA>!play<#FFFFFF> to add a song!")
            return
        song = snapshot[0]
        if song.gifted_to and song.gifted_by:
            attribution = (
                f"dedicated to <#FFC0CB>@{song.gifted_to}<#FFFFFF> "
                f"by <#FFD700>@{song.gifted_by}<#FFFFFF>"
            )
        else:
            attribution = f"requested by <#FFC0CB>@{song.requester}<#FFFFFF>"
        await self.highrise.send_whisper(
            user.id,
            f"<#00FFCD>⏭️<#FFFFFF> Up next: <#00FFCD>{song.title}<#FFFFFF> (<#FFD700>{mmss(song.duration)}<#FFFFFF>) - {attribution}",
        )

    async def _cmd_top(self, user: User, role: str, args: list[str]) -> None:
        if not is_staff(role):
            await self.highrise.send_whisper(
                user.id, "<#FFC0CB>🚫<#FFFFFF> Only mods and the owner can use this command!"
            )
            return
        if not args:
            await self.highrise.send_whisper(user.id, "<#87CEFA>Usage: !top <number> (example: !top 2)")
            return
        try:
            number = int(args[0])
        except ValueError:
            await self.highrise.send_whisper(
                user.id, "<#87CEFA>Please provide a valid song number. Example: !top 2"
            )
            return

        snapshot = self.radio.queue_snapshot()
        if len(snapshot) < 2:
            await self.highrise.send_whisper(
                user.id, "<#FFFFFF>The queue does not have enough songs to move."
            )
            return

        index = number - 1
        if index < 1 or index >= len(snapshot):
            await self.highrise.send_whisper(
                user.id,
                f"<#FFFFFF>Pick a number between <#FFD700>2<#FFFFFF> and <#FFD700>{len(snapshot)}<#FFFFFF>.",
            )
            return

        moved = self.radio.move_to_top(index)
        if moved is None:
            await self.highrise.send_whisper(
                user.id, "<#FFFFFF>That song is no longer in the queue."
            )
            return
        await self.highrise.send_whisper(
            user.id,
            f"<#00FFCD>⤴️<#FFFFFF> Moved <#FFD700>#{number}<#FFFFFF> to the top of the queue: <#00FFCD>{moved.title}<#FFFFFF>",
        )

    async def _cmd_clear(self, user: User, role: str, args: list[str]) -> None:
        if not args:
            if not is_staff(role):
                await self.highrise.send_whisper(
                    user.id,
                    "<#FFC0CB>🚫<#FFFFFF> Only staff can clear the whole queue. "
                    "Use !clear <number> to remove one of your own songs.",
                )
                return
            removed = self.radio.clear_queue()
            if removed:
                await self.highrise.send_whisper(
                    user.id,
                    f"<#00FFCD>🧹<#FFFFFF> <#FFC0CB>@{user.username}<#FFFFFF> cleared the song queue! (<#FFD700>{removed}<#FFFFFF> removed)",
                )
            else:
                await self.highrise.send_whisper(user.id, "<#87CEFA>📭<#FFFFFF> The queue is already empty.")
            return

        try:
            number = int(args[0])
        except ValueError:
            await self.highrise.send_whisper(
                user.id, "<#87CEFA>Usage: !clear <number> (example: !clear 2)"
            )
            return

        snapshot = self.radio.queue_snapshot()
        if not snapshot:
            await self.highrise.send_whisper(user.id, "<#87CEFA>📭<#FFFFFF> The queue is already empty.")
            return
        index = number - 1
        if index < 0 or index >= len(snapshot):
            await self.highrise.send_whisper(
                user.id, f"<#FFFFFF>Pick a number between <#FFD700>1<#FFFFFF> and <#FFD700>{len(snapshot)}<#FFFFFF>."
            )
            return

        song = snapshot[index]
        own_song = (song.requester or "").strip().lower() == user.username.strip().lower()
        if not (is_staff(role) or own_song):
            await self.highrise.send_whisper(
                user.id, "<#FFC0CB>🚫<#FFFFFF> You can only remove your own songs."
            )
            return

        removed = self.radio.remove_at(index)
        if removed is None:
            await self.highrise.send_whisper(
                user.id, "<#FFFFFF>That song is no longer in the queue."
            )
            return
        await self.highrise.send_whisper(
            user.id, f"<#00FFCD>🗑️<#FFFFFF> Removed <#FFD700>#{number}<#FFFFFF>: <#00FFCD>{removed.title}<#FFFFFF>"
        )

    async def _cmd_skip(self, user: User, role: str, args: list[str]) -> None:
        if self.radio.current is None:
            await self.highrise.send_whisper(user.id, "<#FFFFFF>Nothing is playing right now.")
            return
        current_requester = (self.radio.current.requester or "").strip().lower()
        can_skip = is_staff(role) or current_requester == user.username.strip().lower()
        if not can_skip:
            await self.highrise.send_whisper(
                user.id,
                "<#FFC0CB>🚫<#FFFFFF> You can only skip your own requested song. "
                "Only owners and mods can skip any song.",
            )
            return
        skipped_title = self.radio.current.title
        self.radio.skip()
        await self.highrise.chat(f"<#00FFCD>⏭️<#FFFFFF> <#FFC0CB>{user.username}<#FFFFFF> skipped <#00FFCD>\"{skipped_title}\"<#FFFFFF>.")

    async def _cmd_favorite(self, user: User, role: str, args: list[str]) -> None:
        if role not in ("owner", "mod", "vip"):
            await self.highrise.send_whisper(
                user.id, "<#FFC0CB>🚫<#FFFFFF> Only VIP, owners and mods can add to the AutoDJ playlist."
            )
            return
        if self.radio.current is None:
            await self.highrise.send_whisper(user.id, "<#FFFFFF>Nothing is playing right now to save.")
            return
        added = add_autodj_song(self.radio.current, self.store.autodj_file)
        if added:
            await self.highrise.send_whisper(
                user.id,
                f"<#00FFCD>⭐<#FFFFFF> Added <#00FFCD>\"{self.radio.current.title}\"<#FFFFFF> to AutoDJ playlist! "
                "It'll auto-play whenever the queue runs empty.",
            )
        else:
            await self.highrise.send_whisper(
                user.id,
                f"<#87CEFA>ℹ️<#FFFFFF> <#00FFCD>\"{self.radio.current.title}\"<#FFFFFF> is already in the AutoDJ playlist.",
            )

    async def _send_song_list(self, user_id: str, header: str, entries: list[dict]) -> None:
        lines = [header]
        for index, entry in enumerate(entries, start=1):
            lines.append(
                f"<#FFD700>{index}.<#FFFFFF> <#00FFCD>{entry.get('title', 'Unknown title')}<#FFFFFF>"
            )
        # Highrise whispers have a practical message-size limit. Send the
        # complete list in numbered chunks rather than cutting it off.
        chunk = lines[0]
        for line in lines[1:]:
            if len(chunk) + len(line) + 1 > 700:
                await self.highrise.send_whisper(user_id, "<#FFFFFF>" + chunk)
                chunk = line
            else:
                chunk += "\n" + line
        if chunk:
            await self.highrise.send_whisper(user_id, "<#FFFFFF>" + chunk)

    async def _cmd_autodj_list(self, user: User, role: str, args: list[str]) -> None:
        entries = load_autodj_playlist(self.store.autodj_file)
        if not entries:
            await self.highrise.send_whisper(user.id, "<#00FFCD>🎶<#FFFFFF> The AutoDJ playlist is empty.")
            return
        await self._send_song_list(user.id, "<#E0B0FF>🎶<#FFFFFF> AutoDJ playlist:", entries)

    async def _cmd_rfav(self, user: User, role: str, args: list[str]) -> None:
        if not is_staff(role):
            await self.highrise.send_whisper(
                user.id, "<#FFC0CB>🚫<#FFFFFF> Only owners or mods can remove AutoDJ songs."
            )
            return
        if not args:
            await self.highrise.send_whisper(user.id, "<#87CEFA>Usage: !rfav <song number|all>")
            return
        target = args[0].lower()
        if target == "all":
            removed_count = clear_autodj_playlist(self.store.autodj_file)
            if removed_count == 0:
                await self.highrise.send_whisper(user.id, "<#00FFCD>🎶<#FFFFFF> The AutoDJ playlist is already empty.")
                return
            await self.highrise.chat(
                f"<#00FFCD>🗑️<#FFFFFF> <#FFC0CB>{user.username}<#FFFFFF> removed all <#FFD700>{removed_count}<#FFFFFF> songs from the AutoDJ playlist."
            )
            return
        if not target.isdigit():
            await self.highrise.send_whisper(user.id, "<#87CEFA>Usage: !rfav <song number|all>")
            return
        removed = remove_autodj_song(int(target), self.store.autodj_file)
        if removed is None:
            await self.highrise.send_whisper(user.id, "<#87CEFA>❓<#FFFFFF> That AutoDJ song number does not exist.")
            return
        await self.highrise.chat(
            f"<#00FFCD>🗑️<#FFFFFF> <#FFC0CB>{user.username}<#FFFFFF> removed <#00FFCD>\"{removed.get('title', 'Unknown title')}\"<#FFFFFF> from AutoDJ playlist."
        )

    async def _cmd_flist(self, user: User, role: str, args: list[str]) -> None:
        if role != "owner":
            await self.highrise.send_whisper(user.id, "<#FFC0CB>🚫<#FFFFFF> Only the owner can toggle this.")
            return
        enabled = self.store.toggle_flist()
        state = "ON ✅" if enabled else "OFF ❌"
        await self.highrise.chat(f"<#00FFCD>🎶<#FFFFFF> AutoDJ auto-play is now {state}.")

    async def _cmd_free(self, user: User, role: str, args: list[str]) -> None:
        if role != "owner":
            await self.highrise.send_whisper(user.id, "<#FFC0CB>🚫<#FFFFFF> Only the owner can change this.")
            return
        self.store.set_free_mode(True)
        await self.highrise.chat("<#00FFCD>🎉<#FFFFFF> Free music is ON — everyone can <#87CEFA>!play<#FFFFFF> for free!")

    async def _cmd_charge(self, user: User, role: str, args: list[str]) -> None:
        if role != "owner":
            await self.highrise.send_whisper(user.id, "<#FFC0CB>🚫<#FFFFFF> Only the owner can change this.")
            return
        self.store.set_free_mode(False)
        await self.highrise.chat(
            "<#FFD700>🎫<#FFFFFF> Charge mode is ON! Tip <#FFD700>5g<#FFFFFF> = <#FFD700>2<#FFFFFF> tickets, <#FFD700>10g<#FFFFFF> = <#FFD700>4<#FFFFFF> tickets, "
            "and every additional <#FFD700>5g<#FFFFFF> = <#FFD700>2<#FFFFFF> more tickets. "
            f"Tip <#FFD700>{VIP_TIP_THRESHOLD}g<#FFFFFF> at once for VIP + unlimited song requests."
        )

    async def _cmd_remove_mod(self, user: User, role: str, args: list[str]) -> None:
        if role != "owner":
            await self.highrise.send_whisper(user.id, "<#FFC0CB>🚫<#FFFFFF> Only the owner can do that.")
            return
        if not args:
            await self.highrise.send_whisper(user.id, "<#87CEFA>Usage: !removemod @username")
            return

        target = await resolve_room_user(self.highrise, args[0])
        if target is None:
            await self.highrise.send_whisper(
                user.id, f"<#FFFFFF>Couldn't find <#FFC0CB>@{args[0].lstrip('@')}<#FFFFFF> in the room."
            )
            return
        if target.id == user.id:
            await self.highrise.send_whisper(user.id, "<#FFFFFF>You can't remove your own moderator access.")
            return

        target_role = self._role_of(target.id, target.username)
        if target_role != "mod":
            if target_role == "owner":
                await self.highrise.send_whisper(
                    user.id, "<#FFC0CB>🚫<#FFFFFF> Owner access cannot be removed with this command."
                )
            else:
                await self.highrise.send_whisper(
                    user.id, f"<#FFFFFF>@{target.username} is not currently a moderator."
                )
            return

        self.roles.remove(target.username)
        self.store.set_role(target.id, target.username, "user")
        await self.highrise.chat(f"<#E0B0FF>🛡️<#FFFFFF> Moderator access removed from {target.username}.")
        await self.highrise.send_whisper(
            target.id,
            "<#FFFFFF>Your moderator access has been removed. You are now a regular user.",
        )

    async def _cmd_roles(self, user: User, role: str, args: list[str]) -> None:
        if not is_staff(role):
            await self.highrise.send_whisper(
                user.id, "<#FFC0CB>🚫<#FFFFFF> Only the owner and moderators can do that."
            )
            return
        # Merge what config.json holds with the per-bot records (tip-made VIPs).
        groups = self.store.roles_snapshot()
        configured = self.roles.snapshot()
        if self.owner:
            groups["owner"].append(self.owner)

        def _dedupe(names: list[str]) -> list[str]:
            unique: dict[str, str] = {}
            for name in names:
                unique.setdefault(name.lower(), name)
            return sorted(unique.values(), key=str.lower)

        lines = ["<#E0B0FF>🎭 Role list"]
        for key, label in (
            ("owner", "<#E0B0FF>👑 Owner<#FFFFFF>"),
            ("mod", "<#E0B0FF>🔰 Moderator<#FFFFFF>"),
            ("vip", "<#E0B0FF>💎 VIP<#FFFFFF>"),
        ):
            names = _dedupe(groups.get(key, []) + configured.get(key, []))
            lines.append(f"{label} (<#FFD700>{len(names)}<#FFFFFF>): <#FFC0CB>{', '.join(names) if names else 'none'}<#FFFFFF>")
        # Whispers have a practical size limit, so send the list in chunks.
        chunk = lines[0]
        for line in lines[1:]:
            if len(chunk) + len(line) + 1 > 700:
                await self.highrise.send_whisper(user.id, "<#FFFFFF>" + chunk)
                chunk = line
            else:
                chunk += "\n" + line
        if chunk:
            await self.highrise.send_whisper(user.id, "<#FFFFFF>" + chunk)

    async def _cmd_rem_owner(self, user: User, role: str, args: list[str]) -> None:
        if role != "owner":
            await self.highrise.send_whisper(user.id, "<#FFC0CB>🚫<#FFFFFF> Only the owner can do that.")
            return
        if not args:
            await self.highrise.send_whisper(user.id, "<#87CEFA>Usage: !remowner @username")
            return

        target = await resolve_room_user(self.highrise, args[0])
        if target is None:
            await self.highrise.send_whisper(
                user.id, f"<#FFFFFF>Couldn't find <#FFC0CB>@{args[0].lstrip('@')}<#FFFFFF> in the room."
            )
            return
        if target.id == user.id:
            await self.highrise.send_whisper(user.id, "<#FFFFFF>You can't remove your own owner access.")
            return
        if target.username.lower() == self.owner.lower():
            await self.highrise.send_whisper(
                user.id, "<#FFC0CB>🚫<#FFFFFF> That's the bot's configured owner and can't be removed."
            )
            return

        if self._role_of(target.id, target.username) != "owner":
            await self.highrise.send_whisper(
                user.id, f"<#FFFFFF><#FFC0CB>@{target.username}<#FFFFFF> is not currently an owner."
            )
            return

        self.roles.remove(target.username)
        self.store.set_role(target.id, target.username, "user")
        await self.highrise.chat(f"<#E0B0FF>👑<#FFFFFF> Owner access removed from <#FFC0CB>{target.username}<#FFFFFF>.")
        await self.highrise.send_whisper(
            target.id,
            "<#FFFFFF>Your owner access has been removed. You are now a regular user.",
        )

    def normalize_outfit(self, outfit_data) -> Optional[list[Item]]:
        return normalize_outfit(outfit_data)

    async def _cmd_equip(self, user: User, role: str, args: list[str]) -> None:
        await self._cmd_getfit(user, user.username, " ".join(args).strip())

    async def _cmd_getfit(self, user, sender: str, args: str) -> None:
        target_name = args.lstrip("@").split()[0] if args.split() else ""
        if not target_name:
            await self.highrise.send_whisper(user.id, "Usage: !equip @username")
            return

        await self.highrise.chat(f"🔍 Deep scanning @{target_name}… ✨")

        is_id = len(target_name) >= 24 and any(c.isdigit() for c in target_name)
        target_id, temp_outfit = None, None

        if not is_id:
            try:
                ru_resp = await self.highrise.get_room_users()
                ru = getattr(ru_resp, "content", None) if not isinstance(ru_resp, Error) else None
                if ru:
                    for u, _ in ru:
                        if u.username.lower() == target_name.lower():
                            target_id, target_name = u.id, u.username
                            break
            except Exception:
                pass

        if target_id:
            try:
                temp_outfit = self.normalize_outfit(await self.highrise.get_user_outfit(target_id))
            except Exception:
                pass

        if not temp_outfit:
            try:
                timeout = aiohttp.ClientTimeout(total=15)
                async with aiohttp.ClientSession(timeout=timeout) as s:
                    fallback, uid = [], target_name if is_id else None
                    if not uid:
                        async with s.get(f"https://webapi.highrise.game/users/{target_name}") as r:
                            if r.status == 200:
                                d = (await r.json()).get("user", {})
                                uid = d.get("user_id")
                                target_name = d.get("username", target_name)
                                fallback = d.get("outfit", [])
                    if uid:
                        try:
                            fetched = self.normalize_outfit(await self.highrise.get_user_outfit(uid))
                            if fetched is not None:
                                temp_outfit = fetched
                        except Exception:
                            pass
                        if not temp_outfit:
                            await self.highrise.chat(f"⏳ Cloud Link for @{target_name} ☁️")
                            if fallback:
                                normalized_fallback = self.normalize_outfit(fallback)
                                if normalized_fallback is not None:
                                    temp_outfit = normalized_fallback
                            if not temp_outfit:
                                async with s.get(f"https://webapi.highrise.game/users/{uid}") as r2:
                                    if r2.status == 200:
                                        cloud_outfit = (await r2.json()).get("user", {}).get("outfit", [])
                                        normalized_cloud = self.normalize_outfit(cloud_outfit)
                                        if normalized_cloud is not None:
                                            temp_outfit = normalized_cloud
            except Exception as exc:
                log.warning("[getfit] %s", exc)

        if temp_outfit is None:
            await self.highrise.chat(f"❌ Extraction failed for @{target_name}.")
            return
        if not temp_outfit:
            await self.highrise.chat(f"👻 @{target_name} has no compatible outfit.")
            return

        await asyncio.sleep(1)
        await self.highrise.chat(f"👕 Applying @{target_name}'s look…")
        await asyncio.sleep(1.2)

        try:
            resp = await self.highrise.set_outfit(temp_outfit)
            if isinstance(resp, Error):
                raise RuntimeError(str(resp))
        except Exception as exc:
            log.warning("[getfit] fallback: %s", exc)
            await self.highrise.set_outfit(
                [i for i in temp_outfit if getattr(i, "type", "") == "clothing"]
            )

        try:
            save_bot_outfit(self.ctx.token, self.ctx.index, _serialize_outfit(temp_outfit))
        except Exception as exc:
            log.warning("[getfit] save: %s", exc)

        try:
            outfit_to_save = [
                {
                    "id": getattr(i, "id", ""),
                    "palette": getattr(i, "active_palette", -1),
                }
                for i in temp_outfit
            ]
            with _storage_lock:
                fits_data = {}
                if os.path.exists(FIT_FILE):
                    try:
                        with open(FIT_FILE, "r", encoding="utf-8") as f:
                            loaded = json.load(f)
                        if isinstance(loaded, dict):
                            fits_data = loaded
                    except Exception:
                        pass

                next_num = 1
                for k in fits_data.keys():
                    if str(k).isdigit():
                        next_num = max(next_num, int(k) + 1)

                fits_data[str(next_num)] = outfit_to_save
                _save_json(FIT_FILE, fits_data)

            await self.highrise.chat(
                f"🏁 ✨ 𝐏𝐄𝐑𝐅𝐄𝐂𝐓 𝐄𝐗𝐓𝐑𝐀𝐂𝐓𝐈𝐎𝐍! I'm now a 1:1 copy of @{target_name}! ✨\n(Saved as !loadfit {next_num})"
            )
        except Exception as exc:
            log.warning("[getfit] fit.json save: %s", exc)
            await self.highrise.chat(
                f"🏁 ✨ 𝐏𝐄𝐑𝐅𝐄𝐂𝐓 𝐄𝐗𝐓𝐑𝐀𝐂𝐓𝐈𝐎𝐍! I'm now a 1:1 copy of @{target_name}! ✨"
            )

    async def _cmd_fit(self, user: User, role: str, args: list[str]) -> None:
        if role != "owner":
            await self.highrise.send_whisper(user.id, "<#FFC0CB>🚫<#FFFFFF> Only the owner can do that.")
            return

        sets = load_fit_sets()
        if not sets:
            await self.highrise.send_whisper(
                user.id, "<#FFC0CB>⚠️<#FFFFFF> No outfits found in fit.json."
            )
            return

        if not args:
            names = ", ".join(sorted(sets, key=str.lower))
            await self.highrise.send_whisper(
                user.id, f"<#87CEFA>Usage: !loadfit <number>\nAvailable: {names}"
            )
            return

        key = args[0].strip()
        outfit = sets.get(key)
        if outfit is None:
            match = next((name for name in sets if name.lower() == key.lower()), None)
            if match is not None:
                key, outfit = match, sets[match]
        if not outfit:
            await self.highrise.send_whisper(
                user.id, f"<#FFC0CB>⚠️<#FFFFFF> No outfit named '{key}' in fit.json."
            )
            return

        response = await self.highrise.set_outfit(outfit)
        if isinstance(response, Error):
            log.warning("Could not apply fit '%s': %s", key, response)
            await self.highrise.send_whisper(
                user.id, "<#FFC0CB>⚠️<#FFFFFF> Highrise couldn't apply that outfit. Please try again."
            )
            return

        save_bot_outfit(self.ctx.token, self.ctx.index, _serialize_outfit(outfit))
        log.info("%s changed the bot's outfit to fit '%s' (%d items).", user.username, key, len(outfit))
        await self.highrise.chat(f"<#00FFCD>👕<#FFFFFF> Outfit changed to '{key}'!")

    async def _cmd_setbot(self, user: User, role: str, args: list[str]) -> None:
        if role != "owner":
            await self.highrise.send_whisper(
                user.id, "You do not have permission to use this command."
            )
            return

        response = await self.highrise.get_room_users()
        if isinstance(response, Error) or not hasattr(response, "content"):
            await self.highrise.send_whisper(
                user.id, "<#FFC0CB>⚠️<#FFFFFF> Couldn't read the room right now. Please try again."
            )
            return

        owner_pos = None
        for room_user, pos in response.content:
            if room_user.id == user.id:
                owner_pos = pos
                break

        if not isinstance(owner_pos, Position):
            await self.highrise.send_whisper(
                user.id,
                "<#FFC0CB>⚠️<#FFFFFF> Stand where you want the bot to stay, then run !setbot again.",
            )
            return

        facing = getattr(owner_pos, "facing", None) or "FrontRight"
        saved_pos = Position(
            x=float(owner_pos.x),
            y=float(owner_pos.y),
            z=float(owner_pos.z),
            facing=str(facing),
        )
        pos_dict = {
            "x": saved_pos.x,
            "y": saved_pos.y,
            "z": saved_pos.z,
            "facing": saved_pos.facing,
        }
        _save_json(self.pos_file, pos_dict)
        self.position = saved_pos
        self.ctx.position = saved_pos

        if self.my_user_id:
            try:
                await self.highrise.teleport(self.my_user_id, saved_pos)
            except Exception as exc:
                log.warning("Could not teleport bot to its saved position: %s", exc)

        log.info("%s saved permanent position via !setbot", user.username)
        await self.highrise.send_whisper(user.id, "Saved a permanent position")

    async def _stop_emote_loop(self) -> bool:
        """Cancel any active bot emote loop task; return True if one was running."""
        task = self._emote_task
        self._emote_task = None
        if task is None or task.done():
            return False
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass
        return True

    async def _start_emote_loop(self, target: object, persist: bool = True) -> None:
        """Start (or restart) the bot's background emote loop for 'all' or one emote."""
        await self._stop_emote_loop()
        self._active_emote = target
        if persist:
            self.store.set_bot_emote(target)
        self._emote_task = asyncio.create_task(
            self._bot_emote_loop(target),
            name="highrise-bot-emote",
        )

    async def _bot_emote_loop(self, target: object) -> None:
        """Continuously perform all emotes or a single emote from botemote.json."""
        if target == "all":
            _, items = load_bot_emotes()
        elif isinstance(target, dict):
            items = [target]
        else:
            return
        if not items:
            log.warning("No emotes available in botemote.json for bot emote loop.")
            return

        while True:
            for entry in items:
                emote_id = entry["id"]
                wait_seconds = max(float(entry.get("duration") or 5.0), 0.5)
                try:
                    await self.highrise.send_emote(emote_id)
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    log.warning("Could not send bot emote %s: %s", emote_id, exc)
                    wait_seconds = 1.0
                await asyncio.sleep(wait_seconds)

    async def _cmd_botemote(self, user: User, role: str, args: list[str]) -> None:
        if role != "owner":
            await self.highrise.send_whisper(
                user.id, "<#FFC0CB>🚫<#FFFFFF> Only the owner can use this command."
            )
            return

        query = " ".join(args).strip()
        if not query:
            await self.highrise.send_whisper(
                user.id, "<#87CEFA>Usage: !botemote all | !botemote <emote name or number>"
            )
            return

        lookup, all_emotes = load_bot_emotes()
        if not all_emotes:
            await self.highrise.send_whisper(
                user.id, "<#FFC0CB>⚠️<#FFFFFF> botemote.json has no valid emotes."
            )
            return

        if query.lower() == "all":
            await self._start_emote_loop("all")
            log.info("%s started looping all %d bot emotes.", user.username, len(all_emotes))
            await self.highrise.send_whisper(
                user.id,
                f"<#00FFCD>💃<#FFFFFF> Bot started looping all <#FFD700>{len(all_emotes)}<#FFFFFF> emotes.",
            )
            return

        entry = lookup.get(query.lower())
        if entry is None:
            await self.highrise.send_whisper(
                user.id,
                f"<#FFC0CB>❓<#FFFFFF> Emote '<#FFD700>{query}<#FFFFFF>' not found in botemote.json.",
            )
            return

        await self._start_emote_loop(entry)
        log.info(
            "%s started looping bot emote '%s' (%s).",
            user.username,
            entry["name"],
            entry["id"],
        )
        await self.highrise.send_whisper(
            user.id,
            f"<#00FFCD>💃<#FFFFFF> Bot is now looping emote: <#FFD700>{entry['name']}<#FFFFFF>.",
        )

    async def _cmd_botstop(self, user: User, role: str, args: list[str]) -> None:
        if role != "owner":
            await self.highrise.send_whisper(
                user.id, "<#FFC0CB>🚫<#FFFFFF> Only the owner can use this command."
            )
            return

        was_active = self._active_emote is not None or self.store.bot_emote is not None
        self._active_emote = None
        self.store.set_bot_emote(None)
        stopped = await self._stop_emote_loop()
        if was_active or stopped:
            log.info("%s stopped bot emote loop.", user.username)
            await self.highrise.send_whisper(
                user.id, "<#00FFCD>🛑<#FFFFFF> Bot stopped looping emotes."
            )
        else:
            await self.highrise.send_whisper(
                user.id, "<#87CEFA>ℹ️<#FFFFFF> Bot is not currently looping any emote."
            )

    def _start_auto_announcements(self) -> None:
        for task in self._auto_announce_tasks:
            task.cancel()
        self._auto_announce_tasks = [
            asyncio.create_task(
                self._auto_announce_loop(idx, message, interval),
                name=f"highrise-auto-announce-{idx}-{interval}s",
            )
            for idx, (interval, message) in enumerate(AUTO_ANNOUNCEMENTS, start=1)
        ]

    async def _auto_announce_loop(self, idx: int, message: str, interval: int) -> None:
        try:
            while True:
                await asyncio.sleep(interval)
                try:
                    await self.highrise.chat(message)
                except Exception as exc:
                    log.warning("Error sending auto announcement #%d: %s", idx, exc)
        except asyncio.CancelledError:
            pass

    def _start_auto_invites(self) -> None:
        if self._auto_invite_task is not None and not self._auto_invite_task.done():
            return
        self._auto_invite_task = asyncio.create_task(
            self._auto_invite_loop(),
            name="highrise-auto-invite-dm",
        )

    async def _auto_invite_loop(self) -> None:
        try:
            while True:
                await asyncio.sleep(INVITE_DM_INTERVAL_SECONDS)
                try:
                    await self._broadcast_invites()
                except asyncio.CancelledError:
                    raise
                except Exception:
                    log.exception("Auto invite broadcast failed")
        except asyncio.CancelledError:
            pass

    async def _broadcast_invites(self) -> None:
        """DM a rotating invite to every subscribed user, throttled per user."""
        room_url = self._room_invite_url()
        targets = self.store.subscribed_users()
        if not targets:
            return
        sent = 0
        for user_id, username in targets:
            # Per-user cooldown so the periodic broadcast can never spam.
            if time.monotonic() - self._invite_dm_last.get(user_id, 0.0) < (
                INVITE_DM_PER_USER_COOLDOWN_SECONDS
            ):
                continue
            message = random.choice(INVITE_MESSAGES)
            if username:
                message = message.replace("@username", f"@{username}")
            else:
                message = message.replace("@username", "").strip()
            if room_url:
                message = f"{message}\n<#FFFFFF>👉 {room_url}"
            try:
                text_res = await self.highrise.send_message_bulk([user_id], message)
                await asyncio.sleep(0.5)
                card_res = await self.highrise.send_message_bulk(
                    [user_id], "Join our room!", "invite", self.room_id
                )
            except Exception:
                log.exception("Auto invite DM to %s failed", user_id)
            else:
                if isinstance(text_res, Error) or isinstance(card_res, Error):
                    log.warning(
                        "Auto invite DM to %s returned an error: %s / %s",
                        user_id, text_res, card_res,
                    )
                else:
                    self._invite_dm_last[user_id] = time.monotonic()
                    sent += 1
            # Stagger sends so recipients' inboxes (and the API) don't flood.
            await asyncio.sleep(INVITE_DM_STAGGER_SECONDS)
        if sent:
            log.info("Auto invite broadcast: sent %d DM(s)", sent)

    def start_promo_loop(self, promo_id: str, message: str, interval: int) -> None:
        self.stop_promo_loop(promo_id)
        task = asyncio.create_task(
            self._promo_loop_task(promo_id, message, interval),
            name=f"highrise-promo-{promo_id}",
        )
        self.promo_tasks[promo_id] = task

    def stop_promo_loop(self, promo_id: str) -> None:
        task = self.promo_tasks.pop(promo_id, None)
        if task is not None:
            task.cancel()

    async def _promo_loop_task(self, promo_id: str, message: str, interval: int) -> None:
        try:
            while True:
                await asyncio.sleep(interval)
                try:
                    await self.highrise.chat(message)
                except Exception as exc:
                    log.warning("Error sending promo %s: %s", promo_id, exc)
        except asyncio.CancelledError:
            pass

    async def _clear_promo(self, user: User, promo_id: str, cleared_msg: str) -> None:
        if promo_id not in self.promos:
            await self.highrise.send_whisper(
                user.id, f"❌ Promo '{promo_id}' is not currently running."
            )
            return
        self.stop_promo_loop(promo_id)
        del self.promos[promo_id]
        try:
            save_bot_promos(self.ctx.token, self.ctx.index, dict(self.promos))
        except Exception as exc:
            log.warning("Error saving config for promo %s: %s", promo_id, exc)
        await self.highrise.send_whisper(user.id, cleared_msg)

    async def _cmd_promo(self, user: User, role: str, args: list[str]) -> None:
        if role != "owner":
            await self.highrise.send_whisper(
                user.id, "Only the owner can use this command."
            )
            return

        parts = ["!promo", *args]
        if len(parts) == 3 and (
            parts[1].lower() in ("clear", "stop") or parts[2].lower() in ("clear", "stop")
        ):
            promo_id = parts[2] if parts[1].lower() in ("clear", "stop") else parts[1]
            await self._clear_promo(
                user,
                promo_id,
                f"✅ Advertisement promo loop '{promo_id}' has been cleared.",
            )
            return

        if len(parts) < 4:
            await self.highrise.send_whisper(
                user.id,
                "💡 Usage: !promo (number) (message) (seconds)\n👉 Example: !promo 1 Hello World! 20",
            )
            return

        promo_id = parts[1]
        last_part = parts[-1].lower()
        second_part = None
        message_end_idx = -1

        if last_part.rstrip("s").isdigit():
            second_part = last_part.rstrip("s")
            message_end_idx = -1
        elif last_part in ("second", "seconds") and len(parts) >= 5:
            second_part = parts[-2]
            message_end_idx = -2
        else:
            clean_last = "".join(c for c in last_part if c.isdigit())
            if clean_last:
                second_part = clean_last
                message_end_idx = -1

        if not second_part or not second_part.isdigit():
            await self.highrise.send_whisper(
                user.id,
                "❌ Error: Could not determine the seconds interval. Please end the command with the seconds as a number.",
            )
            return

        interval = int(second_part)
        if interval < 5:
            await self.highrise.send_whisper(
                user.id, "⚠️ Warning: Minimum interval is 5 seconds to prevent spam."
            )
            interval = 5

        promo_text = " ".join(parts[2:message_end_idx]).strip()
        if not promo_text:
            await self.highrise.send_whisper(
                user.id, "❌ Error: Advertisement message cannot be empty."
            )
            return

        self.promos[promo_id] = {
            "message": promo_text,
            "seconds": interval,
        }
        try:
            save_bot_promos(self.ctx.token, self.ctx.index, dict(self.promos))
        except Exception as exc:
            log.warning("Error saving config for promo %s: %s", promo_id, exc)

        self.start_promo_loop(promo_id, promo_text, interval)
        await self.highrise.send_whisper(
            user.id,
            f"✅ Promo loop '{promo_id}' successfully set up and started!\n🔊 Message: {promo_text}\n⏱️ Interval: {interval} seconds",
        )

    async def _cmd_cpromo(self, user: User, role: str, args: list[str]) -> None:
        if role != "owner":
            await self.highrise.send_whisper(
                user.id, "Only the owner can use this command."
            )
            return
        if not args:
            await self.highrise.send_whisper(
                user.id, "Usage: !cpromo (number) or !cpromo all"
            )
            return

        promo_id = args[0].strip()
        if promo_id.lower() == "all":
            if not self.promos:
                await self.highrise.send_whisper(user.id, "No active promo loops to clear.")
                return
            count = len(self.promos)
            for pid in list(self.promos.keys()):
                self.stop_promo_loop(pid)
            self.promos.clear()
            try:
                save_bot_promos(self.ctx.token, self.ctx.index, {})
            except Exception as exc:
                log.warning("Error saving config while clearing promos: %s", exc)
            await self.highrise.send_whisper(
                user.id,
                f"✅ Cleared and stopped all {count} promo loops successfully.",
            )
            return

        await self._clear_promo(
            user,
            promo_id,
            f"✅ Advertisement promo loop '{promo_id}' has been cleared and stopped.",
        )

    async def _cmd_room(self, user: User, role: str, args: list[str]) -> None:
        if role != "owner":
            await self.highrise.send_whisper(
                user.id, "<#FFC0CB>🚫<#FFFFFF> Only the bot owner can use this command."
            )
            return

        room_link = " ".join(args).strip()
        if not room_link:
            await self.highrise.send_whisper(
                user.id, "<#87CEFA>💡<#FFFFFF> Usage: !room [room_link or ID]"
            )
            return

        # Accept a full room link or a bare room ID.
        if "ownedRoomId=" in room_link:
            new_room_id = room_link.split("ownedRoomId=")[1].split("&")[0]
        elif "id=" in room_link:
            new_room_id = room_link.split("id=")[1].split("&")[0]
        else:
            new_room_id = room_link
        new_room_id = new_room_id.strip()
        if not new_room_id:
            await self.highrise.send_whisper(
                user.id, "<#FFC0CB>❌<#FFFFFF> Could not find a room ID in that link!"
            )
            return

        old_room_id = self.ctx.room_id
        if new_room_id == old_room_id:
            await self.highrise.send_whisper(
                user.id, f"<#87CEFA>ℹ️<#FFFFFF> This bot is already in room {new_room_id}."
            )
            return

        # Persist the new room inside this bot's own config.json entry, then
        # make sure the SDK's reconnect picks the value up from config.json.
        install_room_switch_hotfix()
        _update_bot_entry(
            self.ctx.token,
            self.ctx.index,
            lambda entry: entry.update({"room_id": new_room_id}),
        )
        self.ctx.room_id = new_room_id
        self.room_id = new_room_id
        log.info(
            "%s switched room %s -> %s via !room", user.username, old_room_id, new_room_id
        )
        await self.highrise.send_whisper(
            user.id, f"<#00FFCD>✅<#FFFFFF> Switching to new room ID: {new_room_id}..."
        )

        # Closing the socket ends this session; the SDK reconnects and the
        # patched ws_connect sends the new room-id header.
        try:
            ws = getattr(self.highrise, "ws", None)
            if ws is not None:
                await ws.close()
        except Exception as exc:
            log.warning("Could not close the websocket to switch rooms: %s", exc)

    async def _cmd_roominv(self, user: User, role: str, args: list[str]) -> None:
        if role != "owner":
            await self.highrise.send_whisper(
                user.id, "<#FFC0CB>🚫<#FFFFFF> Only the bot owner can use this command."
            )
            return

        link = " ".join(args).strip()
        if not link:
            await self.highrise.send_whisper(
                user.id, "<#87CEFA>💡<#FFFFFF> Usage: !roominv [room url]"
            )
            return

        # Persist the invite link inside this bot's own config.json entry and
        # use it in the request DMs from now on.
        _update_bot_entry(
            self.ctx.token,
            self.ctx.index,
            lambda entry: entry.update({"room_link": link}),
        )
        self.radio.room_link = link
        log.info("%s set the room invite link to %s", user.username, link)
        await self.highrise.send_whisper(
            user.id,
            f"<#00FFCD>✅<#FFFFFF> Room invite link saved:\n<#FFFFFF>{link}",
        )

    async def _cmd_restart(self, user: User, role: str, args: list[str]) -> None:
        if role != "owner":
            await self.highrise.send_whisper(
                user.id, "<#FFC0CB>🚫<#FFFFFF> Only the bot owner can use this command."
            )
            return
        await self.highrise.send_whisper(
            user.id,
            "<#00FFCD>🔄<#FFFFFF> Restarting the bot... it will rejoin in a few seconds.",
        )
        log.info("%s restarted the bot via !restart", user.username)
        # Only this bot's session is dropped; the SDK's own reconnect loop
        # brings it straight back (on_start re-runs the teleport + tasks).
        try:
            ws = getattr(self.highrise, "ws", None)
            if ws is not None:
                await ws.close()
        except Exception as exc:
            log.warning("Could not close the websocket to restart the bot: %s", exc)

    def _cmd_add_role_factory(
        self, role_name: str, staff_allowed: bool = False, usage: str = ""
    ):
        async def _handler(user: User, role: str, args: list[str]) -> None:
            permitted = is_staff(role) if staff_allowed else role == "owner"
            if not permitted:
                allowed = "the owner or a moderator" if staff_allowed else "the owner"
                await self.highrise.send_whisper(
                    user.id, f"<#FFC0CB>🚫<#FFFFFF> Only {allowed} can do that."
                )
                return
            if not args:
                await self.highrise.send_whisper(
                    user.id, f"<#87CEFA>Usage: {usage or f'!add{role_name}'} @username"
                )
                return
            target_name = args[0]
            target = await resolve_room_user(self.highrise, target_name)
            if target is None:
                await self.highrise.send_whisper(
                    user.id, f"<#FFFFFF>Couldn't find @{target_name.lstrip('@')} in the room."
                )
                return
            # Roles assigned by commands are persisted in config.json as well.
            if role_name in self.roles.ROLES:
                self.roles.add(target.username, role_name)
            self.store.set_role(target.id, target.username, role_name)
            article = "an" if role_name[:1].lower() in "aeiou" else "a"
            await self.highrise.chat(
                f"<#E0B0FF>👑<#FFFFFF> <#FFC0CB>{target.username}<#FFFFFF> is now {article} {role_name}!"
            )
            if role_name == "vip":
                await self.highrise.send_whisper(
                    target.id, "<#00FFCD>🎉<#FFFFFF> You've been made a VIP! You now have unlimited song requests."
                )

        return _handler

    async def _cmd_rem_vip(self, user: User, role: str, args: list[str]) -> None:
        if not is_staff(role):
            await self.highrise.send_whisper(
                user.id, "<#FFC0CB>🚫<#FFFFFF> Only the owner or a moderator can do that."
            )
            return
        if not args:
            await self.highrise.send_whisper(user.id, "<#87CEFA>Usage: !remvip @username")
            return

        target = await resolve_room_user(self.highrise, args[0])
        if target is None:
            await self.highrise.send_whisper(
                user.id, f"<#FFFFFF>Couldn't find <#FFC0CB>@{args[0].lstrip('@')}<#FFFFFF> in the room."
            )
            return
        if target.id == user.id:
            await self.highrise.send_whisper(user.id, "<#FFFFFF>You can't remove your own VIP access.")
            return

        if self._role_of(target.id, target.username) != "vip":
            await self.highrise.send_whisper(
                user.id, f"<#FFFFFF><#FFC0CB>@{target.username}<#FFFFFF> is not currently a VIP."
            )
            return

        self.roles.remove(target.username)
        self.store.set_role(target.id, target.username, "user")
        await self.highrise.chat(f"<#E0B0FF>💎<#FFFFFF> VIP access removed from <#FFC0CB>{target.username}<#FFFFFF>.")
        await self.highrise.send_whisper(
            target.id, "<#FFFFFF>Your VIP access has been removed."
        )

    async def _cmd_wallet(self, user: User, role: str, args: list[str]) -> None:
        if role != "owner":
            await self.highrise.send_whisper(
                user.id, "<#FFC0CB>🚫<#FFFFFF> Only the bot owner can check the wallet."
            )
            return
        try:
            wallet = await self.highrise.get_wallet()
            gold_amount = 0
            if hasattr(wallet, "content"):
                for item in wallet.content:
                    if item.type == "gold":
                        gold_amount = item.amount
                        break
            await self.highrise.send_whisper(
                user.id, f"<#FFD700>💰<#FFFFFF> Bot Gold Balance: <#FFD700>{gold_amount}<#FFFFFF> gold"
            )
        except Exception as e:
            log.warning("Error in !wallet: %s", e)
            await self.highrise.send_whisper(
                user.id, "<#FFC0CB>⚠️<#FFFFFF> An error occurred while fetching the wallet."
            )

    async def _cmd_cashout(self, user: User, role: str, args: list[str]) -> None:
        if role != "owner":
            await self.highrise.send_whisper(
                user.id, "<#FFC0CB>🚫<#FFFFFF> Only the bot owner can use this command."
            )
            return
        if not args:
            await self.highrise.send_whisper(user.id, "<#87CEFA>Usage: !cashout <amount>")
            return
        try:
            amount = int(args[0])
        except ValueError:
            await self.highrise.send_whisper(
                user.id, "<#FFC0CB>🚫<#FFFFFF> Invalid amount. Please use a number."
            )
            return
        if amount <= 0:
            await self.highrise.send_whisper(
                user.id, "<#FFC0CB>🚫<#FFFFFF> Amount must be positive."
            )
            return

        gold_bar_map = {
            1: "gold_bar_1",
            5: "gold_bar_5",
            10: "gold_bar_10",
            50: "gold_bar_50",
            100: "gold_bar_100",
            500: "gold_bar_500",
            1000: "gold_bar_1k",
            5000: "gold_bar_5000",
            10000: "gold_bar_10k",
        }
        gold_bar_type = gold_bar_map.get(amount)
        if not gold_bar_type:
            valid = ", ".join(map(str, sorted(gold_bar_map)))
            await self.highrise.send_whisper(
                user.id, f"<#FFC0CB>🚫<#FFFFFF> Invalid amount. Use one of: {valid}"
            )
            return

        try:
            result = await self.highrise.tip_user(user.id, gold_bar_type)
            if result == "success":
                await self.highrise.send_whisper(
                    user.id, f"<#00FFCD>✅<#FFFFFF> Successfully cashed out <#FFD700>{amount}<#FFFFFF> gold!"
                )
                await self.highrise.chat(
                    f"<#E0B0FF>👑<#FFFFFF> <#FFC0CB>@{user.username}<#FFFFFF> cashed out <#FFD700>{amount}<#FFFFFF> gold from the bot!"
                )
            elif result == "insufficient_funds":
                await self.highrise.send_whisper(
                    user.id, "<#FFC0CB>🚫<#FFFFFF> Insufficient funds in bot wallet."
                )
            else:
                await self.highrise.send_whisper(
                    user.id, f"<#FFC0CB>🚫<#FFFFFF> Error: {result}"
                )
        except Exception as e:
            log.warning("Error cashing out: %s", e)
            await self.highrise.send_whisper(
                user.id, f"<#FFC0CB>🚫<#FFFFFF> Error: {e}"
            )

    async def _cmd_history(self, user: User, role: str, args: list[str]) -> None:
        history = self.radio.load_history(10)
        if not history:
            await self.highrise.send_whisper(
                user.id, "<#87CEFA>📭<#FFFFFF> No songs have been played yet."
            )
            return
        await self.highrise.send_whisper(user.id, "<#FFFFFF>📜 Last 10 Played Songs:")
        lines = []
        for i, entry in enumerate(history, 1):
            title = entry.get("title", "Unknown")
            requester = entry.get("requester", "Unknown")
            duration = int(entry.get("duration") or 0)
            mins = duration // 60
            secs = duration % 60
            lines.append(
                f"<#FFD700>{i}. <#FFFFFF>🎵 {title} "
                f"<#87CEFA>[Req: {requester}] ({mins}:{secs:02d})"
            )
        # Send 2 songs per message with a 1-second gap.
        for start in range(0, len(lines), 2):
            chunk = "\n".join(lines[start:start + 2])
            if start:
                await asyncio.sleep(1)
            await self.highrise.send_whisper(user.id, chunk)


async def resolve_room_user(highrise, name: str) -> Optional[User]:
    name = name.lstrip("@").strip()
    response = await highrise.get_room_users()
    if isinstance(response, Error):
        return None
    for room_user, _position in response.content:
        if room_user.username.lower() == name.lower():
            return room_user
    return None


# ============================================================================
# ENTRYPOINT
# ============================================================================


def load_config() -> list[dict]:
    if not os.path.exists(CONFIG_FILE):
        raise SystemExit(
            f"config.json not found at {CONFIG_FILE}. Create it as a list of bots "
            '(each needs "api_token", "room_id" and "icecast_url") before '
            "starting the bot."
        )
    try:
        with open(CONFIG_FILE, "r", encoding="utf-8") as fh:
            data = json.load(fh)
    except (json.JSONDecodeError, OSError) as exc:
        raise SystemExit(f"Could not read config.json: {exc}")

    entries = data.get("bots") if isinstance(data, dict) else data
    if not isinstance(entries, list) or not entries:
        raise SystemExit("config.json must be a non-empty list of bots.")
    return entries


def _slugify(value: str) -> str:
    slug = re.sub(r"[^a-z0-9]+", "-", value.lower()).strip("-")
    return slug or "bot"


def _name_from_icecast(url: str) -> str:
    """Label a bot after its icecast mount (…/lunit_radio.mp3 -> lunit_radio)."""
    path = urlsplit((url or "").strip()).path
    return os.path.splitext(path.lstrip("/"))[0]


def build_contexts(entries: list[dict]) -> list[BotContext]:
    contexts: list[BotContext] = []
    used_playlist_slugs: set[str] = set()
    for index, entry in enumerate(entries):
        if not isinstance(entry, dict):
            raise SystemExit(f"config.json bots[{index}] must be an object.")

        token = str(entry.get("api_token") or entry.get("bot_token") or "").strip()
        room_id = str(entry.get("room_id") or "").strip()
        icecast_url = str(entry.get("icecast_url") or "").strip()
        name = str(
            entry.get("name") or _name_from_icecast(icecast_url) or f"XFuture Bot {index + 1}"
        ).strip()
        slug = _slugify(str(entry.get("slug") or name))
        playlist_slug = slug if slug not in used_playlist_slugs else f"{slug}-{index + 1}"
        used_playlist_slugs.add(playlist_slug)
        if not token or token == "paste your token here":
            raise SystemExit(f'config.json bots[{index}] ("{name}") is missing "api_token".')
        if not room_id:
            raise SystemExit(f'config.json bots[{index}] ("{name}") is missing "room_id".')

        port = int(entry.get("port") or (DEFAULT_PORT + index))
        owner = str(entry.get("owner_username") or entry.get("owner") or DEFAULT_OWNER).strip()

        # Every bot keeps its own data folder so users / favorites / queue are
        # never shared. data_dir "" (or ".") means the shared root data/ folder.
        raw_data_dir = entry.get("data_dir")
        if raw_data_dir is None:
            data_dir = os.path.join(DATA_DIR, slug)
        else:
            raw_data_dir = str(raw_data_dir).strip()
            if raw_data_dir in ("", "."):
                data_dir = DATA_DIR
            elif os.path.isabs(raw_data_dir):
                data_dir = raw_data_dir
            else:
                data_dir = os.path.join(DATA_DIR, raw_data_dir)
        os.makedirs(data_dir, exist_ok=True)

        autodj_file = os.path.join(PLAYLISTS_DIR, f"{playlist_slug}.json")
        store = Store(data_dir, autodj_file=autodj_file)
        radio = RadioPlayer(store, data_dir)
        radio.room_id = room_id
        radio.room_link = str(entry.get("room_link") or "").strip()
        radio.history_file = os.path.join(HISTORY_DIR, f"{room_id}.json")
        # The spot saved in this bot's config.json entry always wins over
        # the default position.
        saved_position = _position_from_dict(entry.get("bot_position"))
        contexts.append(
            BotContext(
                name=name,
                slug=slug,
                token=token,
                room_id=room_id,
                owner=owner,
                port=port,
                icecast_url=icecast_url,
                data_dir=data_dir,
                position=saved_position or BOT_POSITION,
                lock_file=os.path.join(data_dir, "bot-instance.lock"),
                index=index,
                store=store,
                radio=radio,
                roles=RoleConfig(token, index, entry),
            )
        )
    return contexts


def print_stream_url(ctx: BotContext) -> None:
    print("=" * 60)
    print(f"{ctx.name} is starting up (room {ctx.room_id}, port {ctx.port}).")
    push = ctx.icecast_push_url()
    if push:
        print(f"Pushing audio to icecast: {_redact_url(push)}")
    print("Radio stream URL (paste into the room's PlayMusic component):")
    print(f"  {ctx.stream_url()}")
    print("=" * 60)


def main() -> None:
    install_room_switch_hotfix()
    install_sdk_reconnect_patch()
    entries = load_config()
    contexts = build_contexts(entries)

    # One lock per bot, so a duplicate process for the same bot exits instead
    # of fighting the live one over the same room.
    active: list[BotContext] = []
    for ctx in contexts:
        ctx.lock_handle = _acquire_bot_instance_lock(ctx.lock_file)
        if ctx.lock_handle is None:
            continue
        active.append(ctx)
    if not active:
        log.error("No bots started (every configured bot is already running elsewhere).")
        return

    log.info("Starting %d bot(s) in this window.", len(active))

    for ctx in active:
        print_stream_url(ctx)
        # Each bot serves its own dashboard + live stream on its own port.
        app = create_app(radio=ctx.radio, get_status=lambda c=ctx: get_status(c))
        keep_alive(app, ctx.port)
        threading.Thread(
            target=ctx.radio.run_forever,
            daemon=True,
            name=f"radio-player-{ctx.slug}",
        ).start()
        # When an icecast source URL is configured, mirror the same audio out
        # to it so the room can play the icecast mount instead.
        ctx.radio.start_icecast(
            ctx.icecast_push_url(),
            refresh_url=lambda t=ctx.token: _icecast_push_url_for_token(t),
        )

    definitions = [
        BotDefinition(XFutureBot(ctx), ctx.room_id, ctx.token) for ctx in active
    ]
    reconnect_delay = RECONNECT_INITIAL_DELAY_SECONDS
    while True:
        session_started_at = time.monotonic()
        try:
            asyncio.run(highrise_main(definitions))
        except Exception:
            log.exception("Bot runner crashed unexpectedly.")
        for ctx in active:
            with ctx.status_lock:
                ctx.status["connected"] = False
                ctx.status["last_ping_error"] = "Highrise session ended; reconnect pending."
        session_seconds = time.monotonic() - session_started_at
        if session_seconds >= 60:
            # A session that lasted this long was healthy; use the short
            # recovery delay for the next independent disconnect.
            reconnect_delay = RECONNECT_INITIAL_DELAY_SECONDS
        retry_delay = reconnect_delay + random.uniform(0, 2)
        log.warning(
            "Highrise session ended after %.0fs — reconnecting in %.1fs.",
            session_seconds,
            retry_delay,
        )
        time.sleep(retry_delay)
        reconnect_delay = min(reconnect_delay * 2, RECONNECT_MAX_DELAY_SECONDS)
        # fresh bot instances so per-connection state doesn't leak
        definitions = [
            BotDefinition(XFutureBot(ctx), ctx.room_id, ctx.token) for ctx in active
        ]


if __name__ == "__main__":
    main()
