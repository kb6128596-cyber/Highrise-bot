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
import subprocess
import threading
import time
import uuid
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

from highrise import BaseBot, CurrencyItem, Item, Position, User, converter
from highrise.__main__ import BotDefinition, main as highrise_main
from highrise.models import Error

import yt_dlp

# ============================================================================
# CONFIG -- every bot (bot api + room id) and the icecast stream URL live in
# config.json next to this file. Nothing here is hard-coded anymore.
# ============================================================================

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
CONFIG_FILE = os.path.join(BASE_DIR, "config.json")

# Saved outfits the bot can wear with `!fit <name|number>`.
FIT_FILE = os.path.join(BASE_DIR, "fit.json")

# Used when config.json has no "owner" field.
DEFAULT_OWNER = "elphantom"

# Where the bot stands when it joins/reconnects.
BOT_POSITION = Position(x=15.0, y=1.5, z=27.0, facing="FrontRight")

ROLE_RANK = {"user": 0, "vip": 1, "mod": 2, "admin": 3, "owner": 4}

# ============================================================================
# WELCOME MESSAGE
# ============================================================================
ROLE_TITLE: dict[str, str] = {
    "owner": "Principal 👨‍⚖️",
    "admin": "Vice Principal 👩‍⚖️",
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
DEFAULT_FREE_TICKETS = 3          # tickets a brand-new user starts with
GOLD_TIP_UNIT = 5                 # each 5g tip earns the next ticket tier
TICKETS_PER_GOLD_UNIT = 2         # each 5g tip earns 2 tickets
VIP_TIP_THRESHOLD = 500           # gold tipped at once -> instant VIP + unlimited

# --- Music / radio ----------------------------------------------------------
# Default stream-server port; each bot in config.json may override it.
DEFAULT_PORT = int(os.environ.get("BOT_PORT", "5000"))
# Root data folder. Each bot keeps its own users/favorites/queue files under
# its configured data_dir (see BotContext below), so nothing is shared.
DATA_DIR = os.path.join(BASE_DIR, "data")
HISTORY_DIR = os.path.join(BASE_DIR, "history")
# Bundled English autoplay playlist, merged into each bot's favourites on the
# first run so the room keeps playing music even when nobody requests anything.
PLAYLIST_SEED_FILE = os.path.join(BASE_DIR, "attached_assets", "playlist_seed.json")

EMPTY_QUEUE_REMINDER_SECONDS = 30 * 60  # remind every ~30 minutes while idle
NOW_PLAYING_ANNOUNCE_SECONDS = 80  # re-announce the current song every 80s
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
STREAM_SAMPLE_RATE = 44_100
STREAM_CHANNELS = 2
DANCE_EMOTE_ID = "dance-floss"
DANCE_LOOP_SECONDS = 10
REQUEST_LIMIT = 3
REQUEST_COOLDOWN_SECONDS = 10 * 60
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
_request_lock = threading.Lock()
_request_times: dict[str, list[float]] = {}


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


def save_bot_position(token: str, index: int, position: dict) -> None:
    """Persist a bot's permanent position inside its own config.json entry."""
    _update_bot_entry(token, index, lambda entry: entry.update({"bot_position": position}))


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

    Each bot owns four lists inside its own entry, e.g.

        [{"name": "...", "api_token": "...", "owners": ["alex"],
          "admins": [], "moderators": [], "vips": ["sam"]}]

    Every write re-reads the file first, so hand edits and other bots' entries
    are never clobbered, and the update is atomic (`os.replace`).
    """

    ROLES = ("owner", "admin", "mod", "vip")
    KEYS = {
        "owner": "owners",
        "admin": "admins",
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
            for role, key in self.KEYS.items():
                entry[key] = list(self._roles[role])

        _update_bot_entry(self._bot_token, self._index, _write)


class Store:
    """Thread-safe JSON persistence for users, favorites and settings."""

    def __init__(self, data_dir: str) -> None:
        # Each bot owns its own data_dir, so two bots in one process never
        # share users / favorites / settings.
        os.makedirs(data_dir, exist_ok=True)
        self.data_dir = data_dir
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
            removed_title = False
            for record in self.users.values():
                if isinstance(record, dict) and record.get("title") == "Animal Friend":
                    record.pop("title", None)
                    removed_title = True
            if removed_title:
                _save_json(self.users_file, self.users)
        self._seed_playlist()

    def _seed_playlist(self) -> None:
        """Merge the bundled English autoplay playlist into favourites once."""
        if self.settings.get("playlist_seeded"):
            return
        try:
            with open(PLAYLIST_SEED_FILE, "r", encoding="utf-8") as fh:
                seed = json.load(fh)
        except (OSError, ValueError) as exc:
            # Leave the flag unset so a later run can seed once the file is
            # available, but never fail startup over it.
            log.warning("Could not read the bundled playlist seed: %s", exc)
            return
        known = {str(entry.get("webpage_url")) for entry in self.favorites}
        added = 0
        for index, item in enumerate(seed, start=1):
            if not isinstance(item, dict):
                continue
            query = str(item.get("query") or "").strip()
            title = str(item.get("title") or query).strip()
            if not query or query in known:
                continue
            self.favorites.append(
                {
                    # Placeholder id: the real YouTube id is stored the first
                    # time the song downloads (see update_favorite_media), so
                    # later rotations play straight from the shared cache.
                    "video_id": f"seed-{index:03d}",
                    "title": title,
                    "webpage_url": query,
                    "duration": 0,
                    "added_by": "Autoplay",
                }
            )
            known.add(query)
            added += 1
        self.settings["playlist_seeded"] = True
        with _storage_lock:
            _save_json(self.favorites_file, self.favorites)
            _save_json(self.settings_file, self.settings)
        if added:
            log.info("Seeded %s autoplay playlist songs.", added)

    # -- users --------------------------------------------------------------
    def get_user(self, user_id: str, username: str) -> dict:
        with _storage_lock:
            record = self.users.get(user_id)
            if record is None:
                record = {
                    "username": username,
                    "role": "user",
                    "tickets": DEFAULT_FREE_TICKETS,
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

    def set_role(self, user_id: str, username: str, role: str) -> None:
        record = self.get_user(user_id, username)
        record["role"] = role
        self.save_users()

    def set_title(self, user_id: str, username: str, title: str) -> None:
        record = self.get_user(user_id, username)
        record["title"] = title
        self.save_users()

    def set_music_restricted(self, user_id: str, username: str, restricted: bool) -> None:
        record = self.get_user(user_id, username)
        if restricted:
            record["music_restricted"] = True
        else:
            record.pop("music_restricted", None)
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
                    "tickets": DEFAULT_FREE_TICKETS,
                    "total_tipped": 0,
                }
                self.users[user_id] = record
            else:
                record["username"] = username
                record["tickets"] = int(record.get("tickets", DEFAULT_FREE_TICKETS))
            record["tickets"] += amount
            _save_json(self.users_file, self.users)
            return record["tickets"]

    def register_tip(self, user_id: str, username: str, gold: int) -> dict:
        record = self.get_user(user_id, username)
        record["total_tipped"] += gold
        became_vip = False
        tickets_added = 0
        if gold >= VIP_TIP_THRESHOLD and record["role"] not in ("owner", "mod", "admin", "vip"):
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

    def next_favorite(self) -> Optional[dict]:
        """Return the next favorite from a shuffled bag without repeats."""
        with _storage_lock:
            if not self.favorites:
                return None
            favorite_by_id = {str(item["video_id"]): item for item in self.favorites}
            favorite_ids = list(favorite_by_id)
            order = self.settings.get("flist_order")
            if (
                not isinstance(order, list)
                or len(order) != len(favorite_ids)
                or set(map(str, order)) != set(favorite_ids)
            ):
                order = favorite_ids[:]
                random.shuffle(order)
                self.settings["flist_order"] = order
                self.settings["flist_index"] = 0

            index = int(self.settings.get("flist_index", 0))
            if index >= len(order):
                order = favorite_ids[:]
                random.shuffle(order)
                if len(order) > 1 and order[0] == self.settings.get("flist_last"):
                    order[0], order[1] = order[1], order[0]
                self.settings["flist_order"] = order
                self.settings["flist_index"] = 0
                index = 0

            selected_id = str(order[index])
            last_id = self.settings.get("flist_last")
            if len(order) > 1 and selected_id == last_id:
                swap_index = index + 1 if index + 1 < len(order) else 0
                order[index], order[swap_index] = order[swap_index], order[index]
                selected_id = str(order[index])

            self.settings["flist_index"] = index + 1
            self.settings["flist_last"] = selected_id
            _save_json(self.settings_file, self.settings)
            return favorite_by_id.get(selected_id)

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
        groups: dict[str, list[str]] = {"owner": [], "admin": [], "mod": [], "vip": []}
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


def request_cooldown_remaining(user_id: str) -> int:
    """Return seconds remaining after the request limit, or zero when allowed."""
    now = time.monotonic()
    with _request_lock:
        times = [t for t in _request_times.get(user_id, []) if now - t < REQUEST_COOLDOWN_SECONDS]
        _request_times[user_id] = times
        if len(times) < REQUEST_LIMIT:
            return 0
        return max(1, int(REQUEST_COOLDOWN_SECONDS - (now - times[0])))


def record_request(user_id: str) -> None:
    now = time.monotonic()
    with _request_lock:
        times = [t for t in _request_times.get(user_id, []) if now - t < REQUEST_COOLDOWN_SECONDS]
        times.append(now)
        _request_times[user_id] = times


def has_unlimited_requests(role: str) -> bool:
    return role in ("owner", "mod", "admin", "vip")


def is_staff(role: str) -> bool:
    return role in ("owner", "mod", "admin")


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


def _stream_headers(info: dict) -> dict:
    """HTTP headers ffmpeg needs to fetch the CDN audio URL directly."""
    headers = dict(info.get("http_headers") or {})
    # Let ffmpeg negotiate transport encoding itself; passing yt-dlp's value
    # can make it wait for a gzip/br response it does not decode.
    headers.pop("Accept-Encoding", None)
    return headers


def _run_ytdlp(query: str) -> dict:
    """Blocking yt-dlp metadata lookup. Runs on a worker thread.

    Nothing is written to disk: yt-dlp resolves the best audio format and the
    direct CDN stream URL, which ffmpeg then reads and encodes live.
    """
    is_url = bool(re.match(r"^https?://", query))
    # YouTube can temporarily rate-limit every result for this server. Keep
    # direct URLs on their requested provider, but use SoundCloud as a search
    # fallback so normal !play requests still resolve and enter the queue.
    search_terms = (
        [query]
        if is_url
        else [
            f"ytsearch1:{query}",
            f"scsearch1:{query}",
            f"ytsearch5:{query}",
            f"scsearch5:{query}",
        ]
    )
    ydl_opts = {
        "format": "bestaudio/best",
        "noplaylist": True,
        "quiet": True,
        "no_warnings": True,
        "retries": 10,
        "extractor_retries": 5,
        "retry_sleep": {"http": 2, "extractor": 3},
        "default_search": "ytsearch1",
        "geo_bypass": True,
        "nocheckcertificate": True,
        # YouTube's "web" player client frequently returns HTTP 403 on the
        # formats yt-dlp picks; the android/ios clients use a different
        # signature scheme that isn't affected, so prefer those.
        "extractor_args": {
            "youtube": {
                "player_client": ["android", "ios", "tv", "web"],
            }
        },
        "http_headers": {
            "User-Agent": (
                "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                "(KHTML, like Gecko) Chrome/125.0.0.0 Safari/537.36"
            )
        },
    }
    last_error: Optional[Exception] = None
    for search_term in search_terms:
        # A quick first attempt keeps normal requests responsive. The broader
        # searches still get a second try, while direct URLs retain the
        # stronger retry behavior needed for transient provider errors.
        attempts = 3 if is_url else 2
        if search_term.startswith(("ytsearch1:", "scsearch1:")):
            attempts = 1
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
                # If a provider blocks a result, allow search fallbacks to skip
                # unavailable entries and use another matching result.
                if search_term.startswith(("ytsearch5:", "scsearch5:")):
                    options["ignoreerrors"] = True
                    options["playlistend"] = 5
                with yt_dlp.YoutubeDL(options) as ydl:
                    info = ydl.extract_info(search_term, download=False)

                entries = [e for e in info.get("entries", []) if e] if isinstance(info, dict) else []
                candidates = entries or ([info] if isinstance(info, dict) else [])
                for candidate in candidates:
                    video_id = candidate.get("id")
                    stream_url = candidate.get("url")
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
                        "http_headers": _stream_headers(candidate),
                    }
                raise ValueError("No playable result found.")
            except Exception as exc:
                last_error = exc
                if attempt < attempts - 1:
                    time.sleep(1)
                elif search_term == search_terms[-1]:
                    raise last_error

    raise last_error or ValueError("No playable result found.")


async def resolve_song(query: str, requester: str) -> Song:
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
        self.queue: list[Song] = []
        self.current: Optional[Song] = None
        self.position_seconds: float = 0.0
        self.playing: bool = False
        self._skip_event = threading.Event()
        self._next_announced = False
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
        self._chat_loop: Optional[asyncio.AbstractEventLoop] = None
        self._bot: Optional["XFutureBot"] = None
        self._last_empty_notice = 0.0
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
        from dataclasses import asdict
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
            and self._bot is not None
            and getattr(self._bot, "highrise", None) is not None
        )

    def announce(self, message: str) -> None:
        if not self._bot_ready():
            log.info("[chat suppressed, bot not ready] %s", message)
            return
        try:
            asyncio.run_coroutine_threadsafe(self._bot.highrise.chat(message), self._chat_loop)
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

    def skip(self) -> None:
        self._skip_event.set()
        with self._lock:
            proc = self._active_proc
        self._stop_process(proc)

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

    def like_current(self) -> Optional[Song]:
        with self._lock:
            if self.current:
                self.current.likes += 1
                return self.current
            return None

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

    def _start_prefetch(self) -> None:
        """Prepare one autoplay favorite while the current song is playing."""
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
                favorite = self.store.next_favorite()
                if favorite:
                    data = _run_ytdlp(favorite["webpage_url"])
                    self.store.update_favorite_media(favorite, data)
                    prepared = Song(
                        video_id=data["video_id"],
                        title=data["title"],
                        webpage_url=data["webpage_url"],
                        stream_url=data["stream_url"],
                        duration=data["duration"] or int(favorite.get("duration") or 0),
                        requester="Autoplay",
                        http_headers=data.get("http_headers") or {},
                    )
            except Exception as exc:
                log.warning("Could not prefetch favorite audio: %s", exc)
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
            fav = self.store.next_favorite()
            if fav:
                try:
                    data = _run_ytdlp(fav["webpage_url"])
                    self.store.update_favorite_media(fav, data)
                except Exception as exc:
                    log.warning("Could not resolve autoplay song: %s", exc)
                    return None
                return Song(
                    video_id=data["video_id"],
                    title=data["title"],
                    webpage_url=data["webpage_url"],
                    stream_url=data["stream_url"],
                    duration=data["duration"] or int(fav.get("duration") or 0),
                    requester="Autoplay",
                    http_headers=data.get("http_headers") or {},
                )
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
                proc = subprocess.Popen(
                    _ffmpeg_stream_args(song),
                    stdin=subprocess.DEVNULL,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                )
                with self._lock:
                    self._active_proc = proc
                errors = deque(maxlen=4)
                threading.Thread(
                    target=self._collect_ffmpeg_errors,
                    args=(proc, errors),
                    daemon=True,
                    name="radio-song-errors",
                ).start()
                try:
                    if self._pump_song(song, proc):
                        return
                finally:
                    self._stop_process(proc)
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

    def _pump_song(self, song: Song, proc: subprocess.Popen) -> bool:
        """Relay one song's live MP3 frames to the room.

        Returns True once the song actually started streaming (even if it was
        skipped or cut short); False when ffmpeg produced no audio at all.
        """
        stdout = proc.stdout
        if stdout is None:
            return False

        frames = _group_mp3_frames(_iter_mp3_frames(stdout.read))
        first_chunk = next(frames, None)
        if first_chunk is None:
            return False

        # Clear the previous track's replay data so a new room listener cannot
        # hear the old song under this title.
        with self._lock:
            self._recent_chunks.clear()
            self._recent_seconds = 0.0
            self.current = song
            self.position_seconds = 0.0
            self.playing = True
            self._next_announced = False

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
        last_announce = time.monotonic()
        log.info("Now playing: %s (%ss)", song.title, song.duration)

        delay = next_deadline - time.monotonic()
        if delay > 0:
            self._skip_event.wait(delay)
        try:
            for chunk, chunk_seconds in frames:
                if self._skip_event.is_set():
                    break
                self._broadcast(chunk)
                with self._lock:
                    self.position_seconds += chunk_seconds
                # Announce the next song when the current one is near the end.
                if not self._next_announced:
                    remaining = song.duration - self.position_seconds
                    threshold = min(60, song.duration * 0.5)
                    if remaining <= threshold:
                        snap = self.queue_snapshot()
                        if snap:
                            nxt = snap[0]
                            rem_int = max(0, int(remaining))
                            self.announce(
                                f"<#FFD700>⏳ Remaining:  <#FFFFFF>{mmss(rem_int)}"
                                f"                    <#444444>{'─' * 10}\n"
                                f"<#E0B0FF>⏭️ Next:<#00FFFF>{nxt.title} <#FF69B4>(@{nxt.requester})"
                            )
                        self._next_announced = True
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
    channel = song.uploader or "YouTube"
    return (
        f"<#00CED1>\U0001f3a4 Requested by <#FF69B4>@{song.requester}\n"
        f"<#9370DB>\u266b Now Playing\n"
        f"<#FF69B4>\U0001f3b5 {song.title}\n"
        f"<#E6E6FA>\U0001f464 {channel} <#87CEEB>\u23f1 {mmss(song.duration)}"
    )


def format_now_playing(song: Song, listeners: int, radio: "RadioPlayer") -> str:
    position = radio.position_seconds if radio.current is song else 0.0
    bar = progress_bar(position, song.duration)
    artist = song.uploader or "YouTube"
    return (
        f"<#E0B0FF>\U0001f3b6 NOW PLAYING \U0001f3b6\n"
        f"<#FFFFFF>\U0001f4cc Title: {song.title}\n"
        f"<#00FFCD>\U0001f3a4 Artist: {artist}\n"
        f"<#FFD700>\U0001f464 Requestor: {song.requester}\n"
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


def load_fit_sets() -> dict[str, list[Item]]:
    """Read fit.json into {name: [Item, ...]} for the `!fit <name>` command."""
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
            {"title": s.title, "duration": s.duration, "requester": s.requester}
            for s in radio.queue_snapshot()
        ],
        "listeners": radio.listener_count(),
        "favorites_count": len(ctx.store.favorites),
        "flist_enabled": ctx.store.flist_enabled,
        "stream_url": ctx.stream_url(),
        "uptime_seconds": time.time() - ctx.start_time,
    }


# ============================================================================
# BOT -- command handling
# ============================================================================

HELP_TEXT = (
    "🎶 XFuture Bot commands:\n"
    "🎵 !play / !p <song> - queue a song\n"
    f"⏱️ Song requests are limited to {MAX_REQUEST_DURATION_SECONDS // 60} minutes each.\n"
    "🎫 !tickets - whisper your ticket balance\n"
    "💳 !ticketprice - whisper ticket prices\n"
    "💎 !buyvisa - whisper how to get tickets/VIP\n"
    "🎁 !give @username <amount> - give tickets to a player (staff only)\n"
    "🎧 !np - now playing\n"
    "📜 !queue / !q - whisper the full queue\n"
    "📜 !history - whisper the last 10 played songs\n"
    "🙋 !myq - whisper only your songs in the queue\n"
    "➕ !addplay <song> - add a song to the autoplay playlist (VIP/staff only)\n"
    "⏭️ !next - show the next song\n"
    "⏩ !skip - skip your own song; staff can skip any song\n"
    "🧹 !clear - clear the whole queue (staff only)\n"
    "🧹 !clear <number> - remove that song from the queue (staff, or your own song)\n"
    "❤️ !like - like the current song\n"
    "⭐ !fav - save current song to favorites (auto-plays when queue is empty)\n"
    "📋 !favlist / !playlist - show the autoplay playlist songs\n"
    "🗑️ !rfav <number> - remove a favorite song by number\n"
    "🔀 !flist - toggle shuffled favorites auto-play (on by default)\n"
    "🆓 !free - let everyone play for free (staff only)\n"
    "💰 !charge - re-enable ticket system (staff only)\n"
    "🛡️ !removemod @username - remove moderator access (staff only)\n"
    "🛡️ !removeadmin @username - remove admin access (owner only)\n"
    "🚫 !restrict @username - block a user from requesting music (staff only)\n"
    "✅ !unrestrict @username - allow a user to request music again (staff only)\n"
    "👕 !copy @username - copy a player's outfit onto the bot (staff only)\n"
    "👗 !fit <number> - change the bot's outfit using fit.json (owner only)\n"
    "📍 !setbot - save your spot as the bot's permanent position (owner only)\n"
    "🏠 !room <link or ID> - move the bot to another room (owner only)\n"
    "🔄 !restart - restart the bot (owner only)\n"
    "💰 !wallet - check the bot's gold balance (staff only)\n"
    "💵 !cashout <amount> - withdraw gold from bot to owner (owner only)\n"
    "📋 !roles - whisper every owner, admin, moderator and VIP (owner only)\n"
    "👑 !owner @username - give owner access (owner only)\n"
    "👑 !remowner @username - remove owner access (owner only)\n"
    "⭐ !vip @username - give VIP access: unlimited free music (owner/mod)\n"
    "⭐ !remvip @username - remove VIP access (owner/mod)\n"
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
        self.my_user_id: Optional[str] = None
        self._dance_task: Optional[asyncio.Task] = None
        self._health_task: Optional[asyncio.Task] = None

    def _role_of(self, user_id: str, username: str) -> str:
        # Roles assigned through commands live in config.json and win over the
        # older per-bot record (which still handles tip-based VIPs).
        configured = self.roles.role_of(username)
        if configured:
            return configured
        if username.lower() == self.owner.lower():
            return "owner"
        return self.store.get_user(user_id, username).get("role", "user")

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
        if self._dance_task is None or self._dance_task.done():
            self._dance_task = asyncio.create_task(self._dance_loop())
        if self._health_task is None or self._health_task.done():
            self._health_task = asyncio.create_task(
                self._room_health_loop(),
                name="highrise-room-health",
            )
        try:
            await self.highrise.teleport(session_metadata.user_id, self.position)
        except Exception as exc:
            log.warning("Could not move to door position: %s", exc)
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

    async def _dance_loop(self) -> None:
        """Keep the bot doing the floss emote without blocking music or chat."""
        await asyncio.sleep(1)
        while True:
            try:
                await self.highrise.send_emote(DANCE_EMOTE_ID)
                log.info("Bot emote: %s", DANCE_EMOTE_ID)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                log.warning("Could not send automatic dance emote: %s", exc)
            await asyncio.sleep(DANCE_LOOP_SECONDS)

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
            "!tickets": self._cmd_tickets,
            "!ticket": self._cmd_tickets,
            "!give": self._cmd_give_tickets,
            "!ticketprice": self._cmd_ticketprice,
            "!buyvisa": self._cmd_buyvisa,
            "!np": self._cmd_now_playing,
            "!nowplaying": self._cmd_now_playing,
            "!queue": self._cmd_queue,
            "!q": self._cmd_queue,
            "!myq": self._cmd_myq,
            "!addplay": self._cmd_addplay,
            "!next": self._cmd_next,
            "!skip": self._cmd_skip,
            "!clear": self._cmd_clear,
            "!like": self._cmd_like,
            "!fav": self._cmd_favorite,
            "!favlist": self._cmd_favlist,
            "!playlist": self._cmd_favlist,
            "!rfav": self._cmd_remove_favorite,
            "!flist": self._cmd_flist,
            "!free": self._cmd_free,
            "!charge": self._cmd_charge,
            "!removemod": self._cmd_remove_mod,
            "!remove": self._cmd_remove_mod,
            "!removeadmin": self._cmd_remove_admin,
            "!remadmin": self._cmd_remove_admin,
            "!restrict": self._cmd_restrict,
            "!unrestrict": self._cmd_unrestrict,
            "!help": self._cmd_help,
            "!addmod": self._cmd_add_role_factory("mod"),
            "!addadmin": self._cmd_add_role_factory("admin"),
            "!addowner": self._cmd_add_role_factory("owner"),
            "!addvip": self._cmd_add_role_factory("vip", staff_allowed=True, usage="!addvip"),
            "!copy": self._cmd_copy_outfit,
            "!fit": self._cmd_fit,
            "!setbot": self._cmd_setbot,
            "!room": self._cmd_room,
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
        try:
            await handler(user, role, args)
        except Exception:
            log.exception("Error handling command %s", command)
            await self.highrise.send_whisper(
                user.id, "<#FFC0CB>⚠️<#FFFFFF> Something went wrong running that command."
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
        lines = [line for line in HELP_TEXT.split("\n") if line]
        group_size = 5
        chunks = [lines[start:start + group_size] for start in range(0, len(lines), group_size)]
        for i, chunk in enumerate(chunks):
            if i:
                await asyncio.sleep(1)
            await self.highrise.send_whisper(user.id, "<#FFFFFF>" + "\n".join(chunk))

    async def _cmd_play(self, user: User, role: str, args: list[str]) -> None:
        if not args:
            await self.highrise.send_whisper(user.id, "<#87CEFA>Usage: !play <song name or link>")
            return

        record = self.store.get_user(user.id, user.username)
        if record.get("music_restricted", False):
            await self.highrise.send_whisper(
                user.id,
                "<#FFC0CB>🚫<#FFFFFF> You are restricted from requesting music. Please contact a staff member.",
            )
            return

        if not record.get("free_ticket_intro_sent") and not has_unlimited_requests(role):
            record["free_ticket_intro_sent"] = True
            self.store.save_users()
            await self.highrise.send_whisper(
                user.id,
                f"<#FFD700>🎫<#FFFFFF> You start with <#FFD700>{DEFAULT_FREE_TICKETS}<#FFFFFF> free tickets! "
                "<#87CEFA>Need more? Type !buyvisa or !ticketprice.<#FFFFFF>",
            )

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

    async def _cmd_give_tickets(self, user: User, role: str, args: list[str]) -> None:
        if not is_staff(role):
            await self.highrise.send_whisper(
                user.id, "<#FFC0CB>🚫<#FFFFFF> Only owners, admins or mods can give tickets."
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
            f"<#FFFFFF>• <#FFD700>{VIP_TIP_THRESHOLD}g<#FFFFFF> at once = VIP + unlimited requests\n"
            f"<#FFFFFF>• New users start with <#FFD700>{DEFAULT_FREE_TICKETS}<#FFFFFF> free tickets.",
        )

    async def _cmd_buyvisa(self, user: User, role: str, args: list[str]) -> None:
        await self.highrise.send_whisper(
            user.id,
            "<#FFD700>💳<#FFFFFF> Buy tickets/VIP by tipping the bot:\n"
            "Tip <#FFD700>5g<#FFFFFF> for <#FFD700>2<#FFFFFF> tickets, <#FFD700>10g<#FFFFFF> for <#FFD700>4<#FFFFFF> tickets, or use <#87CEFA>!ticketprice<#FFFFFF> "
            f"for all prices. Tip <#FFD700>{VIP_TIP_THRESHOLD}g<#FFFFFF> at once for VIP and unlimited requests.",
        )

    async def _cmd_now_playing(self, user: User, role: str, args: list[str]) -> None:
        if self.radio.current is None:
            await self.highrise.send_whisper(
                user.id, "<#E0B0FF>🎵<#FFFFFF> Nothing is playing right now. Type <#87CEFA>!play<#FFFFFF> to request one ✨"
            )
            return
        await self.highrise.send_whisper(
            user.id,
            format_now_playing(self.radio.current, self.radio.listener_count(), self.radio),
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
            message += (
                f"<#FFD700>#{i}.<#00FFFF>{song.title}"
                f"<#888888>\u2022<#FFFFFF>{mmss(song.duration)}"
                f"<#888888>\u2022<#FF69B4>@{song.requester}"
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
            message += (
                f"<#FFD700>#{i}.<#00FFFF>{song.title}"
                f"<#888888>\u2022<#FFFFFF>{mmss(song.duration)}"
                f"<#888888>\u2022<#FF69B4>@{song.requester}"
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
        if role not in ("owner", "admin", "mod", "vip"):
            await self.highrise.send_whisper(
                user.id, "<#FFC0CB>🚫<#FFFFFF> Only VIP, owners, admins and mods can add to the autoplay playlist."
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
        added = self.store.add_favorite(song)
        if added:
            await self.highrise.send_whisper(
                user.id,
                f"<#E0B0FF>\U0001f3b6<#FFFFFF> TRACK <#00FFCD>{song.title}<#FFFFFF> "
                f"<#FFD700>\U0001f553 duration {mmss(song.duration)}<#FFFFFF>",
            )
        else:
            await self.highrise.send_whisper(
                user.id, f"<#87CEFA>\u2139\ufe0f<#FFFFFF> <#00FFCD>\"{song.title}\"<#FFFFFF> is already in the autoplay playlist."
            )

    async def _cmd_next(self, user: User, role: str, args: list[str]) -> None:
        snapshot = self.radio.queue_snapshot()
        if not snapshot:
            await self.highrise.send_whisper(user.id, "<#87CEFA>📭<#FFFFFF> The queue is empty. Type <#87CEFA>!play<#FFFFFF> to add a song!")
            return
        song = snapshot[0]
        await self.highrise.send_whisper(
            user.id,
            f"<#00FFCD>⏭️<#FFFFFF> Up next: <#00FFCD>{song.title}<#FFFFFF> (<#FFD700>{mmss(song.duration)}<#FFFFFF>) - requested by <#FFC0CB>@{song.requester}<#FFFFFF>",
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
        is_autoplay = current_requester == "autoplay"
        can_skip = is_staff(role) or is_autoplay or current_requester == user.username.strip().lower()
        if not can_skip:
            await self.highrise.send_whisper(
                user.id,
                "<#FFC0CB>🚫<#FFFFFF> You can only skip your own requested song. Mods and the owner can skip any song.",
            )
            return
        skipped_title = self.radio.current.title
        self.radio.skip()
        await self.highrise.chat(f"<#00FFCD>⏭️<#FFFFFF> <#FFC0CB>{user.username}<#FFFFFF> skipped <#00FFCD>\"{skipped_title}\"<#FFFFFF>.")

    async def _cmd_like(self, user: User, role: str, args: list[str]) -> None:
        song = self.radio.like_current()
        if song is None:
            await self.highrise.send_whisper(user.id, "<#FFFFFF>Nothing is playing right now.")
            return
        await self.highrise.chat(f"<#FFC0CB>❤️<#FFFFFF> <#FFC0CB>{user.username}<#FFFFFF> liked <#00FFCD>\"{song.title}\"<#FFFFFF>! (<#FFD700>{song.likes}<#FFFFFF> likes)")

    async def _cmd_favorite(self, user: User, role: str, args: list[str]) -> None:
        if self.radio.current is None:
            await self.highrise.send_whisper(user.id, "<#FFFFFF>Nothing is playing right now to save.")
            return
        added = self.store.add_favorite(self.radio.current)
        if added:
            await self.highrise.send_whisper(
                user.id,
                f"<#00FFCD>⭐<#FFFFFF> Saved <#00FFCD>\"{self.radio.current.title}\"<#FFFFFF> to favorites! It'll auto-play (with the others) "
                "whenever the queue runs empty.",
            )
        else:
            await self.highrise.send_whisper(user.id, "<#FFFFFF>That song is already in the favorites playlist.")

    async def _cmd_favlist(self, user: User, role: str, args: list[str]) -> None:
        favorites = self.store.favorites_snapshot()
        if not favorites:
            await self.highrise.send_whisper(user.id, "<#00FFCD>⭐<#FFFFFF> The favorites playlist is empty.")
            return
        lines = ["<#E0B0FF>⭐<#FFFFFF> Autoplay playlist:"]
        for index, favorite in enumerate(favorites, start=1):
            lines.append(f"<#FFD700>{index}.<#FFFFFF> <#00FFCD>{favorite.get('title', 'Unknown title')}<#FFFFFF>")
        # Highrise whispers have a practical message-size limit. Send the
        # complete list in numbered chunks rather than cutting it off.
        chunk = lines[0]
        for line in lines[1:]:
            if len(chunk) + len(line) + 1 > 700:
                await self.highrise.send_whisper(user.id, "<#FFFFFF>" + chunk)
                chunk = line
            else:
                chunk += "\n" + line
        if chunk:
            await self.highrise.send_whisper(user.id, "<#FFFFFF>" + chunk)

    async def _cmd_remove_favorite(self, user: User, role: str, args: list[str]) -> None:
        if not is_staff(role):
            await self.highrise.send_whisper(
                user.id, "<#FFC0CB>🚫<#FFFFFF> Only owners, admins or mods can remove favorite songs."
            )
            return
        if not args or not args[0].isdigit():
            await self.highrise.send_whisper(user.id, "<#87CEFA>Usage: !rfav <favorite number>")
            return
        removed = self.store.remove_favorite(int(args[0]))
        if removed is None:
            await self.highrise.send_whisper(user.id, "<#87CEFA>❓<#FFFFFF> That favorite number does not exist.")
            return
        await self.highrise.chat(f"<#00FFCD>🗑️<#FFFFFF> <#FFC0CB>{user.username}<#FFFFFF> removed <#00FFCD>\"{removed.get('title', 'Unknown title')}\"<#FFFFFF> from favorites.")

    async def _cmd_flist(self, user: User, role: str, args: list[str]) -> None:
        if not is_staff(role):
            await self.highrise.send_whisper(user.id, "<#FFC0CB>🚫<#FFFFFF> Only owners, admins or mods can toggle this.")
            return
        enabled = self.store.toggle_flist()
        state = "ON ✅" if enabled else "OFF ❌"
        await self.highrise.chat(f"<#00FFCD>⭐<#FFFFFF> Favorites auto-play is now {state}.")

    async def _cmd_free(self, user: User, role: str, args: list[str]) -> None:
        if not is_staff(role):
            await self.highrise.send_whisper(user.id, "<#FFC0CB>🚫<#FFFFFF> Only staff can change this.")
            return
        self.store.set_free_mode(True)
        await self.highrise.chat("<#00FFCD>🎉<#FFFFFF> Free music is ON — everyone can <#87CEFA>!play<#FFFFFF> for free!")

    async def _cmd_charge(self, user: User, role: str, args: list[str]) -> None:
        if not is_staff(role):
            await self.highrise.send_whisper(user.id, "<#FFC0CB>🚫<#FFFFFF> Only staff can change this.")
            return
        self.store.set_free_mode(False)
        await self.highrise.chat(
            "<#FFD700>🎫<#FFFFFF> Charge mode is ON! Tip <#FFD700>5g<#FFFFFF> = <#FFD700>2<#FFFFFF> tickets, <#FFD700>10g<#FFFFFF> = <#FFD700>4<#FFFFFF> tickets, "
            "and every additional <#FFD700>5g<#FFFFFF> = <#FFD700>2<#FFFFFF> more tickets. "
            f"Tip <#FFD700>{VIP_TIP_THRESHOLD}g<#FFFFFF> at once for VIP + unlimited song requests."
        )

    async def _cmd_remove_mod(self, user: User, role: str, args: list[str]) -> None:
        if not is_staff(role):
            await self.highrise.send_whisper(user.id, "<#FFC0CB>🚫<#FFFFFF> Only mods and higher can do that.")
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
            if target_role in ("admin", "owner"):
                await self.highrise.send_whisper(
                    user.id, "<#FFC0CB>🚫<#FFFFFF> Admin and owner access cannot be removed with this command."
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

    async def _cmd_remove_admin(self, user: User, role: str, args: list[str]) -> None:
        if role != "owner":
            await self.highrise.send_whisper(user.id, "<#FFC0CB>🚫<#FFFFFF> Only the owner can do that.")
            return
        if not args:
            await self.highrise.send_whisper(user.id, "<#87CEFA>Usage: !removeadmin @username")
            return

        target = await resolve_room_user(self.highrise, args[0])
        if target is None:
            await self.highrise.send_whisper(
                user.id, f"<#FFFFFF>Couldn't find <#FFC0CB>@{args[0].lstrip('@')}<#FFFFFF> in the room."
            )
            return
        if target.id == user.id:
            await self.highrise.send_whisper(user.id, "<#FFFFFF>You can't remove your own admin access.")
            return
        if target.username.lower() == self.owner.lower():
            await self.highrise.send_whisper(
                user.id, "<#FFC0CB>🚫<#FFFFFF> That's the bot's configured owner and can't be removed."
            )
            return

        if self._role_of(target.id, target.username) != "admin":
            await self.highrise.send_whisper(
                user.id, f"<#FFFFFF>@{target.username} is not currently an admin."
            )
            return

        self.roles.remove(target.username)
        self.store.set_role(target.id, target.username, "user")
        await self.highrise.chat(f"<#E0B0FF>🛡️<#FFFFFF> Admin access removed from {target.username}.")
        await self.highrise.send_whisper(
            target.id,
            "<#FFFFFF>Your admin access has been removed. You are now a regular user.",
        )

    async def _cmd_roles(self, user: User, role: str, args: list[str]) -> None:
        if role != "owner":
            await self.highrise.send_whisper(user.id, "<#FFC0CB>🚫<#FFFFFF> Only the owner can do that.")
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
            ("admin", "<#E0B0FF>🛡️ Admin<#FFFFFF>"),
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

    async def _set_music_restriction(
        self, user: User, role: str, args: list[str], restricted: bool
    ) -> None:
        if not is_staff(role):
            await self.highrise.send_whisper(
                user.id, "<#FFC0CB>🚫<#FFFFFF> Only owners, admins or mods can change music restrictions."
            )
            return
        if not args:
            command = "!restrict" if restricted else "!unrestrict"
            await self.highrise.send_whisper(user.id, f"<#87CEFA>Usage: {command} @username")
            return

        target = await resolve_room_user(self.highrise, args[0])
        if target is None:
            await self.highrise.send_whisper(
                user.id, f"<#FFFFFF>Couldn't find <#FFC0CB>@{args[0].lstrip('@')}<#FFFFFF> in the room."
            )
            return
        if target.id == user.id:
            await self.highrise.send_whisper(
                user.id, "<#FFFFFF>You can't change your own music restriction."
            )
            return

        target_role = self._role_of(target.id, target.username)
        if ROLE_RANK.get(target_role, 0) > ROLE_RANK.get(role, 0):
            await self.highrise.send_whisper(
                user.id, "<#FFC0CB>🚫<#FFFFFF> You can't change the music restriction of a higher-ranking staff member."
            )
            return

        target_record = self.store.get_user(target.id, target.username)
        already_set = bool(target_record.get("music_restricted", False))
        if already_set == restricted:
            state = "already restricted from" if restricted else "already allowed to"
            await self.highrise.send_whisper(
                user.id, f"<#FFFFFF><#FFC0CB>@{target.username}<#FFFFFF> is {state} request music."
            )
            return

        self.store.set_music_restricted(target.id, target.username, restricted)
        if restricted:
            await self.highrise.chat(f"<#FFC0CB>🔇<#FFFFFF> <#FFC0CB>{target.username}<#FFFFFF> is now restricted from requesting music.")
            await self.highrise.send_whisper(
                target.id,
                "<#FFC0CB>🔇<#FFFFFF> You have been restricted from requesting music by a staff member.",
            )
        else:
            await self.highrise.chat(f"<#00FFCD>🔊<#FFFFFF> <#FFC0CB>{target.username}<#FFFFFF> can request music again.")
            await self.highrise.send_whisper(
                target.id,
                "<#00FFCD>🔊<#FFFFFF> Your music request restriction has been removed.",
            )

    async def _cmd_restrict(self, user: User, role: str, args: list[str]) -> None:
        await self._set_music_restriction(user, role, args, restricted=True)

    async def _cmd_unrestrict(self, user: User, role: str, args: list[str]) -> None:
        await self._set_music_restriction(user, role, args, restricted=False)

    async def _cmd_copy_outfit(self, user: User, role: str, args: list[str]) -> None:
        if not is_staff(role):
            await self.highrise.send_whisper(
                user.id, "<#FFC0CB>🚫<#FFFFFF> Only owners, admins or mods can change the bot's outfit."
            )
            return
        if not args:
            await self.highrise.send_whisper(user.id, "<#87CEFA>Usage: !copy @username")
            return

        target_name = args[0].lstrip("@").strip()
        target = await resolve_room_user(self.highrise, target_name)
        if target is None:
            await self.highrise.send_whisper(
                user.id, f"<#FFFFFF>Couldn't find <#FFC0CB>@{target_name}<#FFFFFF> in the room."
            )
            return

        outfit_response = await self.highrise.get_user_outfit(target.id)
        if isinstance(outfit_response, Error):
            log.warning(
                "Could not read outfit for %s (%s): %s",
                target.username,
                target.id,
                outfit_response,
            )
            await self.highrise.send_whisper(
                user.id, f"<#FFC0CB>⚠️<#FFFFFF> Couldn't read <#FFC0CB>@{target.username}<#FFFFFF>'s outfit. Please try again."
            )
            return

        outfit = getattr(outfit_response, "outfit", None)
        if not outfit:
            await self.highrise.send_whisper(
                user.id, f"<#FFC0CB>⚠️<#FFFFFF> <#FFC0CB>@{target.username}<#FFFFFF>'s outfit couldn't be copied."
            )
            return

        set_response = await self.highrise.set_outfit(outfit)
        if isinstance(set_response, Error):
            log.warning(
                "Could not copy outfit from %s (%s) to the bot: %s",
                target.username,
                target.id,
                set_response,
            )
            await self.highrise.send_whisper(
                user.id, "<#FFC0CB>⚠️<#FFFFFF> Highrise couldn't apply that outfit. Please try again."
            )
            return

        log.info(
            "%s copied %s's outfit to the bot (%d items).",
            user.username,
            target.username,
            len(outfit),
        )
        await self.highrise.chat(
            f"<#00FFCD>👕<#FFFFFF> XFuture Bot copied <#FFC0CB>@{target.username}<#FFFFFF>'s outfit!"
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
                user.id, f"<#87CEFA>Usage: !fit <number>\nAvailable: {names}"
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

        log.info("%s changed the bot's outfit to fit '%s' (%d items).", user.username, key, len(outfit))
        await self.highrise.chat(f"<#00FFCD>👕<#FFFFFF> Outfit changed to '{key}'!")

    async def _cmd_setbot(self, user: User, role: str, args: list[str]) -> None:
        if role != "owner":
            await self.highrise.send_whisper(user.id, "<#FFC0CB>🚫<#FFFFFF> Only the owner can do that.")
            return
        response = await self.highrise.get_room_users()
        if isinstance(response, Error):
            await self.highrise.send_whisper(
                user.id, "<#FFC0CB>⚠️<#FFFFFF> Couldn't read the room right now. Please try again."
            )
            return
        owner_position = None
        for room_user, position in response.content:
            if room_user.id == user.id:
                owner_position = position
                break
        if owner_position is None:
            await self.highrise.send_whisper(
                user.id,
                "<#FFC0CB>⚠️<#FFFFFF> Stand where you want the bot to stay, then run !setbot again.",
            )
            return

        facing = getattr(owner_position, "facing", None) or "FrontRight"
        # Saved inside this bot's config.json entry so the spot survives every
        # restart, redeploy and data-folder reset.
        save_bot_position(
            self.ctx.token,
            self.ctx.index,
            {
                "x": float(owner_position.x),
                "y": float(owner_position.y),
                "z": float(owner_position.z),
                "facing": str(facing),
            },
        )
        new_position = Position(
            x=owner_position.x,
            y=owner_position.y,
            z=owner_position.z,
            facing=facing,
        )
        # Keep the live bot and its context in sync so every future rejoin,
        # reconnect and health check uses the saved spot.
        self.position = new_position
        self.ctx.position = new_position
        try:
            if self.my_user_id:
                await self.highrise.teleport(self.my_user_id, new_position)
        except Exception as exc:
            log.warning("Could not teleport bot to its saved position: %s", exc)
        log.info("%s set the bot's permanent position via !setbot", user.username)
        await self.highrise.chat(
            f"<#00FFCD>📍<#FFFFFF> Bot's permanent position set to <#FFC0CB>@{user.username}<#FFFFFF>'s spot."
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
        if not is_staff(role):
            await self.highrise.send_whisper(
                user.id, "<#FFC0CB>🚫<#FFFFFF> Only the owner and moderators can check the wallet."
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
        if user.username.lower() != self.owner.lower():
            await self.highrise.send_whisper(
                user.id, "<#FFC0CB>🚫<#FFFFFF> Only the owner can use this command."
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

        store = Store(data_dir)
        radio = RadioPlayer(store, data_dir)
        radio.room_id = room_id
        radio.history_file = os.path.join(HISTORY_DIR, f"{room_id}.json")
        # The spot saved with !setbot (stored in this bot's config.json entry)
        # always wins over the default position.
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
