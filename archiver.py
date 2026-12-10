import asyncio
import gc
import hashlib
import hmac
import html as html_escape
import inspect
import io
import json
import logging
import mimetypes
import os
import queue
import subprocess
import sys
import tempfile
import threading
import time
import traceback
import types
import zipfile
from collections import OrderedDict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from http.cookies import SimpleCookie
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

import boto3
from botocore.config import Config as BotoConfig
import firebase_admin
from firebase_admin import credentials, db as rtdb
import requests
from telethon import TelegramClient, events
from telethon.errors import FloodWaitError
from telethon.sessions import StringSession
from telethon.tl.functions.users import GetFullUserRequest
from telethon.tl.types import (
    DocumentAttributeAnimated,
    DocumentAttributeAudio,
    DocumentAttributeFilename,
    DocumentAttributeSticker,
    DocumentAttributeVideo,
    MessageActionPhoneCall,
    MessageService,
    PeerUser,
    PhoneCallDiscardReasonBusy,
    PhoneCallDiscardReasonDisconnect,
    PhoneCallDiscardReasonHangup,
    PhoneCallDiscardReasonMissed,
    User,
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("archiver")

# Newer Python versions no longer auto-create an event loop on the main thread.
try:
    LOOP = asyncio.get_event_loop()
except RuntimeError:
    LOOP = asyncio.new_event_loop()
    asyncio.set_event_loop(LOOP)

# ---------------- CONFIG (all secrets strictly from env vars) ----------------
API_ID = int(os.environ["API_ID"])
API_HASH = os.environ["API_HASH"]
SESSION_STRING = os.environ["SESSION_STRING"]
RTDB_CRED = os.environ["RTDB_CRED_JSON"]

R2_ACCOUNT_ID_RAW = os.environ["R2_ACCOUNT_ID"].strip()
R2_ACCESS_KEY_ID = os.environ["R2_ACCESS_KEY_ID"].strip()
R2_SECRET_ACCESS_KEY = os.environ["R2_SECRET_ACCESS_KEY"].strip()
R2_BUCKET_NAME = os.environ["R2_BUCKET_NAME"].strip()


def resolve_r2_endpoint(account_or_url: str, override_url: str = "") -> str:
    """Accepts raw R2 Account ID or full S3 API URL (e.g. https://<id>.r2.cloudflarestorage.com/bucket)."""
    raw = (override_url or account_or_url or "").strip()
    if raw.startswith("http://") or raw.startswith("https://"):
        p = urlparse(raw)
        return f"{p.scheme}://{p.netloc}"
    if ".r2.cloudflarestorage.com" in raw:
        host = raw.split("/")[0]
        return f"https://{host}"
    return f"https://{raw}.r2.cloudflarestorage.com"


R2_ENDPOINT_URL = resolve_r2_endpoint(R2_ACCOUNT_ID_RAW, os.environ.get("R2_ENDPOINT_URL", ""))

ACCESS_PIN = os.environ["ACCESS_PIN"]
MASTER_PASS = os.environ["MASTER_PASS"]
SESSION_SECRET = (
    os.environ.get("SESSION_SECRET")
    or hashlib.sha256(f"{ACCESS_PIN}:{API_HASH}".encode()).hexdigest()
)

START_TIME = datetime.now(timezone.utc)
INDEX_HTML_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "index.html")
PAGE_SIZE = 50
# Bounded for Render 512MB RAM free tier (leaves headroom for synce.py too)
MAX_CACHED_CHATS = 25
MAX_CACHE_MSGS_PER_USER = 100
MAX_MSG_INDEX = 15000
MAX_PROFILE_SYNC_CACHE = 3000
RAM_SOFT_LIMIT_MB = 360.0
RAM_HARD_LIMIT_MB = 420.0
MAX_MEDIA_BYTES = 30 * 1024 * 1024  # 30 MB streamed via temp file
MAX_DP_HISTORY = 30
MAX_GALLERY_ITEMS = 200
PROFILE_SYNC_COOLDOWN = 6 * 60 * 60  # 6 hours

# ---------------- Firebase RTDB & R2 init (auto-detects RTDB URL from RTDB_CRED_JSON) ----------------
if os.path.isfile(RTDB_CRED):
    with open(RTDB_CRED, "r", encoding="utf-8") as _f:
        _cred_dict = json.load(_f)
else:
    _cred_dict = json.loads(RTDB_CRED)

cred = credentials.Certificate(_cred_dict)


def resolve_rtdb_url(cred_dict: dict) -> str:
    explicit = (os.environ.get("FIREBASE_DB_URL") or "").strip().rstrip("/")
    if explicit:
        return explicit
    pid = (cred_dict.get("project_id") or "").strip()
    if not pid:
        raise RuntimeError("RTDB_CRED_JSON missing project_id and FIREBASE_DB_URL not set")
    candidates = [
        f"https://{pid}-default-rtdb.firebaseio.com",
        f"https://{pid}-default-rtdb.asia-southeast1.firebasedatabase.app",
        f"https://{pid}-default-rtdb.europe-west1.firebasedatabase.app",
    ]
    for url in candidates:
        try:
            r = requests.get(f"{url}/_probe.json", timeout=4)
            # Locked RTDB returns 401/403 (or 200 if open); non-existent DB returns 404
            if r.status_code in (200, 401, 403):
                return url
        except Exception:
            pass
    return candidates[0]


FIREBASE_DB_URL = resolve_rtdb_url(_cred_dict)
firebase_admin.initialize_app(cred, {"databaseURL": FIREBASE_DB_URL})
DB_MODE = "rtdb"


def get_container_mem_mb() -> float:
    """Reads Linux cgroup container RAM (Render) with /proc/self/status fallback."""
    for cg_path in (
        "/sys/fs/cgroup/memory.current",
        "/sys/fs/cgroup/memory/memory.usage_in_bytes",
    ):
        try:
            with open(cg_path, "r", encoding="utf-8") as f:
                val = int(f.read().strip())
            if val > 0:
                return round(val / (1024 * 1024), 1)
        except Exception:
            pass
    try:
        with open("/proc/self/status", "r", encoding="utf-8") as f:
            for line in f:
                if line.startswith("VmRSS:"):
                    kb = int(line.split()[1])
                    return round(kb / 1024.0, 1)
    except Exception:
        pass
    return 0.0


def enforce_ram_budget(force_check: bool = False):
    """Automatically trims non-essential RAM caches if Render container nears 512MB."""
    ram_mb = get_container_mem_mb()
    if ram_mb <= 0 and not force_check:
        return ram_mb
    if ram_mb >= RAM_HARD_LIMIT_MB:
        with CACHE_LOCK:
            MSGS_CACHE.clear()
            while len(MSG_TO_USER) > 2000:
                MSG_TO_USER.popitem(last=False)
        gc.collect()
        log.warning("RAM guard (%s MB >= %s MB): cleared MSGS_CACHE & ran GC", ram_mb, RAM_HARD_LIMIT_MB)
    elif ram_mb >= RAM_SOFT_LIMIT_MB:
        with CACHE_LOCK:
            while len(MSGS_CACHE) > 10:
                MSGS_CACHE.popitem(last=False)
            while len(MSG_TO_USER) > 5000:
                MSG_TO_USER.popitem(last=False)
        gc.collect()
    return ram_mb


def _norm_ts(val) -> str:
    if val is None:
        return ""
    if hasattr(val, "isoformat"):
        return val.isoformat()
    return str(val)


def _normalize_msg_dict(item: dict) -> dict:
    for f in ("sent_at", "updated_at", "edited_at", "deleted_at"):
        if item.get(f) is not None:
            item[f] = _norm_ts(item.get(f))
    return item


def _sort_msgs(msgs: list) -> list:
    msgs.sort(key=lambda m: (
        m.get("sent_at") or m.get("updated_at") or "",
        int(m.get("message_id") or 0) if str(m.get("message_id") or "").isdigit() else 0,
    ))
    return msgs


def _rtdb_rows(raw) -> list:
    if isinstance(raw, dict):
        return [_normalize_msg_dict(dict(v)) for v in raw.values() if isinstance(v, dict)]
    if isinstance(raw, list):
        return [_normalize_msg_dict(dict(v)) for v in raw if isinstance(v, dict)]
    return []


class RTDBStore:
    """Fast bandwidth-billed Firebase Realtime Database store (/users/{uid}, /messages/{uid}/{mid})."""
    mode = "rtdb"

    def list_all_users(self) -> dict:
        raw = rtdb.reference("users").get()
        rows = {}
        if isinstance(raw, dict):
            items = raw.items()
        elif isinstance(raw, list):
            items = [(str(i), v) for i, v in enumerate(raw) if isinstance(v, dict)]
        else:
            items = []
        for uid, u in items:
            if not isinstance(u, dict):
                continue
            d = dict(u)
            d["id"] = str(uid)
            d["last"] = d.pop("last_message", None)
            d.setdefault("media_locked", False)
            d.setdefault("blocked_media_types", [])
            rows[str(uid)] = d
        return rows

    def get_user(self, uid: str) -> dict:
        u = rtdb.reference(f"users/{uid}").get()
        return dict(u) if isinstance(u, dict) else {}

    def patch_user(self, uid: str, patch: dict):
        rtdb.reference(f"users/{uid}").update(patch)

    def get_message(self, uid: str, mid: int):
        m = rtdb.reference(f"messages/{uid}/{mid}").get()
        return _normalize_msg_dict(dict(m)) if isinstance(m, dict) else None

    def patch_message(self, uid: str, mid: int, data: dict):
        rtdb.reference(f"messages/{uid}/{mid}").update(data)

    def save_message_and_user(self, uid: str, mid: int, msg_data: dict, user_patch: dict):
        rtdb.reference(f"messages/{uid}/{mid}").update(msg_data)
        if user_patch:
            rtdb.reference(f"users/{uid}").update(user_patch)

    def load_recent_messages(self, uid: str, limit: int) -> list:
        ref = rtdb.reference(f"messages/{uid}")
        try:
            raw = ref.order_by_child("sent_at").limit_to_last(limit).get()
        except Exception as e:
            if "Index not defined" in str(e):
                log.warning("RTDB .indexOn 'sent_at' missing — falling back to full node read; publish database.rules.json")
                raw = ref.get()
            else:
                raise
        return _sort_msgs(_rtdb_rows(raw))[-limit:]

    def load_older_messages(self, uid: str, before_iso: str, limit: int) -> list:
        ref = rtdb.reference(f"messages/{uid}")
        try:
            raw = ref.order_by_child("sent_at").end_at(before_iso).limit_to_last(limit + 1).get()
        except Exception as e:
            if "Index not defined" in str(e):
                raw = ref.get()
            else:
                raise
        older = [m for m in _rtdb_rows(raw) if (m.get("sent_at") or "") < before_iso]
        return _sort_msgs(older)[-limit:]

    def load_all_messages(self, uid: str) -> list:
        raw = rtdb.reference(f"messages/{uid}").get()
        return _sort_msgs(_rtdb_rows(raw))

    def get_existing_msg_ids(self, uid: str) -> set:
        with CACHE_LOCK:
            cached = MSGS_CACHE.get(uid)
        ids = {int(m["message_id"]) for m in (cached or []) if m.get("message_id") is not None}
        if not ids:
            for m in self.load_recent_messages(uid, 200):
                if m.get("message_id") is not None:
                    ids.add(int(m["message_id"]))
        return ids

    def find_user_by_msg_id(self, msg_id: int):
        with CACHE_LOCK:
            uids = list(USERS_CACHE.keys())
        for uid in uids:
            if rtdb.reference(f"messages/{uid}/{msg_id}").get() is not None:
                return uid
        return None

    def clear_media_messages(self, uid: str, targets, now_iso: str):
        raw = rtdb.reference(f"messages/{uid}").get()
        if not isinstance(raw, dict):
            return 0, set(), set()
        patch_map = {}
        r2_keys = set()
        affected_ids = set()
        changed = 0
        for key, data in raw.items():
            if not isinstance(data, dict):
                continue
            mk = data.get("media_key")
            mu = data.get("media_url")
            if not (mk or mu):
                continue
            if targets is not None and mk not in targets and mu not in targets:
                continue
            if mk:
                r2_keys.add(mk)
            upd = {
                "media_key": None,
                "media_url": None,
                "media_type": None,
                "media_delete_url": None,
                "updated_at": now_iso,
            }
            for f, v in upd.items():
                patch_map[f"{key}/{f}"] = v
            affected_ids.add(data.get("message_id"))
            changed += 1
        if patch_map:
            rtdb.reference(f"messages/{uid}").update(patch_map)
        return changed, r2_keys, affected_ids


STORE = RTDBStore()

r2_client = boto3.client(
    service_name="s3",
    endpoint_url=R2_ENDPOINT_URL,
    aws_access_key_id=R2_ACCESS_KEY_ID,
    aws_secret_access_key=R2_SECRET_ACCESS_KEY,
    region_name="auto",
    config=BotoConfig(
        signature_version="s3v4",
        s3={"addressing_style": "path"},
        retries={"max_attempts": 3, "mode": "standard"},
        connect_timeout=10,
        read_timeout=60,
    ),
)

# ---------------- Render 512MB Bounded LRU Cache & SSE ----------------
CACHE_LOCK = threading.RLock()
USERS_CACHE = {}                    # str(user_id) -> user dict
USERS_LOADED = False
USERS_LOADED_AT = 0.0
USERS_CACHE_TTL = 120.0  # Picks up newly synced historical accounts without polling loop
MSGS_CACHE = OrderedDict()          # str(user_id) -> list[msg_dict] (LRU capped at MAX_CACHED_CHATS)
MSG_TO_USER = OrderedDict()         # int(msg_id) -> int(user_id) (bounded)
PROFILE_SYNCED_AT = OrderedDict()   # int(user_id) -> unix timestamp (bounded)
SSE_SUBSCRIBERS = set()
SSE_LOCK = threading.Lock()
DB_EXECUTOR = ThreadPoolExecutor(max_workers=3, thread_name_prefix="io")
METRICS = {
    "saved_messages": 0,
    "saved_calls": 0,
    "edits": 0,
    "deletes": 0,
    "failed_jobs": 0,
    "media_locked_skipped": 0,
    "firestore_reads_saved": 0,
}


def remember_msg_user(msg_id: int, user_id: int):
    with CACHE_LOCK:
        MSG_TO_USER[msg_id] = user_id
        MSG_TO_USER.move_to_end(msg_id)
        while len(MSG_TO_USER) > MAX_MSG_INDEX:
            MSG_TO_USER.popitem(last=False)


def lookup_msg_in_cache(user_id: str, msg_id: int):
    with CACHE_LOCK:
        lst = MSGS_CACHE.get(str(user_id))
        if not lst:
            return None
        for m in reversed(lst):
            if m.get("message_id") == msg_id:
                return dict(m)
    return None


def find_user_for_msg_in_cache(msg_id: int):
    with CACHE_LOCK:
        uid = MSG_TO_USER.get(msg_id)
        if uid is not None:
            return uid
        for c_uid, lst in MSGS_CACHE.items():
            for m in lst:
                if m.get("message_id") == msg_id:
                    return int(c_uid) if c_uid.isdigit() else c_uid
    return None


async def run_io_with_retry(fn, *args, retries: int = 4, label: str = "io", **kwargs):
    """Runs blocking Firestore/R2 calls off Telethon loop with exponential backoff retries."""
    delay = 0.5
    for attempt in range(1, retries + 1):
        try:
            return await LOOP.run_in_executor(DB_EXECUTOR, lambda: fn(*args, **kwargs))
        except Exception as e:
            err_s = str(e)
            if "Quota exceeded" in err_s or "ResourceExhausted" in err_s or "429" in err_s:
                log.warning("%s skipped/aborted due to quota limit: %s", label, err_s)
                raise
            if attempt >= retries:
                log.error("%s failed after %s attempts: %s", label, attempt, e)
                raise
            log.warning("%s transient error (attempt %s/%s): %s — retrying in %.1fs", label, attempt, retries, e, delay)
            await asyncio.sleep(delay)
            delay = min(delay * 2.0, 8.0)


def _json_bytes(obj):
    return json.dumps(obj, default=str).encode("utf-8")


def broadcast_sse(event_name: str, payload: dict):
    """Pushes real-time updates straight from Render RAM to open UI tabs (0 Firestore reads)."""
    msg = f"event: {event_name}\ndata: {json.dumps(payload, default=str)}\n\n".encode("utf-8")
    with SSE_LOCK:
        dead = []
        for q in SSE_SUBSCRIBERS:
            try:
                q.put_nowait(msg)
            except queue.Full:
                dead.append(q)
        for q in dead:
            SSE_SUBSCRIBERS.discard(q)


def cache_upsert_user(user_id: str, fields: dict):
    with CACHE_LOCK:
        u = USERS_CACHE.setdefault(user_id, {"id": user_id, "user_id": int(user_id) if user_id.isdigit() else user_id})
        for k, v in fields.items():
            if k == "last_message":
                u["last"] = v
            else:
                u[k] = v
    broadcast_sse("user_update", {"user_id": user_id})


def cache_upsert_message(user_id: str, msg_data: dict):
    sse_payload = dict(msg_data)
    with CACHE_LOCK:
        if user_id in MSGS_CACHE:
            MSGS_CACHE.move_to_end(user_id)
            lst = MSGS_CACHE[user_id]
            mid = msg_data.get("message_id")
            replaced = False
            for i, existing in enumerate(lst):
                if existing.get("message_id") == mid:
                    merged = dict(existing)
                    merged.update(msg_data)
                    lst[i] = merged
                    sse_payload = dict(merged)
                    replaced = True
                    break
            if not replaced:
                lst.append(msg_data)
                lst.sort(key=lambda x: x.get("sent_at") or "")
                if len(lst) > MAX_CACHE_MSGS_PER_USER:
                    del lst[: len(lst) - MAX_CACHE_MSGS_PER_USER]
    broadcast_sse("message_upsert", {"user_id": user_id, "message": sse_payload})


def load_users_cached(force: bool = False):
    global USERS_LOADED, USERS_LOADED_AT
    now = time.time()
    with CACHE_LOCK:
        if USERS_LOADED and not force and (now - USERS_LOADED_AT) < USERS_CACHE_TTL:
            return [dict(u) for u in USERS_CACHE.values()]

    fetched = STORE.list_all_users()

    with CACHE_LOCK:
        for uid, u in fetched.items():
            prev = USERS_CACHE.get(uid)
            if prev and prev.get("last") and u.get("last"):
                if (prev["last"].get("sent_at") or "") > (u["last"].get("sent_at") or ""):
                    u["last"] = prev["last"]
        USERS_CACHE.clear()
        USERS_CACHE.update(fetched)
        USERS_LOADED = True
        USERS_LOADED_AT = time.time()
        return [dict(u) for u in USERS_CACHE.values()]


def load_initial_messages_cached(user_id: str):
    with CACHE_LOCK:
        if user_id in MSGS_CACHE:
            MSGS_CACHE.move_to_end(user_id)
            return [dict(m) for m in MSGS_CACHE[user_id]]

    msgs = STORE.load_recent_messages(user_id, PAGE_SIZE)

    with CACHE_LOCK:
        MSGS_CACHE[user_id] = msgs
        MSGS_CACHE.move_to_end(user_id)
        while len(MSGS_CACHE) > MAX_CACHED_CHATS:
            MSGS_CACHE.popitem(last=False)
        return [dict(m) for m in msgs]


# ---------------- Signed Session Cookie Auth ----------------
COOKIE_NAME = "archive_session"


def make_session_token() -> str:
    exp = int(time.time()) + 30 * 24 * 60 * 60
    payload = f"auth:{exp}"
    sig = hmac.new(SESSION_SECRET.encode(), payload.encode(), hashlib.sha256).hexdigest()
    return f"{payload}:{sig}"


def verify_session_token(token: str) -> bool:
    if not token:
        return False
    parts = token.split(":")
    if len(parts) != 3 or parts[0] != "auth":
        return False
    try:
        exp = int(parts[1])
    except ValueError:
        return False
    if exp < int(time.time()):
        return False
    payload = f"{parts[0]}:{parts[1]}"
    expected = hmac.new(SESSION_SECRET.encode(), payload.encode(), hashlib.sha256).hexdigest()
    return hmac.compare_digest(expected, parts[2])


def is_authenticated_request(handler: BaseHTTPRequestHandler) -> bool:
    raw_cookie = handler.headers.get("Cookie", "")
    if not raw_cookie:
        return False
    c = SimpleCookie()
    try:
        c.load(raw_cookie)
    except Exception:
        return False
    morsel = c.get(COOKIE_NAME)
    return verify_session_token(morsel.value if morsel else "")


# ---------------- R2 Helpers ----------------
def upload_file_to_r2(local_path: str, r2_key: str, content_type: str) -> bool:
    try:
        r2_client.upload_file(
            Filename=local_path,
            Bucket=R2_BUCKET_NAME,
            Key=r2_key,
            ExtraArgs={"ContentType": content_type},
        )
        return True
    except Exception as e:
        log.error("R2 upload failed (%s): %s", r2_key, e)
        return False


def upload_bytes_to_r2(data_bytes: bytes, r2_key: str, content_type: str) -> bool:
    try:
        r2_client.put_object(
            Bucket=R2_BUCKET_NAME,
            Key=r2_key,
            Body=data_bytes,
            ContentType=content_type,
        )
        return True
    except Exception as e:
        log.error("R2 bytes upload failed (%s): %s", r2_key, e)
        return False


def delete_r2_keys(keys):
    for k in keys:
        if not k or not (k.startswith("media/") or k.startswith("dp/")):
            continue
        try:
            r2_client.delete_object(Bucket=R2_BUCKET_NAME, Key=k)
        except Exception as e:
            log.warning("R2 delete failed (%s): %s", k, e)


def generate_r2_presigned_url(r2_key: str, expires_in: int = 300) -> str:
    return r2_client.generate_presigned_url(
        "get_object",
        Params={"Bucket": R2_BUCKET_NAME, "Key": r2_key},
        ExpiresIn=expires_in,
    )


def clear_user_media(user_id: str, targets=None) -> int:
    """Removes media refs from active DB + deletes R2 objects + refreshes Render cache."""
    now_iso = datetime.now(timezone.utc).isoformat()
    changed, r2_keys_to_delete, affected_ids = STORE.clear_media_messages(user_id, targets, now_iso)

    udoc = STORE.get_user(user_id)
    gallery = udoc.get("media_gallery", [])
    if targets is None:
        for g in gallery:
            if g.get("key"):
                r2_keys_to_delete.add(g["key"])
        new_gallery = []
    else:
        new_gallery = []
        for g in gallery:
            if g.get("key") in targets or g.get("url") in targets:
                if g.get("key"):
                    r2_keys_to_delete.add(g["key"])
            else:
                new_gallery.append(g)

    user_update = {"media_gallery": new_gallery}
    last = udoc.get("last_message")
    if last and (
        targets is None
        or last.get("media_key") in targets
        or last.get("media_url") in targets
    ):
        last["media_key"] = None
        last["media_url"] = None
        last["media_type"] = None
        user_update["last_message"] = last

    STORE.patch_user(user_id, user_update)
    delete_r2_keys(r2_keys_to_delete)

    with CACHE_LOCK:
        if user_id in MSGS_CACHE:
            for m in MSGS_CACHE[user_id]:
                if m.get("message_id") in affected_ids:
                    m["media_key"] = None
                    m["media_url"] = None
                    m["media_type"] = None
                    m["updated_at"] = now_iso
        if user_id in USERS_CACHE:
            USERS_CACHE[user_id]["media_gallery"] = new_gallery
            if "last_message" in user_update:
                USERS_CACHE[user_id]["last"] = user_update["last_message"]
    broadcast_sse("media_cleared", {"user_id": user_id})
    return changed


# ---------------- Per-User Offline Backup ZIP Generator ----------------
def build_user_backup_zip(user_id: str) -> bytes:
    with CACHE_LOCK:
        cached_u = USERS_CACHE.get(user_id)
    if cached_u:
        user_data = dict(cached_u)
        METRICS["firestore_reads_saved"] += 1
    else:
        user_data = STORE.get_user(user_id) or {"id": user_id}
    user_data["id"] = user_id

    messages = STORE.load_all_messages(user_id)

    date_span = ""
    if messages:
        first_dt = (messages[0].get("sent_at") or "")[:10]
        last_dt = (messages[-1].get("sent_at") or "")[:10]
        if first_dt or last_dt:
            date_span = f"{first_dt} → {last_dt}"

    export_payload = {
        "exported_at": datetime.now(timezone.utc).isoformat(),
        "user": user_data,
        "total_messages": len(messages),
        "date_span": date_span,
        "messages": messages,
    }

    display_name = " ".join(
        filter(None, [user_data.get("first_name"), user_data.get("last_name")])
    ) or user_data.get("username") or user_id

    safe_display_name = html_escape.escape(str(display_name))
    safe_username = html_escape.escape(str(user_data.get("username") or "-"))
    safe_phone = html_escape.escape(str(user_data.get("phone") or "-"))
    safe_json_embed = json.dumps(export_payload, ensure_ascii=False, default=str).replace("</", "<\\/")

    offline_html = f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8" />
<meta name="viewport" content="width=device-width, initial-scale=1.0" />
<title>Offline Backup — {safe_display_name}</title>
<style>
  body {{ margin:0; padding:24px 8%; background:#0a0e0a; color:#c9f5d1; font-family:ui-monospace,Consolas,monospace; }}
  .hdr {{ border-bottom:1px solid #1d2e1d; padding-bottom:14px; margin-bottom:18px; position:sticky; top:0; background:#0a0e0a; z-index:5; }}
  .hdr h1 {{ margin:0 0 6px; color:#33ff66; font-size:18px; }}
  .hdr .meta {{ color:#4d7a58; font-size:12px; margin-bottom:10px; }}
  #filter-bar {{ display:flex; gap:8px; flex-wrap:wrap; }}
  #q {{ flex:1; min-width:180px; padding:7px 10px; background:#0d130d; border:1px solid #1d2e1d; color:#33ff66; font-family:inherit; font-size:12px; outline:none; }}
  #count-note {{ font-size:11.5px; color:#4d7a58; align-self:center; }}
  .day {{ text-align:center; color:#4d7a58; font-size:11px; margin:16px 0 8px; }}
  .row {{ display:flex; margin-bottom:8px; }}
  .row.out {{ justify-content:flex-end; }}
  .row.call {{ justify-content:center; }}
  .bubble {{ max-width:70%; padding:8px 12px; border:1px solid #1d2e1d; border-radius:3px; background:#10240f; font-size:13.5px; line-height:1.45; white-space:pre-wrap; word-break:break-word; }}
  .row.in .bubble {{ background:#2a1414; border-left:3px solid #ff5c5c; }}
  .row.out .bubble {{ border-right:3px solid #33ff66; }}
  .row.call .bubble {{ background:#111927; border-color:#2b4162; color:#7dd3fc; font-size:12px; }}
  .time {{ font-size:10.5px; color:#4d7a58; margin-top:4px; text-align:right; }}
  .tag {{ font-size:10px; color:#f59e0b; margin-top:3px; }}
  .media-ref {{ font-size:11px; color:#38bdf8; margin-bottom:4px; }}
</style>
</head>
<body>
  <div class="hdr">
    <h1>📦 Offline Chat Backup: {safe_display_name}</h1>
    <div class="meta">User ID: {html_escape.escape(str(user_id))} | Username: @{safe_username} | Phone: {safe_phone} | Total Events: {len(messages)} | Range: {html_escape.escape(date_span or '-')} | Exported: {export_payload['exported_at']}</div>
    <div id="filter-bar">
      <input type="text" id="q" placeholder="search messages in backup...">
      <span id="count-note">{len(messages)} events</span>
    </div>
  </div>
  <div id="timeline"></div>
  <script>
    const DATA = {safe_json_embed};
    const box = document.getElementById("timeline");
    const qInput = document.getElementById("q");
    const countNote = document.getElementById("count-note");
    function render(filterText) {{
      const q = (filterText || "").toLowerCase();
      const frag = document.createDocumentFragment();
      let shown = 0, lastDay = "";
      DATA.messages.forEach(m => {{
        const txt = (m.text || "").toLowerCase();
        if (q && !txt.includes(q)) return;
        shown++;
        const day = (m.sent_at || "").slice(0, 10);
        if (day && day !== lastDay) {{
          const dd = document.createElement("div");
          dd.className = "day";
          dd.textContent = "── " + day + " ──";
          frag.appendChild(dd);
          lastDay = day;
        }}
        const row = document.createElement("div");
        const isCall = m.kind === "call";
        row.className = "row " + (isCall ? "call" : (m.direction === "outgoing" ? "out" : "in"));
        const b = document.createElement("div");
        b.className = "bubble";
        if (m.media_key || m.media_url) {{
          const mr = document.createElement("div");
          mr.className = "media-ref";
          mr.textContent = "[" + (m.media_type || "media") + "] " + (m.media_key || m.media_url);
          b.appendChild(mr);
        }}
        if (m.text) {{
          const t = document.createElement("div");
          t.textContent = m.text;
          b.appendChild(t);
        }}
        if (m.deleted) {{
          const d = document.createElement("div");
          d.className = "tag";
          d.textContent = "deleted at " + (m.deleted_at || "");
          b.appendChild(d);
        }}
        const tm = document.createElement("div");
        tm.className = "time";
        tm.textContent = (m.sent_at || "") + (m.edited_at ? " (edited)" : "");
        b.appendChild(tm);
        row.appendChild(b);
        frag.appendChild(row);
      }});
      box.innerHTML = "";
      box.appendChild(frag);
      countNote.textContent = shown + " / " + DATA.messages.length + " events";
    }}
    render("");
    let tmr = null;
    qInput.addEventListener("input", () => {{
      clearTimeout(tmr);
      tmr = setTimeout(() => render(qInput.value), 160);
    }});
  </script>
</body>
</html>"""

    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("chat_history.json", json.dumps(export_payload, ensure_ascii=False, indent=2, default=str))
        zf.writestr("chat_viewer.html", offline_html)
    data_out = buf.getvalue()
    if len(messages) > 500:
        gc.collect()
    return data_out


# ---------------- HTTP Server (/status, /api/auth/*, /api/events, /api/*) ----------------
class StatusHandler(BaseHTTPRequestHandler):
    def _send_json(self, obj, status=200, extra_headers=None):
        body = _json_bytes(obj)
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        if extra_headers:
            for k, v in extra_headers.items():
                self.send_header(k, v)
        self.end_headers()
        self.wfile.write(body)

    def _require_auth(self) -> bool:
        if is_authenticated_request(self):
            return True
        self._send_json({"error": "unauthorized"}, status=401)
        return False

    def do_HEAD(self):
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()

    def do_GET(self):
        parsed = urlparse(self.path)
        path = parsed.path

        if path in ("/status", "/healthz"):
            uptime = datetime.now(timezone.utc) - START_TIME
            qsize = INGEST_QUEUE.qsize() if INGEST_QUEUE is not None else 0
            self._send_json(
                {
                    "status": "running",
                    "db_mode": DB_MODE,
                    "started_at": START_TIME.isoformat(),
                    "uptime_seconds": int(uptime.total_seconds()),
                    "ram_mb": get_container_mem_mb(),
                    "cached_users": len(USERS_CACHE),
                    "cached_chats": len(MSGS_CACHE),
                    "queue_pending": qsize,
                    "metrics": dict(METRICS),
                }
            )
            return

        if path in ("/", "/index", "/index.html"):
            try:
                with open(INDEX_HTML_PATH, "r", encoding="utf-8") as f:
                    html = f.read()
                self.send_response(200)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.send_header("Cache-Control", "no-store, no-cache, must-revalidate")
                self.end_headers()
                self.wfile.write(html.encode("utf-8"))
            except FileNotFoundError:
                self.send_response(500)
                self.end_headers()
                self.wfile.write(b"index.html not found next to archiver.py")
            return

        if path == "/api/auth/check":
            self._send_json({
                "authenticated": is_authenticated_request(self),
                "pin_length": len(ACCESS_PIN),
            })
            return

        if path == "/api/events":
            if not self._require_auth():
                return
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Cache-Control", "no-cache")
            self.send_header("Connection", "keep-alive")
            self.end_headers()
            q = queue.Queue(maxsize=200)
            with SSE_LOCK:
                SSE_SUBSCRIBERS.add(q)
            try:
                self.wfile.write(b": connected\n\n")
                self.wfile.flush()
                while True:
                    try:
                        chunk = q.get(timeout=20)
                        self.wfile.write(chunk)
                        self.wfile.flush()
                    except queue.Empty:
                        self.wfile.write(b": ping\n\n")
                        self.wfile.flush()
            except Exception:
                pass
            finally:
                with SSE_LOCK:
                    SSE_SUBSCRIBERS.discard(q)
            return

        if path == "/api/users":
            if not self._require_auth():
                return
            try:
                self._send_json(load_users_cached())
            except Exception as e:
                log.error("/api/users failed:\n%s", traceback.format_exc())
                self._send_json({"error": str(e)}, status=500)
            return

        if path == "/api/messages":
            if not self._require_auth():
                return
            qs = parse_qs(parsed.query)
            user_id = (qs.get("user_id") or [None])[0]
            after = (qs.get("after") or [None])[0]
            before = (qs.get("before") or [None])[0]
            if not user_id:
                self._send_json({"error": "user_id is required"}, status=400)
                return
            try:
                if before:
                    msgs = STORE.load_older_messages(user_id, before, PAGE_SIZE)
                    self._send_json(msgs)
                    return

                if after:
                    # Serve incremental updates from Render RAM cache (0 Firestore reads)
                    with CACHE_LOCK:
                        cached = MSGS_CACHE.get(user_id, [])
                        msgs = [dict(m) for m in cached if (m.get("updated_at") or "") > after]
                    self._send_json(msgs)
                    return

                # Initial open: load once from Firestore into RAM, subsequent opens use RAM
                self._send_json(load_initial_messages_cached(user_id))
            except Exception as e:
                log.error("/api/messages failed:\n%s", traceback.format_exc())
                self._send_json({"error": str(e)}, status=500)
            return

        if path == "/api/media/file":
            if not self._require_auth():
                return
            qs = parse_qs(parsed.query)
            r2_key = (qs.get("key") or [""])[0]
            if not (r2_key.startswith("media/") or r2_key.startswith("dp/")) or ".." in r2_key:
                self._send_json({"error": "invalid media key"}, status=400)
                return
            try:
                presigned = generate_r2_presigned_url(r2_key, expires_in=300)
                self.send_response(302)
                self.send_header("Location", presigned)
                self.send_header("Cache-Control", "private, max-age=240")
                self.end_headers()
            except Exception as e:
                log.error("/api/media/file failed: %s", e)
                self._send_json({"error": str(e)}, status=500)
            return

        self.send_response(404)
        self.end_headers()

    def do_POST(self):
        parsed = urlparse(self.path)
        path = parsed.path
        try:
            length = int(self.headers.get("Content-Length", 0))
            body = json.loads(self.rfile.read(length) or b"{}")
        except Exception:
            self._send_json({"error": "invalid JSON body"}, status=400)
            return

        if path == "/api/auth/login":
            pin = str(body.get("pin") or "")
            if not hmac.compare_digest(pin, ACCESS_PIN):
                self._send_json({"error": "incorrect pin"}, status=401)
                return
            token = make_session_token()
            self._send_json(
                {"success": True},
                extra_headers={
                    "Set-Cookie": f"{COOKIE_NAME}={token}; Path=/; HttpOnly; SameSite=Lax; Max-Age=2592000"
                },
            )
            return

        if path == "/api/auth/logout":
            self._send_json(
                {"success": True},
                extra_headers={"Set-Cookie": f"{COOKIE_NAME}=; Path=/; HttpOnly; SameSite=Lax; Max-Age=0"},
            )
            return

        if not self._require_auth():
            return

        if path == "/api/media/delete":
            user_id = body.get("user_id")
            targets = body.get("targets") or body.get("urls") or []
            delete_all = bool(body.get("all"))
            if not user_id or not (delete_all or targets):
                self._send_json({"error": "user_id and (all or targets) are required"}, status=400)
                return
            try:
                changed = clear_user_media(str(user_id), None if delete_all else set(targets))
                self._send_json({"success": True, "cleared_messages": changed})
            except Exception as e:
                log.error("/api/media/delete failed:\n%s", traceback.format_exc())
                self._send_json({"error": str(e)}, status=500)
            return

        if path == "/api/backup/user":
            user_id = str(body.get("user_id") or "").strip()
            master_pass = str(body.get("master_pass") or "")
            if not user_id:
                self._send_json({"error": "user_id is required"}, status=400)
                return
            if not hmac.compare_digest(master_pass, MASTER_PASS):
                self._send_json({"error": "invalid master password"}, status=403)
                return
            try:
                zip_bytes = build_user_backup_zip(user_id)
                date_tag = datetime.now(timezone.utc).strftime("%Y%m%d")
                fname = f"backup_{user_id}_{date_tag}.zip"
                self.send_response(200)
                self.send_header("Content-Type", "application/zip")
                self.send_header("Content-Disposition", f'attachment; filename="{fname}"')
                self.send_header("Content-Length", str(len(zip_bytes)))
                self.end_headers()
                self.wfile.write(zip_bytes)
            except Exception as e:
                err_msg = str(e)
                log.error("/api/backup/user failed:\n%s", traceback.format_exc())
                if "Quota exceeded" in err_msg or "ResourceExhausted" in err_msg or "429" in err_msg:
                    self._send_json(
                        {"error": "Firestore daily read quota exceeded (resets ~1:30 PM IST). Please retry after reset."},
                        status=429,
                    )
                else:
                    self._send_json({"error": err_msg}, status=500)
            return

        if path == "/api/user/media-lock":
            user_id = str(body.get("user_id") or "").strip()
            if not user_id:
                self._send_json({"error": "user_id is required"}, status=400)
                return
            now_iso = datetime.now(timezone.utc).isoformat()
            patch = {"media_locked_at": now_iso}
            if "locked" in body:
                patch["media_locked"] = bool(body.get("locked"))
            if "blocked_types" in body and isinstance(body.get("blocked_types"), list):
                patch["blocked_media_types"] = sorted(
                    {t for t in body.get("blocked_types") if t in ALLOWED_MEDIA_FILTER_TYPES}
                )
            if len(patch) == 1:
                self._send_json({"error": "locked or blocked_types required"}, status=400)
                return
            try:
                STORE.patch_user(user_id, patch)
                cache_upsert_user(user_id, patch)
                with CACHE_LOCK:
                    u = USERS_CACHE.get(user_id, {})
                self._send_json({
                    "success": True,
                    "user_id": user_id,
                    "media_locked": bool(u.get("media_locked", patch.get("media_locked", False))),
                    "blocked_media_types": list(u.get("blocked_media_types", patch.get("blocked_media_types", []))),
                })
            except Exception as e:
                log.error("/api/user/media-lock failed:\n%s", traceback.format_exc())
                self._send_json({"error": str(e)}, status=500)
            return

        self.send_response(404)
        self.end_headers()

    def log_message(self, format, *args):
        pass


class RenderHTTPServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True


def run_status_server():
    port = int(os.environ.get("PORT", 10000))
    server = RenderHTTPServer(("0.0.0.0", port), StatusHandler)
    log.info("Web server listening on port %s (/status, /healthz, /index, /api/*, SSE /api/events)", port)
    server.serve_forever()


threading.Thread(target=run_status_server, daemon=True).start()

# ---------------- Telethon Client, Concurrency & Media Classifiers ----------------
client = TelegramClient(StringSession(SESSION_STRING), API_ID, API_HASH)
MEDIA_SEM = None
INGEST_QUEUE = None


def detect_media_meta(msg):
    """Returns (media_type, ext, content_type) for photos, videos, GIFs, stickers, voice/audio, docs."""
    if msg.photo:
        return "photo", ".jpg", "image/jpeg"

    doc = getattr(msg, "document", None)
    if doc:
        mime = (getattr(doc, "mime_type", None) or "application/octet-stream").lower()
        attrs = getattr(doc, "attributes", []) or []
        is_anim = any(isinstance(a, DocumentAttributeAnimated) for a in attrs)
        is_sticker = any(isinstance(a, DocumentAttributeSticker) for a in attrs)
        is_video = any(isinstance(a, DocumentAttributeVideo) for a in attrs)
        audio_attr = next((a for a in attrs if isinstance(a, DocumentAttributeAudio)), None)
        fname_attr = next((a for a in attrs if isinstance(a, DocumentAttributeFilename)), None)

        if is_sticker:
            if "tgsticker" in mime or (fname_attr and fname_attr.file_name.endswith(".tgs")):
                return "sticker_tgs", ".tgs", "application/x-tgsticker"
            if "webm" in mime or is_video:
                return "sticker_video", ".webm", "video/webm"
            return "sticker", ".webp", "image/webp"

        if is_anim:
            if "gif" in mime:
                return "gif", ".gif", "image/gif"
            return "gif", ".mp4", "video/mp4"

        if is_video or mime.startswith("video/"):
            ext = mimetypes.guess_extension(mime) or ".mp4"
            return "video", ext, mime

        if audio_attr or mime.startswith("audio/"):
            ext = ".ogg" if "ogg" in mime else (mimetypes.guess_extension(mime) or ".mp3")
            return "audio", ext, mime

        if mime.startswith("image/"):
            ext = mimetypes.guess_extension(mime) or ".jpg"
            return "photo", ext, mime

        ext = ""
        if fname_attr and "." in fname_attr.file_name:
            ext = "." + fname_attr.file_name.rsplit(".", 1)[-1].lower()
        elif mimetypes.guess_extension(mime):
            ext = mimetypes.guess_extension(mime)
        return "document", ext or ".bin", mime

    return None, None, None


async def upload_msg_media_to_r2(msg, user_id: int):
    """Downloads regular chat media to a temp disk file (<=30MB) and uploads privately to R2."""
    # Respect Telegram ephemeral/view-once timers (do not bypass TTL-protected media)
    if getattr(msg, "ttl_period", None):
        return None, "ephemeral_skipped"

    media_type, ext, content_type = detect_media_meta(msg)
    if not media_type:
        return None, None

    size = getattr(getattr(msg, "file", None), "size", None)
    if size and size > MAX_MEDIA_BYTES:
        log.warning("Skipping media download: %s bytes exceeds %s limit", size, MAX_MEDIA_BYTES)
        return None, f"{media_type}_too_large"

    async def _do_transfer():
        tmp_path = None
        try:
            fd, tmp_path = tempfile.mkstemp(suffix=ext)
            os.close(fd)
            downloaded = await client.download_media(msg, file=tmp_path)
            if not downloaded or not os.path.exists(tmp_path) or os.path.getsize(tmp_path) == 0:
                return None, None
            if os.path.getsize(tmp_path) > MAX_MEDIA_BYTES:
                log.warning("Downloaded file exceeded 30MB limit, skipping R2 upload")
                return None, f"{media_type}_too_large"

            r2_key = f"media/{user_id}/{msg.id}{ext}"
            ok = await run_io_with_retry(upload_file_to_r2, tmp_path, r2_key, content_type, label="r2_upload")
            return (r2_key, media_type) if ok else (None, None)
        except FloodWaitError as fw:
            log.warning("Telegram FloodWait on media download (%ss)", fw.seconds)
            await asyncio.sleep(min(fw.seconds + 1, 60))
            return None, None
        except Exception as e:
            log.error("media download/upload failed: %s", e)
            return None, None
        finally:
            if tmp_path and os.path.exists(tmp_path):
                try:
                    os.remove(tmp_path)
                except Exception:
                    pass

    if MEDIA_SEM is not None:
        async with MEDIA_SEM:
            return await _do_transfer()
    return await _do_transfer()


async def sync_user_profile(user: User, force: bool = False):
    """Refreshes username/name/phone/bio/dp_history for this user in Firestore + R2 + RAM cache."""
    now = time.time()
    last_synced = PROFILE_SYNCED_AT.get(user.id, 0)
    if not force and (now - last_synced) < PROFILE_SYNC_COOLDOWN:
        return
    with CACHE_LOCK:
        PROFILE_SYNCED_AT[user.id] = now
        PROFILE_SYNCED_AT.move_to_end(user.id)
        while len(PROFILE_SYNCED_AT) > MAX_PROFILE_SYNC_CACHE:
            PROFILE_SYNCED_AT.popitem(last=False)

    bio = None
    try:
        full = await client(GetFullUserRequest(user.id))
        bio = full.full_user.about
    except FloodWaitError as fw:
        log.warning("FloodWait on GetFullUserRequest (%ss)", fw.seconds)
        await asyncio.sleep(min(fw.seconds + 1, 30))
    except Exception as e:
        log.warning("could not fetch full user info: %s", e)

    current_photo_id = str(user.photo.photo_id) if user.photo else None
    uid_str = str(user.id)

    with CACHE_LOCK:
        cached_u = USERS_CACHE.get(uid_str)
    if cached_u and ("dp_photo_id" in cached_u or "dp_history" in cached_u):
        existing = dict(cached_u)
        METRICS["firestore_reads_saved"] += 1
    else:
        try:
            existing = await run_io_with_retry(lambda: STORE.get_user(uid_str), label="db_user_get")
        except Exception as e:
            log.warning("sync_user_profile read skipped (%s)", e)
            return

    stored_photo_id = existing.get("dp_photo_id")
    photo_changed = bool(current_photo_id and current_photo_id != stored_photo_id)

    # Skip unnecessary Firestore write if metadata + photo didn't change
    if (
        not photo_changed
        and existing
        and existing.get("username") == user.username
        and existing.get("first_name") == user.first_name
        and existing.get("last_name") == user.last_name
        and existing.get("phone") == user.phone
        and existing.get("bio") == bio
    ):
        return

    update = {
        "user_id": user.id,
        "username": user.username,
        "first_name": user.first_name,
        "last_name": user.last_name,
        "phone": user.phone,
        "bio": bio,
        "profile_updated_at": datetime.now(timezone.utc).isoformat(),
    }

    if photo_changed:
        dp_key = None
        try:
            photo_bytes = await client.download_profile_photo(user, file=bytes)
            if photo_bytes:
                candidate_key = f"dp/{user.id}/{current_photo_id}.jpg"
                ok = await run_io_with_retry(upload_bytes_to_r2, photo_bytes, candidate_key, "image/jpeg", label="r2_dp_upload")
                if ok:
                    dp_key = candidate_key
        except Exception as e:
            log.warning("dp download failed: %s", e)

        if dp_key:
            dp_history = list(existing.get("dp_history", []))
            old_dp_key = existing.get("dp_key")
            old_dp_url = existing.get("dp_url")
            if old_dp_key or old_dp_url:
                dp_history.append({
                    "key": old_dp_key,
                    "url": old_dp_url,
                    "changed_at": datetime.now(timezone.utc).isoformat(),
                })
                dp_history = dp_history[-MAX_DP_HISTORY:]
            update["dp_key"] = dp_key
            update["dp_url"] = None
            update["dp_photo_id"] = current_photo_id
            update["dp_history"] = dp_history

    await run_io_with_retry(lambda: STORE.patch_user(uid_str, update), label="db_profile_set")
    cache_upsert_user(uid_str, update)


def format_duration(seconds: int) -> str:
    if not seconds or seconds <= 0:
        return "0s"
    m, s = divmod(int(seconds), 60)
    h, m = divmod(m, 60)
    if h:
        return f"{h}h {m}m {s}s"
    if m:
        return f"{m}m {s}s"
    return f"{s}s"


async def save_call_event(msg: MessageService, peer: User):
    action = msg.action
    user_id = peer.id
    remember_msg_user(msg.id, user_id)

    is_video = bool(getattr(action, "video", False))
    duration = int(getattr(action, "duration", 0) or 0)
    reason = getattr(action, "reason", None)
    direction = "outgoing" if msg.out else "incoming"

    if isinstance(reason, PhoneCallDiscardReasonMissed):
        call_status = "missed"
    elif isinstance(reason, PhoneCallDiscardReasonBusy):
        call_status = "busy"
    elif isinstance(reason, PhoneCallDiscardReasonDisconnect):
        call_status = "completed" if duration > 0 else "disconnected"
    elif isinstance(reason, PhoneCallDiscardReasonHangup):
        call_status = "completed" if duration > 0 else "declined"
    else:
        call_status = "completed" if duration > 0 else "ended"

    icon = "📹" if is_video else "📞"
    kind_label = "Video Call" if is_video else "Audio Call"
    dir_label = "Outgoing" if direction == "outgoing" else "Incoming"
    if call_status == "missed":
        summary_text = f"📵 Missed {kind_label} ({dir_label})"
    elif duration > 0:
        summary_text = f"{icon} {dir_label} {kind_label} • {format_duration(duration)}"
    else:
        summary_text = f"{icon} {dir_label} {kind_label} ({call_status})"

    now_iso = datetime.now(timezone.utc).isoformat()
    sent_iso = msg.date.isoformat() if msg.date else now_iso

    data = {
        "message_id": msg.id,
        "kind": "call",
        "call_type": "video" if is_video else "audio",
        "call_status": call_status,
        "call_duration": duration,
        "text": summary_text,
        "media_key": None,
        "media_url": None,
        "media_type": None,
        "sent_at": sent_iso,
        "edited_at": None,
        "deleted": False,
        "deleted_at": None,
        "direction": direction,
        "updated_at": now_iso,
    }

    last_msg = {
        "text": summary_text,
        "media_key": None,
        "media_url": None,
        "media_type": None,
        "kind": "call",
        "sent_at": sent_iso,
        "deleted": False,
    }
    user_patch = {"last_message": last_msg}

    await run_io_with_retry(
        lambda: STORE.save_message_and_user(str(user_id), msg.id, data, user_patch),
        label="db_save_call",
    )
    METRICS["saved_calls"] += 1

    cache_upsert_message(str(user_id), data)
    cache_upsert_user(str(user_id), user_patch)
    await sync_user_profile(peer)


ALLOWED_MEDIA_FILTER_TYPES = {"photo", "sticker", "gif", "video", "audio", "document"}


def normalize_media_category(raw_type: str) -> str:
    if not raw_type:
        return ""
    if raw_type in ("sticker", "sticker_video", "sticker_tgs"):
        return "sticker"
    return raw_type


async def get_user_media_rules(user_id: str):
    """Checks RAM cache first (0 reads) for media_locked & blocked_media_types."""
    uid = str(user_id)
    with CACHE_LOCK:
        cached = USERS_CACHE.get(uid)
        if cached is not None and ("media_locked" in cached or "blocked_media_types" in cached):
            METRICS["firestore_reads_saved"] += 1
            return bool(cached.get("media_locked", False)), set(cached.get("blocked_media_types") or [])
    try:
        data = await run_io_with_retry(lambda: STORE.get_user(uid), label="db_lock_check")
        locked = bool(data.get("media_locked", False))
        blocked = [t for t in (data.get("blocked_media_types") or []) if t in ALLOWED_MEDIA_FILTER_TYPES]
        with CACHE_LOCK:
            u = USERS_CACHE.setdefault(uid, {"id": uid, "user_id": int(uid) if uid.isdigit() else uid})
            for k, v in data.items():
                if k == "last_message":
                    u["last"] = v
                else:
                    u[k] = v
            u["media_locked"] = locked
            u["blocked_media_types"] = blocked
        return locked, set(blocked)
    except Exception as e:
        log.warning("media_locked check failed (default unlocked): %s", e)
        return False, set()


async def save_message(event, peer: User):
    user_id = peer.id
    msg = event.message
    remember_msg_user(msg.id, user_id)

    media_key = None
    media_type = None
    if msg.media:
        locked, blocked_types = await get_user_media_rules(str(user_id))
        if locked:
            media_type = "media_locked_skipped"
            METRICS["media_locked_skipped"] += 1
        else:
            detected_type, _, _ = detect_media_meta(msg)
            cat = normalize_media_category(detected_type)
            if cat and cat in blocked_types:
                media_type = f"{cat}_filtered_skipped"
                METRICS["media_locked_skipped"] += 1
            else:
                media_key, media_type = await upload_msg_media_to_r2(msg, user_id)

    now_iso = datetime.now(timezone.utc).isoformat()
    text = msg.raw_text or ""
    if media_type == "media_locked_skipped" and not text:
        text = "[media locked — skipped]"
    elif media_type and media_type.endswith("_filtered_skipped") and not text:
        cat_label = media_type.replace("_filtered_skipped", "")
        text = f"[{cat_label} ignored — skipped]"
    elif media_type == "ephemeral_skipped" and not text:
        text = "[view-once / timer media — not archived]"
    elif media_type and media_type.endswith("_too_large") and not text:
        text = f"[{media_type.replace('_too_large', '')} >30MB — skipped]"

    reply_to_id = msg.reply_to_msg_id
    reply_preview = None
    if reply_to_id:
        cached_ref = lookup_msg_in_cache(str(user_id), reply_to_id)
        if cached_ref:
            METRICS["firestore_reads_saved"] += 1
            reply_preview = {
                "text": cached_ref.get("text", ""),
                "media_key": cached_ref.get("media_key"),
                "media_url": cached_ref.get("media_url"),
                "media_type": cached_ref.get("media_type"),
                "direction": cached_ref.get("direction"),
            }
        else:
            try:
                ref = await run_io_with_retry(
                    lambda: STORE.get_message(str(user_id), reply_to_id),
                    label="db_reply_get",
                )
                if ref:
                    reply_preview = {
                        "text": ref.get("text", ""),
                        "media_key": ref.get("media_key"),
                        "media_url": ref.get("media_url"),
                        "media_type": ref.get("media_type"),
                        "direction": ref.get("direction"),
                    }
            except Exception as e:
                log.warning("could not fetch reply preview: %s", e)

    sent_iso = msg.date.isoformat() if msg.date else now_iso
    data = {
        "message_id": msg.id,
        "kind": "message",
        "text": text,
        "media_key": media_key,
        "media_url": None,
        "media_type": media_type,
        "sent_at": sent_iso,
        "edited_at": None,
        "deleted": False,
        "deleted_at": None,
        "direction": "outgoing" if msg.out else "incoming",
        "updated_at": now_iso,
        "reply_to_id": reply_to_id,
        "reply_preview": reply_preview,
    }

    last_msg = {
        "text": text,
        "media_key": media_key,
        "media_url": None,
        "media_type": media_type,
        "kind": "message",
        "sent_at": sent_iso,
        "deleted": False,
    }
    user_patch = {"last_message": last_msg}
    with CACHE_LOCK:
        cached_u = USERS_CACHE.get(str(user_id))

    if media_key:
        try:
            if cached_u and "media_gallery" in cached_u:
                gallery = list(cached_u.get("media_gallery") or [])
                METRICS["firestore_reads_saved"] += 1
            else:
                existing = await run_io_with_retry(
                    lambda: STORE.get_user(str(user_id)),
                    label="db_gallery_get",
                )
                gallery = list(existing.get("media_gallery", []))
            if not any(g.get("message_id") == msg.id for g in gallery):
                gallery.append({
                    "key": media_key,
                    "media_type": media_type,
                    "message_id": msg.id,
                    "sent_at": sent_iso,
                    "direction": data["direction"],
                })
                gallery = gallery[-MAX_GALLERY_ITEMS:]
                user_patch["media_gallery"] = gallery
        except Exception as e:
            log.warning("could not update media gallery: %s", e)

    await run_io_with_retry(
        lambda: STORE.save_message_and_user(str(user_id), msg.id, data, user_patch),
        label="db_save_msg",
    )
    METRICS["saved_messages"] += 1

    cache_upsert_message(str(user_id), data)
    cache_upsert_user(str(user_id), user_patch)
    await sync_user_profile(peer)


async def handle_edit_job(event, peer: User):
    msg = event.message
    remember_msg_user(msg.id, peer.id)
    now_iso = datetime.now(timezone.utc).isoformat()
    text = msg.raw_text or ""

    edit_patch = {
        "message_id": msg.id,
        "text": text,
        "edited_at": now_iso,
        "updated_at": now_iso,
    }
    await run_io_with_retry(
        lambda: STORE.patch_message(str(peer.id), msg.id, edit_patch),
        label="db_edit",
    )
    METRICS["edits"] += 1
    cache_upsert_message(str(peer.id), edit_patch)


async def handle_delete_job(deleted_ids):
    now_iso = datetime.now(timezone.utc).isoformat()
    for msg_id in deleted_ids:
        user_id = find_user_for_msg_in_cache(msg_id)
        if user_id is None:
            try:
                user_id = await run_io_with_retry(
                    lambda mid=msg_id: STORE.find_user_by_msg_id(mid),
                    label="db_delete_lookup",
                )
                if user_id is not None:
                    remember_msg_user(msg_id, user_id)
            except Exception as e:
                log.warning("delete lookup failed: %s", e)
        if user_id is None:
            continue

        del_patch = {
            "message_id": msg_id,
            "deleted": True,
            "deleted_at": now_iso,
            "updated_at": now_iso,
        }
        await run_io_with_retry(
            lambda uid=user_id, mid=msg_id, p=del_patch: STORE.patch_message(str(uid), mid, p),
            label="db_delete_mark",
        )
        METRICS["deletes"] += 1
        cache_upsert_message(str(user_id), del_patch)


async def enqueue_job(kind: str, payload):
    if INGEST_QUEUE is None:
        return
    try:
        await INGEST_QUEUE.put((kind, payload))
    except Exception as e:
        log.error("Failed to enqueue %s: %s", kind, e)


async def ingest_worker(worker_id: int):
    """Non-blocking background worker ensuring zero dropped chats under heavy load."""
    processed = 0
    while True:
        kind, payload = await INGEST_QUEUE.get()
        try:
            if kind == "message":
                event, peer = payload
                await save_message(event, peer)
            elif kind == "call":
                msg, peer = payload
                await save_call_event(msg, peer)
            elif kind == "edit":
                event, peer = payload
                await handle_edit_job(event, peer)
            elif kind == "delete":
                await handle_delete_job(payload)
            processed += 1
            if processed % 20 == 0:
                enforce_ram_budget()
        except FloodWaitError as fw:
            log.warning("Worker %s hit Telegram FloodWait (%ss)", worker_id, fw.seconds)
            await asyncio.sleep(min(fw.seconds + 1, 60))
        except Exception:
            METRICS["failed_jobs"] += 1
            log.error("Worker %s error processing %s:\n%s", worker_id, kind, traceback.format_exc())
        finally:
            INGEST_QUEUE.task_done()


@client.on(events.NewMessage)
async def on_new_message(event):
    if not event.is_private:
        return
    try:
        peer = await event.get_chat()
        if not isinstance(peer, User) or peer.bot:
            return
        await enqueue_job("message", (event, peer))
    except Exception as e:
        log.error("on_new_message dispatch failed: %s", e)


@client.on(events.Raw)
async def on_raw_update(update):
    msg = getattr(update, "message", None)
    if not isinstance(msg, MessageService):
        return
    if not isinstance(msg.action, MessageActionPhoneCall):
        return
    if not isinstance(msg.peer_id, PeerUser):
        return
    try:
        peer = await client.get_entity(msg.peer_id)
        if not isinstance(peer, User) or peer.bot:
            return
        await enqueue_job("call", (msg, peer))
    except Exception as e:
        log.error("on_raw_update call dispatch failed: %s", e)


@client.on(events.MessageEdited)
async def on_edit(event):
    if not event.is_private:
        return
    try:
        peer = await event.get_chat()
        if not isinstance(peer, User) or peer.bot:
            return
        await enqueue_job("edit", (event, peer))
    except Exception as e:
        log.error("on_edit dispatch failed: %s", e)


@client.on(events.MessageDeleted)
async def on_delete(event):
    if event.deleted_ids:
        await enqueue_job("delete", list(event.deleted_ids))


async def main():
    global MEDIA_SEM, INGEST_QUEUE
    MEDIA_SEM = asyncio.Semaphore(2)
    INGEST_QUEUE = asyncio.Queue(maxsize=2000)
    workers = [asyncio.create_task(ingest_worker(i)) for i in range(3)]
    try:
        start_res = client.start()
        if inspect.isawaitable(start_res):
            await start_res
        me = await client.get_me()
        log.info("Archiver running as %s (id=%s) | DB=%s | R2=%s/%s", me.username or me.first_name, me.id, DB_MODE, R2_ENDPOINT_URL, R2_BUCKET_NAME)
        try:
            await client.catch_up()
            log.info("Caught up on missed updates.")
        except Exception as e:
            log.warning("catch_up failed (continuing anyway): %s", e)
        disc_res = client.run_until_disconnected()
        if inspect.isawaitable(disc_res):
            await disc_res
    finally:
        for w in workers:
            w.cancel()


def start_background_sync_manager():
    """Auto-runs synce.py alongside archiver.py on the same Render instance while FIREBASE_CRED_JSON is set."""
    if not (os.environ.get("FIREBASE_CRED_JSON") or "").strip():
        return
    synce_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "synce.py")
    if not os.path.isfile(synce_path):
        return

    def _supervisor():
        global USERS_LOADED
        while True:
            try:
                meta = rtdb.reference("_sync_state/meta").get()
                if isinstance(meta, dict) and meta.get("completed") is True:
                    log.info("Old Firestore recovery already 100%% complete; synce.py idle.")
                    return
            except Exception as e:
                log.warning("Could not check _sync_state/meta: %s", e)

            env = dict(os.environ)
            env["SYNCE_MANAGED"] = "1"
            log.info("Starting background recovery worker: synce.py")
            proc = subprocess.Popen(
                [sys.executable, synce_path],
                env=env,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
                bufsize=1,
            )
            if proc.stdout:
                for line in proc.stdout:
                    line = line.rstrip()
                    if line:
                        log.info("[synce] %s", line)
                    if "Phase 1 complete" in line or "Completed user " in line:
                        with CACHE_LOCK:
                            USERS_LOADED = False
                            if "Completed user " in line:
                                parts = line.split("Completed user ", 1)[1].split(" ", 1)
                                if parts:
                                    MSGS_CACHE.pop(parts[0], None)
                        broadcast_sse("user_update", {"user_id": "sync"})
            rc = proc.wait()
            if rc == 0:
                with CACHE_LOCK:
                    USERS_LOADED = False
                broadcast_sse("user_update", {"user_id": "sync"})
                log.info("synce.py completed 100%% recovery and exited cleanly.")
                return
            log.warning("synce.py exited with code %s — restarting in 60s", rc)
            time.sleep(60)

    threading.Thread(target=_supervisor, daemon=True, name="synce-supervisor").start()


if __name__ == "__main__":
    start_background_sync_manager()
    while True:
        try:
            LOOP.run_until_complete(main())
        except KeyboardInterrupt:
            break
        except Exception:
            log.error("Crashed, restarting in 5s:\n%s", traceback.format_exc())
            time.sleep(5)
