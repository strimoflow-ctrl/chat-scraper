"""
24/7 Old-Firestore -> New-RTDB Recovery Syncer (synce.py)

Safely copies ALL old users, DP histories, media links, calls, and messages
from old Firestore into your new Firebase Realtime Database without duplicates
and without overwriting/reordering newer chats in the new DB.

Features:
- Persistent progress saved inside RTDB (`/_sync_state`) so Render restarts
  never lose progress or duplicate data.
- Automatically detects 429 Quota Exceeded, sleeps 10 minutes, probes quota,
  and resumes from the exact batch/user until 100% of old data is recovered.
- Preserves newer `last_message`, `media_locked`, `blocked_media_types`, and
  new chat messages already present in the new RTDB so synced old chats stay
  chronologically behind active new chats.

Env vars required:
  FIREBASE_CRED_JSON  = old Firestore service account JSON (existing Render var)
  RTDB_CRED_JSON      = new Firebase RTDB service account JSON (or path)
  FIREBASE_DB_URL     = optional (auto-detected from RTDB project_id if omitted)
"""
import gc
import json
import logging
import os
import sys
import threading
import time
import traceback
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import firebase_admin
from firebase_admin import credentials, db as rtdb, firestore
import requests

logging.basicConfig(level=logging.INFO, format="%(asctime)s [SYNCE] %(levelname)s %(message)s")
log = logging.getLogger("synce")

OLD_CRED_RAW = os.environ["FIREBASE_CRED_JSON"]
NEW_CRED_RAW = os.environ["RTDB_CRED_JSON"]

BATCH_SIZE = 250
QUOTA_WAIT_SECONDS = 600  # 10 minutes
MAX_DP_HISTORY = 30
MAX_GALLERY_ITEMS = 200
RAM_YIELD_LIMIT_MB = 390.0
PRIORITY_USER_IDS = [x.strip() for x in os.environ.get("SYNC_PRIORITY_USERS", "8209806146").split(",") if x.strip()]
USERS_ONLY_MODE = ("--users-only" in sys.argv) or (os.environ.get("SYNC_USERS_ONLY", "").lower() in ("1", "true", "yes"))
MANAGED_MODE = os.environ.get("SYNCE_MANAGED") == "1"

SYNC_STATUS = {
    "state": "starting",
    "completed": False,
    "users_total": 0,
    "users_done": 0,
    "messages_synced": 0,
    "quota_waits": 0,
    "last_error": None,
    "updated_at": datetime.now(timezone.utc).isoformat(),
}


def get_container_mem_mb() -> float:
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
                    return round(int(line.split()[1]) / 1024.0, 1)
    except Exception:
        pass
    return 0.0


def _yield_if_ram_high():
    ram_mb = get_container_mem_mb()
    if ram_mb >= RAM_YIELD_LIMIT_MB:
        gc.collect()
        log.warning("Container RAM at %s MB (>= %s MB) — yielding 8s to prioritize live archiver", ram_mb, RAM_YIELD_LIMIT_MB)
        time.sleep(8)


def _load_cred_dict(raw: str) -> dict:
    if os.path.isfile(raw):
        with open(raw, "r", encoding="utf-8") as f:
            return json.load(f)
    return json.loads(raw)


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
            if r.status_code in (200, 401, 403):
                return url
        except Exception:
            pass
    return candidates[0]


old_cred_dict = _load_cred_dict(OLD_CRED_RAW)
new_cred_dict = _load_cred_dict(NEW_CRED_RAW)
NEW_DB_URL = resolve_rtdb_url(new_cred_dict)
new_cred_obj = credentials.Certificate(new_cred_dict)

old_app = firebase_admin.initialize_app(credentials.Certificate(old_cred_dict), name="old_firestore")
new_app = firebase_admin.initialize_app(new_cred_obj, {"databaseURL": NEW_DB_URL}, name="new_rtdb")
fs = firestore.client(app=old_app)


def is_quota_error(exc: Exception) -> bool:
    s = str(exc)
    return "Quota exceeded" in s or "ResourceExhausted" in s or "429" in s


def _norm_val(val):
    if isinstance(val, dict):
        out = {}
        for k, v in val.items():
            if v is None:
                continue
            out[str(k)] = _norm_val(v)
        return out
    if isinstance(val, list):
        return [_norm_val(x) for x in val if x is not None]
    if hasattr(val, "isoformat"):
        return val.isoformat()
    return val


def _ts_str(val) -> str:
    if val is None:
        return ""
    if hasattr(val, "isoformat"):
        return val.isoformat()
    s = str(val).strip()
    if len(s) >= 19 and s[10] == " ":
        s = s[:10] + "T" + s[11:]
    return s


def _norm_msg_timestamps(msg: dict) -> dict:
    for f in ("sent_at", "updated_at", "edited_at", "deleted_at"):
        if msg.get(f) is not None:
            msg[f] = _ts_str(msg[f])
    return msg


def wait_for_quota_reset():
    SYNC_STATUS["state"] = "waiting_quota_reset"
    SYNC_STATUS["quota_waits"] += 1
    SYNC_STATUS["updated_at"] = datetime.now(timezone.utc).isoformat()
    _persist_meta()
    while True:
        log.warning("Firestore quota limit active. Sleeping %s seconds (10 min)...", QUOTA_WAIT_SECONDS)
        time.sleep(QUOTA_WAIT_SECONDS)
        try:
            # Lightweight 1-doc probe to check if quota has reset
            list(fs.collection("users").limit(1).stream())
            log.info("Firestore quota is available again! Resuming sync...")
            SYNC_STATUS["state"] = "syncing"
            SYNC_STATUS["last_error"] = None
            return
        except Exception as e:
            if is_quota_error(e):
                SYNC_STATUS["quota_waits"] += 1
                SYNC_STATUS["updated_at"] = datetime.now(timezone.utc).isoformat()
                _persist_meta()
                continue
            log.warning("Probe error (retrying in 10 min): %s", e)


def _persist_meta():
    try:
        SYNC_STATUS["updated_at"] = datetime.now(timezone.utc).isoformat()
        rtdb.reference("_sync_state/meta", app=new_app).update(dict(SYNC_STATUS))
    except Exception as e:
        log.warning("Could not write _sync_state/meta: %s", e)


def _existing_msg_keys(uid: str) -> set:
    """Fetches ONLY existing message IDs in new RTDB (shallow=true avoids downloading message bodies)."""
    try:
        tok = new_cred_obj.get_access_token().access_token
        r = requests.get(f"{NEW_DB_URL}/messages/{uid}.json?shallow=true&access_token={tok}", timeout=15)
        if r.status_code == 200:
            data = r.json()
            if isinstance(data, dict):
                return set(str(k) for k in data.keys())
            return set()
    except Exception:
        pass
    raw = rtdb.reference(f"messages/{uid}", app=new_app).get()
    if isinstance(raw, dict):
        return set(str(k) for k in raw.keys())
    if isinstance(raw, list):
        return {str(i) for i, v in enumerate(raw) if v is not None}
    return set()


def merge_user_record(uid: str, old_user: dict):
    """Merges old user profile/images/gallery into new RTDB without overriding newer active chats."""
    uref = rtdb.reference(f"users/{uid}", app=new_app)
    cur = uref.get()
    cur = dict(cur) if isinstance(cur, dict) else {}

    merged = dict(old_user)
    merged.update(cur)  # Current new-DB fields win by default

    # 1. Preserve chronological order: NEVER let old synced last_message jump ahead of newer chat!
    old_last = old_user.get("last_message")
    cur_last = cur.get("last_message")
    old_ts = _ts_str((old_last or {}).get("sent_at"))
    cur_ts = _ts_str((cur_last or {}).get("sent_at"))
    if cur_last and cur_ts >= old_ts:
        merged["last_message"] = cur_last
    elif old_last:
        merged["last_message"] = old_last

    # 2. Preserve lock/filter settings from new DB if present
    if "media_locked" in cur:
        merged["media_locked"] = cur["media_locked"]
    if "blocked_media_types" in cur:
        merged["blocked_media_types"] = cur["blocked_media_types"]

    # 3. Preserve newer profile info if new DB was updated more recently
    if _ts_str(cur.get("profile_updated_at")) < _ts_str(old_user.get("profile_updated_at")):
        for f in ("username", "first_name", "last_name", "phone", "bio", "dp_key", "dp_url", "dp_photo_id", "profile_updated_at"):
            if old_user.get(f) is not None:
                merged[f] = old_user[f]

    # 4. Merge dp_history chronologically without duplicates
    dp_seen = {}
    for item in (old_user.get("dp_history") or []) + (cur.get("dp_history") or []):
        if not isinstance(item, dict):
            continue
        k = (item.get("key") or item.get("url") or "", _ts_str(item.get("changed_at")))
        if k[0]:
            dp_seen[k] = item
    if dp_seen:
        merged["dp_history"] = sorted(dp_seen.values(), key=lambda x: _ts_str(x.get("changed_at")))[-MAX_DP_HISTORY:]

    # 5. Merge media_gallery chronologically without duplicates
    gal_seen = {}
    for g in (old_user.get("media_gallery") or []) + (cur.get("media_gallery") or []):
        if not isinstance(g, dict):
            continue
        k = str(g.get("message_id") or g.get("key") or g.get("url") or "")
        if k:
            gal_seen[k] = g
    if gal_seen:
        merged["media_gallery"] = sorted(gal_seen.values(), key=lambda x: _ts_str(x.get("sent_at")))[-MAX_GALLERY_ITEMS:]

    merged["user_id"] = int(uid) if str(uid).isdigit() else uid
    if merged:
        uref.update(merged)


def sync_loop():
    log.info("Starting 24/7 Firestore -> RTDB recovery sync (target=%s)", NEW_DB_URL)
    while True:
        meta_now = rtdb.reference("_sync_state/meta", app=new_app).get() or {}
        if isinstance(meta_now, dict) and meta_now.get("completed") is True:
            SYNC_STATUS.update(meta_now)
            log.info("Sync already 100%% completed previously.")
            if MANAGED_MODE:
                raise SystemExit(0)
            while True:
                time.sleep(3600)

        SYNC_STATUS["state"] = "syncing"
        _persist_meta()

        # Fetch all user docs from old Firestore (retry on quota)
        while True:
            try:
                user_docs = list(fs.collection("users").stream())
                break
            except Exception as e:
                if is_quota_error(e):
                    wait_for_quota_reset()
                else:
                    log.error("Failed listing Firestore users: %s", e)
                    time.sleep(30)

        SYNC_STATUS["users_total"] = len(user_docs)
        state_users = rtdb.reference("_sync_state/users", app=new_app).get() or {}
        if not isinstance(state_users, dict):
            state_users = {}

        # Phase 1: Sync ALL user profiles/DPs/galleries first (very few Firestore reads!)
        user_ids = [str(udoc.id) for udoc in user_docs]
        if not meta_now.get("users_synced"):
            log.info("Phase 1: Syncing %s user profiles into new RTDB...", len(user_docs))
            for udoc in user_docs:
                uid = str(udoc.id)
                old_user = _norm_val(udoc.to_dict() or {})
                merge_user_record(uid, old_user)
            SYNC_STATUS["users_synced"] = True
            _persist_meta()
            log.info("Phase 1 complete: all %s user profiles merged into RTDB.", len(user_docs))

        # Drop Firestore user snapshots from RAM before Phase 2
        del user_docs
        gc.collect()

        if USERS_ONLY_MODE:
            log.info("--users-only / SYNC_USERS_ONLY enabled; finished syncing user profiles.")
            raise SystemExit(0)

        done_count = sum(1 for v in state_users.values() if isinstance(v, dict) and v.get("done"))
        SYNC_STATUS["users_done"] = done_count
        _persist_meta()

        # Phase 2: Sync messages per user (PRIORITY_USER_IDS first, then remaining users)
        priority_rank = {uid: idx for idx, uid in enumerate(PRIORITY_USER_IDS)}
        ordered_uids = sorted(
            user_ids,
            key=lambda u: (0, priority_rank[u]) if u in priority_rank else (1, u),
        )
        log.info("Phase 2 order prepared (priority users first: %s)", PRIORITY_USER_IDS)

        all_done = True
        for uid in ordered_uids:
            ustate = state_users.get(uid) if isinstance(state_users.get(uid), dict) else {}
            if ustate.get("done"):
                continue

            all_done = False

            existing_keys = _existing_msg_keys(uid)
            last_doc_id = ustate.get("last_doc_id")
            last_snap = None
            user_synced = int(ustate.get("synced_count") or 0)
            msgs_col = fs.collection("users").document(uid).collection("messages")
            batch_num = 0

            while True:
                _yield_if_ram_high()
                try:
                    if last_doc_id and last_snap is None:
                        last_snap = msgs_col.document(str(last_doc_id)).get()
                    q = msgs_col.order_by("__name__").limit(BATCH_SIZE)
                    if last_snap is not None and getattr(last_snap, "exists", True):
                        q = q.start_after(last_snap)
                    docs = list(q.stream())
                except Exception as e:
                    if is_quota_error(e):
                        wait_for_quota_reset()
                        continue
                    log.error("Error streaming messages for %s: %s", uid, e)
                    time.sleep(15)
                    continue

                if not docs:
                    rtdb.reference(f"_sync_state/users/{uid}", app=new_app).update({
                        "done": True,
                        "last_doc_id": last_doc_id,
                        "synced_count": user_synced,
                        "finished_at": datetime.now(timezone.utc).isoformat(),
                    })
                    SYNC_STATUS["users_done"] += 1
                    _persist_meta()
                    log.info("Completed user %s (%s messages synced)", uid, user_synced)
                    gc.collect()
                    break

                write_patch = {}
                for d in docs:
                    msg_dict = _norm_msg_timestamps(_norm_val(d.to_dict() or {}))
                    key = str(msg_dict.get("message_id") or d.id)
                    if key not in existing_keys:
                        write_patch[key] = msg_dict
                        existing_keys.add(key)

                if write_patch:
                    rtdb.reference(f"messages/{uid}", app=new_app).update(write_patch)
                    user_synced += len(write_patch)
                    SYNC_STATUS["messages_synced"] += len(write_patch)

                last_snap = docs[-1]
                last_doc_id = last_snap.id
                is_user_finished = len(docs) < BATCH_SIZE
                del write_patch, docs
                batch_num += 1
                if batch_num % 5 == 0:
                    gc.collect()

                rtdb.reference(f"_sync_state/users/{uid}", app=new_app).update({
                    "done": is_user_finished,
                    "last_doc_id": last_doc_id,
                    "synced_count": user_synced,
                    **({"finished_at": datetime.now(timezone.utc).isoformat()} if is_user_finished else {}),
                })

                if is_user_finished:
                    SYNC_STATUS["users_done"] += 1
                    _persist_meta()
                    log.info("Completed user %s (%s messages synced)", uid, user_synced)
                    gc.collect()
                    break

        if all_done or SYNC_STATUS["users_done"] >= len(ordered_uids):
            SYNC_STATUS["state"] = "completed"
            SYNC_STATUS["completed"] = True
            _persist_meta()
            log.info("ALL OLD FIRESTORE DATA 100%% RECOVERED!")
            if MANAGED_MODE:
                raise SystemExit(0)
            while True:
                time.sleep(3600)


# Optional lightweight status HTTP server (if run on a Render Web Service with $PORT)
class SyncStatusHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        body = json.dumps(SYNC_STATUS, indent=2).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, format, *args):
        pass


if __name__ == "__main__":
    if "PORT" in os.environ and not MANAGED_MODE:
        port = int(os.environ["PORT"])
        srv = ThreadingHTTPServer(("0.0.0.0", port), SyncStatusHandler)
        srv.daemon_threads = True
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        log.info("Sync status server listening on port %s", port)

    while True:
        try:
            sync_loop()
        except KeyboardInterrupt:
            break
        except Exception as exc:
            SYNC_STATUS["last_error"] = str(exc)
            if is_quota_error(exc):
                wait_for_quota_reset()
            else:
                log.error("Sync loop error, retrying in 30s:\n%s", traceback.format_exc())
                time.sleep(30)
