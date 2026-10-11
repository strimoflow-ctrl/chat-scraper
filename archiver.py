import asyncio
import base64
import json
import logging
import os
import threading
import time
import traceback
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse, parse_qs

import requests
import firebase_admin
from firebase_admin import credentials, firestore
from telethon import TelegramClient, events
from telethon.sessions import StringSession
from telethon.tl.types import User
from telethon.tl.functions.users import GetFullUserRequest

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("archiver")

# Newer Python versions no longer auto-create an event loop on the main
# thread. Telethon (older versions) expects one to already exist, so we
# create and register it explicitly before the client is built.
try:
    LOOP = asyncio.get_event_loop()
except RuntimeError:
    LOOP = asyncio.new_event_loop()
    asyncio.set_event_loop(LOOP)

# ---------------- tiny web server: /status, /index (viewer UI), /api/* ----------------
START_TIME = datetime.now(timezone.utc)
INDEX_HTML_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "index.html")
PAGE_SIZE = 50  # messages per page: initial load and each "load older" scroll


def _json_bytes(obj):
    return json.dumps(obj, default=str).encode()


def clear_user_media(user_id: str, urls=None) -> int:
    """Removes image links for ONE user's chat from Firestore (both images they
    sent and images we sent to them).

    urls=None  -> clear every image link in this chat.
    urls=set() -> clear only those specific links.

    Matching is done by the image URL itself, so old and new messages both work.
    Also cleans the reply-preview snapshots, the profile gallery and the
    sidebar last-message preview, so no copy of the link is left behind.
    Returns how many messages were changed.
    """
    user_ref = db.collection("users").document(user_id)
    msgs = user_ref.collection("messages")
    now_iso = datetime.now(timezone.utc).isoformat()

    docs = {}
    if urls is None:
        for d in msgs.where("media_url", "!=", None).stream():
            docs[d.id] = d
        for d in msgs.where("reply_preview.media_url", "!=", None).stream():
            docs[d.id] = d
    else:
        for u in urls:
            for d in msgs.where("media_url", "==", u).stream():
                docs[d.id] = d
            for d in msgs.where("reply_preview.media_url", "==", u).stream():
                docs[d.id] = d

    batch = db.batch()
    pending = 0
    changed = 0
    for d in docs.values():
        data = d.to_dict()
        update = {}
        mu = data.get("media_url")
        if mu and (urls is None or mu in urls):
            update["media_url"] = None
            update["media_delete_url"] = None
        rp = data.get("reply_preview") or {}
        rpu = rp.get("media_url")
        if rpu and (urls is None or rpu in urls):
            rp["media_url"] = None
            update["reply_preview"] = rp
        if not update:
            continue
        update["updated_at"] = now_iso  # makes open chats pick up the change
        batch.update(d.reference, update)
        pending += 1
        changed += 1
        if pending >= 400:
            batch.commit()
            batch = db.batch()
            pending = 0
    if pending:
        batch.commit()

    udoc = user_ref.get().to_dict() or {}
    gallery = udoc.get("media_gallery", [])
    gallery = [] if urls is None else [g for g in gallery if g.get("url") not in urls]
    user_update = {"media_gallery": gallery}
    last = udoc.get("last_message")
    if last and last.get("media_url") and (urls is None or last["media_url"] in urls):
        last["media_url"] = None
        user_update["last_message"] = last
    user_ref.set(user_update, merge=True)
    return changed


class StatusHandler(BaseHTTPRequestHandler):
    def _send_json(self, obj, status=200):
        body = _json_bytes(obj)
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(body)

    def do_HEAD(self):
        # Uptime monitors (UptimeRobot, etc.) send HEAD requests by default.
        # BaseHTTPRequestHandler returns 501 for any method without a
        # handler, which made every uptime check fail with "501 Not
        # Implemented" even though the service was perfectly healthy.
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()

    def do_GET(self):
        parsed = urlparse(self.path)
        path = parsed.path

        if path == "/status":
            uptime = datetime.now(timezone.utc) - START_TIME
            self._send_json(
                {
                    "status": "running",
                    "started_at": START_TIME.isoformat(),
                    "uptime_seconds": int(uptime.total_seconds()),
                }
            )
            return

        if path in ("/", "/index", "/index.html"):
            try:
                with open(INDEX_HTML_PATH, "r", encoding="utf-8") as f:
                    html = f.read()
                self.send_response(200)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.end_headers()
                self.wfile.write(html.encode())
            except FileNotFoundError:
                self.send_response(500)
                self.end_headers()
                self.wfile.write(b"index.html not found next to archiver.py")
            return

        if path == "/api/users":
            try:
                users = []
                for doc in db.collection("users").stream():
                    u = doc.to_dict()
                    u["id"] = doc.id
                    u["last"] = u.pop("last_message", None)  # already cached, no extra query
                    users.append(u)
                self._send_json(users)
            except Exception as e:
                log.error("/api/users failed:\n%s", traceback.format_exc())
                self._send_json({"error": str(e)}, status=500)
            return

        if path == "/api/messages":
            qs = parse_qs(parsed.query)
            user_id = (qs.get("user_id") or [None])[0]
            after = (qs.get("after") or [None])[0]
            before = (qs.get("before") or [None])[0]
            if not user_id:
                self._send_json({"error": "user_id is required"}, status=400)
                return
            try:
                col = db.collection("users").document(user_id).collection("messages")

                if after:
                    # Incremental poll on an already-open chat: only messages
                    # created/edited/deleted since the client's last known
                    # "updated_at" cursor. A poll with nothing new returns
                    # (and charges for) zero documents.
                    query = col.where("updated_at", ">", after).order_by(
                        "updated_at", direction=firestore.Query.ASCENDING
                    )
                    msgs = [doc.to_dict() for doc in query.stream()]

                elif before:
                    # Scrolled up for older history: one page of messages
                    # strictly older than the oldest one currently shown.
                    query = (
                        col.where("sent_at", "<", before)
                        .order_by("sent_at", direction=firestore.Query.DESCENDING)
                        .limit(PAGE_SIZE)
                    )
                    msgs = [doc.to_dict() for doc in query.stream()]
                    msgs.reverse()

                else:
                    # First open of a chat: only the most recent PAGE_SIZE
                    # messages, not the whole history. Older ones load on
                    # scroll-up via `before` above — they're still safely in
                    # Firestore either way, just not pulled unless asked for.
                    query = col.order_by(
                        "sent_at", direction=firestore.Query.DESCENDING
                    ).limit(PAGE_SIZE)
                    msgs = [doc.to_dict() for doc in query.stream()]
                    msgs.reverse()

                self._send_json(msgs)
            except Exception as e:
                log.error("/api/messages failed:\n%s", traceback.format_exc())
                self._send_json({"error": str(e)}, status=500)
            return

        self.send_response(404)
        self.end_headers()

    def do_POST(self):
        parsed = urlparse(self.path)
        path = parsed.path

        if path == "/api/media/delete":
            try:
                length = int(self.headers.get("Content-Length", 0))
                body = json.loads(self.rfile.read(length) or b"{}")
            except Exception:
                self._send_json({"error": "invalid JSON body"}, status=400)
                return

            user_id = body.get("user_id")
            urls = body.get("urls") or []
            delete_all = bool(body.get("all"))
            if not user_id or not (delete_all or urls):
                self._send_json({"error": "user_id and (all or urls) are required"}, status=400)
                return

            try:
                changed = clear_user_media(str(user_id), None if delete_all else set(urls))
                self._send_json({"success": True, "cleared_messages": changed})
            except Exception as e:
                log.error("/api/media/delete failed:\n%s", traceback.format_exc())
                self._send_json({"error": str(e)}, status=500)
            return

        self.send_response(404)
        self.end_headers()

    def log_message(self, format, *args):
        pass  # keep Render logs clean, no per-request spam


def run_status_server():
    port = int(os.environ.get("PORT", 10000))
    # ThreadingHTTPServer so a slow request (or Telethon doing work on the
    # main thread) can't make /status or /api/* calls queue up behind it.
    server = ThreadingHTTPServer(("0.0.0.0", port), StatusHandler)
    log.info("Web server listening on port %s (/status, /index, /api/*)", port)
    server.serve_forever()

# ---------------- CONFIG (set these as env vars on Render) ----------------
API_ID = int(os.environ["API_ID"])
API_HASH = os.environ["API_HASH"]
SESSION_STRING = os.environ["SESSION_STRING"]
IMGBB_API_KEY = os.environ["IMGBB_API_KEY"]
# Either the raw JSON content of your Firebase service account key, or a
# path to a mounted file containing it.
FIREBASE_CRED = os.environ["FIREBASE_CRED_JSON"]

# ---------------- Firebase init ----------------
if os.path.isfile(FIREBASE_CRED):
    cred = credentials.Certificate(FIREBASE_CRED)
else:
    cred = credentials.Certificate(json.loads(FIREBASE_CRED))
firebase_admin.initialize_app(cred)
db = firestore.client()

# Start the web server (status + viewer UI + API) only after `db` exists,
# since /api/* routes read from it.
threading.Thread(target=run_status_server, daemon=True).start()

# message_id -> user_id. Needed because Telegram's delete event for private
# chats only gives you the message IDs, not which chat they belonged to.
# We fill this in the moment a message is first seen (new/edit) so that a
# later delete event can be traced back to the right user.
MSG_TO_USER = {}

# user_id -> unix timestamp of last full profile sync (bio/dp/etc). Keeps us
# from re-downloading + re-uploading the profile photo on every single message.
PROFILE_SYNCED_AT = {}
PROFILE_SYNC_COOLDOWN = 6 * 60 * 60  # 6 hours

client = TelegramClient(StringSession(SESSION_STRING), API_ID, API_HASH)

MAX_MEDIA_BYTES = 15 * 1024 * 1024  # 15 MB — bigger files (esp. videos) risk OOM-crashing
# the whole process on Render's free-tier RAM limit, which then drops the
# Telegram connection and can miss messages until it restarts.
MAX_DP_HISTORY = 30      # how many old profile photos to keep per user
MAX_GALLERY_ITEMS = 200  # how many media items to keep in the quick-access gallery


async def safe_download_media(msg):
    """Downloads media only if it's under MAX_MEDIA_BYTES, to avoid OOM crashes."""
    try:
        size = getattr(msg.file, "size", None)
        if size and size > MAX_MEDIA_BYTES:
            log.warning("Skipping media download: %s bytes exceeds limit", size)
            return None
        return await client.download_media(msg, file=bytes)
    except Exception as e:
        log.error("media download failed: %s", e)
        return None


def upload_to_imgbb(file_bytes: bytes):
    """Uploads raw bytes to imgbb. Returns (url, delete_url)."""
    try:
        resp = requests.post(
            "https://api.imgbb.com/1/upload",
            data={
                "key": IMGBB_API_KEY,
                "image": base64.b64encode(file_bytes).decode(),
            },
            timeout=30,
        )
        resp.raise_for_status()
        data = resp.json()["data"]
        return data.get("url"), data.get("delete_url")
    except Exception as e:
        log.error("imgbb upload failed: %s", e)
        return None, None



async def sync_user_profile(user: User, force: bool = False):
    """Refreshes username/name/phone/bio/dp for this user in Firestore.

    Profile info rarely changes message-to-message, so we only actually hit
    Telegram + imgbb + Firestore for this at most once per PROFILE_SYNC_COOLDOWN
    per user — otherwise every single message would trigger a full profile
    re-fetch and re-upload, burning through reads/writes and imgbb calls for
    no reason.
    """
    now = time.time()
    last_synced = PROFILE_SYNCED_AT.get(user.id, 0)
    if not force and (now - last_synced) < PROFILE_SYNC_COOLDOWN:
        return
    PROFILE_SYNCED_AT[user.id] = now

    bio = None
    try:
        full = await client(GetFullUserRequest(user.id))
        bio = full.full_user.about
    except Exception as e:
        log.warning("could not fetch full user info: %s", e)

    # Telegram gives every distinct profile photo its own photo_id — we use
    # that to detect an actual DP change without re-downloading/re-uploading
    # the same photo on every sync.
    current_photo_id = str(user.photo.photo_id) if user.photo else None

    doc_ref = db.collection("users").document(str(user.id))
    existing = doc_ref.get().to_dict() or {}
    stored_photo_id = existing.get("dp_photo_id")

    update = {
        "user_id": user.id,
        "username": user.username,
        "first_name": user.first_name,
        "last_name": user.last_name,
        "phone": user.phone,
        "bio": bio,
        "profile_updated_at": datetime.now(timezone.utc).isoformat(),
    }

    if current_photo_id != stored_photo_id:
        dp_url = None
        try:
            photo_bytes = await client.download_profile_photo(user, file=bytes)
            if photo_bytes:
                dp_url, _dp_delete_url = upload_to_imgbb(photo_bytes)
        except Exception as e:
            log.warning("dp download failed: %s", e)

        if dp_url:
            # Keep the OLD dp instead of discarding it — this is what powers
            # the "DP history" view on the profile page.
            dp_history = existing.get("dp_history", [])
            old_dp = existing.get("dp_url")
            if old_dp:
                dp_history.append(
                    {"url": old_dp, "changed_at": datetime.now(timezone.utc).isoformat()}
                )
                dp_history = dp_history[-MAX_DP_HISTORY:]
            update["dp_url"] = dp_url
            update["dp_photo_id"] = current_photo_id
            update["dp_history"] = dp_history

    doc_ref.set(update, merge=True)


async def save_message(event, peer: User):
    # `peer` is always the OTHER person in this private chat — whether the
    # message was sent by them or by us. This is the key we group by, so
    # both sides of the conversation land under the same user document.
    user_id = peer.id
    msg = event.message
    MSG_TO_USER[msg.id] = user_id

    media_url = None
    media_delete_url = None
    if msg.media:
        file_bytes = await safe_download_media(msg)
        if file_bytes:
            media_url, media_delete_url = upload_to_imgbb(file_bytes)

    now_iso = datetime.now(timezone.utc).isoformat()
    text = msg.raw_text or ""

    # If this message is a reply, snapshot the original message's content
    # right now — so the UI can show "replying to: ..." even if the original
    # gets deleted, edited, or falls outside the loaded page later.
    reply_to_id = msg.reply_to_msg_id
    reply_preview = None
    if reply_to_id:
        try:
            ref_doc = (
                db.collection("users")
                .document(str(user_id))
                .collection("messages")
                .document(str(reply_to_id))
                .get()
            )
            if ref_doc.exists:
                ref = ref_doc.to_dict()
                reply_preview = {
                    "text": ref.get("text", ""),
                    "media_url": ref.get("media_url"),
                    "direction": ref.get("direction"),
                }
        except Exception as e:
            log.warning("could not fetch reply preview: %s", e)

    data = {
        "message_id": msg.id,
        "text": text,
        "media_url": media_url,
        "media_delete_url": media_delete_url,
        "sent_at": msg.date.isoformat() if msg.date else None,
        "edited_at": None,
        "deleted": False,
        "deleted_at": None,
        "direction": "outgoing" if msg.out else "incoming",
        "updated_at": now_iso,
        "reply_to_id": reply_to_id,
        "reply_preview": reply_preview,
    }

    db.collection("users").document(str(user_id)).collection("messages").document(
        str(msg.id)
    ).set(data, merge=True)

    doc_ref = db.collection("users").document(str(user_id))

    # Cache a preview of the latest message directly on the user doc, so the
    # sidebar (/api/users) doesn't need one extra query per user just to
    # show "last message" — that alone roughly doubles read cost otherwise.
    doc_ref.set(
        {
            "last_message": {
                "text": text,
                "media_url": media_url,
                "sent_at": data["sent_at"],
                "deleted": False,
            }
        },
        merge=True,
    )

    # Keep a running gallery of media on the user doc too, for the profile
    # page — avoids having to scan the whole messages history to build it.
    if media_url:
        try:
            existing = doc_ref.get().to_dict() or {}
            gallery = existing.get("media_gallery", [])
            gallery.append(
                {
                    "url": media_url,
                    "delete_url": media_delete_url,
                    "message_id": msg.id,
                    "sent_at": data["sent_at"],
                    "direction": data["direction"],
                }
            )
            gallery = gallery[-MAX_GALLERY_ITEMS:]
            doc_ref.set({"media_gallery": gallery}, merge=True)
        except Exception as e:
            log.warning("could not update media gallery: %s", e)

    await sync_user_profile(peer)


@client.on(events.NewMessage)
async def on_new_message(event):
    if not event.is_private:
        return  # skip groups/channels entirely
    peer = await event.get_chat()
    if not isinstance(peer, User) or peer.bot:
        return  # skip bot chats
    try:
        await save_message(event, peer)
    except Exception as e:
        log.error("failed to save new message: %s", e)


@client.on(events.MessageEdited)
async def on_edit(event):
    if not event.is_private:
        return
    peer = await event.get_chat()
    if not isinstance(peer, User) or peer.bot:
        return

    msg = event.message
    MSG_TO_USER[msg.id] = peer.id
    now_iso = datetime.now(timezone.utc).isoformat()
    text = msg.raw_text or ""

    db.collection("users").document(str(peer.id)).collection("messages").document(
        str(msg.id)
    ).set(
        {
            "text": text,
            "edited_at": now_iso,
            "updated_at": now_iso,
        },
        merge=True,
    )


@client.on(events.MessageDeleted)
async def on_delete(event):
    now_iso = datetime.now(timezone.utc).isoformat()
    for msg_id in event.deleted_ids:
        user_id = MSG_TO_USER.get(msg_id)
        if user_id is None:
            # We never saw this message (e.g. bot restarted before it arrived),
            # so we have no way to know which chat it belonged to.
            continue
        db.collection("users").document(str(user_id)).collection("messages").document(
            str(msg_id)
        ).set(
            {
                "deleted": True,
                "deleted_at": now_iso,
                "updated_at": now_iso,
            },
            merge=True,
        )


async def main():
    await client.start()
    me = await client.get_me()
    log.info("Archiver running as %s (id=%s)", me.username or me.first_name, me.id)
    # Recovers any messages/edits/deletes that happened while we were
    # disconnected (crash, redeploy, network drop) — without this, a gap in
    # connection silently loses whatever came in during that window.
    try:
        await client.catch_up()
        log.info("Caught up on missed updates.")
    except Exception as e:
        log.warning("catch_up failed (continuing anyway): %s", e)
    await client.run_until_disconnected()


if __name__ == "__main__":
    while True:
        try:
            LOOP.run_until_complete(main())
        except KeyboardInterrupt:
            break
        except Exception as e:
            log.error("Crashed, restarting in 5s:\n%s", traceback.format_exc())
            time.sleep(5)
