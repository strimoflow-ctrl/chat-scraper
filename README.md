# Telegram Message Archiver (Private R2 + Live SSE + Backup)

## What it does
- Listens to your Telegram account (via `SESSION_STRING`) for new, edited, and deleted private 1-on-1 messages (groups/channels ignored).
- Logs 1-on-1 Audio & Video call events (`MessageActionPhoneCall`: missed/completed/duration/timestamp) into the chat timeline without bypassing Telegram encryption or view-once/timer protections.
- Saves every message to Firestore under `users/{telegram_user_id}/messages/{message_id}` (and locks Firestore client rules via `firestore.rules`).
- Uploads photos, videos, GIFs, stickers (`.webp`, `.webm`, `.tgs`), audio/voice notes, documents (up to 30 MB), and profile photos (`dp_history`) into a **100% private Cloudflare R2 bucket** (`media/...`, `dp/...`) served only to authenticated UI sessions via short-lived presigned URLs.
- Keeps an in-memory Render cache + Server-Sent Events (`GET /api/events`) so live open UI tabs receive real-time messages and profile updates with **zero repeated Firestore reads**; only scrolling up (`?before=...`) queries Firestore for older history.
- Supports per-user offline backup export (`chat_history.json` + standalone offline `chat_viewer.html` in a `.zip`) inside each contact's profile panel, protected by `MASTER_PASS`.
- Protects the entire dashboard and `/api/*` endpoints with backend `ACCESS_PIN` login and signed `HttpOnly` cookies (no PINs or API keys stored in frontend HTML/JS).

## Env vars to set on Render
| Variable | Where to get / Purpose |
|---|---|
| `API_ID` | https://my.telegram.org → API development tools |
| `API_HASH` | Same page as above |
| `SESSION_STRING` | Generate locally with your `session.py` script (never share this) |
| `RTDB_CRED_JSON` | Full content of your new Firebase Realtime Database Service Account JSON (`archiver.py` + `synce.py` target) |
| `FIREBASE_CRED_JSON` | Existing old Firestore Service Account JSON (used only by `synce.py` during recovery) |
| `FIREBASE_DB_URL` | Optional override for Firebase Realtime Database URL |
| `R2_ACCOUNT_ID` | Cloudflare R2 Account ID |
| `R2_ACCESS_KEY_ID` | Cloudflare R2 S3 API Access Key ID (from Manage R2 API Tokens) |
| `R2_SECRET_ACCESS_KEY` | Cloudflare R2 S3 API Secret Access Key |
| `R2_BUCKET_NAME` | Private Cloudflare R2 Bucket name |
| `R2_ENDPOINT_URL` | Optional override (auto-built as `https://<R2_ACCOUNT_ID>.r2.cloudflarestorage.com`) |
| `ACCESS_PIN` | Dashboard login PIN (checked server-side) |
| `MASTER_PASS` | Master password required to export per-user offline ZIP backups |
| `SESSION_SECRET` | Optional random hex string for signing session cookies (auto-generated fallback if omitted) |

## Deploying on Render
1. Push this folder to a GitHub repo.
2. On Render: New → **Web Service** (serves both `/index` dashboard + `/api/*` + runs the Telegram listener).
3. Build command: `pip install -r requirements.txt`
4. Start command: `python archiver.py`
5. Add all env vars above under **Environment**.
6. Deploy, then open `https://<your-service>.onrender.com/index`.

## Securing Firebase Firestore Rules
Paste the contents of `firestore.rules` into **Firebase Console → Firestore Database → Rules** and click **Publish**.
Because `archiver.py` connects using `firebase-admin` (Service Account), it continues working normally while blocking 100% of external client read/write access.

## Notes
- View-once / self-destruct (`ttl_period`) media is skipped rather than bypassed (`ephemeral_skipped`).
- Legacy Firestore messages that still have `media_url` / `dp_url` (from ImgBB) continue rendering seamlessly alongside new private R2 `media_key` / `dp_key` items.
- Do not regenerate `SESSION_STRING` unless you deliberately log out that session from Telegram's Active Sessions.
