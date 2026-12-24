import hashlib
import os
import threading
import time
import uuid
from pathlib import Path
from flask import Flask, jsonify, make_response, request, send_from_directory

app = Flask(__name__)

BASE_DIR = Path(__file__).resolve().parent
RELAY_BOOT_ID = str(uuid.uuid4())
REFEED_COOLDOWN_SEC = 3           # 30s for testing; raise to 180 for production
CHAT_SYNC_COOLDOWN_SEC = 300       # 5 minutes per chat
MAX_QUEUE_PER_USER = 500
PEER_TTL_SEC = 7 * 86400           # 7 days

LOCK = threading.Lock()
PEERS = {}               # user_id -> last_seen_ts
INBOX = {}               # user_id -> list of packets
NEXT_PACKET_ID = 1
REFEED_LAST_AT = {}      # client_key -> last_ts
CHAT_SYNC_LAST_AT = {}   # (user_id, chat_key) -> last_ts
MAX_LONG_POLL_SEC = 25
WAITERS = {}             # user_id -> list of threading.Event


def norm_id(val: str) -> str:
    return str(val or "").strip().upper()


def _safe_int(val, default: int = 0) -> int:
    try:
        return int(val)
    except (TypeError, ValueError):
        return default


def _client_key() -> str:
    fwd = request.headers.get("X-Forwarded-For", "")
    if fwd:
        return fwd.split(",")[0].strip()
    return request.remote_addr or "unknown"


def _prune_cooldowns_and_peers(now: float) -> None:
    expired_refeed = [k for k, ts in REFEED_LAST_AT.items() if (now - ts) > max(30 * 4, 3600)]
    for k in expired_refeed:
        del REFEED_LAST_AT[k]

    expired_sync = [k for k, ts in CHAT_SYNC_LAST_AT.items() if (now - ts) > CHAT_SYNC_COOLDOWN_SEC * 2]
    for k in expired_sync:
        del CHAT_SYNC_LAST_AT[k]

    stale_peers = [pid for pid, ts in PEERS.items() if (now - ts) > PEER_TTL_SEC]
    for pid in stale_peers:
        del PEERS[pid]
        INBOX.pop(pid, None)

def _notify_poll_waiters(user_id: str) -> None:
    uid = norm_id(user_id)
    if not uid:
        return
    waiters = WAITERS.get(uid)
    if waiters:
        for ev in list(waiters):
            ev.set()

def _has_items_since(user_id: str, since_id: int) -> bool:
    queue = INBOX.get(user_id, [])
    if since_id > 0 and (not queue or since_id > queue[-1]["id"]):
        return True
    return any(p["id"] > since_id for p in queue)

def _load_ui_bundle():
    candidates = [
        BASE_DIR / "server" / "index.html",
        BASE_DIR / "index.html",
        BASE_DIR / "index_5.html",
        BASE_DIR / "index_4.html",
        BASE_DIR / "templates" / "index.html",
        BASE_DIR / "static" / "index.html",
    ]
    for path in candidates:
        if path.is_file():
            html = path.read_text(encoding="utf-8")
            sha256 = hashlib.sha256(html.encode("utf-8")).hexdigest()
            version = str(path.relative_to(BASE_DIR))
            return html, sha256, version
    return None, None, None


@app.after_request
def add_cors_headers(resp):
    resp.headers["Access-Control-Allow-Origin"] = "*"
    resp.headers["Access-Control-Allow-Headers"] = "Content-Type, Authorization, If-None-Match"
    resp.headers["Access-Control-Allow-Methods"] = "GET, POST, OPTIONS"
    return resp


@app.route("/", methods=["GET"])
def root():
    html, sha, _ = _load_ui_bundle()
    if html is not None:
        resp = make_response(html, 200)
        resp.headers["Content-Type"] = "text/html; charset=utf-8"
        resp.headers["Cache-Control"] = "no-store"
        resp.headers["ETag"] = f'"{sha}"'
        return resp
    html_path = BASE_DIR / "index.html"
    if html_path.is_file():
        return send_from_directory(str(BASE_DIR), "index.html")
    return jsonify({"ok": True, "service": "chatly-relay", "relay_boot_id": RELAY_BOOT_ID})


@app.route("/health", methods=["GET"])
def health():
    with LOCK:
        return jsonify({
            "ok": True,
            "service": "chatly-relay",
            "relay_boot_id": RELAY_BOOT_ID,
            "peers_count": len(PEERS),
        })


@app.route("/register_peer", methods=["POST", "OPTIONS"])
def register_peer():
    if request.method == "OPTIONS":
        return ("", 204)
    body = request.get_json(silent=True) or {}
    user_id = norm_id(body.get("user_id"))
    if not user_id:
        return jsonify({"error": "user_id required"}), 400
    now = time.time()
    with LOCK:
        _prune_cooldowns_and_peers(now)
        PEERS[user_id] = now
        INBOX.setdefault(user_id, [])
        peers_count = len(PEERS)
    return jsonify({"ok": True, "relay_boot_id": RELAY_BOOT_ID, "peers_count": peers_count})


@app.route("/signal", methods=["POST", "OPTIONS"])
def signal():
    if request.method == "OPTIONS":
        return ("", 204)
    global NEXT_PACKET_ID
    body = request.get_json(silent=True) or {}
    to_id = norm_id(body.get("to"))
    from_id = norm_id(body.get("from"))
    pkt_type = str(body.get("type") or "").strip()
    if not to_id or not pkt_type:
        return jsonify({"error": "to and type required"}), 400
    if from_id and to_id == from_id:
        return jsonify({"ok": True, "skipped_self": True, "relay_boot_id": RELAY_BOOT_ID})

    with LOCK:
        now = time.time()
        _prune_cooldowns_and_peers(now)
        if from_id:
            PEERS[from_id] = now
        queue = INBOX.setdefault(to_id, [])
        pkt = dict(body)
        pkt["id"] = NEXT_PACKET_ID
        pkt["from"] = from_id
        pkt["to"] = to_id
        pkt["server_ts"] = now
        NEXT_PACKET_ID += 1
        queue.append(pkt)
        if len(queue) > MAX_QUEUE_PER_USER:
            del queue[:-MAX_QUEUE_PER_USER]
        packet_id = pkt["id"]
        _notify_poll_waiters(to_id)

    return jsonify({"ok": True, "packet_id": packet_id, "relay_boot_id": RELAY_BOOT_ID})


@app.route("/poll", methods=["GET"])
def poll():
    user_id = norm_id(request.args.get("user_id"))
    since_id = _safe_int(request.args.get("since_id"), 0)
    wait_sec = max(0, min(MAX_LONG_POLL_SEC, _safe_int(request.args.get("wait"), 0)))
    if not user_id:
        return jsonify({"error": "user_id required"}), 400

    wait_ev = threading.Event() if wait_sec > 0 else None
    registered = False

    now = time.time()
    with LOCK:
        _prune_cooldowns_and_peers(now)
        PEERS[user_id] = now
        has_now = _has_items_since(user_id, since_id)
        if wait_ev is not None and not has_now:
            WAITERS.setdefault(user_id, []).append(wait_ev)
            registered = True

    if registered and wait_ev is not None:
        wait_ev.wait(timeout=wait_sec)
        with LOCK:
            bucket = WAITERS.get(user_id)
            if bucket and wait_ev in bucket:
                bucket.remove(wait_ev)
                if not bucket:
                    WAITERS.pop(user_id, None)

    now = time.time()
    with LOCK:
        _prune_cooldowns_and_peers(now)
        PEERS[user_id] = now
        queue = INBOX.get(user_id, [])
        cursor_reset = False
        if since_id > 0 and (not queue or since_id > queue[-1]["id"]):
            since_id = 0
            cursor_reset = True
        items = [p for p in queue if p["id"] > since_id]

    return jsonify({
        "ok": True,
        "relay_boot_id": RELAY_BOOT_ID,
        "cursor_reset": cursor_reset,
        "items": items,
    })


@app.route("/requests/refresh", methods=["POST", "OPTIONS"])
def refresh_requests():
    if request.method == "OPTIONS":
        return ("", 204)
    global NEXT_PACKET_ID
    body = request.get_json(silent=True) or {}
    user_id = norm_id(body.get("user_id"))
    from_name = str(body.get("from_name") or user_id)
    if not user_id:
        return jsonify({"error": "user_id required"}), 400

    with LOCK:
        now = time.time()
        _prune_cooldowns_and_peers(now)
        PEERS[user_id] = now
        targets = [pid for pid in PEERS.keys() if pid != user_id]
        for pid in targets:
            queue = INBOX.setdefault(pid, [])
            queue.append({
                "id": NEXT_PACKET_ID,
                "type": "friend_req_probe",
                "from": user_id,
                "from_name": from_name,
                "to": pid,
                "server_ts": now,
            })
            NEXT_PACKET_ID += 1
            if len(queue) > MAX_QUEUE_PER_USER:
                del queue[:-MAX_QUEUE_PER_USER]
            _notify_poll_waiters(pid)

    return jsonify({"ok": True, "probed": len(targets)})


@app.route("/chat_sync/request", methods=["POST", "OPTIONS"])
def chat_sync_request():
    if request.method == "OPTIONS":
        return ("", 204)
    global NEXT_PACKET_ID
    body = request.get_json(silent=True) or {}
    user_id = norm_id(body.get("user_id"))
    req_id = str(body.get("req_id") or "").strip()
    chat_key = str(body.get("chat_key") or "").strip()
    chat_kind = "group" if body.get("chat_kind") == "group" else "friend"
    chat_id = str(body.get("chat_id") or "").strip()
    have_ids = body.get("have_message_ids") if isinstance(body.get("have_message_ids"), list) else []
    raw_targets = body.get("targets") if isinstance(body.get("targets"), list) else []
    targets = [norm_id(t) for t in raw_targets if norm_id(t) and norm_id(t) != user_id]

    if not user_id or not chat_key:
        return jsonify({"error": "user_id and chat_key required"}), 400

    key = (user_id, chat_key)
    now = time.time()
    with LOCK:
        _prune_cooldowns_and_peers(now)
        last_ts = CHAT_SYNC_LAST_AT.get(key, 0.0)
        elapsed = now - last_ts
        if last_ts and elapsed < CHAT_SYNC_COOLDOWN_SEC:
            rem = CHAT_SYNC_COOLDOWN_SEC - elapsed
            return jsonify({
                "error": "chat_sync_cooldown",
                "retry_after": int(rem),
                "retry_after_ms": int(rem * 1000),
            }), 429
        CHAT_SYNC_LAST_AT[key] = now
        PEERS[user_id] = now

        queued = 0
        for target_id in dict.fromkeys(targets):
            queue = INBOX.setdefault(target_id, [])
            pkt = {
                "id": NEXT_PACKET_ID,
                "type": "chat_data_request",
                "from": user_id,
                "to": target_id,
                "chat_key": chat_key,
                "chat_kind": chat_kind,
                "chat_id": user_id if chat_kind == "friend" else chat_id,
                "have_message_ids": [str(x) for x in have_ids],
                "requested_at": int(now * 1000),
                "server_ts": now,
            }
            if req_id:
                pkt["req_id"] = req_id
            queue.append(pkt)
            NEXT_PACKET_ID += 1
            if len(queue) > MAX_QUEUE_PER_USER:
                del queue[:-MAX_QUEUE_PER_USER]
            _notify_poll_waiters(target_id)
            queued += 1

    return jsonify({"ok": True, "cooldown_sec": CHAT_SYNC_COOLDOWN_SEC, "queued": queued})


@app.route("/ui/bundle", methods=["GET", "OPTIONS"])
def ui_bundle():
    if request.method == "OPTIONS":
        return ("", 204)

    html, sha, version = _load_ui_bundle()
    if not html:
        return jsonify({"error": "index.html not found on relay"}), 404

    is_manual = request.args.get("manual") == "1"

    if_none_match = (request.headers.get("If-None-Match") or "").strip().strip('"').lower()
    if not is_manual and if_none_match and if_none_match == sha.lower():
        resp = make_response("", 304)
        resp.headers["Cache-Control"] = "no-store"
        resp.headers["ETag"] = f'"{sha}"'
        return resp

    if is_manual:
        client_key = _client_key()
        now = time.time()
        with LOCK:
            _prune_cooldowns_and_peers(now)
            last_ts = REFEED_LAST_AT.get(client_key, 0.0)
            elapsed = now - last_ts
            if last_ts and elapsed < REFEED_COOLDOWN_SEC:
                rem = REFEED_COOLDOWN_SEC - elapsed
                return jsonify({
                    "error": "refeed_cooldown",
                    "retry_after": int(rem),
                    "retry_after_ms": int(rem * 1000),
                }), 429
            REFEED_LAST_AT[client_key] = now

    resp = jsonify({
        "ok": True,
        "version": version,
        "sha256": sha,
        "html": html,
    })
    resp.headers["Cache-Control"] = "no-store"
    resp.headers["ETag"] = f'"{sha}"'
    return resp


if __name__ == "__main__":
    port = int(os.environ.get("PORT", "5000"))
    app.run(host="0.0.0.0", port=port)