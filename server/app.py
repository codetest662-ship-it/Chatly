import hashlib
import os
import re
import threading
import time
import uuid
from pathlib import Path
import json
from flask import Flask, Response, jsonify, make_response, request, send_from_directory, stream_with_context

app = Flask(__name__)

BASE_DIR = Path(__file__).resolve().parent
RELAY_BOOT_ID = str(uuid.uuid4())
REFEED_COOLDOWN_SEC = 1               # 1s
CHAT_SYNC_COOLDOWN_SEC = 300          # 5 minutes per chat
MAX_QUEUE_PER_USER = 500
MAX_PEERS = 5000
MAX_SIGNAL_BYTES = 262_144            # 256 KB per signal packet
MAX_HAVE_IDS = 500
MAX_TARGETS = 100
MAX_BATCH_SIGNALS = 100
MAX_ID_LEN = 64
MAX_TYPE_LEN = 64
MAX_NAME_LEN = 120
MAX_KEY_LEN = 128
PEER_TTL_SEC = 7 * 86400              # 7 days
SIGNAL_RATE_LIMIT_WINDOW_SEC = 10.0
SIGNAL_RATE_LIMIT_MAX = 60

LOCK = threading.Lock()
PEERS = {}               # user_id -> last_seen_ts
INBOX = {}               # user_id -> list of packets
NEXT_PACKET_ID = 1
REFEED_LAST_AT = {}      # client_key -> last_ts
CHAT_SYNC_LAST_AT = {}   # (user_id, chat_key) -> last_ts
SIGNAL_RATE_HITS = {}    # client_key -> list[ts]

SSE_SUBSCRIBERS = {}     # user_id -> set[dict(cond=Condition, events=list[dict])]
SSE_KEEPALIVE_SEC = 10.0
SSE_MAX_BUFFERED_PER_CONN = 256
SSE_MAX_STREAM_SEC = 55.0



def _prune_inbox_acked_locked(user_id: str, ack_id: int) -> int:
    if ack_id <= 0:
        return 0
    queue = INBOX.get(user_id)
    if not queue:
        return 0
    before = len(queue)
    INBOX[user_id] = [p for p in queue if p.get("id", 0) > ack_id]
    return before - len(INBOX[user_id])

def _publish_sse_locked(user_id: str, pkt: dict) -> None:
    subs = SSE_SUBSCRIBERS.get(user_id)
    if not subs:
        return
    for sub in list(subs):
        events = sub["events"]
        events.append(pkt)
        if len(events) > SSE_MAX_BUFFERED_PER_CONN:
            del events[:-SSE_MAX_BUFFERED_PER_CONN]
        sub["cond"].notify_all()


def _format_sse_event(event_name: str, payload: dict, event_id: int | None = None) -> str:
    lines = []
    if event_id is not None:
        lines.append(f"id: {event_id}")
    lines.append(f"event: {event_name}")
    lines.append(f"data: {json.dumps(payload, separators=(',', ':'))}")
    return "\n".join(lines) + "\n\n"

_ID_RE = re.compile(r"^[A-Z0-9_\-:.@]{1,64}$")


def norm_id(val: object) -> str:
    if not isinstance(val, (str, int)):
        return ""
    cleaned = str(val).strip().upper()[:MAX_ID_LEN]
    if not cleaned or not _ID_RE.match(cleaned):
        return ""
    return cleaned


def _safe_int(val: object, default: int = 0) -> int:
    try:
        parsed = int(val)
        return parsed if parsed >= 0 else default
    except (TypeError, ValueError):
        return default


def _bounded_str(val: object, max_len: int, default: str = "") -> str:
    if not isinstance(val, str):
        return default
    cleaned = val.strip()
    return cleaned[:max_len] if cleaned else default


def _client_key() -> str:
    # Only honor X-Forwarded-For when explicitly enabled behind a trusted proxy.
    if os.environ.get("TRUST_PROXY_HEADERS", "").strip() == "1":
        fwd = request.headers.get("X-Forwarded-For", "")
        if fwd:
            candidate = fwd.split(",")[0].strip()[:64]
            if candidate:
                return candidate
    return (request.remote_addr or "unknown")[:64]


def _prune_cooldowns_and_peers(now: float) -> None:
    expired_refeed = [k for k, ts in REFEED_LAST_AT.items() if (now - ts) > max(REFEED_COOLDOWN_SEC * 4, 3600)]
    for k in expired_refeed:
        del REFEED_LAST_AT[k]

    expired_sync = [k for k, ts in CHAT_SYNC_LAST_AT.items() if (now - ts) > CHAT_SYNC_COOLDOWN_SEC * 2]
    for k in expired_sync:
        del CHAT_SYNC_LAST_AT[k]

    stale_hits = []
    for k, hits in SIGNAL_RATE_HITS.items():
        recent = [ts for ts in hits if (now - ts) <= SIGNAL_RATE_LIMIT_WINDOW_SEC]
        if recent:
            SIGNAL_RATE_HITS[k] = recent
        else:
            stale_hits.append(k)
    for k in stale_hits:
        del SIGNAL_RATE_HITS[k]

    stale_peers = [pid for pid, ts in PEERS.items() if (now - ts) > PEER_TTL_SEC]
    for pid in stale_peers:
        del PEERS[pid]
        INBOX.pop(pid, None)

    if len(PEERS) > MAX_PEERS:
        oldest = sorted(PEERS.items(), key=lambda item: item[1])[: len(PEERS) - MAX_PEERS]
        for pid, _ in oldest:
            PEERS.pop(pid, None)
            INBOX.pop(pid, None)


_UI_BUNDLE_CACHE = {"path": None, "mtime_ns": None, "html": None, "sha256": None, "version": None}


def _load_ui_bundle():
    candidates = [
        BASE_DIR / "server" / "index.html",
        BASE_DIR / "index.html",
        BASE_DIR / "index_6.html",
        BASE_DIR / "index_5.html",
        BASE_DIR / "index_4.html",
        BASE_DIR / "index_3.html",
        BASE_DIR / "templates" / "index.html",
        BASE_DIR / "static" / "index.html",
    ]
    for path in candidates:
        resolved = path.resolve()
        if resolved.is_relative_to(BASE_DIR) and resolved.is_file():
            stat = resolved.stat()
            if (
                _UI_BUNDLE_CACHE["path"] == str(resolved)
                and _UI_BUNDLE_CACHE["mtime_ns"] == stat.st_mtime_ns
                and _UI_BUNDLE_CACHE["html"] is not None
            ):
                return _UI_BUNDLE_CACHE["html"], _UI_BUNDLE_CACHE["sha256"], _UI_BUNDLE_CACHE["version"]
            html = resolved.read_text(encoding="utf-8")
            sha256 = hashlib.sha256(html.encode("utf-8")).hexdigest()
            version = str(resolved.relative_to(BASE_DIR))
            _UI_BUNDLE_CACHE.update({
                "path": str(resolved),
                "mtime_ns": stat.st_mtime_ns,
                "html": html,
                "sha256": sha256,
                "version": version,
            })
            return html, sha256, version
    return None, None, None


def _read_json_body(max_bytes: int = MAX_SIGNAL_BYTES):
    content_length = request.content_length
    if content_length is not None and content_length > max_bytes:
        return None, (jsonify({"error": "payload_too_large"}), 413)
    raw = request.get_data(cache=True, as_text=False)
    if len(raw) > max_bytes:
        return None, (jsonify({"error": "payload_too_large"}), 413)
    body = request.get_json(silent=True)
    if not isinstance(body, dict):
        return None, (jsonify({"error": "invalid_json"}), 400)
    return body, None


@app.after_request
def add_cors_headers(resp):
    allowed_origin = os.environ.get("CORS_ALLOW_ORIGIN", "*").strip() or "*"
    resp.headers["Access-Control-Allow-Origin"] = allowed_origin
    resp.headers["Access-Control-Allow-Headers"] = "Content-Type, Authorization, If-None-Match, Cache-Control, Last-Event-ID"
    resp.headers["Access-Control-Allow-Methods"] = "GET, POST, OPTIONS"
    resp.headers["X-Content-Type-Options"] = "nosniff"
    resp.headers["X-Frame-Options"] = "DENY"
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
    body, err = _read_json_body(max_bytes=4096)
    if err:
        return err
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
    body, err = _read_json_body(max_bytes=MAX_SIGNAL_BYTES)
    if err:
        return err

    to_id = norm_id(body.get("to"))
    from_id = norm_id(body.get("from"))
    pkt_type = _bounded_str(body.get("type"), MAX_TYPE_LEN)
    if not to_id or not pkt_type:
        return jsonify({"error": "to and type required"}), 400
    if from_id and to_id == from_id:
        return jsonify({"ok": True, "skipped_self": True, "relay_boot_id": RELAY_BOOT_ID})

    client_key = _client_key()
    with LOCK:
        now = time.time()
        _prune_cooldowns_and_peers(now)

        hits = [ts for ts in SIGNAL_RATE_HITS.get(client_key, []) if (now - ts) <= SIGNAL_RATE_LIMIT_WINDOW_SEC]
        if len(hits) >= SIGNAL_RATE_LIMIT_MAX:
            SIGNAL_RATE_HITS[client_key] = hits
            return jsonify({"error": "signal_rate_limited", "retry_after": int(SIGNAL_RATE_LIMIT_WINDOW_SEC)}), 429
        hits.append(now)
        SIGNAL_RATE_HITS[client_key] = hits

        if from_id:
            PEERS[from_id] = now
        queue = INBOX.setdefault(to_id, [])
        pkt = dict(body)
        pkt["id"] = NEXT_PACKET_ID
        pkt["type"] = pkt_type
        pkt["from"] = from_id
        pkt["to"] = to_id
        pkt["server_ts"] = now
        NEXT_PACKET_ID += 1
        queue.append(pkt)
        if len(queue) > MAX_QUEUE_PER_USER:
            del queue[:-MAX_QUEUE_PER_USER]
        packet_id = pkt["id"]
        _publish_sse_locked(to_id, pkt)

    return jsonify({"ok": True, "packet_id": packet_id, "relay_boot_id": RELAY_BOOT_ID})




@app.route("/ack", methods=["POST", "OPTIONS"])
def ack_inbox():
    if request.method == "OPTIONS":
        return ("", 204)
    body, err = _read_json_body(max_bytes=4096)
    if err:
        return err
    user_id = norm_id(body.get("user_id"))
    ack_id = _safe_int(body.get("ack_id"), 0)
    if not user_id:
        return jsonify({"error": "user_id required"}), 400
    now = time.time()
    with LOCK:
        _prune_cooldowns_and_peers(now)
        PEERS[user_id] = now
        removed = _prune_inbox_acked_locked(user_id, ack_id)
    return jsonify({"ok": True, "removed": removed, "relay_boot_id": RELAY_BOOT_ID})


@app.route("/batch_signal", methods=["POST", "OPTIONS"])
def batch_signal():
    if request.method == "OPTIONS":
        return ("", 204)
    global NEXT_PACKET_ID
    body, err = _read_json_body(max_bytes=MAX_SIGNAL_BYTES * 4)
    if err:
        return err
    items = body.get("items")
    if not isinstance(items, list) or not items:
        return jsonify({"error": "items required"}), 400
    if len(items) > MAX_BATCH_SIGNALS:
        return jsonify({"error": "too_many_items"}), 400

    client_key = _client_key()
    results = []
    with LOCK:
        now = time.time()
        _prune_cooldowns_and_peers(now)

        hits = [ts for ts in SIGNAL_RATE_HITS.get(client_key, []) if (now - ts) <= SIGNAL_RATE_LIMIT_WINDOW_SEC]
        if len(hits) + len(items) > SIGNAL_RATE_LIMIT_MAX * 4:
            SIGNAL_RATE_HITS[client_key] = hits
            return jsonify({"error": "signal_rate_limited", "retry_after": int(SIGNAL_RATE_LIMIT_WINDOW_SEC)}), 429

        for item in items:
            if not isinstance(item, dict):
                continue
            to_id = norm_id(item.get("to"))
            from_id = norm_id(item.get("from"))
            pkt_type = _bounded_str(item.get("type"), MAX_TYPE_LEN)
            if not to_id or not pkt_type:
                continue
            if from_id and to_id == from_id:
                results.append({"to": to_id, "skipped_self": True})
                continue
            hits.append(now)
            if from_id:
                PEERS[from_id] = now
            queue = INBOX.setdefault(to_id, [])
            pkt = dict(item)
            pkt["id"] = NEXT_PACKET_ID
            pkt["type"] = pkt_type
            pkt["from"] = from_id
            pkt["to"] = to_id
            pkt["server_ts"] = now
            NEXT_PACKET_ID += 1
            queue.append(pkt)
            if len(queue) > MAX_QUEUE_PER_USER:
                del queue[:-MAX_QUEUE_PER_USER]
            _publish_sse_locked(to_id, pkt)
            results.append({"to": to_id, "packet_id": pkt["id"]})

        SIGNAL_RATE_HITS[client_key] = hits

    return jsonify({"ok": True, "count": len(results), "results": results, "relay_boot_id": RELAY_BOOT_ID})

@app.route("/poll", methods=["GET"])
def poll():
    user_id = norm_id(request.args.get("user_id"))
    since_id = _safe_int(request.args.get("since_id"), 0)
    ack_id = _safe_int(request.args.get("ack_id"), 0)
    if not user_id:
        return jsonify({"error": "user_id required"}), 400

    now = time.time()
    with LOCK:
        _prune_cooldowns_and_peers(now)
        PEERS[user_id] = now
        if ack_id > 0:
            _prune_inbox_acked_locked(user_id, ack_id)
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
    body, err = _read_json_body(max_bytes=8192)
    if err:
        return err

    user_id = norm_id(body.get("user_id"))
    from_name = _bounded_str(body.get("from_name"), MAX_NAME_LEN, default=user_id)
    if not user_id:
        return jsonify({"error": "user_id required"}), 400

    with LOCK:
        now = time.time()
        _prune_cooldowns_and_peers(now)
        PEERS[user_id] = now
        targets = [pid for pid in PEERS.keys() if pid != user_id][:MAX_TARGETS]
        for pid in targets:
            queue = INBOX.setdefault(pid, [])
            pkt_id = NEXT_PACKET_ID
            NEXT_PACKET_ID += 1
            probe_pkt = {
                "id": pkt_id,
                "type": "friend_req_probe",
                "from": user_id,
                "from_name": from_name,
                "to": pid,
                "server_ts": now,
            }
            queue.append(probe_pkt)
            _publish_sse_locked(pid, probe_pkt)
            if len(queue) > MAX_QUEUE_PER_USER:
                del queue[:-MAX_QUEUE_PER_USER]

    return jsonify({"ok": True, "probed": len(targets)})


@app.route("/chat_sync/request", methods=["POST", "OPTIONS"])
def chat_sync_request():
    if request.method == "OPTIONS":
        return ("", 204)
    global NEXT_PACKET_ID
    body, err = _read_json_body(max_bytes=65536)
    if err:
        return err

    user_id = norm_id(body.get("user_id"))
    req_id = _bounded_str(body.get("req_id"), MAX_KEY_LEN)
    chat_key = _bounded_str(body.get("chat_key"), MAX_KEY_LEN)
    chat_kind = "group" if body.get("chat_kind") == "group" else "friend"
    chat_id = _bounded_str(body.get("chat_id"), MAX_ID_LEN)
    raw_have_ids = body.get("have_message_ids") if isinstance(body.get("have_message_ids"), list) else []
    have_ids = [_bounded_str(x, MAX_ID_LEN) for x in raw_have_ids[:MAX_HAVE_IDS] if _bounded_str(x, MAX_ID_LEN)]
    raw_targets = body.get("targets") if isinstance(body.get("targets"), list) else []
    targets = [norm_id(t) for t in raw_targets[:MAX_TARGETS] if norm_id(t) and norm_id(t) != user_id]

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
                "have_message_ids": have_ids,
                "requested_at": int(now * 1000),
                "server_ts": now,
            }
            if req_id:
                pkt["req_id"] = req_id
            queue.append(pkt)
            _publish_sse_locked(target_id, pkt)
            NEXT_PACKET_ID += 1
            if len(queue) > MAX_QUEUE_PER_USER:
                del queue[:-MAX_QUEUE_PER_USER]
            queued += 1

    return jsonify({"ok": True, "cooldown_sec": CHAT_SYNC_COOLDOWN_SEC, "queued": queued})

@app.route("/stream", methods=["GET", "OPTIONS"])
def stream():
    if request.method == "OPTIONS":
        resp = make_response("", 204)
        resp.headers["Access-Control-Allow-Origin"] = os.environ.get("CORS_ALLOW_ORIGIN", "*").strip() or "*"
        resp.headers["Access-Control-Allow-Headers"] = "Content-Type, Authorization, If-None-Match, Cache-Control, Last-Event-ID"
        resp.headers["Access-Control-Allow-Methods"] = "GET, POST, OPTIONS"
        return resp
    user_id = norm_id(request.args.get("user_id"))
    last_hdr = request.headers.get("Last-Event-ID")
    since_id = _safe_int(last_hdr if last_hdr is not None else request.args.get("since_id"), 0)
    if not user_id:
        return jsonify({"error": "user_id required"}), 400

    cond = threading.Condition(LOCK)
    sub = {"cond": cond, "events": []}

    with LOCK:
        now = time.time()
        _prune_cooldowns_and_peers(now)
        PEERS[user_id] = now
        queue = INBOX.get(user_id, [])
        cursor_reset = False
        if since_id > 0 and (not queue or since_id > queue[-1]["id"]):
            since_id = 0
            cursor_reset = True
        backlog = [p for p in queue if p["id"] > since_id]
        last_sent_id = since_id
        SSE_SUBSCRIBERS.setdefault(user_id, set()).add(sub)

    @stream_with_context
    def generate():
        nonlocal last_sent_id
        try:
            yield "retry: 1000\n\n"
            yield ": stream-open" + (" " * 2048) + "\n\n"
            yield _format_sse_event("hello", {
                "ok": True,
                "relay_boot_id": RELAY_BOOT_ID,
                "cursor_reset": cursor_reset,
            }, event_id=last_sent_id if last_sent_id > 0 else None)
            if backlog:
                last_sent_id = max(last_sent_id, max(p["id"] for p in backlog))
                yield _format_sse_event("signal", {
                    "ok": True,
                    "relay_boot_id": RELAY_BOOT_ID,
                    "cursor_reset": cursor_reset,
                    "items": backlog,
                }, event_id=last_sent_id)

            started_at = time.monotonic()
            while (time.monotonic() - started_at) < SSE_MAX_STREAM_SEC:
                with LOCK:
                    PEERS[user_id] = time.time()
                    if not sub["events"]:
                        cond.wait(timeout=SSE_KEEPALIVE_SEC)
                    pending = list(sub["events"])
                    sub["events"].clear()

                fresh = [p for p in pending if p.get("id", 0) > last_sent_id]
                if fresh:
                    last_sent_id = max(last_sent_id, max(p["id"] for p in fresh))
                    yield _format_sse_event("signal", {
                        "ok": True,
                        "relay_boot_id": RELAY_BOOT_ID,
                        "cursor_reset": False,
                        "items": fresh,
                    }, event_id=last_sent_id)
                else:
                    yield ": keepalive\n\n"
            yield "retry: 1000\n\n"
        except GeneratorExit:
            pass
        finally:
            with LOCK:
                subs = SSE_SUBSCRIBERS.get(user_id)
                if subs:
                    subs.discard(sub)
                    if not subs:
                        SSE_SUBSCRIBERS.pop(user_id, None)

    resp = Response(stream_with_context(generate()), mimetype="text/event-stream")
    resp.headers["Cache-Control"] = "no-cache, no-store, no-transform"
    resp.headers["X-Accel-Buffering"] = "no"
    resp.headers["Connection"] = "keep-alive"
    resp.headers["Content-Encoding"] = "none"
    resp.headers["Access-Control-Allow-Origin"] = os.environ.get("CORS_ALLOW_ORIGIN", "*").strip() or "*"
    return resp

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
    debug = os.environ.get("FLASK_DEBUG", "0").strip() == "1"
    app.run(host="0.0.0.0", port=port, debug=debug)
