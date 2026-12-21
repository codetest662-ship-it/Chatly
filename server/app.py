from flask import Flask, request, jsonify, send_from_directory
from flask_cors import CORS
import os
import threading
import time
import uuid

app = Flask(__name__)
CORS(app)

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
WWW_DIR = os.path.abspath(os.path.join(BASE_DIR, "..", "www"))

# In-memory transient inbox per target user ID:
inboxes = {}
known_peers = {}  # { user_id: last_seen_ts }
counter = 0
RELAY_BOOT_ID = uuid.uuid4().hex[:12]
TTL_SECONDS = 3600
PEER_TTL_SECONDS = 86400
MAX_IMAGE_CHARS = 3_600_000
MAX_AUDIO_CHARS = 4_500_000
state_lock = threading.Lock()

ALLOWED_TYPES = {
    "chat",
    "friend_req",
    "friend_req_probe",
    "friend_req_reply",
    "friend_ack",
    "friend_cancel",
    "unfriend_user",
    "block_user",
    "unblock_user",
    "msg_edit",
    "msg_del_all",
    "msg_seen",
    "group_create",
    "group_update",
    "group_delete",
    "group_leave",
    "group_chat",
    "group_history_sync",
}


def cleanup_old_locked():
    now = time.time()
    for uid in list(inboxes.keys()):
        inboxes[uid] = [pkt for pkt in inboxes[uid] if now - pkt.get("ts", now) < TTL_SECONDS]
        if not inboxes[uid]:
            del inboxes[uid]
    for uid in list(known_peers.keys()):
        if now - known_peers[uid] > PEER_TTL_SECONDS:
            del known_peers[uid]


def enqueue_packet_locked(target, pkt_type, sender, data, extra=None):
    global counter
    counter += 1
    extra = extra or {}
    client_ts = data.get("ts")
    try:
        ts_val = float(client_ts)
        if ts_val > 1e12:
            ts_val = ts_val / 1000.0
    except (TypeError, ValueError):
        ts_val = time.time()

    raw_status = str(data.get("status", "")).strip().lower()
    if pkt_type == "friend_req_reply" and not raw_status:
        raw_status = "presence"

    history_chunk = data.get("history_chunk") if pkt_type == "group_history_sync" and isinstance(data.get("history_chunk"), list) else None
    if history_chunk is not None:
        history_chunk = history_chunk[:25]

    packet = {
        "id": counter,
        "type": pkt_type,
        "msg_id": data.get("msg_id"),
        "from": sender,
        "from_name": str(data.get("from_name", ""))[:120] if data.get("from_name") else "",
        "to": target,
        "group_id": str(data.get("group_id", "")) if data.get("group_id") else None,
        "text": str(data.get("text", ""))[:2000] if pkt_type in {"chat", "group_chat", "msg_edit"} else "",
        "image": extra.get("image"),
        "audio": extra.get("audio"),
        "reply_to": data.get("reply_to") if isinstance(data.get("reply_to"), dict) else None,
        "status": raw_status if pkt_type in {"friend_ack", "friend_req_reply"} else "",
        "req_id": str(data.get("req_id", "")) if data.get("req_id") else "",
        "group": data.get("group") if pkt_type == "group_create" and isinstance(data.get("group"), dict) else None,
        "name": str(data.get("name", ""))[:120] if data.get("name") else None,
        "members": data.get("members") if isinstance(data.get("members"), list) else None,
        "banned": data.get("banned") if isinstance(data.get("banned"), list) else None,
        "ownerId": str(data.get("ownerId", "")) if data.get("ownerId") else None,
        "prevOwnerId": str(data.get("prevOwnerId", "")) if data.get("prevOwnerId") else None,
        "history_chunk": history_chunk,
        "chunk_index": int(data.get("chunk_index", 0)) if pkt_type == "group_history_sync" else 0,
        "chunk_total": int(data.get("chunk_total", 1)) if pkt_type == "group_history_sync" else 1,
        "ts": ts_val,
    }
    inboxes.setdefault(target, []).append(packet)
    return counter


@app.get("/")
@app.get("/index.html")
def serve_index():
    if os.path.exists(os.path.join(BASE_DIR, "index.html")):
        return send_from_directory(BASE_DIR, "index.html")
    return send_from_directory(WWW_DIR, "index.html")


@app.get("/health")
def health():
    with state_lock:
        peers_count = len(known_peers)
        queued_count = sum(len(v) for v in inboxes.values())
    return jsonify({
        "status": "ok",
        "app": "Chatly Relay",
        "relay_boot_id": RELAY_BOOT_ID,
        "peers_count": peers_count,
        "queued_count": queued_count,
    }), 200


@app.post("/register_peer")
def register_peer():
    data = request.get_json(silent=True) or {}
    user_id = str(data.get("user_id", "")).strip().upper()
    if not user_id:
        return jsonify({"error": "user_id required"}), 400
    with state_lock:
        cleanup_old_locked()
        known_peers[user_id] = time.time()
        peers_count = len(known_peers)
    return jsonify({"registered": True, "peers_count": peers_count, "relay_boot_id": RELAY_BOOT_ID}), 200


@app.post("/requests/refresh")
def refresh_requests():
    data = request.get_json(silent=True) or {}
    user_id = str(data.get("user_id", "")).strip().upper()
    if not user_id:
        return jsonify({"error": "user_id required"}), 400

    now = time.time()
    with state_lock:
        cleanup_old_locked()
        known_peers[user_id] = now
        probed = []
        for peer_id in list(known_peers.keys()):
            if peer_id == user_id:
                continue
            enqueue_packet_locked(
                target=peer_id,
                pkt_type="friend_req_probe",
                sender=user_id,
                data={"from_name": data.get("from_name", ""), "req_id": f"PRB-{int(now * 1000)}"},
            )
            probed.append(peer_id)

    return jsonify({"probed": len(probed), "peers": probed, "relay_boot_id": RELAY_BOOT_ID}), 200


@app.post("/signal")
def send_signal():
    data = request.get_json(silent=True) or {}

    pkt_type = str(data.get("type", "")).strip()
    sender = str(data.get("from", "")).strip().upper()
    target = str(data.get("to", "")).strip().upper()
    raw_targets = data.get("to_many", [])
    if not isinstance(raw_targets, list):
        raw_targets = []
    targets = list(dict.fromkeys(
        str(item).strip().upper() for item in raw_targets
        if isinstance(item, (str, int)) and str(item).strip()
    ))
    if target and target not in targets:
        targets.insert(0, target)

    if pkt_type not in ALLOWED_TYPES or not sender or not targets:
        return jsonify({"error": "Invalid signal payload"}), 400
    if pkt_type in {"msg_edit", "msg_del_all"} and not data.get("msg_id"):
        return jsonify({"error": "msg_id required for message controls"}), 400
    if pkt_type == "msg_edit":
        edited_text = data.get("text")
        if not isinstance(edited_text, str) or not edited_text.strip():
            return jsonify({"error": "text required for message edits"}), 400

    image = data.get("image")
    if isinstance(image, str):
        if not image.startswith("data:image/"):
            return jsonify({"error": "Invalid image format"}), 400
        if len(image) > MAX_IMAGE_CHARS:
            return jsonify({"error": "Image too large"}), 413
    else:
        image = None

    audio = data.get("audio")
    if isinstance(audio, str):
        if not audio.startswith("data:audio/"):
            return jsonify({"error": "Invalid audio format"}), 400
        if len(audio) > MAX_AUDIO_CHARS:
            return jsonify({"error": "Audio too large"}), 413
    else:
        audio = None

    with state_lock:
        cleanup_old_locked()
        known_peers[sender] = time.time()
        queued = []
        inbox_lengths = {}
        for recipient in targets:
            if recipient == sender:
                continue
            known_peers.setdefault(recipient, time.time())
            pkt_id = enqueue_packet_locked(
                target=recipient,
                pkt_type=pkt_type,
                sender=sender,
                data=data,
                extra={
                    "image": image if pkt_type in {"chat", "group_chat"} else None,
                    "audio": audio if pkt_type in {"chat", "group_chat"} else None,
                },
            )
            queued.append(pkt_id)
            inbox_lengths[recipient] = len(inboxes.get(recipient, []))
    if not queued:
        return jsonify({"error": "No valid recipients"}), 400
    return jsonify({
        "queued": True,
        "packet_id": queued[0],
        "packet_ids": queued,
        "queued_count": len(queued),
        "target_inbox_len": inbox_lengths.get(target, next(iter(inbox_lengths.values()), 0)),
        "target_inbox_lengths": inbox_lengths,
        "relay_boot_id": RELAY_BOOT_ID,
    }), 201


@app.get("/poll")
def poll():
    user_id = str(request.args.get("user_id", "")).strip().upper()
    try:
        since_id = int(request.args.get("since_id", "0"))
    except ValueError:
        since_id = 0

    if not user_id:
        return jsonify({"error": "user_id required"}), 400

    with state_lock:
        cleanup_old_locked()
        known_peers[user_id] = time.time()
        raw_inbox = inboxes.get(user_id, [])
        max_id_in_inbox = raw_inbox[-1]["id"] if raw_inbox else 0
        effective_since = 0 if (since_id > 0 and max_id_in_inbox == 0 and counter == 0) else since_id
        items = [dict(pkt) for pkt in raw_inbox if pkt["id"] > effective_since]
    return jsonify({
        "items": items,
        "relay_boot_id": RELAY_BOOT_ID,
        "cursor_reset": effective_since != since_id,
    }), 200


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5000)