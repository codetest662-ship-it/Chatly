from flask import Flask, request, jsonify, send_from_directory
from flask_cors import CORS
import os
import time

app = Flask(__name__)
CORS(app)

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
WWW_DIR = os.path.abspath(os.path.join(BASE_DIR, "..", "www"))

# In-memory transient inbox per target user ID:
# { target_id: [ { "id": 1, "type": "...", "from": "...", "to": "...", ... } ] }
inboxes = {}
counter = 0
TTL_SECONDS = 3600  # expire unread transient packets after 1 hour
MAX_IMAGE_CHARS = 1_500_000  # ~1.1MB base64 data URL cap to protect Render memory

ALLOWED_TYPES = {
    "chat",
    "friend_req",
    "friend_ack",
    "unfriend_user",
    "block_user",
    "unblock_user",
    "msg_edit",
    "msg_del_all",
    "group_create",
    "group_update",
    "group_chat",
}


def cleanup_old():
    now = time.time()
    for uid in list(inboxes.keys()):
        inboxes[uid] = [pkt for pkt in inboxes[uid] if now - pkt.get("ts", now) < TTL_SECONDS]
        if not inboxes[uid]:
            del inboxes[uid]


@app.get("/")
@app.get("/index.html")
def serve_index():
    if os.path.exists(os.path.join(BASE_DIR, "index.html")):
        return send_from_directory(BASE_DIR, "index.html")
    return send_from_directory(WWW_DIR, "index.html")

@app.get("/health")
def health():
    return jsonify({"status": "ok", "app": "Chatly Relay"}), 200


@app.post("/signal")
def send_signal():
    global counter
    cleanup_old()
    data = request.get_json(silent=True) or {}

    pkt_type = str(data.get("type", "")).strip()
    sender = str(data.get("from", "")).strip()
    target = str(data.get("to", "")).strip()

    if pkt_type not in ALLOWED_TYPES or not sender or not target:
        return jsonify({"error": "Invalid signal payload"}), 400

    image = data.get("image")
    if isinstance(image, str):
        if not image.startswith("data:image/"):
            return jsonify({"error": "Invalid image format"}), 400
        if len(image) > MAX_IMAGE_CHARS:
            return jsonify({"error": "Image too large"}), 413
    else:
        image = None

    counter += 1
    packet = {
        "id": counter,
        "type": pkt_type,
        "msg_id": data.get("msg_id"),
        "from": sender,
        "from_name": str(data.get("from_name", ""))[:120] if data.get("from_name") else "",
        "to": target,
        "group_id": str(data.get("group_id", "")) if data.get("group_id") else None,
        "text": str(data.get("text", ""))[:2000] if pkt_type in {"chat", "group_chat", "msg_edit"} else "",
        "image": image if pkt_type in {"chat", "group_chat"} else None,
        "reply_to": data.get("reply_to") if isinstance(data.get("reply_to"), dict) else None,
        "status": str(data.get("status", "")) if pkt_type == "friend_ack" else "",
        "req_id": str(data.get("req_id", "")) if data.get("req_id") else "",
        "group": data.get("group") if pkt_type == "group_create" and isinstance(data.get("group"), dict) else None,
        "name": str(data.get("name", ""))[:120] if data.get("name") else None,
        "members": data.get("members") if isinstance(data.get("members"), list) else None,
        "banned": data.get("banned") if isinstance(data.get("banned"), list) else None,
        "ownerId": str(data.get("ownerId", "")) if data.get("ownerId") else None,
        "ts": time.time(),
    }

    inboxes.setdefault(target, []).append(packet)
    return jsonify({"queued": True, "packet_id": counter}), 201


@app.get("/poll")
def poll():
    cleanup_old()
    user_id = str(request.args.get("user_id", "")).strip()
    try:
        since_id = int(request.args.get("since_id", "0"))
    except ValueError:
        since_id = 0

    if not user_id:
        return jsonify({"error": "user_id required"}), 400

    items = [pkt for pkt in inboxes.get(user_id, []) if pkt["id"] > since_id]
    return jsonify({"items": items}), 200


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5000)