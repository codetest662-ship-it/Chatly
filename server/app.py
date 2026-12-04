from flask import Flask, request, jsonify
from flask_cors import CORS
import time

app = Flask(__name__)
CORS(app)

# In-memory transient inbox per target user ID:
# { target_id: [ { "id": 1, "type": "...", "from": "...", "to": "...", ... } ] }
inboxes = {}
counter = 0
TTL_SECONDS = 3600  # expire unread transient packets after 1 hour


def cleanup_old():
    now = time.time()
    for uid in list(inboxes.keys()):
        inboxes[uid] = [pkt for pkt in inboxes[uid] if now - pkt.get("ts", now) < TTL_SECONDS]
        if not inboxes[uid]:
            del inboxes[uid]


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

    if pkt_type not in {"chat", "friend_req", "friend_ack"} or not sender or not target:
        return jsonify({"error": "Invalid signal payload"}), 400

    counter += 1
    packet = {
        "id": counter,
        "type": pkt_type,
        "from": sender,
        "to": target,
        "text": str(data.get("text", ""))[:1000] if pkt_type == "chat" else "",
        "status": str(data.get("status", "")) if pkt_type == "friend_ack" else "",
        "req_id": str(data.get("req_id", "")) if data.get("req_id") else "",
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