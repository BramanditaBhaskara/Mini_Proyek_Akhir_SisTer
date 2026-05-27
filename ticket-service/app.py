"""
Ticket Service — REST API + Ring-based Leader Election
Anggota 1: I Putu Bramandita Bhaskara Udiana Putra (2315101008)
"""

import os, time, threading, requests
import mysql.connector
import pika
import json
from flask import Flask, request, jsonify, render_template
from flask_cors import CORS

app = Flask(__name__)
CORS(app)

# ── Config dari environment variable ──────────────────────────────────────
NODE_ID   = int(os.getenv("NODE_ID", "1"))
NODE_PORT = int(os.getenv("NODE_PORT", "5001"))
ALL_NODES = os.getenv("ALL_NODES", "ticket-service-1:5001").split(",")
AGENT_URL = os.getenv("AGENT_SERVICE_URL", "http://agent-service:6000")

DB_CONFIG = {
    "host":     os.getenv("DB_HOST", "localhost"),
    "user":     os.getenv("DB_USER", "helpdesk"),
    "password": os.getenv("DB_PASSWORD", "helpdesk123"),
    "database": os.getenv("DB_NAME", "helpdesk_db"),
}

RMQ_CONFIG = {
    "host": os.getenv("RABBITMQ_HOST", "localhost"),
    "credentials": pika.PlainCredentials(
        os.getenv("RABBITMQ_USER", "admin"),
        os.getenv("RABBITMQ_PASS", "admin123"),
    ),
}

# ── State Leader Election ──────────────────────────────────────────────────
leader_id        = None
election_running = False


# ── DB Helper ─────────────────────────────────────────────────────────────
def get_db():
    for _ in range(10):
        try:
            return mysql.connector.connect(**DB_CONFIG)
        except Exception:
            time.sleep(3)
    raise Exception("Tidak bisa konek ke database")


# ── RabbitMQ Publisher ────────────────────────────────────────────────────
def publish_event(event_type, data):
    """Kirim event ke RabbitMQ secara async."""
    try:
        conn = pika.BlockingConnection(pika.ConnectionParameters(**RMQ_CONFIG))
        ch   = conn.channel()
        ch.queue_declare(queue="helpdesk_events", durable=True)
        ch.basic_publish(
            exchange="",
            routing_key="helpdesk_events",
            body=json.dumps({"event": event_type, "data": data}),
            properties=pika.BasicProperties(delivery_mode=2),
        )
        conn.close()
    except Exception as e:
        print(f"[RabbitMQ] Gagal publish: {e}")


# ══════════════════════════════════════════════════════════════════════════
#  RING-BASED LEADER ELECTION
# ══════════════════════════════════════════════════════════════════════════
def get_next_node():
    """Ambil node berikutnya dalam ring."""
    nodes = [n.split(":") for n in ALL_NODES]
    for i, (host, port) in enumerate(nodes):
        if int(port) == NODE_PORT:
            next_i = (i + 1) % len(nodes)
            return nodes[next_i]
    return nodes[0]


def forward_election(candidate_id):
    """Teruskan pesan election ke node berikutnya dalam ring."""
    next_host, next_port = get_next_node()
    try:
        requests.post(
            f"http://{next_host}:{next_port}/internal/election",
            json={"candidate_id": candidate_id},
            timeout=2,
        )
    except Exception as e:
        print(f"[Ring] Gagal forward ke {next_host}:{next_port} — {e}")


def start_election():
    """Mulai proses Ring Election dari node ini."""
    global election_running
    election_running = True
    print(f"[Ring] Node {NODE_ID} memulai election")
    log_election_event("election_started", None)
    forward_election(NODE_ID)


def log_election_event(event, leader):
    try:
        db = get_db()
        cur = db.cursor()
        cur.execute(
            "INSERT INTO leader_election_log (node_id, event, leader_id) VALUES (%s, %s, %s)",
            (NODE_ID, event, leader),
        )
        db.commit()
        db.close()
    except Exception as e:
        print(f"[DB] Log election error: {e}")


# ── Internal endpoint untuk Ring Election ─────────────────────────────────
@app.route("/internal/election", methods=["POST"])
def handle_election():
    global leader_id, election_running
    data = request.get_json()
    candidate = data.get("candidate_id")

    if candidate > NODE_ID:
        # Teruskan kandidat yang lebih besar
        log_election_event("message_forwarded", None)
        forward_election(candidate)

    elif candidate == NODE_ID:
        # Pesan kembali ke pengirim asal → node ini adalah leader
        leader_id        = NODE_ID
        election_running = False
        print(f"[Ring] Node {NODE_ID} terpilih sebagai LEADER")
        log_election_event("leader_elected", NODE_ID)
        # Broadcast ke semua node
        for node in ALL_NODES:
            host, port = node.split(":")
            try:
                requests.post(
                    f"http://{host}:{port}/internal/leader",
                    json={"leader_id": NODE_ID},
                    timeout=2,
                )
            except Exception:
                pass
    # candidate < NODE_ID → abaikan

    return jsonify({"status": "ok"})


@app.route("/internal/leader", methods=["POST"])
def set_leader():
    global leader_id, election_running
    data      = request.get_json()
    leader_id = data.get("leader_id")
    election_running = False
    print(f"[Ring] Leader ditetapkan: Node {leader_id}")
    return jsonify({"status": "ok"})


# ══════════════════════════════════════════════════════════════════════════
#  REST API — TICKETS
# ══════════════════════════════════════════════════════════════════════════

@app.route("/api/tickets", methods=["GET"])
def list_tickets():
    """GET semua tiket, opsional filter ?status=open&priority=high"""
    status   = request.args.get("status")
    priority = request.args.get("priority")

    db  = get_db()
    cur = db.cursor(dictionary=True)

    query  = "SELECT t.*, a.name as agent_name FROM tickets t LEFT JOIN agents a ON t.agent_id = a.id WHERE 1=1"
    params = []
    if status:
        query += " AND t.status = %s"; params.append(status)
    if priority:
        query += " AND t.priority = %s"; params.append(priority)
    query += " ORDER BY t.created_at DESC"

    cur.execute(query, params)
    tickets = cur.fetchall()
    db.close()
    return jsonify({"tickets": tickets, "count": len(tickets), "served_by": f"node-{NODE_ID}"})


@app.route("/api/tickets/<int:ticket_id>", methods=["GET"])
def get_ticket(ticket_id):
    """GET detail satu tiket."""
    db  = get_db()
    cur = db.cursor(dictionary=True)
    cur.execute(
        "SELECT t.*, a.name as agent_name FROM tickets t LEFT JOIN agents a ON t.agent_id = a.id WHERE t.id = %s",
        (ticket_id,)
    )
    ticket = cur.fetchone()
    db.close()
    if not ticket:
        return jsonify({"error": "Tiket tidak ditemukan"}), 404
    return jsonify(ticket)


@app.route("/api/tickets", methods=["POST"])
def create_ticket():
    """POST buat tiket baru."""
    data = request.get_json()
    required = ["title", "description", "created_by"]
    if not all(k in data for k in required):
        return jsonify({"error": f"Field wajib: {required}"}), 400

    db  = get_db()
    cur = db.cursor()
    cur.execute(
        "INSERT INTO tickets (title, description, priority, created_by) VALUES (%s, %s, %s, %s)",
        (data["title"], data["description"], data.get("priority", "medium"), data["created_by"]),
    )
    db.commit()
    ticket_id = cur.lastrowid
    db.close()

    # ── Kirim event ke RabbitMQ (async) ───────────────────────────────────
    publish_event("ticket_created", {
        "ticket_id":  ticket_id,
        "title":      data["title"],
        "created_by": data["created_by"],
        "priority":   data.get("priority", "medium"),
    })

    return jsonify({"message": "Tiket berhasil dibuat", "ticket_id": ticket_id}), 201


@app.route("/api/tickets/<int:ticket_id>/assign", methods=["POST"])
def assign_ticket(ticket_id):
    """
    POST assign tiket ke agent — menggunakan RPC ke Agent Service.
    Body: { "agent_id": 1 }   atau kosong → auto-assign oleh agent service
    """
    data = request.get_json() or {}

    # ── RPC call ke Agent Service ──────────────────────────────────────────
    try:
        rpc_response = requests.post(
            f"{AGENT_URL}/rpc/assign",
            json={"ticket_id": ticket_id, "agent_id": data.get("agent_id")},
            timeout=5,
        )
        result = rpc_response.json()
    except Exception as e:
        return jsonify({"error": f"Agent service tidak tersedia: {e}"}), 503

    if "error" in result:
        return jsonify(result), 400

    # Update status tiket di DB
    db  = get_db()
    cur = db.cursor()
    cur.execute(
        "UPDATE tickets SET agent_id = %s, status = 'assigned' WHERE id = %s",
        (result["agent_id"], ticket_id),
    )
    db.commit()
    db.close()

    # Publish event ke RabbitMQ
    publish_event("ticket_assigned", {
        "ticket_id": ticket_id,
        "agent_id":  result["agent_id"],
        "agent_name": result.get("agent_name"),
    })

    return jsonify({"message": "Tiket berhasil di-assign", **result})


@app.route("/api/tickets/<int:ticket_id>/status", methods=["PUT"])
def update_status(ticket_id):
    """PUT update status tiket."""
    data      = request.get_json()
    new_status = data.get("status")
    valid = ["open", "assigned", "in_progress", "resolved", "closed"]
    if new_status not in valid:
        return jsonify({"error": f"Status tidak valid. Pilihan: {valid}"}), 400

    db  = get_db()
    cur = db.cursor()
    if new_status == "resolved":
        cur.execute(
            "UPDATE tickets SET status=%s, resolved_at=NOW() WHERE id=%s",
            (new_status, ticket_id),
        )
    else:
        cur.execute("UPDATE tickets SET status=%s WHERE id=%s", (new_status, ticket_id))
    db.commit()
    db.close()

    publish_event("ticket_status_updated", {"ticket_id": ticket_id, "status": new_status})
    return jsonify({"message": f"Status tiket #{ticket_id} diubah ke '{new_status}'"})


# ── Leader Election API ────────────────────────────────────────────────────
@app.route("/api/election/start", methods=["POST"])
def api_start_election():
    threading.Thread(target=start_election, daemon=True).start()
    return jsonify({"message": f"Election dimulai dari Node {NODE_ID}"})


@app.route("/api/election/status", methods=["GET"])
def election_status():
    return jsonify({
        "current_node": NODE_ID,
        "leader_id":    leader_id,
        "election_running": election_running,
    })


# ── GUI ────────────────────────────────────────────────────────────────────
@app.route("/")
def index():
    return render_template("index.html", node_id=NODE_ID)


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5000, debug=False)