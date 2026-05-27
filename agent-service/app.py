"""
Agent Service — RPC endpoint untuk assign tiket ke agent
Anggota 3: Ketut Bintang Galang Putra (2315101024)
"""

import os, time
import mysql.connector
from flask import Flask, request, jsonify
from flask_cors import CORS

app = Flask(__name__)
CORS(app)

DB_CONFIG = {
    "host":     os.getenv("DB_HOST", "localhost"),
    "user":     os.getenv("DB_USER", "helpdesk"),
    "password": os.getenv("DB_PASSWORD", "helpdesk123"),
    "database": os.getenv("DB_NAME", "helpdesk_db"),
}


def get_db():
    for _ in range(10):
        try:
            return mysql.connector.connect(**DB_CONFIG)
        except Exception:
            time.sleep(3)
    raise Exception("Tidak bisa konek ke database")


# ── REST API — Agents ─────────────────────────────────────────────────────

@app.route("/api/agents", methods=["GET"])
def list_agents():
    """GET semua agent."""
    db  = get_db()
    cur = db.cursor(dictionary=True)
    cur.execute("SELECT * FROM agents ORDER BY id")
    agents = cur.fetchall()
    db.close()
    return jsonify({"agents": agents})


@app.route("/api/agents/<int:agent_id>", methods=["GET"])
def get_agent(agent_id):
    db  = get_db()
    cur = db.cursor(dictionary=True)
    cur.execute("SELECT * FROM agents WHERE id = %s", (agent_id,))
    agent = cur.fetchone()
    db.close()
    if not agent:
        return jsonify({"error": "Agent tidak ditemukan"}), 404
    return jsonify(agent)


@app.route("/api/agents/<int:agent_id>/status", methods=["PUT"])
def update_agent_status(agent_id):
    data   = request.get_json()
    status = data.get("status")
    valid  = ["available", "busy", "offline"]
    if status not in valid:
        return jsonify({"error": f"Status tidak valid. Pilihan: {valid}"}), 400

    db  = get_db()
    cur = db.cursor()
    cur.execute("UPDATE agents SET status = %s WHERE id = %s", (status, agent_id))
    db.commit()
    db.close()
    return jsonify({"message": f"Status agent #{agent_id} diubah ke '{status}'"})


# ── RPC Endpoint (dipanggil oleh Ticket Service) ──────────────────────────

@app.route("/rpc/assign", methods=["POST"])
def rpc_assign():
    """
    RPC: Assign tiket ke agent.
    - Jika agent_id diberikan → assign ke agent spesifik
    - Jika tidak → auto-assign ke agent 'available' secara round-robin
    """
    data      = request.get_json()
    ticket_id = data.get("ticket_id")
    agent_id  = data.get("agent_id")

    db  = get_db()
    cur = db.cursor(dictionary=True)

    if agent_id:
        # Assign ke agent spesifik
        cur.execute("SELECT * FROM agents WHERE id = %s AND status != 'offline'", (agent_id,))
        agent = cur.fetchone()
        if not agent:
            db.close()
            return jsonify({"error": "Agent tidak tersedia"}), 400
    else:
        # Auto-assign: cari agent available
        cur.execute(
            "SELECT * FROM agents WHERE status = 'available' ORDER BY id LIMIT 1"
        )
        agent = cur.fetchone()
        if not agent:
            db.close()
            return jsonify({"error": "Tidak ada agent yang available"}), 400

    # Set agent menjadi busy
    cur.execute("UPDATE agents SET status = 'busy' WHERE id = %s", (agent["id"],))
    db.commit()
    db.close()

    return jsonify({
        "agent_id":   agent["id"],
        "agent_name": agent["name"],
        "agent_email": agent["email"],
        "message":    f"Tiket #{ticket_id} di-assign ke {agent['name']}",
    })


@app.route("/health", methods=["GET"])
def health():
    return jsonify({"status": "ok", "service": "agent-service"})


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=6000, debug=False)