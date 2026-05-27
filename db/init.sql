-- ── Database Init: Helpdesk Ticketing System ──────────────────────────────
CREATE DATABASE IF NOT EXISTS helpdesk_db;
USE helpdesk_db;

-- ── Tabel agents ──────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS agents (
    id          INT AUTO_INCREMENT PRIMARY KEY,
    name        VARCHAR(100) NOT NULL,
    email       VARCHAR(100) NOT NULL UNIQUE,
    status      ENUM('available', 'busy', 'offline') DEFAULT 'available',
    created_at  DATETIME DEFAULT CURRENT_TIMESTAMP
);

-- ── Tabel tickets ─────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS tickets (
    id          INT AUTO_INCREMENT PRIMARY KEY,
    title       VARCHAR(200) NOT NULL,
    description TEXT NOT NULL,
    priority    ENUM('low', 'medium', 'high', 'critical') DEFAULT 'medium',
    status      ENUM('open', 'assigned', 'in_progress', 'resolved', 'closed') DEFAULT 'open',
    created_by  VARCHAR(100) NOT NULL,
    agent_id    INT,
    created_at  DATETIME DEFAULT CURRENT_TIMESTAMP,
    updated_at  DATETIME DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    resolved_at DATETIME,
    FOREIGN KEY (agent_id) REFERENCES agents(id) ON DELETE SET NULL
);

-- ── Tabel notifications (log async dari RabbitMQ) ─────────────────────────
CREATE TABLE IF NOT EXISTS notifications (
    id          INT AUTO_INCREMENT PRIMARY KEY,
    ticket_id   INT,
    event_type  VARCHAR(50) NOT NULL,  -- 'ticket_created', 'ticket_assigned', 'ticket_resolved'
    message     TEXT NOT NULL,
    recipient   VARCHAR(100) NOT NULL,
    sent_at     DATETIME DEFAULT CURRENT_TIMESTAMP,
    FOREIGN KEY (ticket_id) REFERENCES tickets(id) ON DELETE CASCADE
);

-- ── Tabel leader_election_log (untuk Ring-based) ──────────────────────────
CREATE TABLE IF NOT EXISTS leader_election_log (
    id          INT AUTO_INCREMENT PRIMARY KEY,
    node_id     INT NOT NULL,
    event       VARCHAR(50) NOT NULL,  -- 'election_started', 'message_forwarded', 'leader_elected'
    leader_id   INT,
    timestamp   DATETIME DEFAULT CURRENT_TIMESTAMP
);

-- ── Data awal: agents ─────────────────────────────────────────────────────
INSERT INTO agents (name, email, status) VALUES
    ('Budi Santoso',   'budi@helpdesk.com',   'available'),
    ('Sari Dewi',      'sari@helpdesk.com',    'available'),
    ('Eko Prasetyo',   'eko@helpdesk.com',     'available');