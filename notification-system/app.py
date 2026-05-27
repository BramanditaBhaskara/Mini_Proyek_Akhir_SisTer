"""
Notification Service — RabbitMQ Consumer (Async Workflow)
Anggota 2: Gede Krisna Anggaradana (2315101022)
"""

import os, time, json
import pika
import mysql.connector

DB_CONFIG = {
    "host":     os.getenv("DB_HOST", "localhost"),
    "user":     os.getenv("DB_USER", "helpdesk"),
    "password": os.getenv("DB_PASSWORD", "helpdesk123"),
    "database": os.getenv("DB_NAME", "helpdesk_db"),
}

RMQ_HOST = os.getenv("RABBITMQ_HOST", "localhost")
RMQ_USER = os.getenv("RABBITMQ_USER", "admin")
RMQ_PASS = os.getenv("RABBITMQ_PASS", "admin123")


def get_db():
    for _ in range(10):
        try:
            return mysql.connector.connect(**DB_CONFIG)
        except Exception:
            time.sleep(3)
    raise Exception("Tidak bisa konek ke database")


def save_notification(ticket_id, event_type, message, recipient):
    """Simpan notifikasi ke database."""
    try:
        db  = get_db()
        cur = db.cursor()
        cur.execute(
            "INSERT INTO notifications (ticket_id, event_type, message, recipient) VALUES (%s, %s, %s, %s)",
            (ticket_id, event_type, message, recipient),
        )
        db.commit()
        db.close()
    except Exception as e:
        print(f"[DB] Gagal simpan notifikasi: {e}")


def process_event(ch, method, properties, body):
    """Callback: proses setiap event yang masuk dari RabbitMQ."""
    try:
        payload    = json.loads(body)
        event_type = payload.get("event")
        data       = payload.get("data", {})

        print(f"[Notification] Event diterima: {event_type}")

        if event_type == "ticket_created":
            ticket_id  = data.get("ticket_id")
            created_by = data.get("created_by")
            title      = data.get("title")
            priority   = data.get("priority")
            message    = (
                f"Tiket baru #{ticket_id} telah dibuat oleh {created_by}. "
                f"Judul: '{title}'. Prioritas: {priority}."
            )
            # Notifikasi ke pembuat tiket
            save_notification(ticket_id, event_type, message, created_by)
            print(f"[Notification] -> {created_by}: {message}")

        elif event_type == "ticket_assigned":
            ticket_id  = data.get("ticket_id")
            agent_name = data.get("agent_name")
            agent_id   = data.get("agent_id")
            message    = f"Tiket #{ticket_id} telah di-assign ke agent {agent_name}."
            save_notification(ticket_id, event_type, message, f"agent_{agent_id}")
            print(f"[Notification] -> Agent {agent_name}: {message}")

        elif event_type == "ticket_status_updated":
            ticket_id  = data.get("ticket_id")
            new_status = data.get("status")
            message    = f"Status tiket #{ticket_id} diubah menjadi '{new_status}'."
            save_notification(ticket_id, event_type, message, "system")
            print(f"[Notification] -> System: {message}")

        else:
            print(f"[Notification] Event tidak dikenal: {event_type}")

        # Acknowledge pesan ke RabbitMQ
        ch.basic_ack(delivery_tag=method.delivery_tag)

    except Exception as e:
        print(f"[Notification] Error memproses event: {e}")
        ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)


def start_consumer():
    """Mulai listen ke queue RabbitMQ."""
    credentials = pika.PlainCredentials(RMQ_USER, RMQ_PASS)

    # Retry sampai RabbitMQ siap
    for attempt in range(20):
        try:
            conn = pika.BlockingConnection(
                pika.ConnectionParameters(host=RMQ_HOST, credentials=credentials)
            )
            ch = conn.channel()
            ch.queue_declare(queue="helpdesk_events", durable=True)
            ch.basic_qos(prefetch_count=1)
            ch.basic_consume(queue="helpdesk_events", on_message_callback=process_event)

            print(f"[Notification] Service siap. Mendengarkan queue 'helpdesk_events'...")
            ch.start_consuming()

        except pika.exceptions.AMQPConnectionError:
            print(f"[Notification] RabbitMQ belum siap, retry {attempt+1}/20...")
            time.sleep(5)
        except KeyboardInterrupt:
            print("[Notification] Service dihentikan.")
            break


if __name__ == "__main__":
    start_consumer()