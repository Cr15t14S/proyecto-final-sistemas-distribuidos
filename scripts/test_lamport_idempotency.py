import datetime
import json
import os
import uuid

import pika

BROKER_HOST = os.getenv("BROKER_HOST", "100.97.229.3")
BROKER_PORT = int(os.getenv("BROKER_PORT", "5672"))
RABBITMQ_USER = os.environ["RABBITMQ_USER"]
RABBITMQ_PASS = os.environ["RABBITMQ_PASS"]
QUEUE_NAME = "allocations"


def make_event(event_id: str, node_id: int, lamport_ts: int, label: str) -> dict:
    return {
        "event_id": event_id,
        "event_type": "ALLOCATION_STARTED",
        "queue": QUEUE_NAME,
        "node_id": node_id,
        "lamport_ts": lamport_ts,
        "timestamp_utc": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        "payload": {"test_case": label},
    }


def main():
    dup_id = str(uuid.uuid4())
    # Orden intencionalmente desordenado + empate en L=8990 + evento duplicado
    events = [
        make_event(str(uuid.uuid4()), node_id=3, lamport_ts=9000, label="llega_1ro_L_alto"),
        make_event(str(uuid.uuid4()), node_id=3, lamport_ts=8990, label="llega_2do_empate_nodo3"),
        make_event(dup_id, node_id=2, lamport_ts=8990, label="llega_3ro_empate_nodo2"),
        make_event(dup_id, node_id=2, lamport_ts=8990, label="llega_4to_duplicado_exacto"),
    ]

    credentials = pika.PlainCredentials(RABBITMQ_USER, RABBITMQ_PASS)
    params = pika.ConnectionParameters(
        host=BROKER_HOST,
        port=BROKER_PORT,
        credentials=credentials,
        socket_timeout=5,
    )
    conn = pika.BlockingConnection(params)
    ch = conn.channel()
    ch.confirm_delivery()
    ch.queue_declare(queue=QUEUE_NAME, durable=True)

    print("=== ENVIANDO RÁFAGA DE PRUEBA (LAMPORT + DESEMPATE + IDEMPOTENCIA) ===")
    for idx, ev in enumerate(events, start=1):
        ch.basic_publish(
            exchange="",
            routing_key=QUEUE_NAME,
            body=json.dumps(ev).encode("utf-8"),
            properties=pika.BasicProperties(
                delivery_mode=2,
                content_type="application/json",
                message_id=ev["event_id"],
            ),
            mandatory=True,
        )
        print(
            f"  {idx}. Enviado -> cola={QUEUE_NAME} par=(L={ev['lamport_ts']}, nodo={ev['node_id']}) "
            f"event_id={ev['event_id'][:8]} ({ev['payload']['test_case']})"
        )

    conn.close()
    print("\nEsperado en logs del coordinador líder tras ventana de 2.0 s:")
    print("  1) Procesa (L=8990, nodo=2)")
    print("  2) Descarta duplicado [IDEMPOTENCIA] con el mismo event_id")
    print("  3) Procesa (L=8990, nodo=3)")
    print("  4) Procesa (L=9000, nodo=3)")


if __name__ == "__main__":
    main()