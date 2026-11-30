import collections
import datetime
import json
import os
import socket
import threading
import time
import uuid
from concurrent import futures

import grpc
import pika
import psutil

import system_pb2
import system_pb2_grpc

NODE_ID = int(os.getenv("NODE_ID", "2"))
AGENT_PORT = int(os.getenv("AGENT_PORT", "50052"))
COORDINATOR_HOST = os.getenv("COORDINATOR_HOST", "100.124.175.89")
COORDINATOR_PORT = int(os.getenv("COORDINATOR_PORT", "50051"))
BROKER_HOST = os.getenv("BROKER_HOST", "100.97.229.3")
BROKER_PORT = int(os.getenv("BROKER_PORT", "5672"))
RABBITMQ_USER = os.getenv("RABBITMQ_USER", "admin")
RABBITMQ_PASS = os.getenv("RABBITMQ_PASS", "admin123")
REPORT_INTERVAL = float(os.getenv("REPORT_INTERVAL", "5.0"))
GRPC_TIMEOUT = float(os.getenv("GRPC_TIMEOUT", "3.0"))


class LamportClock:
    def __init__(self):
        self._lock = threading.Lock()
        self._time = 0

    def tick(self) -> int:
        with self._lock:
            self._time += 1
            return self._time

    def update(self, received_ts: int) -> int:
        with self._lock:
            self._time = max(self._time, int(received_ts)) + 1
            return self._time


clock = LamportClock()
resource_lock = threading.Lock()
available_units = 100
reservations = {}


class AgentServicer(system_pb2_grpc.AgentServiceServicer):
    def ReserveResource(self, request, context):
        global available_units
        local_ts = clock.update(request.lamport_ts)
        with resource_lock:
            if request.saga_id in reservations:
                print(f"[SAGA-AGENTE] Reserva idempotente ya existente para saga={request.saga_id}")
                return system_pb2.ResourceActionResponse(
                    success=True, status="RESERVADO", message="Reserva ya aplicada", agent_lamport_ts=local_ts
                )
            if available_units < request.units:
                print(f"[SAGA-AGENTE] Recursos insuficientes ({available_units} < {request.units})")
                return system_pb2.ResourceActionResponse(
                    success=False, status="RECHAZADO", message="Unidades insuficientes", agent_lamport_ts=local_ts
                )
            available_units -= request.units
            reservations[request.saga_id] = {
                "resource_id": request.resource_id,
                "units": request.units,
                "status": "RESERVADO",
            }
            print(
                f"[SAGA-PASO1-RESERVA] Nodo {NODE_ID} reservó {request.units}u de {request.resource_id} "
                f"(saga={request.saga_id}) | Disponibles={available_units} | L={local_ts}"
            )
            return system_pb2.ResourceActionResponse(
                success=True, status="RESERVADO", message="Recurso reservado", agent_lamport_ts=local_ts
            )

    def ReleaseResource(self, request, context):
        global available_units
        local_ts = clock.update(request.lamport_ts)
        with resource_lock:
            res = reservations.pop(request.saga_id, None)
            if res:
                available_units += res["units"]
                print(
                    f"[SAGA-COMPENSACION] Nodo {NODE_ID} LIBERÓ {res['units']}u de {res['resource_id']} "
                    f"(saga={request.saga_id}) | Disponibles={available_units} | L={local_ts}"
                )
                return system_pb2.ResourceActionResponse(
                    success=True, status="LIBERADO", message="Compensación aplicada", agent_lamport_ts=local_ts
                )
            print(f"[SAGA-COMPENSACION] Saga {request.saga_id} no tenía reserva activa (idempotente)")
            return system_pb2.ResourceActionResponse(
                success=True, status="LIBERADO", message="Sin reserva activa", agent_lamport_ts=local_ts
            )

    def ConfirmAllocation(self, request, context):
        local_ts = clock.update(request.lamport_ts)
        with resource_lock:
            if request.saga_id in reservations:
                reservations[request.saga_id]["status"] = "CONFIRMADO"
            print(
                f"[SAGA-PASO3-CONFIRMADO] Nodo {NODE_ID} recibió confirmación final "
                f"(saga={request.saga_id}, recurso={request.resource_id}) | L={local_ts}"
            )
            return system_pb2.ResourceActionResponse(
                success=True, status="CONFIRMADO", message="Asignación confirmada", agent_lamport_ts=local_ts
            )


class ReliablePublisher:
    def __init__(self):
        self.connection = None
        self.channel = None
        self.pending = collections.deque(maxlen=100)
        self.backoff = 1

    def connect(self):
        credentials = pika.PlainCredentials(RABBITMQ_USER, RABBITMQ_PASS)
        params = pika.ConnectionParameters(
            host=BROKER_HOST,
            port=BROKER_PORT,
            credentials=credentials,
            heartbeat=30,
            blocked_connection_timeout=5,
            socket_timeout=3,
        )
        self.connection = pika.BlockingConnection(params)
        self.channel = self.connection.channel()
        self.channel.confirm_delivery()
        for q in ["metrics", "allocations", "failover"]:
            self.channel.queue_declare(queue=q, durable=True)
        print(f"[BROKER-PUB] Conectado a RabbitMQ ({BROKER_HOST}:{BROKER_PORT}) con Publisher Confirms activos.")
        self.backoff = 1

    def close(self):
        try:
            if self.connection and not self.connection.is_closed:
                self.connection.close()
        except Exception:
            pass
        self.connection = None
        self.channel = None

    def publish_event(self, queue_name: str, event: dict):
        self.pending.append((queue_name, event))
        self.flush_pending()

    def flush_pending(self):
        while self.pending:
            queue_name, event = self.pending[0]
            try:
                if not self.channel or self.connection.is_closed:
                    self.connect()
                self.channel.basic_publish(
                    exchange="",
                    routing_key=queue_name,
                    body=json.dumps(event).encode("utf-8"),
                    properties=pika.BasicProperties(
                        delivery_mode=2,
                        content_type="application/json",
                        message_id=event["event_id"],
                    ),
                    mandatory=True,
                )
                self.pending.popleft()
                print(
                    f"[BROKER-CONFIRMED] Publicado en '{queue_name}' | "
                    f"par=(L={event['lamport_ts']}, nodo={event['node_id']}) event_id={event['event_id'][:8]}"
                )
            except Exception as exc:
                self.close()
                print(
                    f"[BROKER-REINTENTO] Error publicando en RabbitMQ ({exc}). "
                    f"Pendientes={len(self.pending)}. Esperando {self.backoff}s..."
                )
                time.sleep(self.backoff)
                self.backoff = min(self.backoff * 2, 16)
                break


def report_metrics_with_backoff(stub, hostname: str, cpu: float, mem_mb: float, lamport_ts: int):
    backoff = 1
    max_attempts = 4
    for attempt in range(1, max_attempts + 1):
        try:
            req = system_pb2.MetricsRequest(
                node_id=NODE_ID,
                hostname=hostname,
                cpu_usage=cpu,
                memory_available_mb=mem_mb,
                lamport_ts=lamport_ts,
            )
            resp = stub.ReportMetrics(req, timeout=GRPC_TIMEOUT)
            new_ts = clock.update(resp.coordinator_lamport_ts)
            print(
                f"[gRPC-OK] Métricas confirmadas por Coordinador | "
                f"L_enviado={lamport_ts} -> L_local={new_ts} | msg='{resp.message}'"
            )
            return True
        except grpc.RpcError as err:
            print(
                f"[gRPC-REINTENTO] Intento {attempt}/{max_attempts} falló ({err.code().name}). "
                f"Espera exponencial: {backoff}s..."
            )
            if attempt < max_attempts:
                time.sleep(backoff)
                backoff = min(backoff * 2, 16)
    print("[gRPC-FALLO] Coordinador no respondió tras los reintentos configurados.")
    return False


def main():
    hostname = os.getenv("AGENT_HOSTNAME", socket.gethostname())

    grpc_server = grpc.server(futures.ThreadPoolExecutor(max_workers=5))
    system_pb2_grpc.add_AgentServiceServicer_to_server(AgentServicer(), grpc_server)
    grpc_server.add_insecure_port(f"[::]:{AGENT_PORT}")
    grpc_server.start()
    print(f"[AGENTE] Nodo {NODE_ID} ({hostname}) escuchando AgentService en puerto {AGENT_PORT}")

    channel = grpc.insecure_channel(f"{COORDINATOR_HOST}:{COORDINATOR_PORT}")
    stub = system_pb2_grpc.CoordinatorServiceStub(channel)
    publisher = ReliablePublisher()

    try:
        while True:
            cpu = psutil.cpu_percent(interval=0.5)
            mem_mb = psutil.virtual_memory().available / (1024 * 1024)

            ts_grpc = clock.tick()
            report_metrics_with_backoff(stub, hostname, cpu, mem_mb, ts_grpc)

            ts_broker = clock.tick()
            event = {
                "event_id": str(uuid.uuid4()),
                "event_type": "METRIC_REPORT",
                "queue": "metrics",
                "node_id": NODE_ID,
                "lamport_ts": ts_broker,
                "timestamp_utc": datetime.datetime.now(datetime.timezone.utc).isoformat(),
                "payload": {
                    "hostname": hostname,
                    "cpu_usage": round(cpu, 2),
                    "memory_available_mb": round(mem_mb, 2),
                },
            }
            publisher.publish_event("metrics", event)

            time.sleep(REPORT_INTERVAL)
    except KeyboardInterrupt:
        publisher.close()
        grpc_server.stop(0)


if __name__ == "__main__":
    main()