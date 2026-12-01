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
COORDINATOR_CANDIDATES = [
    addr.strip()
    for addr in os.getenv(
        "COORDINATOR_CANDIDATES",
        f"{os.getenv('COORDINATOR_HOST', '100.124.175.89')}:{os.getenv('COORDINATOR_PORT', '50051')}",
    ).split(",")
    if addr.strip()
]
BROKER_HOST = os.getenv("BROKER_HOST", "100.97.229.3")
BROKER_PORT = int(os.getenv("BROKER_PORT", "5672"))
RABBITMQ_USER = os.environ["RABBITMQ_USER"]
RABBITMQ_PASS = os.environ["RABBITMQ_PASS"]
REPORT_INTERVAL = float(os.getenv("REPORT_INTERVAL", "5.0"))
GRPC_TIMEOUT = float(os.getenv("GRPC_TIMEOUT", "3.0"))
CACHE_FILE = os.getenv("AGENT_CACHE_FILE", "/tmp/agent_cache.json")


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


class LocalCache:
    """Caché local de métricas, reservas e inventario para operar ante particiones."""

    def __init__(self, cache_path: str, maxlen: int = 20):
        self._lock = threading.Lock()
        self._path = cache_path
        self.metrics_history = collections.deque(maxlen=maxlen)
        self.last_synced_leader = COORDINATOR_CANDIDATES[0]
        self.pending_sync_count = 0

    def record_metric(self, entry: dict, synced: bool, leader_addr: str):
        with self._lock:
            entry_copy = dict(entry)
            entry_copy["synced_grpc"] = synced
            self.metrics_history.append(entry_copy)
            if synced:
                self.last_synced_leader = leader_addr
                self.pending_sync_count = 0
            else:
                self.pending_sync_count += 1
            self._persist()

    def _persist(self):
        try:
            snapshot = {
                "node_id": NODE_ID,
                "updated_at": datetime.datetime.now(datetime.timezone.utc).isoformat(),
                "last_synced_leader": self.last_synced_leader,
                "pending_sync_count": self.pending_sync_count,
                "available_units": available_units,
                "reservations": reservations,
                "recent_metrics": list(self.metrics_history)[-5:],
            }
            with open(self._path, "w", encoding="utf-8") as f:
                json.dump(snapshot, f, indent=2)
        except Exception:
            pass


clock = LamportClock()
resource_lock = threading.Lock()
available_units = 100
reservations = {}
local_cache = LocalCache(CACHE_FILE)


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


class CoordinatorRouter:
    """Gestiona fail-over automático entre coordinadores candidatos y backoff exponencial."""

    def __init__(self, candidates: list[str]):
        self.candidates = list(candidates)
        self.active_idx = 0

    @property
    def current_addr(self) -> str:
        return self.candidates[self.active_idx]

    def set_leader(self, addr: str):
        if addr in self.candidates:
            self.active_idx = self.candidates.index(addr)
        else:
            self.candidates.insert(0, addr)
            self.active_idx = 0

    def report_metrics(self, hostname: str, cpu: float, mem_mb: float, bw_mbps: float, lamport_ts: int) -> bool:
        backoff = 1
        max_attempts = 4
        for attempt in range(1, max_attempts + 1):
            addr = self.current_addr
            try:
                with grpc.insecure_channel(addr) as channel:
                    stub = system_pb2_grpc.CoordinatorServiceStub(channel)
                    req = system_pb2.MetricsRequest(
                        node_id=NODE_ID,
                        hostname=hostname,
                        cpu_usage=cpu,
                        memory_available_mb=mem_mb,
                        lamport_ts=lamport_ts,
                        bandwidth_mbps=bw_mbps,
                    )
                    resp = stub.ReportMetrics(req, timeout=GRPC_TIMEOUT)
                    new_ts = clock.update(resp.coordinator_lamport_ts)

                    if not resp.acknowledged and resp.leader_address:
                        print(f"[gRPC-REDIRECT] {addr} es respaldo -> cambiando líder a {resp.leader_address}")
                        self.set_leader(resp.leader_address)
                        continue

                    print(
                        f"[gRPC-OK] Métricas confirmadas por {addr} | "
                        f"CPU={cpu:.1f}% RAM={mem_mb:.1f}MB BW={bw_mbps:.4f}Mbps | "
                        f"L_enviado={lamport_ts} -> L_local={new_ts}"
                    )
                    return True
            except grpc.RpcError as err:
                print(
                    f"[gRPC-REINTENTO] Intento {attempt}/{max_attempts} hacia {addr} falló ({err.code().name}). "
                    f"Espera exponencial: {backoff}s..."
                )
                if len(self.candidates) > 1:
                    self.active_idx = (self.active_idx + 1) % len(self.candidates)
                    print(f"[gRPC-FAILOVER] Probando siguiente candidato coordinador: {self.current_addr}")
                if attempt < max_attempts:
                    time.sleep(backoff)
                    backoff = min(backoff * 2, 16)

        print("[gRPC-FALLO] Ningún coordinador respondió; métrica retenida en caché local.")
        return False


def main():
    hostname = os.getenv("AGENT_HOSTNAME", socket.gethostname())

    grpc_server = grpc.server(futures.ThreadPoolExecutor(max_workers=5))
    system_pb2_grpc.add_AgentServiceServicer_to_server(AgentServicer(), grpc_server)
    grpc_server.add_insecure_port(f"[::]:{AGENT_PORT}")
    grpc_server.start()
    print(
        f"[AGENTE] Nodo {NODE_ID} ({hostname}) escuchando AgentService en puerto {AGENT_PORT} | "
        f"Candidatos coordinador: {COORDINATOR_CANDIDATES}"
    )

    router = CoordinatorRouter(COORDINATOR_CANDIDATES)
    publisher = ReliablePublisher()

    prev_net = psutil.net_io_counters()
    prev_net_time = time.time()

    try:
        while True:
            cpu = psutil.cpu_percent(interval=0.5)
            mem_mb = psutil.virtual_memory().available / (1024 * 1024)

            now_net = psutil.net_io_counters()
            now_time = time.time()
            elapsed = max(now_time - prev_net_time, 0.1)
            delta_bytes = (now_net.bytes_sent - prev_net.bytes_sent) + (now_net.bytes_recv - prev_net.bytes_recv)
            bw_mbps = round((delta_bytes * 8) / (elapsed * 1_000_000), 4)
            prev_net, prev_net_time = now_net, now_time

            ts_grpc = clock.tick()
            synced = router.report_metrics(hostname, cpu, mem_mb, bw_mbps, ts_grpc)

            metric_payload = {
                "hostname": hostname,
                "cpu_usage": round(cpu, 2),
                "memory_available_mb": round(mem_mb, 2),
                "bandwidth_mbps": bw_mbps,
                "available_units": available_units,
            }
            local_cache.record_metric(metric_payload, synced=synced, leader_addr=router.current_addr)
            if not synced:
                print(
                    f"[CACHE-LOCAL] Snapshot guardado en {CACHE_FILE} | "
                    f"sin_sincronizar={local_cache.pending_sync_count} | disponibles={available_units}"
                )

            ts_broker = clock.tick()
            event = {
                "event_id": str(uuid.uuid4()),
                "event_type": "METRIC_REPORT",
                "queue": "metrics",
                "node_id": NODE_ID,
                "lamport_ts": ts_broker,
                "timestamp_utc": datetime.datetime.now(datetime.timezone.utc).isoformat(),
                "payload": metric_payload,
            }
            publisher.publish_event("metrics", event)

            time.sleep(REPORT_INTERVAL)
    except KeyboardInterrupt:
        publisher.close()
        grpc_server.stop(0)


if __name__ == "__main__":
    main()