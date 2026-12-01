import datetime
import json
import os
import threading
import time
import uuid
from concurrent import futures

import grpc
import pika
from pymongo import MongoClient, WriteConcern

import system_pb2
import system_pb2_grpc

NODE_ID = int(os.getenv("NODE_ID", "1"))
GRPC_PORT = int(os.getenv("COORDINATOR_PORT", "50051"))
BROKER_HOST = os.getenv("BROKER_HOST", "100.97.229.3")
BROKER_PORT = int(os.getenv("BROKER_PORT", "5672"))
RABBITMQ_USER = os.environ["RABBITMQ_USER"]
RABBITMQ_PASS = os.environ["RABBITMQ_PASS"]
MONGO_URI = os.getenv(
    "MONGO_URI",
    "mongodb://100.124.175.89:27017,100.98.174.25:27017,100.72.188.70:27017/?replicaSet=rs-taller",
)
MONGO_DB = os.getenv("MONGO_DB", "edge_resources_db")
COORDINATOR_PEERS_RAW = os.getenv(
    "COORDINATOR_PEERS",
    "1:100.124.175.89:50051,4:100.72.188.70:50051",
)
ORDER_WINDOW_SECONDS = float(os.getenv("ORDER_WINDOW_SECONDS", "2.0"))
GRPC_TIMEOUT = float(os.getenv("GRPC_TIMEOUT", "3.0"))
HEARTBEAT_INTERVAL = float(os.getenv("HEARTBEAT_INTERVAL", "2.0"))
HEARTBEAT_TIMEOUT = float(os.getenv("HEARTBEAT_TIMEOUT", "6.0"))
SAGA_LOG_FILE = os.getenv("SAGA_LOG_FILE", "/tmp/saga_states.log")
QUEUES = ["metrics", "allocations", "failover"]


def parse_peers(raw: str) -> dict[int, str]:
    peers = {}
    for entry in raw.split(","):
        entry = entry.strip()
        if not entry:
            continue
        parts = entry.split(":", 1)
        peers[int(parts[0])] = parts[1]
    return peers


COORDINATOR_PEERS = parse_peers(COORDINATOR_PEERS_RAW)
SELF_ADDRESS = COORDINATOR_PEERS.get(NODE_ID, f"localhost:{GRPC_PORT}")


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
processed_event_ids = set()
processed_lock = threading.Lock()

mongo_client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000, connectTimeoutMS=5000)
db = mongo_client[MONGO_DB]
majority_wc = WriteConcern(w="majority", wtimeout=5000)
sagas_col = db.get_collection("sagas", write_concern=majority_wc)
allocations_col = db.get_collection("allocations", write_concern=majority_wc)


def log_saga_local(entry: dict):
    try:
        with open(SAGA_LOG_FILE, "a", encoding="utf-8") as f:
            f.write(json.dumps(entry, default=str) + "\n")
    except Exception:
        pass


def publish_broker_event(queue_name: str, event_type: str, payload: dict):
    ev_ts = clock.tick()
    event = {
        "event_id": str(uuid.uuid4()),
        "event_type": event_type,
        "queue": queue_name,
        "node_id": NODE_ID,
        "lamport_ts": ev_ts,
        "timestamp_utc": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        "payload": payload,
    }
    try:
        credentials = pika.PlainCredentials(RABBITMQ_USER, RABBITMQ_PASS)
        params = pika.ConnectionParameters(
            host=BROKER_HOST,
            port=BROKER_PORT,
            credentials=credentials,
            socket_timeout=3,
        )
        conn = pika.BlockingConnection(params)
        ch = conn.channel()
        ch.confirm_delivery()
        ch.queue_declare(queue=queue_name, durable=True)
        ch.basic_publish(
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
        conn.close()
        print(
            f"[SAGA-BROKER] Evento '{event_type}' publicado en '{queue_name}' | "
            f"par=(L={ev_ts}, nodo={NODE_ID}) event_id={event['event_id'][:8]}"
        )
    except Exception as exc:
        print(f"[SAGA-BROKER-WARN] No se pudo publicar '{event_type}' en '{queue_name}': {exc}")


class BullyElector:
    def __init__(self, node_id: int, self_addr: str, peers: dict[int, str]):
        self.node_id = node_id
        self.self_addr = self_addr
        self.peers = peers
        self._state_lock = threading.Lock()
        self._election_lock = threading.Lock()
        self.leader_id = -1
        self.leader_addr = ""
        self.is_leader = False
        self.last_heartbeat = time.time()

    def get_leader_info(self):
        with self._state_lock:
            return self.leader_id, self.leader_addr, self.is_leader

    def _higher_peers(self):
        return [(pid, addr) for pid, addr in self.peers.items() if pid > self.node_id]

    def _lower_peers(self):
        return [(pid, addr) for pid, addr in self.peers.items() if pid < self.node_id]

    def receive_heartbeat(self, leader_id: int, leader_addr: str):
        with self._state_lock:
            if leader_id >= self.node_id:
                if self.is_leader and leader_id > self.node_id:
                    print(f"[BULLY-STEPDOWN] Nodo {self.node_id} cede liderazgo a Nodo {leader_id} ({leader_addr})")
                self.is_leader = leader_id == self.node_id
                self.leader_id = leader_id
                self.leader_addr = leader_addr
                self.last_heartbeat = time.time()

    def receive_victory(self, leader_id: int, leader_addr: str):
        with self._state_lock:
            if leader_id >= self.node_id:
                was_leader = self.is_leader
                self.is_leader = leader_id == self.node_id
                self.leader_id = leader_id
                self.leader_addr = leader_addr
                self.last_heartbeat = time.time()
                if was_leader and not self.is_leader:
                    print(f"[BULLY-STEPDOWN] Recibido VICTORY de Nodo {leader_id}; Nodo {self.node_id} pasa a RESPALDO.")
                else:
                    print(f"[BULLY-SEGUIDOR] Nodo {self.node_id} reconoce a Nodo {leader_id} ({leader_addr}) como LÍDER.")

    def announce_victory_to(self, target_id: int, target_addr: str):
        try:
            ts = clock.tick()
            with grpc.insecure_channel(target_addr) as ch:
                stub = system_pb2_grpc.CoordinatorServiceStub(ch)
                stub.Victory(
                    system_pb2.VictoryRequest(
                        leader_id=self.node_id,
                        leader_address=self.self_addr,
                        lamport_ts=ts,
                    ),
                    timeout=2.0,
                )
        except Exception:
            pass

    def become_leader(self):
        with self._state_lock:
            already_leader = self.is_leader
            self.is_leader = True
            self.leader_id = self.node_id
            self.leader_addr = self.self_addr
            self.last_heartbeat = time.time()

        if not already_leader:
            ts = clock.tick()
            print("=" * 72)
            print(f"[BULLY-VICTORIA] Nodo {self.node_id} ({self.self_addr}) asume como COORDINADOR LÍDER | L={ts}")
            print("=" * 72)
            publish_broker_event(
                "failover",
                "COORDINATOR_ELECTED",
                {"leader_id": self.node_id, "leader_address": self.self_addr},
            )

        for pid, addr in self._lower_peers():
            self.announce_victory_to(pid, addr)

    def start_election(self, reason: str = "inicio"):
        if not self._election_lock.acquire(blocking=False):
            return
        try:
            ts = clock.tick()
            higher = self._higher_peers()
            print(f"[BULLY-ELECCION] Nodo {self.node_id} inicia elección (motivo={reason}) | pares_mayores={[p[0] for p in higher]} | L={ts}")

            got_ok = False
            for pid, addr in higher:
                try:
                    with grpc.insecure_channel(addr) as ch:
                        stub = system_pb2_grpc.CoordinatorServiceStub(ch)
                        resp = stub.Election(
                            system_pb2.ElectionRequest(
                                candidate_id=self.node_id,
                                candidate_address=self.self_addr,
                                lamport_ts=clock.tick(),
                            ),
                            timeout=2.0,
                        )
                        clock.update(resp.lamport_ts)
                        if resp.ok:
                            got_ok = True
                            print(f"[BULLY-OK] Nodo {pid} ({addr}) respondió OK; esperando anuncio VICTORY...")
                except Exception as exc:
                    print(f"[BULLY-SIN-RESPUESTA] Nodo {pid} ({addr}) no respondió a elección ({type(exc).__name__}).")

            if not got_ok:
                self.become_leader()
            else:
                # Dar margen para que el nodo superior envíe VICTORY
                time.sleep(2.5)
                with self._state_lock:
                    has_higher_leader = self.leader_id > self.node_id and (time.time() - self.last_heartbeat < HEARTBEAT_TIMEOUT)
                if not has_higher_leader:
                    print(f"[BULLY-REINTENTO] No llegó VICTORY del nodo superior; Nodo {self.node_id} asume liderazgo.")
                    self.become_leader()
        finally:
            self._election_lock.release()

    def monitor_loop(self):
        time.sleep(2.0)
        self.start_election(reason="arranque")

        while True:
            time.sleep(HEARTBEAT_INTERVAL)
            leader_id, leader_addr, am_leader = self.get_leader_info()

            if am_leader:
                for pid, addr in self._lower_peers():
                    try:
                        with grpc.insecure_channel(addr) as ch:
                            stub = system_pb2_grpc.CoordinatorServiceStub(ch)
                            stub.Heartbeat(
                                system_pb2.HeartbeatRequest(
                                    leader_id=self.node_id,
                                    leader_address=self.self_addr,
                                    lamport_ts=clock.tick(),
                                ),
                                timeout=2.0,
                            )
                    except Exception:
                        pass
            else:
                elapsed = time.time() - self.last_heartbeat
                if elapsed >= HEARTBEAT_TIMEOUT or leader_id < 0:
                    print(
                        f"[BULLY-TIMEOUT] Sin heartbeat del líder Nodo {leader_id} ({leader_addr}) "
                        f"durante {elapsed:.1f}s -> disparando elección."
                    )
                    self.start_election(reason="timeout_lider")


bully = BullyElector(NODE_ID, SELF_ADDRESS, COORDINATOR_PEERS)


class CoordinatorServicer(system_pb2_grpc.CoordinatorServiceServicer):
    def Heartbeat(self, request, context):
        local_ts = clock.update(request.lamport_ts)
        bully.receive_heartbeat(request.leader_id, request.leader_address)
        return system_pb2.HeartbeatResponse(alive=True, node_id=NODE_ID, lamport_ts=local_ts)

    def Election(self, request, context):
        local_ts = clock.update(request.lamport_ts)
        print(f"[BULLY-RX-ELECCION] Recibida elección de Nodo {request.candidate_id} ({request.candidate_address}) | L={local_ts}")
        if NODE_ID > request.candidate_id:
            _, _, am_leader = bully.get_leader_info()
            if am_leader:
                threading.Thread(
                    target=bully.announce_victory_to,
                    args=(request.candidate_id, request.candidate_address),
                    daemon=True,
                ).start()
            else:
                threading.Thread(
                    target=bully.start_election,
                    args=(f"respuesta_a_nodo_{request.candidate_id}",),
                    daemon=True,
                ).start()
            return system_pb2.ElectionResponse(ok=True, responder_id=NODE_ID, lamport_ts=clock.tick())
        return system_pb2.ElectionResponse(ok=False, responder_id=NODE_ID, lamport_ts=clock.tick())

    def Victory(self, request, context):
        local_ts = clock.update(request.lamport_ts)
        bully.receive_victory(request.leader_id, request.leader_address)
        return system_pb2.VictoryResponse(acknowledged=True, lamport_ts=local_ts)

    def GetLeader(self, request, context):
        local_ts = clock.update(request.lamport_ts)
        leader_id, leader_addr, am_leader = bully.get_leader_info()
        return system_pb2.LeaderQueryResponse(
            leader_id=leader_id,
            leader_address=leader_addr,
            is_leader=am_leader,
            lamport_ts=local_ts,
        )

    def ReportMetrics(self, request, context):
        local_ts = clock.update(request.lamport_ts)
        leader_id, leader_addr, am_leader = bully.get_leader_info()
        if not am_leader:
            return system_pb2.MetricsResponse(
                acknowledged=False,
                coordinator_lamport_ts=local_ts,
                assigned_task_id="",
                message=f"NOT_LEADER: redirigir a Nodo {leader_id} ({leader_addr})",
                leader_address=leader_addr,
            )

        print(
            f"[gRPC-METRICS] Recibido de Nodo {request.node_id} ({request.hostname}) | "
            f"CPU={request.cpu_usage:.1f}% RAM_libre={request.memory_available_mb:.1f}MB "
            f"BW={request.bandwidth_mbps:.4f}Mbps | L_remoto={request.lamport_ts} -> L_coord={local_ts}"
        )
        return system_pb2.MetricsResponse(
            acknowledged=True,
            coordinator_lamport_ts=local_ts,
            assigned_task_id="",
            message=f"Métricas recibidas por Líder Nodo {NODE_ID} (L={local_ts})",
            leader_address=SELF_ADDRESS,
        )

    def RequestAllocation(self, request, context):
        local_ts = clock.update(request.lamport_ts)
        leader_id, leader_addr, am_leader = bully.get_leader_info()
        if not am_leader:
            return system_pb2.AllocationResponse(
                saga_id="",
                status="NOT_LEADER",
                message=f"Este nodo ({NODE_ID}) es respaldo; enviar solicitud al líder Nodo {leader_id} ({leader_addr})",
                coordinator_lamport_ts=local_ts,
                leader_address=leader_addr,
            )

        saga_id = f"saga-{uuid.uuid4().hex[:8]}"
        now_iso = datetime.datetime.now(datetime.timezone.utc).isoformat()

        print("=" * 72)
        print(
            f"[SAGA-INICIO] {saga_id} (Líder Nodo {NODE_ID}) | recurso={request.resource_id} unidades={request.requested_units} "
            f"agente={request.origin_agent_address} (Nodo {request.origin_node_id}) "
            f"simular_fallo_bd={request.simulate_db_failure} | L={local_ts}"
        )

        saga_doc = {
            "saga_id": saga_id,
            "coordinator_node_id": NODE_ID,
            "resource_id": request.resource_id,
            "origin_node_id": request.origin_node_id,
            "origin_agent_address": request.origin_agent_address,
            "units": request.requested_units,
            "state": "EN_CURSO",
            "lamport_ts": local_ts,
            "created_at": now_iso,
            "updated_at": now_iso,
            "history": [
                {"step": "INICIO", "state": "EN_CURSO", "detail": f"Saga registrada por Nodo {NODE_ID}", "ts": now_iso}
            ],
        }
        try:
            sagas_col.insert_one(saga_doc)
        except Exception as exc:
            print(f"[SAGA-DB-WARN] Error registrando estado inicial EN_CURSO en MongoDB: {exc}")
        log_saga_local({"saga_id": saga_id, "coordinator_node_id": NODE_ID, "state": "EN_CURSO", "ts": now_iso})

        agent_channel = grpc.insecure_channel(request.origin_agent_address)
        agent_stub = system_pb2_grpc.AgentServiceStub(agent_channel)

        # PASO 1: Reservar el recurso en el nodo agente origen
        try:
            ts_step1 = clock.tick()
            print(f"[SAGA-PASO1] {saga_id} -> Solicitando reserva en {request.origin_agent_address} (L={ts_step1})")
            res1 = agent_stub.ReserveResource(
                system_pb2.ResourceActionRequest(
                    saga_id=saga_id,
                    resource_id=request.resource_id,
                    units=request.requested_units,
                    lamport_ts=ts_step1,
                ),
                timeout=GRPC_TIMEOUT,
            )
            local_ts = clock.update(res1.agent_lamport_ts)
            if not res1.success:
                raise RuntimeError(f"Agente rechazó reserva: {res1.message}")

            print(f"[SAGA-PASO1-OK] {saga_id} -> Recurso reservado en Nodo {request.origin_node_id} (L={local_ts})")
        except Exception as exc:
            err_msg = f"Fallo en Paso 1 (Reserva): {exc}"
            print(f"[SAGA-PASO1-ERROR] {saga_id} -> {err_msg}")
            fail_ts = datetime.datetime.now(datetime.timezone.utc).isoformat()
            try:
                sagas_col.update_one(
                    {"saga_id": saga_id},
                    {
                        "$set": {"state": "COMPENSADA", "updated_at": fail_ts},
                        "$push": {"history": {"step": "PASO_1_FALLO", "state": "COMPENSADA", "detail": err_msg, "ts": fail_ts}},
                    },
                )
            except Exception:
                pass
            log_saga_local({"saga_id": saga_id, "state": "COMPENSADA", "reason": err_msg, "ts": fail_ts})
            publish_broker_event("failover", "ALLOCATION_COMPENSATED", {"saga_id": saga_id, "reason": err_msg})
            agent_channel.close()
            return system_pb2.AllocationResponse(
                saga_id=saga_id,
                status="COMPENSADA",
                message=err_msg,
                coordinator_lamport_ts=clock.tick(),
                leader_address=SELF_ADDRESS,
            )

        # Registrar avance de Paso 1 en MongoDB sin abortar el flujo hacia Paso 2 si BD está caída
        try:
            sagas_col.update_one(
                {"saga_id": saga_id},
                {
                    "$set": {"updated_at": datetime.datetime.now(datetime.timezone.utc).isoformat()},
                    "$push": {
                        "history": {
                            "step": "PASO_1_RESERVA",
                            "state": "EN_CURSO",
                            "detail": "Recurso reservado en nodo origen",
                            "ts": datetime.datetime.now(datetime.timezone.utc).isoformat(),
                        }
                    },
                },
            )
        except Exception as exc:
            print(f"[SAGA-DB-WARN] No se pudo registrar PASO_1_RESERVA en MongoDB (se validará en Paso 2): {exc}")

        # PASO 2: Replicar la asignación en la base de datos (MongoDB Replica Set)
        try:
            ts_step2 = clock.tick()
            print(f"[SAGA-PASO2] {saga_id} -> Replicando asignación en MongoDB (w: majority) (L={ts_step2})")
            if request.simulate_db_failure:
                raise RuntimeError("Fallo inducido en Paso 2: error de replicación mayoritaria en MongoDB")

            alloc_doc = {
                "saga_id": saga_id,
                "coordinator_node_id": NODE_ID,
                "resource_id": request.resource_id,
                "origin_node_id": request.origin_node_id,
                "units": request.requested_units,
                "status": "REPLICADA",
                "lamport_ts": ts_step2,
                "created_at": datetime.datetime.now(datetime.timezone.utc).isoformat(),
            }
            allocations_col.insert_one(alloc_doc)
            print(f"[SAGA-PASO2-OK] {saga_id} -> Asignación replicada con WriteConcern majority")
            sagas_col.update_one(
                {"saga_id": saga_id},
                {
                    "$set": {"updated_at": datetime.datetime.now(datetime.timezone.utc).isoformat()},
                    "$push": {
                        "history": {
                            "step": "PASO_2_REPLICACION",
                            "state": "EN_CURSO",
                            "detail": "Asignación replicada en rs-taller (w: majority)",
                            "ts": datetime.datetime.now(datetime.timezone.utc).isoformat(),
                        }
                    },
                },
            )
        except Exception as exc:
            err_msg = f"Fallo en Paso 2 (BD): {exc}"
            print(f"[SAGA-PASO2-FALLO] {saga_id} -> {err_msg}")
            print(f"[SAGA-COMPENSACION] {saga_id} -> Disparando compensación del Paso 1 (ReleaseResource)...")

            ts_comp = clock.tick()
            comp_detail = "Compensación ejecutada"
            try:
                res_comp = agent_stub.ReleaseResource(
                    system_pb2.ResourceActionRequest(
                        saga_id=saga_id,
                        resource_id=request.resource_id,
                        units=request.requested_units,
                        lamport_ts=ts_comp,
                    ),
                    timeout=GRPC_TIMEOUT,
                )
                local_ts = clock.update(res_comp.agent_lamport_ts)
                comp_detail = f"Recurso liberado en Nodo {request.origin_node_id} ({res_comp.status})"
                print(f"[SAGA-COMPENSACION-OK] {saga_id} -> {comp_detail} (L={local_ts})")
            except Exception as comp_exc:
                comp_detail = f"Error liberando recurso: {comp_exc}"
                print(f"[SAGA-COMPENSACION-ERROR] {saga_id} -> {comp_detail}")

            comp_ts = datetime.datetime.now(datetime.timezone.utc).isoformat()
            try:
                sagas_col.update_one(
                    {"saga_id": saga_id},
                    {
                        "$set": {"state": "COMPENSADA", "updated_at": comp_ts},
                        "$push": {
                            "history": {
                                "$each": [
                                    {"step": "PASO_2_FALLO", "state": "EN_CURSO", "detail": err_msg, "ts": comp_ts},
                                    {"step": "COMPENSACION_PASO_1", "state": "COMPENSADA", "detail": comp_detail, "ts": comp_ts},
                                ]
                            }
                        },
                    },
                )
            except Exception as db_exc:
                print(f"[SAGA-DB-WARN] Estado COMPENSADA guardado en log local (BD inaccesible: {db_exc})")

            log_saga_local({"saga_id": saga_id, "state": "COMPENSADA", "reason": err_msg, "compensation": comp_detail, "ts": comp_ts})
            publish_broker_event(
                "failover",
                "ALLOCATION_COMPENSATED",
                {"saga_id": saga_id, "resource_id": request.resource_id, "origin_node_id": request.origin_node_id, "reason": err_msg},
            )
            print(f"[SAGA-FIN] {saga_id} -> Estado final: COMPENSADA")
            print("=" * 72)
            agent_channel.close()
            return system_pb2.AllocationResponse(
                saga_id=saga_id,
                status="COMPENSADA",
                message=f"{err_msg} | {comp_detail}",
                coordinator_lamport_ts=clock.tick(),
                leader_address=SELF_ADDRESS,
            )

        # PASO 3: Confirmar la asignación y notificar al agente
        try:
            ts_step3 = clock.tick()
            print(f"[SAGA-PASO3] {saga_id} -> Confirmando asignación en {request.origin_agent_address} (L={ts_step3})")
            res3 = agent_stub.ConfirmAllocation(
                system_pb2.ResourceActionRequest(
                    saga_id=saga_id,
                    resource_id=request.resource_id,
                    units=request.requested_units,
                    lamport_ts=ts_step3,
                ),
                timeout=GRPC_TIMEOUT,
            )
            local_ts = clock.update(res3.agent_lamport_ts)
            done_ts = datetime.datetime.now(datetime.timezone.utc).isoformat()
            sagas_col.update_one(
                {"saga_id": saga_id},
                {
                    "$set": {"state": "COMPLETADA", "updated_at": done_ts},
                    "$push": {
                        "history": {
                            "step": "PASO_3_CONFIRMACION",
                            "state": "COMPLETADA",
                            "detail": "Asignación confirmada y agente notificado",
                            "ts": done_ts,
                        }
                    },
                },
            )
            allocations_col.update_one({"saga_id": saga_id}, {"$set": {"status": "CONFIRMADA"}})
            log_saga_local({"saga_id": saga_id, "state": "COMPLETADA", "ts": done_ts})
            publish_broker_event(
                "allocations",
                "ALLOCATION_COMPLETED",
                {"saga_id": saga_id, "resource_id": request.resource_id, "origin_node_id": request.origin_node_id, "units": request.requested_units},
            )
            print(f"[SAGA-FIN] {saga_id} -> Estado final: COMPLETADA (L={local_ts})")
            print("=" * 72)
            agent_channel.close()
            return system_pb2.AllocationResponse(
                saga_id=saga_id,
                status="COMPLETADA",
                message="Asignación ejecutada y replicada exitosamente",
                coordinator_lamport_ts=local_ts,
                leader_address=SELF_ADDRESS,
            )
        except Exception as exc:
            err_msg = f"Fallo en Paso 3 (Confirmación): {exc}"
            print(f"[SAGA-PASO3-ERROR] {saga_id} -> {err_msg}")
            agent_channel.close()
            return system_pb2.AllocationResponse(
                saga_id=saga_id,
                status="COMPENSADA",
                message=err_msg,
                coordinator_lamport_ts=clock.tick(),
                leader_address=SELF_ADDRESS,
            )


def start_broker_consumer():
    backoff = 1
    while True:
        _, _, am_leader = bully.get_leader_info()
        if not am_leader:
            time.sleep(1.0)
            continue

        connection = None
        try:
            credentials = pika.PlainCredentials(RABBITMQ_USER, RABBITMQ_PASS)
            params = pika.ConnectionParameters(
                host=BROKER_HOST,
                port=BROKER_PORT,
                credentials=credentials,
                heartbeat=30,
                blocked_connection_timeout=10,
            )
            connection = pika.BlockingConnection(params)
            channel = connection.channel()
            channel.basic_qos(prefetch_count=30)

            for q in QUEUES:
                channel.queue_declare(queue=q, durable=True)

            print(f"[BROKER-CONSUMER] Líder Nodo {NODE_ID} conectado a RabbitMQ en {BROKER_HOST}:{BROKER_PORT}. Escuchando colas: {QUEUES}")
            backoff = 1

            buffer = []
            window_start = None

            def on_message(ch, method, properties, body):
                nonlocal window_start
                try:
                    event = json.loads(body.decode("utf-8"))
                except Exception as exc:
                    print(f"[BROKER-ERROR] Mensaje inválido descartado: {exc}")
                    ch.basic_ack(delivery_tag=method.delivery_tag)
                    return

                if not buffer:
                    window_start = time.time()
                buffer.append((method.routing_key, method.delivery_tag, event))

            for q in QUEUES:
                channel.basic_consume(queue=q, on_message_callback=on_message, auto_ack=False)

            while True:
                _, _, still_leader = bully.get_leader_info()
                if not still_leader:
                    for _, delivery_tag, _ in buffer:
                        channel.basic_nack(delivery_tag=delivery_tag, requeue=True)
                    buffer.clear()
                    print(f"[BROKER-CONSUMER] Nodo {NODE_ID} dejó de ser líder; cerrando consumidor RabbitMQ.")
                    connection.close()
                    break

                connection.process_data_events(time_limit=0.5)
                if buffer and window_start is not None and (time.time() - window_start >= ORDER_WINDOW_SECONDS):
                    batch = list(buffer)
                    buffer.clear()
                    window_start = None

                    if len(batch) > 1:
                        raw_order = [(q, e.get("lamport_ts"), e.get("node_id")) for q, _, e in batch]
                        print(f"[LAMPORT-VENTANA] Lote recibido ({len(batch)} eventos) en orden de llegada: {raw_order}")

                    batch.sort(key=lambda item: (item[0], int(item[2].get("lamport_ts", 0)), int(item[2].get("node_id", 0))))

                    for queue_name, delivery_tag, event in batch:
                        event_id = event.get("event_id", "sin-id")
                        ev_ts = int(event.get("lamport_ts", 0))
                        ev_node = int(event.get("node_id", 0))
                        ev_type = event.get("event_type", "UNKNOWN")

                        with processed_lock:
                            is_duplicate = event_id in processed_event_ids
                            if not is_duplicate:
                                processed_event_ids.add(event_id)

                        if is_duplicate:
                            print(f"[IDEMPOTENCIA] Evento duplicado descartado | cola={queue_name} event_id={event_id}")
                            channel.basic_ack(delivery_tag=delivery_tag)
                            continue

                        new_local_ts = clock.update(ev_ts)
                        print(
                            f"[LAMPORT-PROCESADO] cola={queue_name} par=(L={ev_ts}, nodo={ev_node}) "
                            f"tipo={ev_type} event_id={event_id[:8]} | L_coord={new_local_ts} -> ACK enviado"
                        )
                        channel.basic_ack(delivery_tag=delivery_tag)

        except Exception as exc:
            try:
                if connection and not connection.is_closed:
                    connection.close()
            except Exception:
                pass
            print(f"[BROKER-REINTENTO] Conexión perdida con RabbitMQ ({exc}). Reintentando en {backoff}s...")
            time.sleep(backoff)
            backoff = min(backoff * 2, 16)


def serve():
    try:
        mongo_client.admin.command("ping")
        print(f"[MONGODB] Conectado al Replica Set rs-taller (BD={MONGO_DB}) | Primario actual: {mongo_client.primary}")
    except Exception as exc:
        print(f"[MONGODB-WARN] No se pudo verificar MongoDB al inicio: {exc}")

    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    system_pb2_grpc.add_CoordinatorServiceServicer_to_server(CoordinatorServicer(), server)
    server.add_insecure_port(f"[::]:{GRPC_PORT}")
    server.start()
    print(f"[COORDINADOR] Servidor gRPC activo en puerto {GRPC_PORT} (NODE_ID={NODE_ID}, addr={SELF_ADDRESS}, peers={COORDINATOR_PEERS})")

    threading.Thread(target=bully.monitor_loop, daemon=True).start()
    threading.Thread(target=start_broker_consumer, daemon=True).start()

    server.wait_for_termination()


if __name__ == "__main__":
    serve()