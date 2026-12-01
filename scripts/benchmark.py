import json
import os
import socket
import statistics
import time
import uuid

import grpc
import pika
from pymongo import MongoClient, WriteConcern

import system_pb2
import system_pb2_grpc

SAMPLES = int(os.getenv("BENCHMARK_SAMPLES", "30"))
BROKER_HOST = os.getenv("BROKER_HOST", "100.97.229.3")
BROKER_PORT = int(os.getenv("BROKER_PORT", "5672"))
RABBITMQ_USER = os.environ["RABBITMQ_USER"]
RABBITMQ_PASS = os.environ["RABBITMQ_PASS"]
MONGO_URI = os.getenv(
    "MONGO_URI",
    "mongodb://100.124.175.89:27017,100.98.174.25:27017,100.72.188.70:27017/?replicaSet=rs-taller",
)
MONGO_DB = os.getenv("MONGO_DB", "edge_resources_db")

NODES = [
    ("RTT TCP -> Nodo 1 (100.124.175.89, externo)", "100.124.175.89", 22),
    ("RTT TCP -> Nodo 2 (100.118.94.6)", "100.118.94.6", 22),
    ("RTT TCP -> Nodo 3 (100.98.174.25, aula)", "100.98.174.25", 22),
    ("RTT TCP -> Nodo 4 (100.72.188.70)", "100.72.188.70", 22),
    ("RTT TCP -> Nodo 5 (100.97.229.3, broker)", "100.97.229.3", 22),
]


def summarize(values_ms: list[float]):
    ordered = sorted(values_ms)
    n = len(ordered)
    p95_idx = min(int(0.95 * (n - 1)), n - 1)
    return n, ordered[0], statistics.mean(ordered), ordered[p95_idx], ordered[-1]


def bench_grpc(label: str, addr: str):
    times = []
    with grpc.insecure_channel(addr) as ch:
        stub = system_pb2_grpc.CoordinatorServiceStub(ch)
        stub.GetLeader(system_pb2.LeaderQueryRequest(lamport_ts=1), timeout=5.0)
        for i in range(SAMPLES):
            t0 = time.perf_counter()
            stub.GetLeader(system_pb2.LeaderQueryRequest(lamport_ts=i + 2), timeout=5.0)
            times.append((time.perf_counter() - t0) * 1000.0)
    return label, summarize(times)


def bench_rabbitmq():
    times = []
    tmp_queue = "benchmark_latencia_tmp"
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
    ch.queue_declare(queue=tmp_queue, durable=True)
    try:
        for i in range(SAMPLES):
            body = json.dumps({"event_id": str(uuid.uuid4()), "seq": i}).encode("utf-8")
            t0 = time.perf_counter()
            ch.basic_publish(
                exchange="",
                routing_key=tmp_queue,
                body=body,
                properties=pika.BasicProperties(delivery_mode=2),
                mandatory=True,
            )
            times.append((time.perf_counter() - t0) * 1000.0)
    finally:
        ch.queue_delete(queue=tmp_queue)
        conn.close()
    return f"RabbitMQ publish+confirm ({BROKER_HOST})", summarize(times)


def bench_mongodb():
    times = []
    client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
    col = client[MONGO_DB].get_collection(
        "benchmark_tmp", write_concern=WriteConcern(w="majority", wtimeout=5000)
    )
    try:
        col.insert_one({"warmup": True})
        for i in range(SAMPLES):
            t0 = time.perf_counter()
            col.insert_one({"seq": i, "ts": time.time()})
            times.append((time.perf_counter() - t0) * 1000.0)
    finally:
        col.drop()
        client.close()
    return "MongoDB escritura w:majority (rs-taller)", summarize(times)


def bench_tcp_rtt(label: str, host: str, port: int):
    times = []
    for _ in range(SAMPLES):
        t0 = time.perf_counter()
        with socket.create_connection((host, port), timeout=3.0):
            times.append((time.perf_counter() - t0) * 1000.0)
    return label, summarize(times)


def main():
    tests = [
        lambda: bench_grpc("gRPC GetLeader -> Nodo 4 (100.72.188.70)", "100.72.188.70:50051"),
        lambda: bench_grpc("gRPC GetLeader -> Nodo 1 (100.124.175.89)", "100.124.175.89:50051"),
        bench_rabbitmq,
        bench_mongodb,
    ] + [lambda l=l, h=h, p=p: bench_tcp_rtt(l, h, p) for l, h, p in NODES]

    print(f"\n=== BENCHMARK DE LATENCIA ({SAMPLES} muestras por prueba) ===\n")
    print(f"| {'Operación / Enlace':<44} | {'N':>3} | {'Mín (ms)':>9} | {'Prom (ms)':>9} | {'p95 (ms)':>9} | {'Máx (ms)':>9} |")
    print(f"|{'-'*46}|{'-'*5}|{'-'*11}|{'-'*11}|{'-'*11}|{'-'*11}|")

    for fn in tests:
        try:
            label, (n, mn, avg, p95, mx) = fn()
            print(f"| {label:<44} | {n:>3} | {mn:>9.2f} | {avg:>9.2f} | {p95:>9.2f} | {mx:>9.2f} |")
        except Exception as exc:
            print(f"| ERROR ejecutando prueba: {exc}")


if __name__ == "__main__":
    main()