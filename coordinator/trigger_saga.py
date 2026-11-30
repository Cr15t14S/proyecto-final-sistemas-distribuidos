import argparse
import os

import grpc
from pymongo import MongoClient

import system_pb2
import system_pb2_grpc

COORDINATOR_ADDR = os.getenv("COORDINATOR_ADDR", "localhost:50051")
MONGO_URI = os.getenv(
    "MONGO_URI",
    "mongodb://100.124.175.89:27017,100.98.174.25:27017,100.72.188.70:27017/?replicaSet=rs-taller",
)
MONGO_DB = os.getenv("MONGO_DB", "taller2_db")


def main():
    parser = argparse.ArgumentParser(description="Disparador de pruebas Saga (E3 y E4)")
    parser.add_argument("--resource", default="GPU-NODO2", help="ID del recurso a asignar")
    parser.add_argument("--node-id", type=int, default=2, help="ID del nodo agente origen")
    parser.add_argument("--agent-addr", default="100.118.94.6:50052", help="IP:puerto del agente origen")
    parser.add_argument("--units", type=int, default=20, help="Unidades a reservar")
    parser.add_argument("--fail-db", action="store_true", help="Simular fallo en el Paso 2 (BD)")
    parser.add_argument("--show-db", action="store_true", help="Mostrar tabla de estados en MongoDB")
    args = parser.parse_args()

    if not args.show_db:
        channel = grpc.insecure_channel(COORDINATOR_ADDR)
        stub = system_pb2_grpc.CoordinatorServiceStub(channel)
        req = system_pb2.AllocationRequest(
            resource_id=args.resource,
            origin_node_id=args.node_id,
            origin_agent_address=args.agent_addr,
            requested_units=args.units,
            lamport_ts=1,
            simulate_db_failure=args.fail_db,
        )
        resp = stub.RequestAllocation(req, timeout=10.0)
        print(f"\n>>> RESPUESTA SAGA: saga_id={resp.saga_id} | estado={resp.status} | L_coord={resp.coordinator_lamport_ts}")
        print(f">>> DETALLE: {resp.message}\n")

    client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
    db = client[MONGO_DB]
    print("=== TABLA DE ESTADOS DE SAGAS EN MONGODB (taller2_db.sagas) ===")
    print(f"{'SAGA_ID':<16} | {'RECURSO':<14} | {'NODO':<5} | {'UNID':<4} | {'ESTADO':<12} | {'HISTORIAL DE PASOS'}")
    print("-" * 105)
    for doc in db.sagas.find().sort("created_at", 1):
        steps = " -> ".join(h["step"] for h in doc.get("history", []))
        print(
            f"{doc['saga_id']:<16} | {doc['resource_id']:<14} | {doc['origin_node_id']:<5} | "
            f"{doc['units']:<4} | {doc['state']:<12} | {steps}"
        )

    print("\n=== ASIGNACIONES REPLICADAS (taller2_db.allocations) ===")
    for doc in db.allocations.find().sort("created_at", 1):
        print(f"  - {doc['saga_id']} | recurso={doc['resource_id']} | nodo={doc['origin_node_id']} | estado={doc['status']}")


if __name__ == "__main__":
    main()