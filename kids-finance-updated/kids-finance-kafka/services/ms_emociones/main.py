"""
Microservice responsible for recording and exposing emotion logs.

This service subscribes to the ``emociones.registradas`` Kafka topic
produced by the API gateway.  When a new emotion event is received it
persists the document into a MongoDB collection called ``emociones``.
It also listens to ``tareas.completadas`` solely for demonstration
purposes, printing a correlation notice on receipt.  All state is
stored in MongoDB; there are no SQL queries in this service.

The service exposes a lightweight HTTP API using FastAPI to allow
health checks and to query the stored emotions for a given task ID.
"""

import os
import json
import threading
from typing import Optional

from fastapi import FastAPI
from kafka import KafkaConsumer
from pymongo import MongoClient

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")

# MongoDB connection string and database name.  When running via
# docker-compose the host ``mongo`` is used.  The database is created
# lazily when first written to.
MONGO_URI = os.getenv("MONGO_URI", "mongodb://mongo:27017")
MONGO_DB = os.getenv("MONGO_DB", "miapp")

# ---------------------------------------------------------------------------
# Database setup
# ---------------------------------------------------------------------------
client = MongoClient(MONGO_URI)
db = client[MONGO_DB]
col = db["emociones"]


def run_consumer() -> None:
    """Background Kafka consumer that persists emotion events to MongoDB."""
    consumer = KafkaConsumer(
        "emociones.registradas",
        "tareas.completadas",
        bootstrap_servers=KAFKA_BOOTSTRAP,
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
        group_id="ms-emociones-service",
        auto_offset_reset="earliest",
    )
    print("ms_emociones: listening on Kafka topics (emociones.registradas, tareas.completadas)")
    for msg in consumer:
        if msg.topic == "emociones.registradas":
            e = msg.value
            doc = {
                "registroId": e.get("registroId"),
                "tareaId": e.get("tareaId"),
                "escala": int(e.get("escala", 0)),
                "nota": e.get("nota", ""),
                "fecha": e.get("fecha"),
            }
            col.insert_one(doc)
            print(
                f"[EMOCIONES] Guardada tarea={doc['tareaId']} escala={doc['escala']}"
            )
        elif msg.topic == "tareas.completadas":
            t = msg.value
            # We simply log that a task was completed; no state change in this service.
            print(
                f"[EMOCIONES] Tarea completada observada (correlación) tareaId={t['tareaId']}"
            )


app = FastAPI(title="Kids Finance Emociones Service", version="1.0.0")


@app.on_event("startup")
def startup_event() -> None:
    """Start the Kafka consumer thread when the service starts."""
    thread = threading.Thread(target=run_consumer, daemon=True)
    thread.start()


@app.get("/health")
def health() -> dict[str, str]:
    """Liveness endpoint."""
    return {"status": "ok"}


@app.get("/emociones/{tarea_id}")
def listar_emociones(tarea_id: str) -> dict[str, object]:
    """Return the list of emotions for the given task ID in reverse order."""
    docs = list(col.find({"tareaId": tarea_id}, {"_id": 0}).sort("_id", -1))
    return {"tareaId": tarea_id, "emociones": docs}


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(
        "main:app",
        host="0.0.0.0",
        port=int(os.getenv("PORT", "8000")),
        reload=bool(os.getenv("RELOAD", "False").lower() == "true"),
    )