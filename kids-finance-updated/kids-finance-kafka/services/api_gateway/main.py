"""
API Gateway for the Kids Finance platform.

This service exposes a simple HTTP API using FastAPI.  The API allows
external clients (web or mobile applications) to submit commands and
queries into the system.  Commands are published to Apache Kafka
topics where downstream microservices listen and react.  Queries
directly read from the backing databases (PostgreSQL for account
balances and summary reports, MongoDB for emotion logs).

The API Gateway is stateless.  It does not perform any business
logic—its sole responsibility is validating input, enriching
messages with timestamps/identifiers and forwarding them to Kafka or
executing lightweight read operations.  The critical logic for
computing balances, persisting emotion logs and aggregating reports
lives in the individual microservices (see ``ms_puntos`` and
``ms_emociones``).
"""

import os
import uuid
import json
from datetime import datetime
from typing import Optional

import psycopg2
from fastapi import FastAPI, HTTPException
from kafka import KafkaProducer
from pydantic import BaseModel, Field
from pymongo import MongoClient

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
# Kafka bootstrap servers.  When running in Docker this should match the
# internal hostname of the Kafka broker (e.g. ``kafka:9092``).  When
# running locally outside of Docker you can set this to ``localhost:29092``
# or ``localhost:9092`` depending on your docker-compose configuration.
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:29092")

# PostgreSQL connection parameters.  These mirror the values set in
# ``docker-compose.yml``.  Override them via environment variables when
# running locally.
PGHOST = os.getenv("PGHOST", "postgres")
PGPORT = int(os.getenv("PGPORT", "5432"))
PGDATABASE = os.getenv("PGDATABASE", "miapp")
PGUSER = os.getenv("PGUSER", "miusuario")
PGPASSWORD = os.getenv("PGPASSWORD", "MiClaveFuerte_123")

# MongoDB connection parameters.  ``MONGO_URI`` should include the
# protocol and host only.  The database name is specified separately via
# ``MONGO_DB``.
MONGO_URI = os.getenv("MONGO_URI", "mongodb://mongo:27017")
MONGO_DB = os.getenv("MONGO_DB", "miapp")

# ---------------------------------------------------------------------------
# Infrastructure / connections
# ---------------------------------------------------------------------------
# Create FastAPI instance.  Setting ``title`` and ``version`` helps
# generate an informative OpenAPI specification and Swagger UI.
app = FastAPI(title="Kids Finance API Gateway", version="1.0.0")

# Lazy-initialise Kafka producer.  Use JSON serializer to simplify
# message publication.  The producer will be reused across requests.
producer = KafkaProducer(
    bootstrap_servers=KAFKA_BOOTSTRAP,
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

def pg_conn():
    """Create a new PostgreSQL connection.

    Connections are not pooled; each request gets a fresh connection.
    ``psycopg2`` automatically handles reconnects when using a connection
    pool.  Autocommit mode is enabled by default.
    """
    return psycopg2.connect(
        host=PGHOST, port=PGPORT, dbname=PGDATABASE, user=PGUSER, password=PGPASSWORD
    )

# Create a single MongoDB client.  The underlying connection pool will
# manage its own connections.  We select the database separately.
mongo_client = MongoClient(MONGO_URI)
mongo = mongo_client[MONGO_DB]
emociones_col = mongo["emociones"]

# ---------------------------------------------------------------------------
# Pydantic models defining request bodies
# ---------------------------------------------------------------------------
class TareaIn(BaseModel):
    """Body for the ``/tareas/completadas`` command.

    - ``tareaId``: UUID of the completed task.
    - ``cuentaId``: UUID of the child account associated with the task.
    - ``puntos``: Number of points earned for completing the task.
    """
    tareaId: str = Field(..., description="UUID de la tarea")
    cuentaId: str = Field(..., description="UUID de la cuenta")
    puntos: int = Field(..., gt=0)

class CanjeIn(BaseModel):
    """Body for the ``/canjes/realizados`` command.

    ``cuentaId`` identifies the account owner and ``costo`` is the number
    of points being redeemed.
    """
    cuentaId: str = Field(..., description="UUID de la cuenta")
    costo: int = Field(..., gt=0)

class EmocionIn(BaseModel):
    """Body for the ``/emociones/registradas`` command.

    ``tareaId`` ties the emotion to a task, ``escala`` is a rating
    between 1 and 5 and ``nota`` is an optional free-form comment.
    """
    tareaId: str = Field(..., description="UUID de la tarea")
    escala: int = Field(..., ge=1, le=5)
    nota: Optional[str] = ""

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
def _valid_uuid(x: str, name: str) -> None:
    """Ensure ``x`` is a valid UUID string.

    Raise HTTP 400 if ``x`` cannot be parsed as a UUID.  ``name`` is
    used in the error message.
    """
    try:
        uuid.UUID(x)
    except ValueError:
        raise HTTPException(400, f"{name} debe ser UUID")

# ---------------------------------------------------------------------------
# Health check
# ---------------------------------------------------------------------------
@app.get("/health")
def health() -> dict[str, str]:
    """Simple liveness endpoint used by orchestrators and monitoring.

    Returns a JSON object ``{"status": "ok"}`` when the service is
    running.  Does not check database or Kafka connectivity; those are
    covered by readiness endpoints in the individual services.
    """
    return {"status": "ok"}

# ---------------------------------------------------------------------------
# Commands (write to Kafka)
# ---------------------------------------------------------------------------
@app.post("/tareas/completadas")
def publicar_tarea(body: TareaIn) -> dict[str, object]:
    """Publish a task completed event.

    Validates that the provided IDs are UUIDs, constructs a message with
    the current UTC timestamp and forwards it to the ``tareas.completadas``
    topic.  The event is flushed to Kafka before returning to ensure
    delivery.
    """
    _valid_uuid(body.tareaId, "tareaId")
    _valid_uuid(body.cuentaId, "cuentaId")
    evento = {
        "tareaId": body.tareaId,
        "cuentaId": body.cuentaId,
        "puntos": int(body.puntos),
        "fecha": datetime.utcnow().isoformat(),
    }
    producer.send("tareas.completadas", evento)
    producer.flush()
    return {"published": "tareas.completadas", "event": evento}


@app.post("/canjes/realizados")
def publicar_canje(body: CanjeIn) -> dict[str, object]:
    """Publish a redemption event.

    The event includes the account identifier and the cost in points.  If
    the consumer microservice determines the account lacks sufficient
    points, it will ignore the event and log the rejection; the gateway
    does not perform business validation.
    """
    _valid_uuid(body.cuentaId, "cuentaId")
    evento = {
        "cuentaId": body.cuentaId,
        "costo": int(body.costo),
        "fecha": datetime.utcnow().isoformat(),
    }
    producer.send("canjes.realizados", evento)
    producer.flush()
    return {"published": "canjes.realizados", "event": evento}


@app.post("/emociones/registradas")
def publicar_emocion(body: EmocionIn) -> dict[str, object]:
    """Publish an emotion recorded event.

    Each emotion record gets a new UUID on the gateway and is passed
    through to the ``emociones.registradas`` topic.  The microservice
    responsible for emotions persists the record into MongoDB.
    """
    _valid_uuid(body.tareaId, "tareaId")
    evento = {
        "registroId": str(uuid.uuid4()),
        "tareaId": body.tareaId,
        "escala": int(body.escala),
        "nota": body.nota or "",
        "fecha": datetime.utcnow().isoformat(),
    }
    producer.send("emociones.registradas", evento)
    producer.flush()
    return {"published": "emociones.registradas", "event": evento}

# ---------------------------------------------------------------------------
# Queries (read from the databases)
# ---------------------------------------------------------------------------
@app.get("/saldos/{cuenta_id}")
def get_saldo(cuenta_id: str) -> dict[str, object]:
    """Return the current balance for a given account.

    Reads from the ``saldos`` table in PostgreSQL.  If the account
    does not exist, the balance defaults to zero.  Connections are
    short-lived to avoid leaking file descriptors when running under
    containers.
    """
    _valid_uuid(cuenta_id, "cuenta_id")
    with pg_conn() as conn, conn.cursor() as cur:
        cur.execute("SELECT saldo FROM saldos WHERE cuenta_id=%s", (cuenta_id,))
        row = cur.fetchone()
        return {"cuentaId": cuenta_id, "saldo": row[0] if row else 0}


@app.get(
    "/reportes/ultimos",
    description="Últimos 10 registros de resumen de actividades (tareas, canjes y emociones)",
)
def get_reportes() -> dict[str, list[dict[str, object]]]:
    """Return the last 10 summary rows from PostgreSQL.

    The ``resumen_topics`` table is appended to periodically by the
    reporting microservice.  This endpoint exposes the most recent
    aggregates of completed tasks, redemptions and emotion logs to API
    clients.  Returns a list of objects with timestamp and counts.
    """
    with pg_conn() as conn, conn.cursor() as cur:
        cur.execute(
            """
            SELECT ts, tareas, canjes, emociones
            FROM resumen_topics
            ORDER BY ts DESC
            LIMIT 10
            """
        )
        rows = cur.fetchall()
        data = [
            {"ts": str(ts), "tareas": t, "canjes": c, "emociones": e}
            for (ts, t, c, e) in rows
        ]
        return {"items": data}


@app.get("/emociones/{tarea_id}")
def listar_emociones(tarea_id: str) -> dict[str, object]:
    """Return all emotion logs for a given task.

    Retrieves documents from MongoDB sorted by insertion order (most
    recent first).  The ``_id`` field is excluded from the response.
    """
    _valid_uuid(tarea_id, "tarea_id")
    docs = list(
        emociones_col.find({"tareaId": tarea_id}, {"_id": 0}).sort("_id", -1)
    )
    return {"tareaId": tarea_id, "emociones": docs}


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(
        "main:app",
        host="0.0.0.0",
        port=int(os.getenv("PORT", "8000")),
        reload=bool(os.getenv("RELOAD", "False").lower() == "true"),
    )