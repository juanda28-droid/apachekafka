"""
Microservice responsible for maintaining account point balances.

This service subscribes to Kafka topics corresponding to completed tasks
and point redemptions.  When a task is completed, the service adds
points to the relevant account; when a redemption event is received it
attempts to deduct the cost from the account's balance.  All state is
stored in a PostgreSQL table called ``saldos`` with the following
definition::

    CREATE TABLE IF NOT EXISTS saldos (
        cuenta_id UUID PRIMARY KEY,
        saldo     BIGINT NOT NULL DEFAULT 0,
        created_at TIMESTAMP NOT NULL DEFAULT NOW(),
        updated_at TIMESTAMP NOT NULL DEFAULT NOW()
    );

The service also exposes a minimal HTTP API (FastAPI) for health
checks and reading the current balance for a specific account.  This
allows monitoring systems to query the state directly and client
applications to display balances without going through the gateway.
"""

import os
import json
import threading
from typing import Optional

import psycopg2
from fastapi import FastAPI
from kafka import KafkaConsumer

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
# Kafka bootstrap servers.  When running in Docker this will be the
# hostname ``kafka`` exposed by docker-compose.
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")

# PostgreSQL connection parameters.
PGHOST = os.getenv("PGHOST", "postgres")
PGPORT = int(os.getenv("PGPORT", "5432"))
PGDATABASE = os.getenv("PGDATABASE", "miapp")
PGUSER = os.getenv("PGUSER", "miusuario")
PGPASSWORD = os.getenv("PGPASSWORD", "MiClaveFuerte_123")

# ---------------------------------------------------------------------------
# Database helper functions
# ---------------------------------------------------------------------------
def get_conn() -> psycopg2.extensions.connection:
    """Return a new connection to PostgreSQL.

    Autocommit is enabled to simplify commits for point updates.
    """
    conn = psycopg2.connect(
        host=PGHOST, port=PGPORT, dbname=PGDATABASE, user=PGUSER, password=PGPASSWORD
    )
    conn.autocommit = True
    return conn


def upsert_suma_puntos(conn: psycopg2.extensions.connection, cuenta_id: str, puntos: int) -> int:
    """Add ``puntos`` to the account ``cuenta_id`` and return the new balance.

    Uses an UPSERT to create the account row if it does not exist.  The
    ``updated_at`` timestamp is updated on each change.
    """
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO saldos (cuenta_id, saldo)
            VALUES (%s, %s)
            ON CONFLICT (cuenta_id)
            DO UPDATE SET saldo = saldos.saldo + EXCLUDED.saldo,
                           updated_at = NOW()
            RETURNING saldo;
            """,
            (cuenta_id, puntos),
        )
        (saldo,) = cur.fetchone()
        return saldo


def intenta_canjear(conn: psycopg2.extensions.connection, cuenta_id: str, costo: int) -> Optional[int]:
    """Attempt to deduct ``costo`` from the account ``cuenta_id``.

    Returns the new balance if successful or ``None`` if the account
    lacks sufficient points.  This check is performed atomically
    within the database to avoid race conditions.
    """
    with conn.cursor() as cur:
        cur.execute(
            """
            UPDATE saldos
               SET saldo = saldo - %s, updated_at = NOW()
             WHERE cuenta_id = %s AND saldo >= %s
         RETURNING saldo;
            """,
            (costo, cuenta_id, costo),
        )
        row = cur.fetchone()
        return row[0] if row else None


# ---------------------------------------------------------------------------
# Kafka consumer worker
# ---------------------------------------------------------------------------
def run_consumer() -> None:
    """Continuously consume messages from Kafka and update balances.

    This function runs in a background thread started by FastAPI on
    service startup.  It establishes its own database connection and
    Kafka consumer.  When new events arrive on ``tareas.completadas`` or
    ``canjes.realizados`` the corresponding update function is invoked.
    """
    conn = get_conn()
    consumer = KafkaConsumer(
        "tareas.completadas",
        "canjes.realizados",
        bootstrap_servers=KAFKA_BOOTSTRAP,
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
        group_id="ms-puntos-service",
        auto_offset_reset="earliest",
    )
    print("ms_puntos: listening on Kafka topics (tareas.completadas, canjes.realizados)")
    for msg in consumer:
        if msg.topic == "tareas.completadas":
            cuenta_id = msg.value["cuentaId"]
            puntos = int(msg.value["puntos"])
            saldo = upsert_suma_puntos(conn, cuenta_id, puntos)
            print(f"[PUNTOS] +{puntos} to {cuenta_id} → saldo={saldo}")
        elif msg.topic == "canjes.realizados":
            cuenta_id = msg.value["cuentaId"]
            costo = int(msg.value["costo"])
            nuevo = intenta_canjear(conn, cuenta_id, costo)
            if nuevo is not None:
                print(f"[PUNTOS] -{costo} (canje OK) to {cuenta_id} → saldo={nuevo}")
            else:
                print(f"[PUNTOS] Canje RECHAZADO (insufficient balance) for {cuenta_id}")


# ---------------------------------------------------------------------------
# FastAPI application
# ---------------------------------------------------------------------------
app = FastAPI(title="Kids Finance Puntos Service", version="1.0.0")


@app.on_event("startup")
def startup_event() -> None:
    """Start Kafka consumer on application startup."""
    thread = threading.Thread(target=run_consumer, daemon=True)
    thread.start()


@app.get("/health")
def health() -> dict[str, str]:
    """Liveness endpoint."""
    return {"status": "ok"}


@app.get("/saldos/{cuenta_id}")
def get_saldo(cuenta_id: str) -> dict[str, object]:
    """Return the current points balance for ``cuenta_id``."""
    with get_conn() as conn, conn.cursor() as cur:
        cur.execute("SELECT saldo FROM saldos WHERE cuenta_id=%s", (cuenta_id,))
        row = cur.fetchone()
        return {"cuentaId": cuenta_id, "saldo": row[0] if row else 0}


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(
        "main:app",
        host="0.0.0.0",
        port=int(os.getenv("PORT", "8000")),
        reload=bool(os.getenv("RELOAD", "False").lower() == "true"),
    )