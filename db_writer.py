"""Writer PostgreSQL non-blocking dengan queue dan graceful shutdown."""

import json
import logging
import queue
import threading
import time
from datetime import datetime, timezone

logger = logging.getLogger(__name__)

DEFAULT_POSTGRES_CONFIG = {
    "enabled": False,
    "host": "localhost",
    "port": 5432,
    "database": "energy_monitoring",
    "admin_database": "postgres",
    "user": "postgres",
    "password": "your_password",
    "table": "poll_samples",
    "batch_size": 20,
    "flush_interval_s": 2,
    "connect_timeout_s": 5,
    "auto_create_database": True,
    "auto_create_table": True,
}

CREATE_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS {table} (
    id BIGSERIAL PRIMARY KEY,
    ts TIMESTAMPTZ NOT NULL,
    connected BOOLEAN NOT NULL DEFAULT FALSE,
    pt_w DOUBLE PRECISION,
    energy_import_kwh DOUBLE PRECISION,
    energy_export_kwh DOUBLE PRECISION,
    ir_at DOUBLE PRECISION,
    ur_at DOUBLE PRECISION,
    values_json JSONB
)
"""
CREATE_INDEX_SQL = "CREATE INDEX IF NOT EXISTS idx_{table}_ts ON {table} (ts DESC)"


def _utc_from_ts(ts: float) -> datetime:
    return datetime.fromtimestamp(ts, tz=timezone.utc)


def _validate_identifier(name: str, label: str) -> str:
    if not name or not name.replace("_", "").isalnum():
        raise ValueError(f"{label} tidak valid: {name!r}")
    return name


def _sample_row(sample: dict) -> tuple:
    values = sample.get("values") or {}
    return (
        _utc_from_ts(sample["ts"]),
        bool(sample.get("connected", False)),
        values.get("Pt"),
        values.get("Energy Import"),
        values.get("Energy Export"),
        values.get("IrAt"),
        values.get("UrAt"),
        json.dumps(values),
    )


class PostgresWriter:
    def __init__(self, config: dict | None = None):
        self._cfg = {**DEFAULT_POSTGRES_CONFIG, **(config or {})}
        self._queue: queue.Queue = queue.Queue()
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._lock = threading.Lock()

        self.enabled = bool(self._cfg.get("enabled", False))
        self.connected = False
        self.last_error: str | None = None
        self.rows_written = 0
        self.batches_written = 0
        self.queue_size = 0
        self._dropped = 0
        self._schema_ready = False

    @property
    def batch_size(self) -> int:
        return int(self._cfg.get("batch_size", 20))

    @property
    def flush_interval_s(self) -> float:
        return float(self._cfg.get("flush_interval_s", 2))

    @property
    def table(self) -> str:
        return str(self._cfg.get("table", "poll_samples"))

    def reload_config(self, config: dict | None) -> None:
        with self._lock:
            was_enabled = self.enabled
            self._cfg = {**DEFAULT_POSTGRES_CONFIG, **(config or {})}
            self.enabled = bool(self._cfg.get("enabled", False))
            self._schema_ready = False

        if was_enabled and not self.enabled:
            self.stop(drain=True)
        elif not was_enabled and self.enabled:
            self.start()

    def _connect_params(self, dbname: str) -> dict:
        return {
            "host": self._cfg["host"],
            "port": int(self._cfg["port"]),
            "dbname": dbname,
            "user": self._cfg["user"],
            "password": self._cfg["password"],
            "connect_timeout": int(self._cfg.get("connect_timeout_s", 5)),
        }

    def _connect(self, dbname: str | None = None):
        import psycopg2

        target_db = dbname or self._cfg["database"]
        return psycopg2.connect(**self._connect_params(target_db))

    def _ensure_database(self) -> None:
        if not self._cfg.get("auto_create_database", True):
            return

        from psycopg2 import sql

        dbname = _validate_identifier(str(self._cfg["database"]), "database")
        admin_db = _validate_identifier(
            str(self._cfg.get("admin_database", "postgres")),
            "admin_database",
        )

        if dbname == admin_db:
            logger.debug("Database target sama dengan admin_database (%s), lewati create", dbname)
            return

        conn = self._connect(admin_db)
        conn.autocommit = True
        try:
            with conn.cursor() as cur:
                cur.execute("SELECT 1 FROM pg_database WHERE datname = %s", (dbname,))
                if cur.fetchone():
                    logger.debug("Database sudah ada: %s", dbname)
                    return
                cur.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(dbname)))
                logger.info("Database dibuat: %s", dbname)
        finally:
            conn.close()

    def _ensure_table(self, conn) -> None:
        if not self._cfg.get("auto_create_table", True):
            return

        table = _validate_identifier(self.table, "table")
        with conn.cursor() as cur:
            cur.execute(CREATE_TABLE_SQL.format(table=table))
            cur.execute(CREATE_INDEX_SQL.format(table=table))
        conn.commit()
        logger.info("Tabel siap: %s", table)

    def _open_connection(self):
        self._ensure_database()
        conn = self._connect()
        if not self._schema_ready:
            self._ensure_table(conn)
            self._schema_ready = True
        return conn

    def _insert_batch(self, conn, batch: list[dict]) -> None:
        if not batch:
            return

        from psycopg2.extras import execute_values

        table = self.table
        rows = [_sample_row(s) for s in batch]
        sql = f"""
            INSERT INTO {table}
                (ts, connected, pt_w, energy_import_kwh, energy_export_kwh,
                 ir_at, ur_at, values_json)
            VALUES %s
        """
        with conn.cursor() as cur:
            execute_values(cur, sql, rows, template="(%s, %s, %s, %s, %s, %s, %s, %s::jsonb)")
        conn.commit()

        with self._lock:
            self.rows_written += len(batch)
            self.batches_written += 1
            self.last_error = None

    def enqueue(self, sample: dict) -> None:
        if not self.enabled or self._stop.is_set():
            return
        try:
            self._queue.put_nowait(sample)
            with self._lock:
                self.queue_size = self._queue.qsize()
        except queue.Full:
            with self._lock:
                self._dropped += 1
            logger.warning("Queue DB penuh, sampel dibuang (total drop=%d)", self._dropped)

    def _run_loop(self) -> None:
        conn = None
        batch: list[dict] = []
        last_flush = time.time()

        while True:
            if self._stop.is_set() and self._queue.empty() and not batch:
                break

            try:
                item = self._queue.get(timeout=0.25)
                batch.append(item)
                self._queue.task_done()
                with self._lock:
                    self.queue_size = self._queue.qsize()
            except queue.Empty:
                pass

            now = time.time()
            should_flush = bool(batch) and (
                len(batch) >= self.batch_size
                or now - last_flush >= self.flush_interval_s
                or (self._stop.is_set() and self._queue.empty())
            )

            if not should_flush:
                continue

            try:
                if conn is None or conn.closed:
                    conn = self._open_connection()
                    self.connected = True
                    logger.info(
                        "PostgreSQL terhubung: %s@%s/%s tabel=%s",
                        self._cfg["user"],
                        self._cfg["host"],
                        self._cfg["database"],
                        self.table,
                    )

                self._insert_batch(conn, batch)
                logger.debug("DB flush %d baris (queue=%d)", len(batch), self._queue.qsize())
                batch = []
                last_flush = now
            except Exception as exc:
                self.connected = False
                with self._lock:
                    self.last_error = str(exc)
                logger.error("Gagal tulis batch ke PostgreSQL: %s", exc)
                if conn and not conn.closed:
                    try:
                        conn.close()
                    except Exception:
                        pass
                conn = None
                self._schema_ready = False
                time.sleep(1)

        if conn and not conn.closed:
            conn.close()
        self.connected = False
        with self._lock:
            self.queue_size = 0
        logger.info(
            "DB writer berhenti | total baris=%d batch=%d drop=%d",
            self.rows_written,
            self.batches_written,
            self._dropped,
        )

    def start(self) -> None:
        if not self.enabled:
            return
        if self._thread and self._thread.is_alive():
            return
        self._stop.clear()
        self._thread = threading.Thread(target=self._run_loop, daemon=False, name="db-writer")
        self._thread.start()
        logger.info("DB writer dimulai (batch=%d, flush=%.1fs)", self.batch_size, self.flush_interval_s)

    def stop(self, drain: bool = True, timeout: float = 60) -> None:
        if not self._thread:
            return

        pending = self._queue.qsize()
        if drain and pending:
            logger.info("Mengosongkan queue DB: %d sampel tersisa...", pending)

        self._stop.set()

        if self._thread.is_alive():
            self._thread.join(timeout=timeout)
            if self._thread.is_alive():
                logger.warning("DB writer timeout setelah %.0fs, masih ada queue=%d", timeout, self._queue.qsize())

        self._thread = None

    def get_status(self) -> dict:
        with self._lock:
            return {
                "enabled": self.enabled,
                "connected": self.connected,
                "queue_size": self.queue_size,
                "rows_written": self.rows_written,
                "batches_written": self.batches_written,
                "dropped": self._dropped,
                "last_error": self.last_error,
                "table": self.table,
                "host": self._cfg.get("host"),
                "database": self._cfg.get("database"),
            }
