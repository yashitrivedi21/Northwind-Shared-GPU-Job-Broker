import json
import sqlite3
from contextlib import contextmanager
from pathlib import Path


class Store:
    def __init__(self, db_path: str = "job_broker.db"):
        self.db_path = str(db_path)
        self._memory_con = None
        if self.db_path != ":memory:":
            Path(self.db_path).parent.mkdir(parents=True, exist_ok=True)
        else:
            self._memory_con = sqlite3.connect(":memory:", check_same_thread=False)
            self._memory_con.row_factory = sqlite3.Row
        self._init_db()

    @contextmanager
    def connect(self):
        con = self._memory_con or sqlite3.connect(self.db_path, check_same_thread=False)
        con.row_factory = sqlite3.Row
        try:
            yield con
            con.commit()
        except Exception:
            con.rollback()
            raise
        finally:
            if con is not self._memory_con:
                con.close()

    def _init_db(self):
        with self.connect() as con:
            con.executescript("""
            CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS jobs (
                id TEXT PRIMARY KEY,
                client_key TEXT,
                team TEXT NOT NULL,
                gpus INTEGER NOT NULL,
                estimated_minutes INTEGER NOT NULL,
                priority TEXT NOT NULL,
                status TEXT NOT NULL,
                submitted_at INTEGER NOT NULL,
                started_at INTEGER,
                ended_at INTEGER,
                node_id TEXT,
                actual_minutes INTEGER,
                cancel_reason TEXT,
                UNIQUE(team, client_key)
            );
            CREATE TABLE IF NOT EXISTS nodes (
                id TEXT PRIMARY KEY,
                type TEXT NOT NULL,
                gpus INTEGER NOT NULL,
                status TEXT NOT NULL,
                launch_time INTEGER NOT NULL,
                ready_time INTEGER,
                terminate_time INTEGER,
                interruptible INTEGER NOT NULL,
                never_ready INTEGER NOT NULL,
                idle_since INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS ledger (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                start_minute INTEGER NOT NULL,
                end_minute INTEGER NOT NULL,
                team TEXT,
                gpu_hours REAL NOT NULL,
                idle_gpu_hours REAL NOT NULL,
                cost REAL NOT NULL,
                idle_cost REAL NOT NULL,
                node_id TEXT,
                note TEXT
            );
            """)

    def set_meta(self, key: str, value):
        with self.connect() as con:
            con.execute("INSERT INTO meta(key,value) VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value", (key, json.dumps(value)))

    def get_meta(self, key: str, default=None):
        with self.connect() as con:
            row = con.execute("SELECT value FROM meta WHERE key=?", (key,)).fetchone()
        return json.loads(row["value"]) if row else default

    def submit_job(self, job: dict) -> tuple[dict, bool]:
        with self.connect() as con:
            if job.get("client_key"):
                row = con.execute("SELECT * FROM jobs WHERE team=? AND client_key=?", (job["team"], job["client_key"])).fetchone()
                if row:
                    return dict(row), False
            con.execute("""INSERT INTO jobs
                (id,client_key,team,gpus,estimated_minutes,priority,status,submitted_at,started_at,ended_at,node_id,actual_minutes,cancel_reason)
                VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)""", (
                    job["id"], job.get("client_key"), job["team"], job["gpus"], job["estimated_minutes"],
                    job["priority"], job["status"], job["submitted_at"], job.get("started_at"),
                    job.get("ended_at"), job.get("node_id"), job.get("actual_minutes"), job.get("cancel_reason")
                ))
            return job, True

    def get_job(self, job_id: str):
        with self.connect() as con:
            row = con.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone()
        return dict(row) if row else None

    def list_jobs(self, status: str | None = None):
        with self.connect() as con:
            if status:
                rows = con.execute("SELECT * FROM jobs WHERE status=? ORDER BY submitted_at,id", (status,)).fetchall()
            else:
                rows = con.execute("SELECT * FROM jobs ORDER BY submitted_at,id").fetchall()
        return [dict(row) for row in rows]

    def update_job(self, job_id: str, **changes):
        if not changes:
            return
        fields = ",".join(f"{key}=?" for key in changes)
        values = list(changes.values()) + [job_id]
        with self.connect() as con:
            con.execute(f"UPDATE jobs SET {fields} WHERE id=?", values)

    def upsert_node(self, node: dict):
        with self.connect() as con:
            con.execute("""INSERT INTO nodes
                (id,type,gpus,status,launch_time,ready_time,terminate_time,interruptible,never_ready,idle_since)
                VALUES (?,?,?,?,?,?,?,?,?,?)
                ON CONFLICT(id) DO UPDATE SET status=excluded.status,ready_time=excluded.ready_time,
                terminate_time=excluded.terminate_time,idle_since=excluded.idle_since""", (
                node["id"], node["type"], node["gpus"], node["status"], node["launch_time"],
                node.get("ready_time"), node.get("terminate_time"), int(node["interruptible"]),
                int(node["never_ready"]), node["idle_since"]
            ))

    def list_nodes(self):
        with self.connect() as con:
            rows = con.execute("SELECT * FROM nodes ORDER BY launch_time,id").fetchall()
        return [dict(row) for row in rows]

    def update_node(self, node_id: str, **changes):
        if not changes:
            return
        fields = ",".join(f"{key}=?" for key in changes)
        values = list(changes.values()) + [node_id]
        with self.connect() as con:
            con.execute(f"UPDATE nodes SET {fields} WHERE id=?", values)

    def add_ledger(self, start: int, end: int, team: str | None, gpu_hours: float,
                   idle_gpu_hours: float, cost: float, idle_cost: float,
                   node_id: str | None = None, note: str = ""):
        with self.connect() as con:
            con.execute("""INSERT INTO ledger
                (start_minute,end_minute,team,gpu_hours,idle_gpu_hours,cost,idle_cost,node_id,note)
                VALUES (?,?,?,?,?,?,?,?,?)""", (start,end,team,gpu_hours,idle_gpu_hours,cost,idle_cost,node_id,note))

    def ledger(self, from_minute: int, to_minute: int):
        with self.connect() as con:
            rows = con.execute("""SELECT * FROM ledger
                WHERE end_minute>=? AND start_minute<=?""", (from_minute, to_minute)).fetchall()
        return [dict(row) for row in rows]
