"""Transactional SQLite job queue with leases and idempotent submission."""
import hashlib
import json
import sqlite3
import time
from contextlib import contextmanager
from pathlib import Path
from uuid import uuid4


class Conflict(ValueError):
    pass


class Queue:
    def __init__(self, path, clock=time.time):
        self.path, self.clock = str(path), clock
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        with self.db() as db:
            db.executescript("""
                CREATE TABLE IF NOT EXISTS jobs (
                  id TEXT PRIMARY KEY, idem TEXT UNIQUE NOT NULL, digest TEXT NOT NULL,
                  payload TEXT NOT NULL, status TEXT NOT NULL, attempts INTEGER NOT NULL,
                  max_attempts INTEGER NOT NULL, available REAL NOT NULL, lease_until REAL,
                  token TEXT, result TEXT, error TEXT, created REAL NOT NULL);
                CREATE INDEX IF NOT EXISTS ready_jobs ON jobs(status, available);
                CREATE TABLE IF NOT EXISTS events (
                  seq INTEGER PRIMARY KEY AUTOINCREMENT, job_id TEXT NOT NULL,
                  at REAL NOT NULL, message TEXT NOT NULL);
            """)

    @contextmanager
    def db(self):
        db = sqlite3.connect(self.path, timeout=15, isolation_level=None)
        db.row_factory = sqlite3.Row
        try:
            db.execute("BEGIN IMMEDIATE")
            yield db
            if db.in_transaction:
                db.commit()
        except Exception:
            if db.in_transaction:
                db.rollback()
            raise
        finally:
            db.close()

    def event(self, db, ident, message):
        db.execute("INSERT INTO events(job_id,at,message) VALUES(?,?,?)",
                   (ident, self.clock(), message))

    def submit(self, key, payload, max_attempts=3):
        if not isinstance(key, str) or not 1 <= len(key) <= 128:
            raise ValueError("A key of 1 to 128 characters is required")
        if not 1 <= max_attempts <= 10:
            raise ValueError("Invalid attempt limit")
        body = json.dumps(payload, sort_keys=True, separators=(",", ":"), allow_nan=False)
        digest = hashlib.sha256(body.encode()).hexdigest()
        with self.db() as db:
            existing = db.execute("SELECT id,digest FROM jobs WHERE idem=?", (key,)).fetchone()
            if existing:
                if existing["digest"] != digest:
                    raise Conflict("Key already used for a different payload")
                ident = existing["id"]
            else:
                ident, now = str(uuid4()), self.clock()
                db.execute("""INSERT INTO jobs
                  (id,idem,digest,payload,status,attempts,max_attempts,available,created)
                  VALUES(?,?,?,?, 'queued',0,?,?,?)""",
                           (ident, key, digest, body, max_attempts, now, now))
                self.event(db, ident, "Submitted")
        return self.get(ident)

    def claim(self, lease=30):
        if lease <= 0:
            raise ValueError("Lease must be positive")
        now = self.clock()
        with self.db() as db:
            expired = db.execute("SELECT id,attempts,max_attempts FROM jobs WHERE status='running' AND lease_until<=?",
                                 (now,)).fetchall()
            for row in expired:
                status = "failed" if row["attempts"] >= row["max_attempts"] else "queued"
                db.execute("UPDATE jobs SET status=?,available=?,token=NULL,lease_until=NULL,error=? WHERE id=?",
                           (status, now, "Worker lease expired", row["id"]))
                self.event(db, row["id"], "Lease expired; " + status)
            row = db.execute("""SELECT id,payload,attempts FROM jobs
                WHERE status='queued' AND available<=? ORDER BY created,id LIMIT 1""", (now,)).fetchone()
            if not row:
                return None
            token = str(uuid4())
            db.execute("""UPDATE jobs SET status='running',attempts=attempts+1,token=?,lease_until=?
                          WHERE id=?""", (token, now + lease, row["id"]))
            self.event(db, row["id"], "Claimed by worker")
            return {"id": row["id"], "payload": json.loads(row["payload"]),
                    "attempt": row["attempts"] + 1, "token": token}

    def finish(self, ident, token, result=None, error=None):
        now = self.clock()
        with self.db() as db:
            row = db.execute("""SELECT attempts,max_attempts FROM jobs
                WHERE id=? AND token=? AND status='running' AND lease_until>?""",
                             (ident, token, now)).fetchone()
            if not row:
                return False
            if error is None:
                status, available = "completed", now
            else:
                status = "failed" if row["attempts"] >= row["max_attempts"] else "queued"
                available = now + min(60, 2 ** row["attempts"]) if status == "queued" else now
            db.execute("""UPDATE jobs SET status=?,available=?,token=NULL,lease_until=NULL,
                          result=?,error=? WHERE id=?""",
                       (status, available, json.dumps(result) if error is None else None, error, ident))
            self.event(db, ident, "Completed" if error is None else "Attempt failed; " + status)
            return True

    def get(self, ident):
        with self.db() as db:
            row = db.execute("SELECT * FROM jobs WHERE id=?", (ident,)).fetchone()
            if not row:
                raise KeyError(ident)
            events = [dict(e) for e in db.execute(
                "SELECT at,message FROM events WHERE job_id=? ORDER BY seq", (ident,))]
        return {"id": row["id"], "key": row["idem"], "payload": json.loads(row["payload"]),
                "status": row["status"], "attempts": row["attempts"], "max_attempts": row["max_attempts"],
                "result": json.loads(row["result"]) if row["result"] else None,
                "error": row["error"], "created": row["created"], "events": events}

    def list(self):
        with self.db() as db:
            ids = [r["id"] for r in db.execute("SELECT id FROM jobs ORDER BY created DESC LIMIT 100")]
        return [self.get(ident) for ident in ids]

