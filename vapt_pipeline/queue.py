"""Durable job queue with leases: SQLite for one host, Postgres for a cluster.

One row per repo (UNIQUE repo_key), so re-ingesting the same list is a no-op and
a crashed worker's job is reclaimed when its lease expires.

  pending -> running -> done | skipped | failed
                 \\-> pending  (lease expired or retryable error, attempts < max)
"""
from __future__ import annotations

import json
import sqlite3
import threading
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterable

from .urls import Repo

SCHEMA = """
CREATE TABLE IF NOT EXISTS jobs (
    id          {pk},
    repo_key    TEXT NOT NULL UNIQUE,
    url         TEXT NOT NULL,
    ref         TEXT,
    status      TEXT NOT NULL DEFAULT 'pending',
    attempts    INTEGER NOT NULL DEFAULT 0,
    worker      TEXT,
    lease_until DOUBLE PRECISION,
    commit_sha  TEXT,
    trace_id    TEXT,
    result      TEXT,
    error       TEXT,
    created_at  DOUBLE PRECISION NOT NULL,
    updated_at  DOUBLE PRECISION NOT NULL
);
CREATE INDEX IF NOT EXISTS jobs_status_id ON jobs (status, id);
CREATE INDEX IF NOT EXISTS jobs_status_lease ON jobs (status, lease_until);
"""

FINAL = ("done", "skipped", "failed")


@dataclass
class Job:
    id: int
    repo_key: str
    url: str
    ref: str | None
    attempts: int


class Queue:
    def __init__(self, url: str):
        self.url = url
        self.pg = url.startswith(("postgres://", "postgresql://"))
        self._lock = threading.Lock()  # sqlite3 connections are not thread-safe
        if self.pg:
            try:
                import psycopg
            except ImportError as e:  # pragma: no cover
                raise SystemExit("Postgres queue needs: pip install 'vapt-pipeline[postgres]'") from e
            self.conn = psycopg.connect(url, autocommit=True)
            pk = "BIGSERIAL PRIMARY KEY"
        else:
            path = Path(url.removeprefix("sqlite:///"))
            path.parent.mkdir(parents=True, exist_ok=True)
            self.conn = sqlite3.connect(path, timeout=60, isolation_level=None, check_same_thread=False)
            self.conn.execute("PRAGMA journal_mode=WAL")
            self.conn.execute("PRAGMA synchronous=NORMAL")
            pk = "INTEGER PRIMARY KEY AUTOINCREMENT"
        for stmt in SCHEMA.format(pk=pk).split(";"):
            if stmt.strip():
                self._exec(stmt)

    # -- low level ---------------------------------------------------------
    def _sql(self, q: str) -> str:
        return q.replace("?", "%s") if self.pg else q

    def _exec(self, q: str, params: Iterable[Any] = ()) -> list[tuple]:
        with self._lock:
            cur = self.conn.execute(self._sql(q), tuple(params))
            try:
                return list(cur.fetchall())
            except Exception:
                return []

    # -- ingest ------------------------------------------------------------
    def add_many(self, repos: Iterable[Repo], batch: int = 5000) -> int:
        """Insert repos, ignoring ones already queued. Returns rows inserted."""
        now = time.time()
        q = self._sql(
            "INSERT INTO jobs (repo_key, url, ref, created_at, updated_at) VALUES (?, ?, ?, ?, ?) "
            "ON CONFLICT (repo_key) DO NOTHING"
        )
        inserted, buf = 0, []

        def flush() -> int:
            if not buf:
                return 0
            with self._lock:
                before = self._count_unlocked()
                if self.pg:
                    with self.conn.transaction(), self.conn.cursor() as cur:
                        cur.executemany(q, buf)
                else:
                    self.conn.execute("BEGIN")
                    self.conn.executemany(q, buf)
                    self.conn.execute("COMMIT")
                n = self._count_unlocked() - before
            buf.clear()
            return n

        for r in repos:
            buf.append((r.key, r.url, r.ref, now, now))
            if len(buf) >= batch:
                inserted += flush()
        inserted += flush()
        return inserted

    def _count_unlocked(self) -> int:
        return self.conn.execute("SELECT COUNT(*) FROM jobs").fetchone()[0]

    # -- leasing -----------------------------------------------------------
    def claim(self, worker: str, lease_seconds: int) -> Job | None:
        now = time.time()
        cols = "id, repo_key, url, ref, attempts"
        if self.pg:
            rows = self._exec(
                f"UPDATE jobs SET status='running', worker=?, lease_until=?, attempts=attempts+1, updated_at=? "
                f"WHERE id = (SELECT id FROM jobs WHERE status='pending' ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED) "
                f"RETURNING {cols}",
                (worker, now + lease_seconds, now),
            )
        else:
            with self._lock:
                self.conn.execute("BEGIN IMMEDIATE")
                try:
                    row = self.conn.execute(f"SELECT {cols} FROM jobs WHERE status='pending' ORDER BY id LIMIT 1").fetchone()
                    if row:
                        self.conn.execute(
                            "UPDATE jobs SET status='running', worker=?, lease_until=?, attempts=attempts+1, updated_at=? WHERE id=?",
                            (worker, now + lease_seconds, now, row[0]),
                        )
                        row = (*row[:4], row[4] + 1)
                    self.conn.execute("COMMIT")
                except BaseException:
                    self.conn.execute("ROLLBACK")
                    raise
            rows = [row] if row else []
        return Job(*rows[0]) if rows else None

    def heartbeat(self, job_id: int, worker: str, lease_seconds: int) -> None:
        self._exec(
            "UPDATE jobs SET lease_until=?, updated_at=? WHERE id=? AND worker=? AND status='running'",
            (time.time() + lease_seconds, time.time(), job_id, worker),
        )

    def reap(self, max_attempts: int) -> int:
        """Expired leases go back to pending, or to failed once out of attempts."""
        now = time.time()
        failed = self._exec(
            "UPDATE jobs SET status='failed', error='lease expired (worker died or hung)', updated_at=? "
            "WHERE status='running' AND lease_until < ? AND attempts >= ? RETURNING id",
            (now, now, max_attempts),
        )
        back = self._exec(
            "UPDATE jobs SET status='pending', worker=NULL, updated_at=? "
            "WHERE status='running' AND lease_until < ? AND attempts < ? RETURNING id",
            (now, now, max_attempts),
        )
        return len(failed) + len(back)

    def note(self, job_id: int, **fields: Any) -> None:
        """Record commit_sha / trace_id while the job is still running."""
        if not fields:
            return
        sets = ", ".join(f"{k}=?" for k in fields)
        self._exec(f"UPDATE jobs SET {sets}, updated_at=? WHERE id=?", (*fields.values(), time.time(), job_id))

    def finish(self, job_id: int, worker: str, status: str, result: dict | None = None, error: str | None = None) -> None:
        assert status in FINAL
        self._exec(
            "UPDATE jobs SET status=?, result=?, error=?, lease_until=NULL, updated_at=? WHERE id=? AND worker=?",
            (status, json.dumps(result) if result is not None else None, error, time.time(), job_id, worker),
        )

    def retry_or_fail(self, job: Job, worker: str, error: str, max_attempts: int) -> str:
        status = "failed" if job.attempts >= max_attempts else "pending"
        self._exec(
            "UPDATE jobs SET status=?, error=?, worker=NULL, lease_until=NULL, updated_at=? WHERE id=? AND worker=?",
            (status, error[:4000], time.time(), job.id, worker),
        )
        return status

    def requeue(self, statuses: tuple[str, ...] = ("failed",)) -> int:
        marks = ",".join("?" for _ in statuses)
        return len(self._exec(
            f"UPDATE jobs SET status='pending', attempts=0, worker=NULL, error=NULL, updated_at=? WHERE status IN ({marks}) RETURNING id",
            (time.time(), *statuses),
        ))

    # -- reporting ---------------------------------------------------------
    def counts(self) -> dict[str, int]:
        return {s: n for s, n in self._exec("SELECT status, COUNT(*) FROM jobs GROUP BY status")}

    def iter_results(self, status: str = "done", batch: int = 1000) -> Iterable[dict]:
        last = 0
        while True:
            rows = self._exec(
                "SELECT id, repo_key, url, commit_sha, trace_id, result, error, status FROM jobs "
                "WHERE status=? AND id > ? ORDER BY id LIMIT ?",
                (status, last, batch),
            )
            if not rows:
                return
            for r in rows:
                last = r[0]
                yield {
                    "id": r[0], "repo": r[1], "url": r[2], "commit": r[3], "trace_id": r[4],
                    "result": json.loads(r[5]) if r[5] else None, "error": r[6], "status": r[7],
                }

    def close(self) -> None:
        self.conn.close()
