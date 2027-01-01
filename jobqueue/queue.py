"""
The table is the queue. A job moves through these states:

    queued ──► running ──► done
      ▲           │
      └─ retry ◄──┴──► dead      (out of attempts; kept so you can look)
"""
from __future__ import annotations

import json
import random
import sqlite3
import time
from collections.abc import Callable
from dataclasses import dataclass

SCHEMA = """
CREATE TABLE IF NOT EXISTS jobs (
    id           INTEGER PRIMARY KEY,
    task         TEXT NOT NULL,
    args         TEXT NOT NULL,
    state        TEXT NOT NULL DEFAULT 'queued' CHECK (state IN ('queued', 'running', 'done', 'dead')),
    run_at       REAL NOT NULL,
    attempts     INTEGER NOT NULL DEFAULT 0,
    max_attempts INTEGER NOT NULL,
    locked_until REAL,
    error        TEXT,
    unique_key   TEXT
);
CREATE INDEX IF NOT EXISTS jobs_due ON jobs (state, run_at);
CREATE UNIQUE INDEX IF NOT EXISTS jobs_unique ON jobs (unique_key) WHERE state IN ('queued', 'running');
"""


class GiveUp(Exception):
    """Raise inside a task when trying again can't help, such as for a bad address."""


@dataclass(frozen=True)
class Job:
    id: int
    task: str
    args: dict
    attempt: int
    max_attempts: int


class Queue:
    def __init__(self, path: str, lease: float = 60, clock: Callable[[], float] = time.time):
        """lease: how long a worker may go silent before its job is handed to someone else."""
        self.path, self.lease, self.clock = path, lease, clock
        self.tasks: dict[str, Callable] = {}
        with self._connect() as db:
            db.execute("PRAGMA journal_mode = WAL")  # readers don't block the writer
            db.executescript(SCHEMA)
        db.close()

    def _connect(self) -> sqlite3.Connection:
        return sqlite3.connect(self.path, timeout=30)

    def _run(self, sql: str, args: tuple = ()) -> list[tuple]:
        db = self._connect()
        try:
            with db:
                return db.execute(sql, args).fetchall()
        finally:
            db.close()

    def task(self, fn: Callable) -> Callable:
        """Register a function. Call fn.later(...) to queue it, or fn(...) to run it now."""
        self.tasks[fn.__name__] = fn
        fn.later = lambda **args: self.add(fn.__name__, args)
        return fn

    def add(self, task: str, args: dict | None = None, *, delay: float = 0, max_attempts: int = 5,
            unique_key: str | None = None) -> int | None:
        """Queue a job. With unique_key, returns None if one like it is already waiting or running."""
        if max_attempts < 1:
            raise ValueError("max_attempts must be at least 1")
        rows = self._run("""INSERT INTO jobs (task, args, run_at, max_attempts, unique_key) VALUES (?, ?, ?, ?, ?)
                            ON CONFLICT DO NOTHING RETURNING id""",
                         (task, json.dumps(args or {}), self.clock() + delay, max_attempts, unique_key))
        return rows[0][0] if rows else None

    def claim(self) -> Job | None:
        """Take the next due job. One UPDATE, so two workers can never take the same one.

        A 'running' job whose lease ran out counts as due: its worker must have died.
        """
        now = self.clock()
        rows = self._run("""
            UPDATE jobs SET state = 'running', attempts = attempts + 1, locked_until = ?
            WHERE id = (SELECT id FROM jobs
                        WHERE (state = 'queued' AND run_at <= ?) OR (state = 'running' AND locked_until <= ?)
                        ORDER BY run_at, id LIMIT 1)
            RETURNING id, task, args, attempts, max_attempts""", (now + self.lease, now, now))
        if not rows:
            return None
        id, task, args, attempts, most = rows[0]
        job = Job(id, task, json.loads(args), attempts, most)
        if attempts > most:  # it keeps killing its worker
            self._finish(job, "dead", "worker died every time")
            return self.claim()
        return job

    def _finish(self, job: Job, state: str, error: str | None = None, run_at: float | None = None) -> bool:
        """Only counts if we still hold the job. If our lease ran out and someone else
        took over, attempts has moved on and this changes nothing."""
        return bool(self._run("""UPDATE jobs SET state = ?, error = ?, run_at = COALESCE(?, run_at), locked_until = NULL
                                 WHERE id = ? AND attempts = ? AND state = 'running' RETURNING id""",
                              (state, error, run_at, job.id, job.attempt)))

    def extend(self, job: Job) -> bool:
        """Still working on it. The worker calls this for you."""
        return bool(self._run("""UPDATE jobs SET locked_until = ? WHERE id = ? AND attempts = ? AND state = 'running'
                                 RETURNING id""", (self.clock() + self.lease, job.id, job.attempt)))

    def succeed(self, job: Job) -> bool:
        return self._finish(job, "done")

    def fail(self, job: Job, error: str, retry: bool = True) -> str:
        if not retry or job.attempt >= job.max_attempts:
            self._finish(job, "dead", error)
            return "dead"
        self._finish(job, "queued", error, self.clock() + self.backoff(job.attempt))
        return "retry"

    @staticmethod
    def backoff(attempt: int) -> float:
        """About 2, 4, 8, 16… seconds, up to an hour. The random part stops a thousand jobs
        that failed together from all coming back together."""
        return min(3600, 2**attempt) * random.uniform(0.5, 1)

    def revive(self, id: int) -> bool:
        """Give a dead job a fresh set of attempts."""
        return bool(self._run("UPDATE jobs SET state = 'queued', attempts = 0, run_at = ? WHERE id = ? AND state = 'dead' RETURNING id",
                              (self.clock(), id)))

    def counts(self) -> dict[str, int]:
        found = dict(self._run("SELECT state, COUNT(*) FROM jobs GROUP BY state"))
        return {s: found.get(s, 0) for s in ("queued", "running", "done", "dead")}

    def dead(self) -> list[dict]:
        return [dict(zip(("id", "task", "args", "error"), r)) for r in
                self._run("SELECT id, task, args, error FROM jobs WHERE state = 'dead' ORDER BY id")]

    def clear_done(self) -> int:
        return len(self._run("DELETE FROM jobs WHERE state = 'done' RETURNING id"))
