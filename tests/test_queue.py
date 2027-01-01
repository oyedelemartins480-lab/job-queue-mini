import sqlite3
import time
from threading import Thread

import pytest

from jobqueue import GiveUp, Queue, Worker


class Clock:
    now = 1000.0

    def __call__(self):
        return self.now


@pytest.fixture
def clock():
    return Clock()


@pytest.fixture
def q(tmp_path, clock):
    q = Queue(str(tmp_path / "q.db"), lease=60, clock=clock)
    q.ran = []

    @q.task
    def note(x):
        q.ran.append(x)

    @q.task
    def explode():
        raise RuntimeError("boom")

    return q


def test_runs_in_order(q):
    for i in range(3):
        q.tasks["note"].later(x=i)
    Worker(q).run(until_empty=True)
    assert q.ran == [0, 1, 2]
    assert q.counts() == {"queued": 0, "running": 0, "done": 3, "dead": 0}
    assert q.clear_done() == 3


def test_delayed_job_waits(q, clock):
    q.add("note", {"x": 1}, delay=30)
    assert Worker(q).run_one() is None
    clock.now += 30
    assert Worker(q).run_one() == "done"


def test_retries_back_off_then_die(q, clock):
    q.add("explode", max_attempts=3)
    w, outcomes = Worker(q), []
    for _ in range(3):
        outcomes.append(w.run_one())
        assert w.run_one() is None  # not due again yet
        clock.now += 60
    assert outcomes == ["retry", "retry", "dead"]
    assert q.dead()[0]["error"] == "RuntimeError: boom"
    assert q.revive(q.dead()[0]["id"]) and w.run_one() == "retry"


def test_backoff_grows_and_is_capped():
    for attempt in range(1, 30):
        top = min(3600, 2**attempt)
        assert top / 2 <= Queue.backoff(attempt) <= top


def test_give_up_and_unknown_task_skip_retries(q):
    @q.task
    def hopeless():
        raise GiveUp("no such user")
    q.add("hopeless"); q.add("missing")
    Worker(q).run(until_empty=True)
    assert [j["error"] for j in q.dead()] == ["no such user", "no task called missing"]


def test_job_of_a_dead_worker_is_picked_up(q, clock):
    q.add("note", {"x": 7})
    lost = q.claim()          # this worker now "crashes"
    assert q.claim() is None  # its lease is still good
    clock.now += 61
    assert Worker(q).run_one() == "done"
    assert q.ran == [7]
    assert q.succeed(lost) is False  # the old worker wakes up late and changes nothing


def test_job_that_kills_every_worker_is_stopped(q, clock):
    q.add("note", {"x": 1}, max_attempts=2)
    for _ in range(2):
        assert q.claim()
        clock.now += 61
    assert q.claim() is None
    assert q.dead()[0]["error"] == "worker died every time"


def test_long_job_keeps_its_lease(tmp_path):
    q = Queue(str(tmp_path / "q.db"), lease=0.3)

    @q.task
    def slow():
        time.sleep(0.9)

    slow.later()
    t = Thread(target=Worker(q).run_one)
    t.start()
    time.sleep(0.6)
    assert q.claim() is None
    t.join()
    assert q.counts()["done"] == 1


def test_unique_key_blocks_only_while_active(q):
    assert q.add("note", {"x": 1}, unique_key="digest")
    assert q.add("note", {"x": 2}, unique_key="digest") is None
    Worker(q).run(until_empty=True)
    assert q.add("note", {"x": 3}, unique_key="digest")


def test_many_workers_run_each_job_once(tmp_path):
    q, ran = Queue(str(tmp_path / "q.db")), []

    @q.task
    def note(x):
        ran.append(x)

    for i in range(100):
        note.later(x=i)
    threads = [Thread(target=lambda: Worker(q).run(until_empty=True)) for _ in range(8)]
    [t.start() for t in threads]; [t.join() for t in threads]
    assert sorted(ran) == list(range(100))


def test_calling_a_task_directly_just_runs_it(q):
    q.tasks["note"](x=5)
    assert q.ran == [5] and q.counts()["queued"] == 0


def test_arguments_must_survive_json(q):
    with pytest.raises(TypeError):
        q.add("note", {"x": object()})
    with pytest.raises(sqlite3.IntegrityError):
        q._run("UPDATE jobs SET state = 'odd'") if q.add("note", {"x": 1}) else None


def test_a_job_needs_at_least_one_attempt(q):
    with pytest.raises(ValueError):
        q.add("note", {"x": 1}, max_attempts=0)
