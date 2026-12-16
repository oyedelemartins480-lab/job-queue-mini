"""Pull jobs and run them."""
from __future__ import annotations

import logging
import signal
import threading

from .queue import GiveUp, Job, Queue

log = logging.getLogger("jobqueue")


class Worker:
    def __init__(self, queue: Queue, poll: float = 0.5):
        self.queue, self.poll = queue, poll
        self._stop = threading.Event()

    def run_one(self) -> str | None:
        """Run the next due job. Returns 'done', 'retry' or 'dead', or None if there was nothing."""
        job = self.queue.claim()
        if job is None:
            return None
        fn = self.queue.tasks.get(job.task)
        if fn is None:
            return self.queue.fail(job, f"no task called {job.task}", retry=False)

        finished = threading.Event()
        threading.Thread(target=self._heartbeat, args=(job, finished), daemon=True).start()
        try:
            fn(**job.args)
        except GiveUp as err:
            outcome = self.queue.fail(job, str(err), retry=False)
        except Exception as err:
            outcome = self.queue.fail(job, f"{type(err).__name__}: {err}")
        else:
            outcome = "done"
            if not self.queue.succeed(job):
                log.warning("job %d finished after its lease ran out; it may have run twice", job.id)
        finally:
            finished.set()
        log.info("job %d %s, attempt %d/%d: %s", job.id, job.task, job.attempt, job.max_attempts, outcome)
        return outcome

    def _heartbeat(self, job: Job, finished: threading.Event) -> None:
        while not finished.wait(self.queue.lease / 3):
            if not self.queue.extend(job):
                return

    def run(self, until_empty: bool = False) -> None:
        """Work until stopped. Ctrl+C finishes the current job first."""
        if threading.current_thread() is threading.main_thread():
            for s in (signal.SIGINT, signal.SIGTERM):
                signal.signal(s, lambda *_: self.stop())
        while not self._stop.is_set():
            if self.run_one() is None:
                if until_empty:
                    return
                self._stop.wait(self.poll)

    def stop(self) -> None:
        self._stop.set()
