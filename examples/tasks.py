"""Jobs for the demo. One works, one fails once, one can never work."""
from jobqueue import GiveUp, Queue

queue = Queue("demo.db")
queue.backoff = lambda attempt: 0  # no waiting in the demo
_tries = {}


@queue.task
def send_receipt(email):
    if "@" not in email:
        raise GiveUp(f"{email} is not an email address")
    _tries[email] = _tries.get(email, 0) + 1
    if email.startswith("tobi") and _tries[email] == 1:
        raise ConnectionError("mail server is busy")


if __name__ == "__main__":
    for email in ("ada@example.com", "tobi@example.com", "nobody"):
        print("queued job", send_receipt.later(email=email))
