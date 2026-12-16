"""jobqueue work examples.tasks:queue"""
from __future__ import annotations

import argparse
import importlib
import logging
import sys

from .queue import Queue
from .worker import Worker


def load(target: str) -> Queue:
    module, _, name = target.partition(":")
    sys.path.insert(0, "")
    found = getattr(importlib.import_module(module), name or "queue", None)
    if not isinstance(found, Queue):
        raise SystemExit(f"jobqueue: {target} is not a Queue")
    return found


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="jobqueue")
    sub = ap.add_subparsers(dest="cmd", required=True)
    for name, text in (("work", "run jobs"), ("status", "show counts and dead jobs"), ("revive", "retry a dead job")):
        p = sub.add_parser(name, help=text)
        p.add_argument("target", help="where your Queue is, such as myapp.tasks:queue")
        if name == "work":
            p.add_argument("--until-empty", action="store_true", help="stop when nothing is due")
        if name == "revive":
            p.add_argument("id", type=int)
    a = ap.parse_args(argv)
    queue = load(a.target)

    if a.cmd == "work":
        logging.basicConfig(level=logging.INFO, format="%(message)s", stream=sys.stdout)
        Worker(queue).run(until_empty=a.until_empty)
    elif a.cmd == "status":
        print("  ".join(f"{state} {n}" for state, n in queue.counts().items()))
        for j in queue.dead():
            print(f"dead #{j['id']} {j['task']} {j['args']}  {j['error']}")
    elif not queue.revive(a.id):
        print(f"jobqueue: no dead job #{a.id}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
