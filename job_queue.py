"""
job_queue.py
------------
A thread-safe priority job queue.

Why not just use a plain list with a lock around every push/pop?
Because Python's `queue.PriorityQueue` already does exactly that internally,
using a `threading.Condition` so worker threads can *block* (sleep) when the
queue is empty instead of busy-waiting (spinning in a loop burning CPU while
checking "is there work yet?").

We wrap it instead of using it raw so we can:
  1. Attach metadata (submission time, status) to each job.
  2. Track job state safely across threads (PENDING -> RUNNING -> DONE/FAILED).
  3. Demonstrate explicit lock usage for the parts PriorityQueue does NOT
     protect for us, like the results log (see results_store.py).
"""

import queue
import itertools
import time
from dataclasses import dataclass, field
from enum import Enum
from typing import Callable, Any


class JobStatus(Enum):
    PENDING = "PENDING"
    RUNNING = "RUNNING"
    DONE = "DONE"
    FAILED = "FAILED"


@dataclass(order=True)
class Job:
    """
    A unit of work.

    `priority` is the sort key (lower number = runs first, same convention
    as Unix `nice`). We use `sort_index` as a tiebreaker so two jobs with
    equal priority don't crash when Python tries to compare the `func`
    field (functions aren't orderable) -- this is a real bug you WILL hit
    if you just throw a tuple of (priority, job) into PriorityQueue.
    """
    priority: int
    sort_index: int = field(compare=True)
    name: str = field(compare=False, default="job")
    func: Callable = field(compare=False, default=None)
    args: tuple = field(compare=False, default_factory=tuple)
    status: JobStatus = field(compare=False, default=JobStatus.PENDING)
    submitted_at: float = field(compare=False, default_factory=time.time)


class JobQueue:
    """
    Thread-safe wrapper around queue.PriorityQueue.

    Multiple worker threads call `get()` concurrently. PriorityQueue's
    internal lock + condition variable guarantees that:
      - Two workers never get() the same job.
      - A worker calling get() on an empty queue blocks (no CPU spin) until
        put() wakes it up.
    This is the same mutual-exclusion + signaling pattern used by real
    job schedulers (think: a simplified version of what Celery or a
    thread pool executor does internally).
    """

    def __init__(self):
        self._queue = queue.PriorityQueue()
        self._counter = itertools.count()  # thread-safe monotonic counter

    def put(self, name: str, func: Callable, args: tuple = (), priority: int = 5):
        """Add a job to the queue. Lower priority value = runs sooner."""
        sort_index = next(self._counter)
        job = Job(priority=priority, sort_index=sort_index, name=name,
                   func=func, args=args)
        self._queue.put(job)
        return job

    def get(self, timeout=None) -> Job:
        """Block until a job is available, then return it."""
        return self._queue.get(timeout=timeout)

    def task_done(self):
        self._queue.task_done()

    def join(self):
        """Block until every submitted job has been get() AND task_done()."""
        self._queue.join()

    def qsize(self):
        return self._queue.qsize()
