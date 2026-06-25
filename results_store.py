"""
results_store.py
-----------------
This file is the heart of the project's learning value. It contains TWO
implementations of the same thing: a shared store that worker threads write
results into.

  UnsafeResultsStore -> has a real, reproducible race condition.
  SafeResultsStore   -> the same class, fixed with a threading.Lock.

WHY a race condition happens here:
`self.completed += 1` looks like ONE operation but is actually THREE at the
bytecode level: (1) read self.completed, (2) add 1, (3) write it back.
If two threads interleave between steps 1 and 3, one increment gets
overwritten and silently lost. This is the textbook "lost update" problem
covered in OS coursework (the classic `counter++` race condition) -- here
it's made tangible with real, runnable code instead of pseudocode.

Run benchmark.py to see UnsafeResultsStore actually lose updates under load.
"""

import threading
import time


class UnsafeResultsStore:
    """
    DELIBERATELY UNSAFE. Do not use in real code.
    Kept here so benchmark.py can demonstrate the race condition it causes.
    """

    def __init__(self):
        self.completed = 0
        self.failed = 0
        self.log = []  # list.append() is actually atomic in CPython (GIL-protected),
                        # but we still race on `completed`/`failed` counters below.

    def record_success(self, job_name: str):
        # --- RACE CONDITION ---
        # No lock here. This is split into explicit read/modify/write steps
        # (rather than the one-line `self.completed += 1`) purely so the
        # window between "read" and "write" is wide enough to reliably
        # demonstrate the bug. In real code the race exists either way --
        # `+=` is NOT atomic in Python -- but the bytecode-level interleave
        # window for a bare `+=` is small enough that the GIL often hides
        # it. Spreading it across two lines makes the underlying hazard
        # reproducible on demand instead of an intermittent flake.
        current = self.completed      # READ
        time.sleep(0)                 # force a GIL release / context switch here
        self.completed = current + 1  # WRITE (may overwrite another thread's update)
        self.log.append((job_name, "DONE"))

    def record_failure(self, job_name: str, error: str):
        self.failed += 1
        self.log.append((job_name, f"FAILED: {error}"))


class SafeResultsStore:
    """
    Thread-safe version. Wraps every read-modify-write of shared state in a
    threading.Lock so the three-step "read, modify, write" sequence becomes
    atomic from the perspective of other threads.

    A Lock is a mutex (mutual exclusion): only one thread can hold it at a
    time. `with self._lock:` acquires it on entry and guarantees release on
    exit, even if an exception is raised inside the block -- this is the
    idiomatic Python pattern and avoids the classic bug of forgetting to
    release a lock after an error.
    """

    def __init__(self):
        self._lock = threading.Lock()
        self.completed = 0
        self.failed = 0
        self.log = []

    def record_success(self, job_name: str):
        with self._lock:
            self.completed += 1
            self.log.append((job_name, "DONE"))

    def record_failure(self, job_name: str, error: str):
        with self._lock:
            self.failed += 1
            self.log.append((job_name, f"FAILED: {error}"))

    def snapshot(self):
        """
        Even reading multiple related fields needs the lock, otherwise you
        can read `completed` and `failed` from two different "moments in
        time" while other threads are mutating them in between.
        """
        with self._lock:
            return {
                "completed": self.completed,
                "failed": self.failed,
                "total_logged": len(self.log),
            }
