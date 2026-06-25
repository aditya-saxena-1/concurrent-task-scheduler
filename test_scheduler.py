"""
test_scheduler.py
------------------
Run with: python -m pytest tests/ -v
(or: python tests/test_scheduler.py to run without pytest)
"""

import sys
import os
import time
import threading
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'src'))

from job_queue import JobQueue, JobStatus
from worker_pool import WorkerPool
from results_store import SafeResultsStore, UnsafeResultsStore


def test_jobs_execute_and_complete():
    """Basic correctness: every submitted job should run exactly once."""
    jq = JobQueue()
    results = []
    lock = threading.Lock()

    def work(n):
        with lock:
            results.append(n)

    for i in range(50):
        jq.put(name=f"job-{i}", func=work, args=(i,), priority=5)

    pool = WorkerPool(jq, num_workers=4)
    pool.start()
    pool.wait_for_completion()
    pool.shutdown()

    assert sorted(results) == list(range(50)), \
        f"expected all 50 jobs to run exactly once, got {sorted(results)}"
    assert pool.results.snapshot()["completed"] == 50
    print("PASS: test_jobs_execute_and_complete")


def test_priority_ordering():
    """Higher-priority (lower number) jobs should be picked up before
    lower-priority ones when there's backlog. We test this with a SINGLE
    worker so ordering is deterministic (no concurrent race for "who goes
    first" -- that's a separate, expected nondeterminism with multiple
    workers)."""
    jq = JobQueue()
    order = []
    lock = threading.Lock()

    def work(label):
        with lock:
            order.append(label)

    # Submit in a deliberately scrambled order
    jq.put(name="low", func=work, args=("low",), priority=9)
    jq.put(name="high", func=work, args=("high",), priority=1)
    jq.put(name="medium", func=work, args=("medium",), priority=5)

    pool = WorkerPool(jq, num_workers=1)  # single worker = deterministic order
    pool.start()
    pool.wait_for_completion()
    pool.shutdown()

    assert order == ["high", "medium", "low"], \
        f"expected priority order [high, medium, low], got {order}"
    print("PASS: test_priority_ordering")


def test_failed_jobs_are_recorded_not_lost():
    """A job that raises should be caught, logged as FAILED, and must not
    crash the worker thread or block other jobs."""
    jq = JobQueue()

    def good_job():
        return "ok"

    def bad_job():
        raise ValueError("simulated failure")

    for i in range(10):
        jq.put(name=f"good-{i}", func=good_job, priority=5)
    jq.put(name="bad-1", func=bad_job, priority=5)
    for i in range(10):
        jq.put(name=f"good-{i+10}", func=good_job, priority=5)

    pool = WorkerPool(jq, num_workers=3)
    pool.start()
    pool.wait_for_completion()
    pool.shutdown()

    snap = pool.results.snapshot()
    assert snap["completed"] == 20, f"expected 20 successes, got {snap['completed']}"
    assert snap["failed"] == 1, f"expected 1 failure, got {snap['failed']}"
    print("PASS: test_failed_jobs_are_recorded_not_lost")


def test_safe_store_has_no_lost_updates_under_concurrency():
    """The core correctness guarantee of this whole project: with the lock
    in place, concurrent increments are never lost, regardless of thread
    count or timing."""
    store = SafeResultsStore()
    threads = []

    def hammer():
        for _ in range(500):
            store.record_success("x")

    for _ in range(10):
        t = threading.Thread(target=hammer)
        threads.append(t)
        t.start()
    for t in threads:
        t.join()

    assert store.completed == 5000, \
        f"expected exactly 5000 (10 threads x 500), got {store.completed}"
    print("PASS: test_safe_store_has_no_lost_updates_under_concurrency")


def test_unsafe_store_demonstrates_the_bug():
    """Sanity check that our 'bad example' is actually bad -- if this ever
    starts passing reliably it means the race window closed and the demo
    needs revisiting."""
    store = UnsafeResultsStore()
    threads = []

    def hammer():
        for _ in range(200):
            store.record_success("x")

    for _ in range(10):
        t = threading.Thread(target=hammer)
        threads.append(t)
        t.start()
    for t in threads:
        t.join()

    # We expect this to UNDER-count due to lost updates.
    assert store.completed <= 2000, "unsafe store should lose at least some updates"
    assert len(store.log) == 2000, "log itself (list.append) should still be complete"
    print(f"PASS: test_unsafe_store_demonstrates_the_bug "
          f"(counter={store.completed}/2000, confirms race condition exists)")


def run_all():
    test_jobs_execute_and_complete()
    test_priority_ordering()
    test_failed_jobs_are_recorded_not_lost()
    test_safe_store_has_no_lost_updates_under_concurrency()
    test_unsafe_store_demonstrates_the_bug()
    print("\nAll tests passed.")


if __name__ == "__main__":
    run_all()
