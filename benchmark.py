"""
benchmark.py
-------------
Runs the SAME workload twice: once with UnsafeResultsStore, once with
SafeResultsStore, and prints how many job completions get silently lost
to the race condition in the unsafe version.

Run this directly to see the bug for yourself:
    python src/benchmark.py

Expected output: the "Unsafe" run will report fewer completed jobs than
were actually submitted (e.g. 998 instead of 1000), while the "Safe" run
will always match exactly. The exact number lost is non-deterministic --
that's the nature of race conditions, and is itself worth mentioning in
an interview (they don't fail the same way twice).
"""

import sys
import os
import time
sys.path.insert(0, os.path.dirname(__file__))

from job_queue import JobQueue
from worker_pool import WorkerPool


def dummy_work():
    """
    Simulates a small unit of work that involves I/O (e.g. a network call
    or disk read), modeled with time.sleep(0).

    Why sleep(0) and not a CPU loop? Python's GIL (Global Interpreter Lock)
    means only one thread runs Python bytecode at a time, and the GIL is
    only released at certain points (roughly every ~100 bytecode
    instructions, or during I/O / sleep calls). A tight CPU loop like
    `for _ in range(1000): x += 1` rarely gets interrupted mid-increment
    on `self.completed += 1` elsewhere, so the race condition is real but
    statistically rare. A sleep() forces a guaranteed GIL release, which
    is also a much more honest simulation of real worker jobs anyway --
    most real-world "jobs" (API calls, DB queries, file I/O) spend most of
    their time waiting, not computing. That waiting is exactly when
    another thread gets scheduled in and the race window opens.
    """
    time.sleep(0.001)
    return True


def run_trial(num_jobs: int, num_workers: int, unsafe: bool):
    jq = JobQueue()
    for i in range(num_jobs):
        jq.put(name=f"job-{i}", func=dummy_work, priority=5)

    pool = WorkerPool(jq, num_workers=num_workers,
                       max_concurrent_resource_access=num_workers, unsafe=unsafe)
    pool.start()
    pool.wait_for_completion()
    pool.shutdown()

    return pool.results.snapshot() if not unsafe else {
        "completed": pool.results.completed,
        "failed": pool.results.failed,
        "total_logged": len(pool.results.log),
    }


def main():
    NUM_JOBS = 2000
    NUM_WORKERS = 8

    print(f"Submitting {NUM_JOBS} jobs across {NUM_WORKERS} worker threads.\n")

    print("=== UNSAFE results store (no lock on counters) ===")
    unsafe_result = run_trial(NUM_JOBS, NUM_WORKERS, unsafe=True)
    lost = NUM_JOBS - unsafe_result["completed"]
    print(f"  Jobs submitted : {NUM_JOBS}")
    print(f"  Jobs completed (counter): {unsafe_result['completed']}")
    print(f"  Jobs logged (list)      : {unsafe_result['total_logged']}")
    print(f"  Lost updates: {lost}  <-- race condition silently dropped these\n")

    print("=== SAFE results store (Lock-protected counters) ===")
    safe_result = run_trial(NUM_JOBS, NUM_WORKERS, unsafe=False)
    print(f"  Jobs submitted : {NUM_JOBS}")
    print(f"  Jobs completed (counter): {safe_result['completed']}")
    print(f"  Jobs logged (list)      : {safe_result['total_logged']}")
    print(f"  Lost updates: {NUM_JOBS - safe_result['completed']}  <-- should always be 0\n")

    print("Note: 'total_logged' (list.append) stays accurate in both cases")
    print("because CPython's GIL makes single list.append() calls atomic.")
    print("The lesson: don't rely on the GIL for correctness of compound")
    print("operations like '+=' -- only explicit locks guarantee that.")


if __name__ == "__main__":
    main()
