"""
main.py
--------
CLI entrypoint. Demonstrates the scheduler processing a realistic mixed
workload: jobs of different priorities, some of which fail, submitted
faster than workers can drain them (so you can see queueing happen).

Usage:
    python src/main.py
"""

import sys
import os
import time
import random
sys.path.insert(0, os.path.dirname(__file__))

from job_queue import JobQueue
from worker_pool import WorkerPool


def fetch_data(source: str):
    """Simulates an I/O-bound job, e.g. an API call or DB read."""
    time.sleep(random.uniform(0.05, 0.2))
    if random.random() < 0.1:
        raise ConnectionError(f"timeout reaching {source}")
    return f"data from {source}"


def process_report(report_id: int):
    """Simulates a CPU + I/O mixed job."""
    time.sleep(random.uniform(0.02, 0.08))
    return f"report {report_id} processed"


def main():
    print("Concurrent Task Scheduler")
    print("=" * 50)

    job_queue = JobQueue()

    # High priority jobs (priority=1) -- e.g. user-facing requests
    for i in range(5):
        job_queue.put(name=f"urgent-fetch-{i}", func=fetch_data,
                       args=(f"service-{i}",), priority=1)

    # Normal priority jobs (priority=5) -- background batch work
    for i in range(15):
        job_queue.put(name=f"report-{i}", func=process_report,
                       args=(i,), priority=5)

    # Low priority jobs (priority=9) -- e.g. analytics, can wait
    for i in range(5):
        job_queue.put(name=f"low-priority-fetch-{i}", func=fetch_data,
                       args=(f"analytics-{i}",), priority=9)

    print(f"Submitted {job_queue.qsize()} jobs to the queue.")
    print("Starting worker pool: 4 workers, max 2 concurrent resource accesses.\n")

    pool = WorkerPool(job_queue, num_workers=4, max_concurrent_resource_access=2)

    start = time.time()
    pool.start()
    pool.wait_for_completion()
    elapsed = time.time() - start
    pool.shutdown()

    snapshot = pool.results.snapshot()
    print(f"Done in {elapsed:.2f}s")
    print(f"  Completed: {snapshot['completed']}")
    print(f"  Failed:    {snapshot['failed']}")
    print(f"  Total logged: {snapshot['total_logged']}")

    print("\nSample log entries:")
    for name, outcome in pool.results.log[:5]:
        print(f"  {name}: {outcome}")


if __name__ == "__main__":
    main()
