"""
worker_pool.py
---------------
Spins up a fixed number of worker threads that pull jobs off a JobQueue
and execute them, writing outcomes into a results store.

Two synchronization primitives are used here, on purpose, because they
solve different problems:

  threading.Lock (in results_store.py)
      Protects shared MUTABLE STATE (the counters). Only one thread may
      touch it at a time.

  threading.Semaphore (here)
      Limits CONCURRENT ACCESS to a resource that can handle N simultaneous
      users but not unlimited ones -- e.g. a connection pool, a rate-limited
      API, or (here) a deliberately small "slow resource" simulating
      something like a database connection limit. A Semaphore(n) lets up
      to n threads through; the (n+1)th blocks until one releases.

This mirrors a real production pattern: thread pool processes a queue,
but a semaphore caps how many threads can hit a downstream dependency at
once, independent of how many worker threads exist.
"""

import threading
import time
import random
from job_queue import JobQueue, JobStatus
from results_store import SafeResultsStore, UnsafeResultsStore


class WorkerPool:
    def __init__(self, job_queue: JobQueue, num_workers: int = 4,
                 max_concurrent_resource_access: int = 2, unsafe: bool = False):
        """
        num_workers: how many worker threads pull from the queue
        max_concurrent_resource_access: semaphore cap simulating a limited
            downstream resource (e.g. only 2 DB connections available even
            though we have 4 workers)
        unsafe: if True, uses UnsafeResultsStore to reproduce the race
            condition (see benchmark.py). Never set True outside of demos.
        """
        self.job_queue = job_queue
        self.num_workers = num_workers
        self.results = UnsafeResultsStore() if unsafe else SafeResultsStore()
        self._resource_semaphore = threading.Semaphore(max_concurrent_resource_access)
        self._threads = []
        self._shutdown = threading.Event()

    def _worker_loop(self, worker_id: int):
        while not self._shutdown.is_set():
            try:
                job = self.job_queue.get(timeout=0.5)
            except Exception:
                # queue.Empty raised on timeout -- just loop and check shutdown flag
                continue

            job.status = JobStatus.RUNNING

            # Acquire the semaphore: blocks if max_concurrent_resource_access
            # threads are already inside this block.
            with self._resource_semaphore:
                try:
                    job.func(*job.args)
                    job.status = JobStatus.DONE
                    self.results.record_success(job.name)
                except Exception as e:
                    job.status = JobStatus.FAILED
                    self.results.record_failure(job.name, str(e))

            self.job_queue.task_done()

    def start(self):
        for i in range(self.num_workers):
            t = threading.Thread(target=self._worker_loop, args=(i,), daemon=True,
                                  name=f"Worker-{i}")
            t.start()
            self._threads.append(t)

    def wait_for_completion(self):
        """Block until every job currently in the queue has been processed."""
        self.job_queue.join()

    def shutdown(self):
        self._shutdown.set()
        for t in self._threads:
            t.join(timeout=2)
