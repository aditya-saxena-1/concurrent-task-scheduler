# Concurrent Task Scheduler

A multi-threaded job scheduler in Python that demonstrates core concurrency
and synchronization primitives — thread pools, priority queues, locks, and
semaphores — by building a small but realistic concurrent system from
scratch, including a deliberately reproduced and then fixed race condition.

## Why this project

Built to go deeper into concurrent programming beyond OS coursework theory:
actually writing, breaking, and fixing multi-threaded code rather than just
reading about race conditions and mutexes.

## What it does

Worker threads pull jobs off a shared priority queue and execute them
concurrently. The system handles:

- **Priority scheduling** — urgent jobs run before background jobs, backed
  by `queue.PriorityQueue`
- **Thread pool** — a fixed number of worker threads (configurable) process
  jobs from the shared queue
- **Resource-limited concurrency** — a `Semaphore` caps how many workers can
  hit a simulated downstream resource (e.g. a DB connection pool) at once,
  independent of total worker count
- **Thread-safe shared state** — a `Lock`-protected results store tracks
  completed/failed job counts without losing updates under concurrent access
- **Graceful failure handling** — a job that raises an exception is caught,
  logged, and does not crash its worker thread or block the queue

## The race condition (the interesting part)

`results_store.py` contains two versions of the same class:

- `UnsafeResultsStore` — increments a shared counter with no lock
- `SafeResultsStore` — the identical class, protected with `threading.Lock`

Run the benchmark to see the bug actually happen, not just hear about it:

```bash
python src/benchmark.py
```

Sample output:

```
=== UNSAFE results store (no lock on counters) ===
  Jobs submitted : 2000
  Jobs completed (counter): 821
  Lost updates: 1179  <-- race condition silently dropped these

=== SAFE results store (Lock-protected counters) ===
  Jobs submitted : 2000
  Jobs completed (counter): 2000
  Lost updates: 0
```

**Why this happens:** `self.completed += 1` looks like one operation, but
is actually three steps — read, add, write. If two threads interleave
between the read and the write, one thread's increment silently overwrites
the other's. This is the classic "lost update" problem. The fix is wrapping
the read-modify-write sequence in a `Lock` so it's atomic from every other
thread's point of view.

## Project structure

```
concurrent-task-scheduler/
├── src/
│   ├── job_queue.py      # Thread-safe priority queue wrapper
│   ├── results_store.py  # Unsafe vs. Lock-protected shared state
│   ├── worker_pool.py    # Thread pool + Semaphore-limited resource access
│   ├── benchmark.py      # Demonstrates the race condition live
│   └── main.py           # CLI entrypoint, runs a realistic mixed workload
├── tests/
│   └── test_scheduler.py # Correctness tests, including a test that
│                          # verifies the race condition is reproducible
└── README.md
```

## Running it

```bash
# Run the scheduler on a sample workload
python src/main.py

# See the race condition demonstrated
python src/benchmark.py

# Run the test suite
python tests/test_scheduler.py
```

No external dependencies — uses only Python's standard library
(`threading`, `queue`).

## Concurrency concepts demonstrated

| Concept | Where | Purpose |
|---|---|---|
| `threading.Thread` | `worker_pool.py` | Worker pool of N concurrent threads |
| `queue.PriorityQueue` | `job_queue.py` | Thread-safe job queue with blocking `get()` |
| `threading.Lock` | `results_store.py` | Protects shared counters from lost updates |
| `threading.Semaphore` | `worker_pool.py` | Caps concurrent access to a limited resource |
| `threading.Event` | `worker_pool.py` | Clean shutdown signal across all worker threads |
| Race condition (intentional) | `results_store.py` | `UnsafeResultsStore` reproduces and `SafeResultsStore` fixes a real lost-update bug |

## What I'd build next

- Replace the in-memory queue with Redis or a file-backed queue for
  persistence across restarts
- Add a `ReentrantLock` (`RLock`) example for a case requiring nested
  locking
- Swap `threading` for `multiprocessing` to compare GIL-bound vs.
  CPU-parallel performance on a genuinely CPU-heavy workload
