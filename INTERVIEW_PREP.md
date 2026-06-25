# Interview Prep — Talking About This Project

Plain-language explanations so you can speak to this confidently without
re-reading the code. Read this once, then explain it out loud to yourself —
if you can explain it without looking, you're ready.

## 30-second pitch (if asked "walk me through a project")

"I built a multi-threaded job scheduler in Python — worker threads pull
jobs off a shared priority queue and run them concurrently. The part I'm
most proud of: I deliberately wrote a version with a race condition —
a shared counter incremented without a lock — and built a benchmark that
proves it loses updates under load, then fixed it with a Lock and proved
the fix with a test. I also used a Semaphore to cap how many workers can
hit a simulated downstream resource at once, separate from the thread pool
size itself."

## If they ask: "What's a race condition?"

Two threads read and write the same piece of shared data, and the timing
of *when* each step happens determines whether you get the right answer.
Concretely: `counter += 1` is actually three steps (read the value, add
one, write it back). If Thread A reads the value, then Thread B reads the
*same* value before A writes back, both compute "+1" from the same
starting point — one of the increments gets silently lost.

## If they ask: "How did you fix it?"

Wrapped the read-modify-write sequence in a `threading.Lock`. A Lock only
lets one thread inside the `with self._lock:` block at a time — every
other thread trying to enter just waits until it's released. That makes
the three-step operation atomic *as far as other threads can tell*, even
though it's still three steps internally.

## If they ask: "Why a Semaphore and not just more/fewer threads?"

A Lock allows exactly 1 thread through. A Semaphore(n) allows up to n
threads through simultaneously — useful when a resource can handle some
concurrency but not unlimited concurrency (e.g. a database with a
connection pool of 5, even if you have 20 worker threads). It decouples
"how many workers do I have" from "how much load can the downstream
resource handle."

## If they ask: "What's the GIL and how does it relate to this?"

CPython's Global Interpreter Lock means only one thread executes Python
bytecode at any instant — true parallelism for CPU-bound work doesn't
happen with `threading` in CPython (you'd want `multiprocessing` for that).
But the GIL gets released during I/O (network calls, sleep, disk reads),
which is exactly when other threads get a chance to run. That's why
`threading` is still genuinely useful here: this scheduler models I/O-bound
jobs (API calls, DB queries) — the kind of work where threads *do* give a
real concurrency benefit even with the GIL, because threads aren't
fighting over the CPU, they're overlapping their waiting time.

## If they ask: "Why PriorityQueue instead of a regular list with a lock?"

`queue.PriorityQueue` already does the locking internally, plus it uses a
condition variable so a worker calling `get()` on an empty queue *blocks*
(sleeps, uses no CPU) until a job arrives, instead of "busy-waiting" —
spinning in a loop repeatedly checking "is there work yet?" which wastes
CPU. Rolling my own with a list+lock would mean re-implementing that
wake-up signaling correctly, which is easy to get subtly wrong.

## If they ask: "What would you change for production?"

From the README's "what's next" section: persistence (Redis-backed queue
so jobs survive a restart), and comparing `threading` vs `multiprocessing`
on a genuinely CPU-bound workload to show I understand the GIL's actual
limits, not just its existence.

## Resume bullet point to use

> Built a multi-threaded job scheduler in Python using a thread pool,
> priority queue, and Semaphore-limited resource access; reproduced and
> fixed a real race condition in shared counter state using explicit
> locking, validated with a concurrent test suite
