# Relay design notes

## Why build a queue on Postgres?

Most applications already run PostgreSQL. Putting the queue in the same
database means a job can be enqueued **in the same transaction** as the
business write that caused it (the transactional-outbox pattern). There's no
dual-write problem, such as "the order saved but the email job didn't", and
no extra broker to operate. The cost is throughput: a dedicated broker like
Kafka or SQS goes far higher. Thousands of jobs per second fits most products.

## Job lifecycle

```
waiting --(all deps succeeded)--> queued --(claim)--> running --(ok)--> succeeded
                                    ^                    |
                                    +--(retry, backoff)--+--(attempts used up)--> dead
                                    +--(lease expired)---+        |
                                                                  +--> dependents cancelled
```

## Key mechanisms

**Concurrent dequeue: `FOR UPDATE SKIP LOCKED`.** Each worker selects
runnable rows and locks them, skipping rows another transaction holds. Many
workers dequeue in parallel without blocking each other or double-claiming.
The select walks a partial index that only contains `queued` rows.

**At-least-once delivery with leases.** Claiming sets `lease_until`. Workers
heartbeat to extend it while a job runs. If a worker crashes, the reaper
returns its job to `queued` once the lease expires. Handlers should therefore
be idempotent. The idempotency key helps producers, and the `attempt` number
helps handlers.

**Fencing tokens.** `attempts` increments on every claim, and
`complete` / `fail` only succeed if `attempts` still equals the value the
worker claimed. A worker that stalls past its lease (a GC pause, a lost
network link) cannot overwrite the result of the attempt that replaced it.
This is the classic fencing-token fix for lease-based locks (Kleppmann, *How
to do distributed locking*, 2016).

**Retries.** Exponential backoff with full jitter (`uniform(0, base·2^n)`,
capped), so failures from a shared outage don't retry in lockstep.
`PermanentError` skips retries. After `max_attempts` a job is `dead` (the
dead-letter state) and can be replayed from the API or dashboard.

**Workflows (DAGs).** Each step stores `pending_deps`. Completing a job
decrements its children in the same transaction and promotes them to `queued`
at zero. A dead step cancels all its descendants with one recursive CTE.
Cycles and unknown dependencies are rejected up front with Kahn's algorithm.

**Cron without double-firing.** Each scheduler locks due schedule rows with
`SKIP LOCKED` and enqueues with idempotency key `cron:<name>:<fire time>`.
Any number of schedulers can run, and each slot still fires exactly once.
After downtime, missed slots collapse into one run instead of a burst.

**Low latency without busy polling.** An insert/update trigger runs
`pg_notify`. Idle workers `LISTEN` and wake immediately, and polling remains
as a fallback when the notification connection drops.

## What the tests prove

| Property | Test |
|---|---|
| No job runs twice across 6 concurrent workers (600 jobs) | `test_many_workers_never_run_a_job_twice` |
| Crashed worker's job is retried; zombie result rejected | `test_crashed_worker_lease_expires_and_job_is_retried` |
| Heartbeats stop the reaper from stealing long jobs | `test_heartbeats_keep_a_long_job_leased` |
| Enqueue rolls back with the business transaction | `test_transactional_enqueue_rolls_back_with_the_business_write` |
| 8 racing schedulers fire a slot once | `test_racing_schedulers_fire_each_slot_exactly_once` |
| DAG order, failure cascade, cycle rejection | `test_diamond_workflow_*`, `test_failed_step_*`, `test_workflow_cycles_*` |

All tests run against a real PostgreSQL, not mocks.

## Limits / next steps

* Per-queue concurrency limits and rate limiting are not implemented.
* Finished jobs are never deleted; production use needs a retention job
  (or monthly partitions of `relay_jobs` that can be dropped).
* At very high rates, the `UPDATE` churn creates table bloat; tune
  autovacuum or partition by status.
