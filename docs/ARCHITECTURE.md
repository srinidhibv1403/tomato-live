# Architecture

Two processes from one codebase share one PostgreSQL database and one Redis. They can be deployed and restarted separately.

| Process | Entry point | Does |
|---|---|---|
| API | [`cmd/api`](../cmd/api/main.go) | HTTP, SSE, webhooks, AI support |
| Worker | [`cmd/worker`](../cmd/worker/main.go) | Dispatch, offer expiry, event publishing, crash recovery, location history |

**PostgreSQL decides, Redis helps.** Everything that must be true (orders, offers, assignments, capacity, payments, pending work) is a PostgreSQL row protected by locks and constraints. Redis holds what can be rebuilt: live positions, wake-up messages and notifications.

## Order state machine

```mermaid
stateDiagram-v2
  [*] --> PLACED: customer, Idempotency-Key
  PLACED --> ACCEPTED: restaurant, only if PAID
  ACCEPTED --> READY: restaurant
  READY --> PICKED_UP: assigned rider
  PICKED_UP --> DELIVERED: assigned rider
  PLACED --> CANCELLED: customer, restaurant, admin
  ACCEPTED --> CANCELLED: restaurant, admin
  READY --> CANCELLED: restaurant, admin
  PICKED_UP --> CANCELLED: admin
```

`domain.CheckTransition` ([`order.go`](../internal/domain/order.go)) holds the rules. `orders.Service.SetStatus` ([`service.go`](../internal/orders/service.go)) applies them with the order row locked, so of two conflicting changes the second one sees the first. A `CHECK` constraint also refuses an unpaid order in any kitchen state.

## The important transactions

Each one locks the order row first and then touches at most one rider row, so they cannot deadlock on riders.

| Transaction | Steps, all or nothing |
|---|---|
| Create order: `orders.Service.Create` | claim `(customer, Idempotency-Key)`; insert order, items, timeline event; store the response |
| Payment: `payments.Service.Handle` | lock order; insert the event id; compare amount and currency; insert payment; mark PAID |
| READY: `orders.Service.SetStatus` | lock order; set READY; **insert the `dispatch_jobs` row**; timeline event |
| Offer: `Engine.offerNext` | lock order; stop if assigned or already offered; reserve one slot; insert offer; set the expiry timer; record the attempt |
| Accept: `riders.Offers.Accept` | lock order, then offer; compare expiry with `clock_timestamp()`; recount capacity; insert assignment; finish the job |
| Expiry: `Engine.expireIfDue` | lock order; `PENDING → EXPIRED`; release the slot |

## Transactional outbox

*Can the database commit while publishing to Redis fails?* Yes, and it must not matter. `dispatch_jobs` is the outbox: the row is inserted in the transaction that makes the order READY, so either both exist or neither does. There is deliberately no second `outbox_events` table. There is one kind of event, it has one consumer, and one row per order gives the same guarantee while also serving as the retry and expiry timer.

| Outbox requirement | Where |
|---|---|
| Event stored with the state change | `sideEffects`, case `Ready`, in [`service.go`](../internal/orders/service.go) |
| Background publisher | `Worker.schedule`, every 500 ms, in [`worker.go`](../internal/dispatch/worker.go) |
| Several publishers | `FOR UPDATE SKIP LOCKED` divides the rows |
| Published only once it succeeds | Taking a row is a 15 s lease, not a completion. A publisher that cannot reach Redis, or is stopped while trying, hands the row back at once. The job is finished only when an assignment, a cancellation or a final failure says so |
| Backoff | 0.5, 1, 2, 4, then 5 s, with jitter |
| Attempts and last error | `dispatch_jobs.publish_failures`, `last_error` |
| Idempotent consumer | `Engine.Process` locks the order and does nothing if an offer or assignment exists |

After READY commits, the API also publishes directly to save the scheduler's delay. That call may fail without consequence.

| Failure | Test |
|---|---|
| API dies after the commit, before publishing | `TestQueueLossRecovery`, `TestConcurrentPublishers` (the message is missing, the job is not) |
| Redis is down when the order becomes READY, and the publisher restarts | `TestReadyDuringRedisOutage` |
| The publisher is stopped while it is trying to reach Redis | `TestPublisherStoppedWhilePublishing` |
| Redis is down when the API and worker start | `TestStartWithoutRedis` |
| More requests overlap than Redis allows connections | `TestRedisConnectionLimit` |
| Same event many times | `TestDuplicateQueueMessages`, `TestManyWorkersSameOrder` |
| Worker dies while processing | `TestWorkerCrashRecovery` |
| Several publishers at once | `TestConcurrentPublishers` |
| PostgreSQL goes away and returns | `TestPostgresOutage` |
| A healthy order whose message kept failing during an outage | `TestLastTryBeforeDeadLetter` |

**Limit of the guarantee.** Every READY order enters dispatch. If no rider can be found in 200 attempts (about 16 minutes) the job becomes `FAILED` and an admin can redispatch it.

## Redis Streams

`stream:dispatch` has one consumer group, `dispatchers`. A message is acknowledged after the PostgreSQL commit, so delivery is at least once. `Queue.reclaim` takes over messages left unacknowledged for 15 seconds. After five deliveries a message gets one last try and then goes to the dead-letter stream.

## Rider locations

`LocationStore.Update` ([`locations.go`](../internal/riders/locations.go)) runs one Lua script, so comparing and storing cannot be separated by another ping.

- **Freshness** uses the server's receive time: over 15 s silent is *stale* (asked only if nobody else is available), over 60 s is *offline* (never asked).
- **Order** uses the optional `seq` if both pings have one, otherwise the device timestamp. Older pings get 409.
- **Duplicates** get 200 with `duplicate: true` and do not extend the heartbeat.
- **Redis unavailable:** the client library retries up to three times with backoff and jitter, within two seconds. Then the rider gets `503 LOCATION_UNAVAILABLE` and `Retry-After`. There is no in-memory queue, because it would confirm pings that a restart loses; the next ping is five seconds away and more accurate anyway.

A 200 means Redis has confirmed the write. A position is live data, not a durable record: if Redis loses it, the next ping restores it.

## When a dependency is down

| | Redis down | PostgreSQL down |
|---|---|---|
| Orders, payments, accept, status changes | work | 5xx |
| Location pings | 503, retry | work |
| New offers | wait, then resume by themselves | wait, then resume by themselves |
| Tracking | 503 for new streams; open streams send no positions | 5xx |
| Rider offer streams | open, also for new connections; read from PostgreSQL every 5 s | existing ones stay open and catch up afterwards; new ones 503 |
| AI support | answers without a rider position | 5xx |
| `/readyz` | 503 | 503 |
| `/healthz` | 200, because restarting would not help | 200 |

Neither process can *start* without both.

## Observability

**Why did this rider get the order?** `GET /api/admin/orders/{id}/dispatch` returns each attempt from `dispatch_attempts`: every candidate with distance, location age, capacity and result (`selected`, `not_nearest`, `stale_location`, `offline`, `at_capacity`, `declined_this_order`, `missed_this_order`, `slot_just_taken`, `inactive`), together with offer, expiry and acceptance times, retries and latency.

The row is written in the offer's transaction and holds the 20 nearest candidates. While an order waits for a rider, only retries 0, 1, 3, 7, 15, … are stored. The structured log has a line for every attempt. Rows are deleted after seven days.

**Metrics.** Prometheus format:

| Where | What |
|---|---|
| API `/metrics` | `dispatch_latency_seconds`, `offers_answered_total`, `location_updates_total{result}`, `offers_streamed_total{cause}`, HTTP and SSE metrics, and gauges read from the shared stores: `dispatch_jobs`, `dispatch_messages`, `dispatch_workers`, `dispatch_offers_recent`, `riders{presence}` |
| Worker `:9090/metrics` | `dispatch_first_offer_seconds`, `dispatch_outcomes_total`, `offers_expired_total`, `dispatch_duplicate_deliveries_total`, `dispatch_publish_failures_total`, `dispatch_dead_letters_total` |

**Health.** `/healthz`: the process runs. `/readyz`: PostgreSQL and Redis answer. `/workerz`: a worker has reported in the last 20 seconds, with its last processing time, pending events, backlog and dead letters. The worker's own `:9090/healthz` also fails if its loops stop.
