# Technical walkthrough

Short answers for a 20-minute review, with the code to open for each.

| Minutes | Topic | Sections |
|---|---|---|
| 0–3 | Architecture, state machine, idempotency, PostgreSQL as the authority | 0, 14, 17, 18 |
| 3–8 | Dispatch: async, GEO, nearest rider, locking, capacity, expiry | 1–5 |
| 8–11 | Location scaling, outbox, crash and outage recovery | 6, 7, 19 |
| 11–14 | Webhooks, SSE, ETA | 8–10 |
| 14–16 | AI support | 11 |
| 16–18 | How the simulator proves correctness, measured results | 16, 20 |
| 18–20 | Bottlenecks, scaling, trade-offs | 12, 13, 15 |

**Read these five files first**

1. [`internal/dispatch/engine.go`](../internal/dispatch/engine.go): the dispatch decision
2. [`internal/riders/offers.go`](../internal/riders/offers.go): accepting an offer
3. [`internal/riders/capacity.go`](../internal/riders/capacity.go): reserving and releasing slots
4. [`internal/dispatch/worker.go`](../internal/dispatch/worker.go): queue consumers, scheduler, crash recovery
5. [`internal/orders/service.go`](../internal/orders/service.go): idempotent creation and the state machine

**The rule behind everything:** a transaction that changes an order locks that order's row first, then touches at most one rider row. Work on one order is therefore serial, work on different orders is parallel, and since nobody holds two rider locks, those locks cannot deadlock.

## 0. What is the architecture?

Two processes from one codebase, wired in [`app.go`](../internal/app/app.go). The **API** ([`cmd/api`](../cmd/api/main.go)) serves HTTP and SSE. The **worker** ([`cmd/worker`](../cmd/worker/main.go)) dispatches, expires offers and recovers lost work.

**PostgreSQL is the authority.** Orders, offers, assignments, capacity, payments and jobs live there, because those facts must change together and survive a crash. **Redis is disposable.** It holds positions, wake-ups and notifications. If it is wiped, positions return with the next ping and jobs are re-queued from PostgreSQL. [ARCHITECTURE.md](ARCHITECTURE.md) lists every important transaction and failure mode. No Redis lock decides anything: a lock with a timeout can expire while its holder is paused, a row lock cannot.

## 1. How do you prevent two riders from accepting the same order?

`Offers.Accept` runs one transaction:

1. `SELECT … FROM orders … FOR UPDATE`. Concurrent accepts for this order queue here.
2. Lock the offer. It must belong to this rider, be `PENDING` and be unexpired, and the order must still be `READY`.
3. Check that the order has no assignment.
4. Lock the rider by updating the row, and recount active assignments against capacity.
5. Mark the offer `ACCEPTED`, insert the assignment, finish the dispatch job, append the timeline event, commit.

The second rider gets the lock after the commit, sees the assignment and receives a 409. If that code were wrong, the partial unique index `one_assignment_per_order` would still reject the insert. A second index, `one_pending_offer_per_order`, means two riders do not normally hold offers for one order at all.

Tests: `TestOnlyOneAcceptWins`, `TestTwoRidersAcceptSameOrder`.

## 2. What happens when a rider accepts after 30 seconds?

They get `410 OFFER_EXPIRED`, whether or not the worker has processed the expiry yet. The comparison uses the database's clock, inside the transaction, after the locks are held.

It reads `clock_timestamp()` and not `now()`. In PostgreSQL `now()` is frozen when the transaction starts, so a request that arrived at 29.9 s and waited for a lock until 31 s would wrongly pass.

Tests: `TestLateAcceptRejectedBeforeWorkerNotices`, `TestAcceptThatWaitsPastExpiryIsRejected`.

## 3. How do you enforce rider capacity?

`TryReserve` is one statement:

```sql
UPDATE riders SET reserved_slots = reserved_slots + 1 …
WHERE id = $1 AND is_active AND reserved_slots < capacity
```

If two orders race for the last slot, the second `UPDATE` waits, PostgreSQL re-evaluates the `WHERE` on the new row version, and it matches nothing. `CHECK (reserved_slots BETWEEN 0 AND capacity)`, written out in the migration, is the backstop.

The slot is taken when the offer is made, so a rider can always honour what they are offered. Releases are tied to the row change that justifies them (`… SET status = 'EXPIRED' WHERE status = 'PENDING' RETURNING rider_id`), so a retry releases nothing.

Tests: `TestOrdersCompeteForLastSlot`, `TestConcurrencyStress`.

## 4. Why is dispatch asynchronous?

Finding a rider can take many 30-second offers, and an HTTP request should not wait for that or die with it. The READY request commits the status and a `dispatch_jobs` row together, then sends a wake-up through Redis Streams. If the wake-up is lost, the scheduler finds the row about three seconds later. This is the transactional outbox pattern with the job table as the outbox; `Worker.schedule` is its publisher. If Redis is down it records the error, backs off and tries again.

## 5. Why Redis GEO?

Every rider moves every five seconds, and the question is always "who is near this point". GEO answers that from memory in one command. It only proposes candidates: a wrong or missing position can make a choice less good but cannot break an invariant, because PostgreSQL makes the reservation.

**Can you prove why a rider was chosen?** Yes. `GET /api/admin/orders/{id}/dispatch` shows every candidate of every attempt with distance, location age, capacity and the reason for the result ([`attempt.go`](../internal/dispatch/attempt.go), `TestDispatchIsExplained`).

**Who gets the order?** `rank` ([`score.go`](../internal/dispatch/score.go)) picks the nearest eligible rider, with the rider id as tie-break. `Engine.eligible` has already removed full riders and those who declined or missed this order; offline riders have no heartbeat key, so `Nearby` never returns them. A rider with a stale position (silent over 15 s) is used only if nobody else is available. A weighted score exists behind `DISPATCH_STRATEGY=scored`, but is off because it can prefer a farther rider.

Tests: `TestStrictNearest`, `TestRiderGoesOfflineWhileOfferPending`.

## 6. How do location writes scale?

A ping is one Lua script and zero PostgreSQL writes ([`locations.go`](../internal/riders/locations.go)). The script rejects out-of-order pings (by sequence number if the app sends one, else by timestamp), recognises duplicates, stores the position with a 60-second TTL, updates the GEO index, publishes to trackers, and at most once per 30 seconds per rider appends a history sample. The worker writes samples to PostgreSQL in batches. The heartbeat is that TTL: a silent rider's key disappears and they stop being a candidate.

## 7. How do you recover from a worker crash?

- **Before commit:** the transaction rolls back and the message was never acknowledged. Another worker takes it over after 15 seconds (`Queue.reclaim`).
- **After commit, before the acknowledgement:** the message is redelivered. `Process` locks the order, sees the live offer and does nothing.
- **Redis loses everything:** jobs are still in PostgreSQL; the scheduler re-queues whatever is due.
- **A message that always fails:** after five deliveries and one last try it goes to a dead-letter stream and the job becomes `FAILED`. An admin can redispatch it.

This is at-least-once delivery with idempotent processing, not exactly-once delivery.

Tests: `TestWorkerCrashRecovery`, `TestQueueLossRecovery`, `TestPoisonMessageIsDeadLettered`, `TestDuplicateQueueMessages`, `TestCancelRacesDispatchAndAccept`, `TestConcurrentPublishers`, `TestLastTryBeforeDeadLetter`.

## 8. How do you prevent webhook replay?

[`payments.go`](../internal/payments/payments.go), in order: HMAC over `"<t>.<raw body>"` compared in constant time; a five-minute timestamp window; then a unique event id. The event id, the payment row and the order update commit together, so an event is either fully applied or free to retry. An identical redelivery gets `200` with `duplicate: true`. The same id with different content gets 409.

**Why sign the raw body?** Parsing and re-encoding JSON can change its bytes, and then a valid signature fails. **Why sign the timestamp too?** Otherwise an attacker could replay an old body with a fresh time. The window limits how long a captured request is useful; the event id covers replays inside it.

## 9. How does SSE work?

`Tracker.Stream` ([`stream.go`](../internal/tracking/stream.go)) subscribes first, then reads a snapshot, so nothing falls in between. Status events live in the `order_events` table and Pub/Sub only says "look now". A lost message is therefore harmless: the client catches up at the next nudge or 15-second heartbeat. The event id contains the table's id, which is what makes `Last-Event-ID` resumption exact for durable events. Location updates are not replayed; a reconnecting client gets the current position.

`Hub` keeps one Redis connection per API process however many viewers there are. Each client has a bounded buffer that drops its oldest message when full, and each write has a deadline, so a slow client cannot hold up others.

**Rider offers** ([`offers.go`](../internal/tracking/offers.go)) work differently, because every connected rider would otherwise cost a subscription and a repeated query. One goroutine per process, `offerFeed`, listens to one topic that carries rider ids, reads the offers of all riders named since its last read in one query, and gives each stream its new list. Every five seconds it reads everybody's, which finds offers whose notification was lost. See [SSE_DISPATCH_OPTIMIZATION.md](SSE_DISPATCH_OPTIMIZATION.md).

## 10. How is the ETA calculated?

`Estimate` ([`eta.go`](../internal/tracking/eta.go)) is a pure function: remaining preparation + rider to restaurant + restaurant to customer + handover time. Riding time is haversine distance × 1.3 ÷ average speed, times a factor between 0.7 and 2 from the restaurant's recent deliveries. It is recomputed on every location and status event; a separate `eta` event goes out when it moves by 30 seconds or more.

## 11. How does AI support get real order data?

The handler authorises the caller for one order. The model can then call eight read-only tools. `checkArgs` refuses any argument except that order's id, and `runTool` checks ownership again, so a prompt injection cannot reach another customer's data (`TestSupportToolArguments`). There is no SQL tool. `checkGrounded` ([`support.go`](../internal/support/support.go)) discards an answer that used no tool, contains an unsupported number or names a wrong status code or claims something the records contradict (such as "has been delivered"), and the rule-based answer replaces it. The same happens when the provider times out, fails or returns nonsense (`TestSupportProviderFailures`). It is a backstop, not proof that every sentence is right, which is why the response also carries `facts` read directly from the database.

## 12. What are the bottlenecks?

1. PostgreSQL commits. Each order takes about nine transactions over its life.
2. A very popular rider: orders that all prefer the same rider wait briefly on that row.
3. The single Redis node, at a much higher load.
4. SSE connections per API process (memory and file descriptors).

50,000 orders a day is 0.6 per second on average, perhaps 5 per second at peak. The simulator's 300 orders in two minutes is 2.5 per second.

## 13. How would you scale to 500,000 orders a day?

That is about 6 per second on average, so perhaps 50 at peak. In order:

1. Add API and worker replicas. Both are stateless; consumer groups and `SKIP LOCKED` already share the work.
2. Put GEO sets and streams under per-city keys. Dispatch never crosses cities, so this is a natural shard.
3. Add a read replica for analytics, and partition `order_events`, `rider_offers` and `rider_locations` by month.
4. Partition orders by city only if one primary is measurably not enough.

## 14. Why a modular monolith?

An accept changes an order, an offer, a rider and a job atomically. In one database that is a transaction; across services it is a saga with compensation. The API and the worker are already separate processes, so the part that scales differently is separate where it matters.

## 15. What trade-offs did you make?

- **One offer at a time** instead of broadcasting: fair to the nearest rider and no accept race, but an ignored offer costs 30 seconds.
- **Reserving at offer time**: no broken promises, but a slot is held while the rider decides.
- **A 500 ms scheduler query** instead of in-memory timers: one cheap indexed query, and no timer is lost in a crash.
- **Strictly nearest rider**: easy to explain and to predict, but it does not combine compatible trips.
- **Straight-line ETAs**: no external dependency, less accurate than road routing.

## 16. How does the simulator validate correctness?

[`simulator.go`](../scripts/simulator.go) uses only the public HTTP API, so it checks what a client can observe. Its judgement does not depend on the server's own bookkeeping:

- **Double assignment:** it records which riders got a `200` for each order. Two riders for one order is a failure.
- **Capacity:** it counts each rider's accepted, undelivered orders itself and compares that with their capacity.
- **Late accepts:** with `-ignore`, some offers are left alone and accepted after 31 seconds. Every one must be refused.
- **Payments:** about one webhook in ten is sent twice. The second must be reported as a duplicate.
- **Tracking:** a customer with no orders tries to open other customers' streams. Every attempt must be refused.
- **Agreement:** at the end it reads every order and compares the server's rider with the one it saw accept.

Any violation makes it exit with an error. It proves the absence of violations only for the interleavings that occurred. The database constraints cover the rest, and `TestConcurrencyStress` provokes far more collisions per second.

## 17. How does the order state machine work?

`PLACED → ACCEPTED → READY → PICKED_UP → DELIVERED`, or `CANCELLED`. `CheckTransition` ([`order.go`](../internal/domain/order.go)) is a pure function of role, current state and wanted state. `SetStatus` locks the row, checks ownership, checks the transition and writes the timeline event in one transaction. No step can be skipped, and the kitchen cannot start an unpaid order.

## 18. How do you prevent duplicate orders and duplicate payments?

Both use a unique key that is written in the same transaction as the effect. For orders it is `(customer_id, Idempotency-Key)` together with a hash of the request: the same request gets the stored response, a different one gets 409. For payments it is the provider's event id, and `payments.order_id` is unique as well, so even two different events cannot pay one order twice.

Tests: `TestOrderIdempotency`, `TestPaymentWebhook`.

## 19. What happens if Redis goes down?

Orders, payments, accepts and status changes continue. A READY order commits with its job; the publisher retries with backoff and dispatches as soon as Redis answers. In `TestReadyDuringRedisOutage` that took under half a second. Location pings get an honest 503 and the app sends the next one. `/readyz` fails so that operators notice. If Redis comes back empty, riders reappear with their next ping.

Tests: `TestRedisOutageForClients`, `TestReadyDuringRedisOutage`.

## 20. What throughput did you measure, and what does it not show?

| Where | Load | READY to accepted, P50 / P95 |
|---|---|---|
| Live, free plan | 300 orders in 2 minutes, 100 riders | see [LIVE_LOAD_TEST_RESULTS.md](LIVE_LOAD_TEST_RESULTS.md) |
| One laptop | 3,000 orders in 60 seconds, 1,000 riders | 0.28 s / 0.49 s |

All orders were delivered, with no duplicate assignment and no capacity violation. The laptop run is 50 orders per second for one minute with the client on the same machine. It does not show that a deployment sustains that rate, and nothing here was run for a whole day. The live service has only been tested at 2.5 orders per second.
