# Technical walkthrough

Short answers for a 20-minute review, with the code to open for each.

**Read these five files first**

1. [`internal/dispatch/engine.go`](../internal/dispatch/engine.go): the dispatch decision
2. [`internal/riders/offers.go`](../internal/riders/offers.go): accepting an offer
3. [`internal/riders/capacity.go`](../internal/riders/capacity.go): reserving and releasing slots
4. [`internal/dispatch/worker.go`](../internal/dispatch/worker.go): queue consumers, scheduler, crash recovery
5. [`internal/orders/service.go`](../internal/orders/service.go): idempotent creation and the state machine

**The rule behind everything:** a transaction that changes an order locks that order's row first, then touches at most one rider row. Work on one order is therefore serial, work on different orders is parallel, and since nobody holds two rider locks, those locks cannot deadlock.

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

Finding a rider can take many 30-second offers, and an HTTP request should not wait for that or die with it. The READY request commits the status and a `dispatch_jobs` row together, then sends a wake-up through Redis Streams. If the wake-up is lost, the scheduler finds the row about three seconds later. This is the transactional outbox pattern with the job table as the outbox.

## 5. Why Redis GEO?

Every rider moves every five seconds, and the question is always "who is near this point". GEO answers that from memory in one command. It only proposes candidates: a wrong or missing position can make a choice less good but cannot break an invariant, because PostgreSQL makes the reservation.

## 6. How do location writes scale?

A ping is one Lua script and zero PostgreSQL writes ([`locations.go`](../internal/riders/locations.go)). The script rejects out-of-order pings, stores the position with a 60-second TTL, updates the GEO index, publishes to trackers, and at most once per 30 seconds per rider appends a history sample. The worker writes samples to PostgreSQL in batches. The heartbeat is that TTL: a silent rider's key disappears and they stop being a candidate.

## 7. How do you recover from a worker crash?

- **Before commit:** the transaction rolls back and the message was never acknowledged. Another worker takes it over after 15 seconds (`Queue.reclaim`).
- **After commit, before the acknowledgement:** the message is redelivered. `Process` locks the order, sees the live offer and does nothing.
- **Redis loses everything:** jobs are still in PostgreSQL; the scheduler re-queues whatever is due.
- **A message that always fails:** after five deliveries it goes to a dead-letter stream and the job becomes `FAILED`. An admin can redispatch it.

This is at-least-once delivery with idempotent processing, not exactly-once delivery.

Tests: `TestWorkerCrashRecovery`, `TestQueueLossRecovery`, `TestPoisonMessageIsDeadLettered`.

## 8. How do you prevent webhook replay?

[`payments.go`](../internal/payments/payments.go), in order: HMAC over `"<t>.<raw body>"` compared in constant time; a five-minute timestamp window; then a unique event id. The event id, the payment row and the order update commit together, so an event is either fully applied or free to retry. An identical redelivery gets `200` with `duplicate: true`. The same id with different content gets 409.

## 9. How does SSE work?

`Tracker.Stream` ([`stream.go`](../internal/tracking/stream.go)) subscribes first, then reads a snapshot, so nothing falls in between. Status events live in the `order_events` table and Pub/Sub only says "look now". A lost message is therefore harmless: the client catches up at the next nudge or 15-second heartbeat. The event id contains the table's id, which is what makes `Last-Event-ID` resumption exact for durable events. Location updates are not replayed; a reconnecting client gets the current position.

`Hub` keeps one Redis connection per API process however many viewers there are. Each client has a bounded buffer that drops its oldest message when full, and each write has a deadline, so a slow client cannot hold up others.

## 10. How is the ETA calculated?

`Estimate` ([`eta.go`](../internal/tracking/eta.go)) is a pure function: remaining preparation + rider to restaurant + restaurant to customer + handover time. Riding time is haversine distance × 1.3 ÷ average speed, times a factor between 0.7 and 2 from the restaurant's recent deliveries. It is recomputed on every location and status event; a separate `eta` event goes out when it moves by 30 seconds or more.

## 11. How does AI support get real order data?

The handler authorises the caller for one order. The model can then call five read-only tools, all bound to that order; whatever `order_id` the model sends is ignored, so a prompt injection cannot reach another customer's data. `checkGrounded` ([`support.go`](../internal/support/support.go)) discards an answer that used no tool, contains an unsupported number or names a wrong status code, and the rule-based answer replaces it. It is a backstop, not proof that every sentence is right, which is why the response also carries `facts` read directly from the database.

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
- **Distance-dominated scoring**: easy to explain and to predict, less clever than a learned model.
- **Straight-line ETAs**: no external dependency, less accurate than road routing.
