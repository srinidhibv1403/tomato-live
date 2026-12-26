# Offers over SSE instead of polling

Riders' apps used to ask for offers twice a second. They can now listen to `GET /api/riders/{id}/offers/stream` and poll only while the stream is down. It is deployed on Render since 26 December 2026 (commit `2f96aa9`). Live and laptop measurements are kept apart below.

## Summary

**Live on Render**, 100 riders, 300 orders, 2 minutes:

| | Polling (`32dacba`) | Streams (`2f96aa9`, two runs) |
|---|---|---|
| Offer created to seen by the rider, P50 | 447 ms | 128 / 107 ms |
| READY to accepted, P50 | 587 ms | 149 / 144 ms |
| READY to accepted, P95 | 2.70 s | 0.60 / 0.50 s |
| Requests per second | 232 | 40 / 38 |
| API CPU | 0.121 cores | 0.046 / 0.044 cores |

**Most of this comes from clients using the stream, which already existed.** On a laptop, the old stream has the same latency. This version makes it cheaper and safe to rely on.

## What was there before

The server never polled; its clients did, including the load simulator. The stream endpoint worked and authenticated correctly, but:

- each connection queried PostgreSQL and resent the full list every 15 seconds, changed or not;
- a lost notification could go unnoticed for those 15 seconds, half the life of an offer;
- each rider needed a Redis subscription of their own;
- new streams were refused while Redis was down, although PostgreSQL has the offers;
- the first list was sent twice;
- dead connections of one rider could pile up without a limit.

## Architecture

```mermaid
flowchart LR
  W[Worker] -->|1. commit offer| PG[(PostgreSQL)]
  W -->|2. rider id on topic 'offers'| R[(Redis Pub/Sub)]
  R --> F[offerFeed, one goroutine per API process]
  F -->|3. one query for all named riders| PG
  F -->|4. list, if changed| S1[stream, rider A]
  F --> S2[stream, rider B]
```

| Change | Where |
|---|---|
| One feed per process reads for all streams | [`internal/tracking/offers.go`](../internal/tracking/offers.go) |
| Batched read of pending offers | `PendingByRider` in [`internal/riders/offers.go`](../internal/riders/offers.go) |
| One Redis topic instead of one per rider | [`internal/events/events.go`](../internal/events/events.go), [`engine.go`](../internal/dispatch/engine.go) |
| Subscribing without waiting for Redis | [`internal/tracking/hub.go`](../internal/tracking/hub.go) |
| Reconnect delay spread over 1 to 3 seconds | [`internal/httpapi/handlers.go`](../internal/httpapi/handlers.go) |
| Metric `offers_streamed_total{cause}` | [`internal/platform/metrics.go`](../internal/platform/metrics.go) |
| Stream mode, fallback, forced reconnects | [`scripts/simulator.go`](../scripts/simulator.go) |

Rider selection, tie-breaking, capacity, expiry, accepting and rejecting are unchanged. There is no new dependency, setting or migration, and no goroutine is started per event.

## Event flow

1. The worker commits the offer and then publishes the rider's id. The message carries no offer.
2. The feed ignores ids of riders who are not connected to it. The others are collected; those that arrive during a read share the next one.
3. It reads their live offers (`PENDING` and not expired) and compares each list with the last one given to that stream. Only a changed list is sent, so duplicate notifications produce nothing.
4. Every 5 seconds it reads the offers of all connected riders in one query. This finds lost notifications and removes offers that were answered or expired.

Reads never overlap, so an older list cannot overwrite a newer one. A stream holds at most one unsent list, and a newer list replaces it.

| Event | When | Data |
|---|---|---|
| `offers` | on connecting, and on every change | `{"offers":[{"offer_id","order_id"}]}`, the complete list, as in the polling endpoint |
| `heartbeat` | after 15 seconds without another event | `{"timestamp"}` |

**One visible difference:** an unchanged list is no longer repeated every 15 seconds; a `heartbeat` is sent instead. A client must therefore retry an accept that failed with a 5xx itself, or poll once.

## Failure recovery

| What fails | What happens |
|---|---|
| Rider loses the connection | On reconnecting, the first event has every offer that is still valid. An expired one is not in it, and accepting it returns 410 |
| Notification lost | Found within about 5 seconds |
| Redis down | Streams stay open and new ones are accepted; offers are read every 5 seconds. *New* offers wait for Redis, because finding nearby riders needs it |
| PostgreSQL down | Open streams stay open and are read again every second; new ones get 503 after 5 seconds |
| Worker stops | Existing offers stay valid. New ones arrive when a worker is back |
| API stops | Streams end, the rest of the shutdown is not held up, and clients return after 1 to 3 seconds |
| Slow or dead client | Dropped when a write takes over 10 seconds; it delays nobody else |
| Stream cannot be opened | Poll `GET /api/riders/{id}/offers` until it can |

During a deployment an old worker may still notify on the old topics. The 5-second read covers that.

## Security

- Same checks as before: valid token, rider role, own id only, and the per-user rate limit. Other riders, restaurants and customers get 403.
- A stream ends when its token expires.
- Redis messages contain only a rider id. A forged or garbled one can at most cause one extra read of that rider's own offers.
- At most five streams per rider and process. A sixth closes the oldest, so a phone with dead connections is never locked out.
- `?access_token=` still works for `EventSource`; the access log records only the path.

## Live results on Render

Commit `2f96aa9`, free plan, 26 December 2026, 14:24 to 14:53 UTC. The client was one laptop on the public internet. Every run: 100 riders, 300 orders in 2 minutes, 3% of offers ignored.

| | `32dacba`, polling | `2f96aa9`, polling | `2f96aa9`, streams (two runs) | `2f96aa9`, streams with drops |
|---|---|---|---|---|
| Offer created to seen by the rider, P50 | 447 ms | 447 ms | **128 / 107 ms** | 110 ms |
| P95 | 941 ms | 857 ms | **242 / 203 ms** | 414 ms |
| P99 | 1.45 s | 1.24 s | 382 / 396 ms | 561 ms |
| READY to accepted, P50 | 587 ms | 600 ms | **149 / 144 ms** | 142 ms |
| P95 | 2.70 s | 1.90 s | **0.60 / 0.50 s** | 0.53 s |
| P99 | 32.7 s | 31.2 s | 30.6 / 30.6 s | 30.5 s |
| Assigned / delivered | 300 / 300 | 300 / 300 | 300 / 300, both | 300 / 300 |
| Offers made / never seen | 309 / 0 | 308 / 0 | 311 / 0, 305 / 0 | 306 / 0 |
| Late accepts tried / succeeded | 9 / 0 | 8 / 0 | 11 / 0, 5 / 0 | 6 / 0 |
| Duplicate assignments, capacity violations | 0, 0 | 0, 0 | 0, 0 | 0, 0 |
| API errors | 0 of 36,882 | 0 of 33,214 | 0 of 5,769, 0 of 5,758 | 0 of 8,895 |
| Overdue jobs, most at once | 0 | 0 | 0 / 0 | 0 |
| Requests per second | 232 | 237 | 40 / 38 | 57 |
| Requests polling for offers | 31,305 | 27,969 | 269 / 58 | 3,199 |
| API CPU, mean | 0.121 cores | 0.125 cores | **0.046 / 0.044 cores** | 0.059 cores |
| API memory, peak | 39 MB | 39 MB | 42 / 43 MB | 46 MB |

- **P99 is still an ignored offer**, which holds its order for the required 30 seconds.
- **Reconnecting:** with every rider cut off every 10 to 30 seconds, 698 connections were lost and 689 opened again. No attempt failed; the rest had not come back when the run ended or were cut again while connecting.
- **Live checks:** all 25 contract checks passed, and 15 more for streams: refusals (401, 403), an offer arriving, both valid offers in the first event after a reconnect, accepting after it, a second accept (409), a late accept (410), an expired offer not sent, heartbeats through the proxy, and the five-stream limit.

**More than 100 streams**

| Streams open | Opened / failed / dropped | First list, P50 / P95 | API memory |
|---|---|---|---|
| 150, idle | 150 / 0 / 0 | 271 / 355 ms | 47 MB |
| 300, idle | 300 / 0 / 0 | 274 / 545 ms | 53 MB |
| 400: 300 idle, 100 working through 100 orders in 40 s | 400 / 0 / 0 | 256 / 515 ms (the idle ones) | 67 MB |

With 400 open, 100 of 100 orders were assigned and delivered, READY to accepted was 152 ms at P50 and 447 ms at P95, the API used 0.03 to 0.05 cores, and there were no errors. The limit was not looked for. Render's proxy sometimes reports a closed connection late, up to a minute, so `sse_connections` falls with a delay; it returned to 0.

**How it was measured**

- *Offer created* comes from the worker's log and uses the database's clock; *seen* uses the laptop's. The difference between the clocks was estimated before each run and is certain only to within about 0.12 s, so the absolute times may be off by that much. The estimates agreed to within 15 ms, so the comparison between columns is much more reliable.
- CPU and memory are the API process only. The worker's metrics are not public.
- **Database queries were not measured live**, because the database accepts no outside connections. Every polling request is one query, so about 28,000 to 31,000 of them were replaced; the full counts below are from the laptop.
- **A Redis outage was not caused on the live service.** Recovery from one is covered by `TestOfferStreamWithoutRedis`, locally and in CI.
- One or two runs per column show the direction and rough size, not an exact percentage.

## Laptop benchmarks

These are **not** production figures: there is no network distance between client, API, database and Redis. They compare the variants under equal conditions. Five variants ran **at the same time**, each with its own database, 100 riders, 300 orders in 2 minutes and 3% of offers ignored. "Drops" cuts every rider's connection every 10 to 30 seconds. "Seen" is the time from the offer's creation in PostgreSQL to the rider's app handling it.

**API and worker limited to 0.08 cores together, about what the free plan gives; round 1 / round 2**

| | Old, polling | Old, stream | New, polling | New, stream | New, stream with drops |
|---|---|---|---|---|---|
| READY to accepted, P50 | 586 / 586 ms | 37 / 37 ms | 575 / 589 ms | 37 / 38 ms | 39 / 45 ms |
| P95 | 1.20 / 1.19 s | 0.12 / 0.10 s | 1.20 / 1.19 s | 0.12 / 30.1 s | 0.25 / 0.39 s |
| P99 | 31.0 / 30.9 s | 30.4 / 30.2 s | 30.6 / 30.9 s | 30.5 / 30.6 s | 30.3 / 30.4 s |
| Seen, P50 | 495 / 513 ms | 7 / 8 ms | 422 / 550 ms | 7 / 7 ms | 10 / 14 ms |
| Seen, P95 | 596 / 592 ms | 43 / 44 ms | 594 / 595 ms | 43 / 44 ms | 103 / 273 ms |
| Seen, maximum | 1.18 / 1.18 s | 50 / 115 ms | 1.19 / 0.96 s | 50 / 52 ms | 461 / 495 ms |
| Requests per second | 231 / 232 | 36 / 33 | 233 / 232 | 35 / 35 | 52 / 53 |
| CPU, cores | 0.083 / 0.077 | 0.032 / 0.038 | 0.081 / 0.097 | 0.033 / 0.036 | 0.049 / 0.051 |
| API peak memory | 37 / 37 MB | 39 / 39 MB | 38 / 37 MB | 38 / 37 MB | 37 / 39 MB |
| Database queries | 53,771 / 52,549 | 24,356 / 24,551 | 50,427 / 53,924 | 23,197 / 23,411 | 26,579 / 26,522 |
| of these, reading offers | 31,047 / 29,825 | 1,604 / 1,777 | 27,812 / 31,194 | 424 / 414 | 3,859 / 3,750 |
| Assigned (of 300) | 300 / 300 | 300 / 300 | 300 / 300 | 300 / 300 | 300 / 300 |
| Delivered | 300 / 300 | 300 / 300 | 300 / 299 | 300 / 300 | 300 / 300 |
| Offers ignored, all late accepts refused | 9 / 7 | 10 / 7 | 7 / 8 | 9 / 17 | 7 / 10 |

**No CPU limit, one round**

| | Old, polling | Old, stream | New, polling | New, stream | New, stream with drops |
|---|---|---|---|---|---|
| READY to accepted, P50 / P95 | 300 / 513 ms | 29 / 85 ms | 280 / 537 ms | 25 / 94 ms | 38 / 385 ms |
| Seen, P50 / P95 | 273 / 471 ms | 6 / 43 ms | 236 / 471 ms | 5 / 43 ms | 14 / 121 ms |
| Requests per second | 236 | 33 | 232 | 36 | 53 |
| CPU, cores | 0.139 | 0.029 | 0.145 | 0.028 | 0.044 |
| API peak memory | 27 MB | 33 MB | 28 MB | 32 MB | 32 MB |
| Database queries, reading offers | 51,809, 29,183 | 24,495, 1,710 | 60,204, 37,295 | 23,048, 427 | 26,587, 3,762 |

In all 15 runs there were 0 API errors, 0 duplicate assignments, 0 capacity violations, 0 overdue jobs, and no offer that its rider never saw.

**Reconnecting.** In the three runs with drops, 2,052 connections were cut and 2,023 were opened again. No attempt failed; the other 29 had not come back when the run ended or were cut again while connecting.

**Lost notifications.** Without drops, 931 of 933 offers were found by the notification and 2 by the 5-second read. Those two may have been a moment late rather than lost; both were seen within about 50 ms.

How to read this:

- **P99 did not improve.** An ignored offer holds its order for the required 30 seconds. In round 2 the new stream happened to have 17 ignored offers, more than 5% of orders, so its P95 is an ignored offer too.
- **The new stream is not faster than the old one.** It reads offers 73 to 77% less often, about 5% fewer queries in total. Its CPU use is not measurably different at 100 riders.
- **Streams use about 5 MB more memory** than polling without a CPU limit, and about the same with one.
- The delivered count of 299 is an order whose last request was cut off by the end of the simulation. It had been assigned.
- The simulated rider accepts at once. A person needs seconds, so people will not see 37 ms, only the earlier notification.

Repeat it against a running instance: `go run ./scripts/simulator.go -ignore 0.03`, with `-stream=false` for polling or `-drop 20s` for reconnects.

## Tests

`go test -race ./...`: 80 passed (the 64 existing ones, unchanged, and 16 new), 0 failed, no data race. `TestRealProvider` was skipped because it needs an AI key. The stream tests passed three more times.

| Case | Test |
|---|---|
| Offer arrives immediately | `TestOfferStreamPushesImmediately` |
| Disconnect and reconnect; accept afterwards | `TestOfferStreamReconnect` |
| Missed event | `TestOfferStreamFindsLostNotification`, `TestOfferStreamReconnect` |
| Offer expires while disconnected | `TestOfferExpiresWhileDisconnected` |
| Unauthorised riders and expired tokens | `TestOfferStreamAuthorization` |
| Many riders at once | `TestManyRidersStreamAtOnce` |
| Redis disconnects | `TestOfferStreamWithoutRedis` |
| Worker restarts | `TestOfferStreamAcrossWorkerRestart` |
| Duplicate notifications | `TestDuplicateOfferNotifications` |
| Several connections, clean-up, shutdown | `TestOfferStreamLimitPerRider`, `TestOfferStreamCleanupAndShutdown` |
| Shared queries, slow client, heartbeat, database outage | [`offers_test.go`](../internal/tracking/offers_test.go) |

## Remaining limitations

- **The live gain is smaller than on the laptop** (about 0.1 s against 7 ms), because every step crosses a network.
- **The gain needs clients to switch.** Apps that keep polling cost as much as before.
- **At most 400 streams were tested live**, 1,000 idle ones on the laptop. Each holds a connection and two goroutines.
- **An ignored offer still costs 30 seconds**, which is required.
- **While Redis is down, no new offers are made**, as before.
- **An answered or expired offer can stay in the list for up to 5 seconds.** Accepting it is refused.
- **The five-stream limit is per API process**, as is the rate limit.
- **Phones may suspend a background app** and its stream with it. That needs push notifications, which are not part of this project.
