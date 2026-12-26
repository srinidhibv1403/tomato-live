# Live load test results

Measured against the deployed service on 25 December 2026. Every number below was printed by [`scripts/simulator.go`](../scripts/simulator.go).

## Setup

| | |
|---|---|
| Target | https://tomato-live-onm0.onrender.com, several commits, listed below; the latest in detail here is `32dacba`; for `2f96aa9` see [SSE_DISPATCH_OPTIMIZATION.md](SSE_DISPATCH_OPTIMIZATION.md#live-results-on-render) |
| Hosting | Render free plan, Singapore: one container running the API and one worker, free PostgreSQL 18, free Redis |
| Client | One laptop over the public internet, HTTPS |
| Load | 100 riders (capacity 2), 10 restaurants, 100 customers, 300 orders spread over 2 minutes |
| Riders | A ping every 5 s, moving towards their next stop; offers polled every 0.5 s and accepted automatically |
| Kitchens | 2 to 6 s between ACCEPTED and READY |
| Misbehaviour | About 3% of offers ignored, then accepted after expiry; about 10% of payments sent twice; about 10% of orders tracked by a stranger |

## Run of `bbd70a6` (13:02 to 13:05 UTC)

| Metric | Value |
|---|---|
| Orders created | 300 |
| Orders marked READY | 300 |
| Orders assigned | 300 |
| Orders unassigned | 0 |
| Orders delivered | 300 |
| Dispatch latency, average | 2.059s |
| Dispatch latency, P50 | 1.4s |
| Dispatch latency, P95 | 3.522s |
| Dispatch latency, P99 | 31.8s |
| Dispatch latency, maximum | 32.269s |
| Orders that waited out an expired offer (30 s or more) | 5 |
| Offers received by riders | 305 |
| Offer acceptance rate | 98.36% (300 of 305) |
| Offers left to expire on purpose | 5 |
| Late accept attempts / wrongly accepted | 5 / 0 |
| In-time accepts refused | 0 |
| Accepts whose answer was lost with the connection | 0 |
| Duplicate assignments | 0 |
| Rider capacity violations | 0 |
| Payment replays / applied twice | 23 / 0 |
| Foreign tracking attempts / allowed | 23 / 0 |
| Server and client disagree on the rider | 0 |
| Location pings stored | 2900 |
| API error rate | 0.00% (0 of 32574) |
| Connections lost, request retried | 0 |
| Worker unavailable, health samples | 0 of 49 |
| Dispatch errors in the worker | 0 |
| Queue backlog, most overdue jobs / unacked messages | 0 / 7 |
| Dead letters | 0 |

**All correctness targets were met:** no double assignment, no capacity violation, no late accept that succeeded, no payment applied twice and no unauthorised tracking.

Latency is measured on the server from READY to accepted, so it includes the rider's polling interval and the network. The values of 30 s and more belong to the offers that were ignored on purpose: an ignored offer costs its full 30-second lifetime.

## All runs, before and after the dispatch observability change

| UTC | Commit | Offers ignored | Assigned | P50 | P95 | P99 | Maximum | API errors | Correctness violations |
|---|---|---|---|---|---|---|---|---|---|
| 10:36 | `0416786` | 15 | 300 / 300 | 0.80 s | 4.99 s | 32.1 s | 33.3 s | 0 | 0 |
| 10:39 | `0416786` | 0 | 298 / 300 | 0.62 s | 1.80 s | 2.91 s | 4.20 s | connection lost | 0 |
| 10:44 | `0416786` | 9 | 300 / 300 | 0.71 s | 3.00 s | 31.1 s | 63.7 s | 0 of 39,784 | 0 |
| 11:50 | `a6c4b29` | 5 | 300 / 300 | 1.40 s | 3.71 s | 31.5 s | 35.9 s | 0 of 34,052 | 0 |
| 11:56 | `a6c4b29` | 0 | 289 / 300 | 0.87 s | 2.78 s | 52.4 s | 53.0 s | 435 of 38,687, connection lost | 0, see below |
| 12:09 | `babf67d` | 0 | 300 / 300 | 1.40 s | 4.40 s | 6.00 s | 6.84 s | 0 of 30,791 | 0 |
| 12:14 | `babf67d` | 9 | 300 / 300 | 0.80 s | 3.30 s | 32.4 s | 36.7 s | 0 of 32,131 | 0 |
| 12:52 | `bc60e0d` | 19 | 300 / 300 | 1.60 s | 30.7 s | 33.2 s | 66.6 s | 0 of 38,117 | 0 |
| 13:02 | `bbd70a6` | 5 | 300 / 300 | 1.40 s | 3.52 s | 31.8 s | 32.3 s | 0 of 32,574 | 0 |
| 13:30 | `d414d68` | 3% | 300 / 300 | 1.03 s | 4.10 s | 32.7 s | not kept | 0 of 35,598 | 0 |
| 16:07 | `d414d68` | 8 | 300 / 300 | 1.49 s | 4.20 s | 31.7 s | 32.9 s | 0 of 36,967 | 0 |
| 16:17 | `32dacba` | 11 | 300 / 300 | 0.58 s | 3.30 s | 31.3 s | 33.0 s | 0 of 38,262 | 0 |
| 16:21 | `32dacba` | 7 | 300 / 300 | 0.50 s | 1.61 s | 30.7 s | 31.0 s | 0 of 39,037 | 0 |
| 26 Dec 14:24 | `32dacba` | 9 | 300 / 300 | 0.59 s | 2.70 s | 32.7 s | 33.7 s | 0 of 36,882 | 0 |
| 26 Dec 14:37 | `2f96aa9`, polling | 8 | 300 / 300 | 0.60 s | 1.90 s | 31.2 s | 31.7 s | 0 of 33,214 | 0 |
| 26 Dec 14:32 | `2f96aa9`, streams | 11 | 300 / 300 | 0.15 s | 0.60 s | 30.6 s | 30.9 s | 0 of 5,769 | 0 |
| 26 Dec 14:41 | `2f96aa9`, streams | 5 | 300 / 300 | 0.14 s | 0.50 s | 30.6 s | 30.9 s | 0 of 5,758 | 0 |

**The observability change did not improve latency, and latency varies between runs of the same code.** The median was 0.62 to 0.80 s before the change and 0.80 to 1.60 s after it, until `32dacba` (see "Fewer round trips"). At 12:52 more than 5% of the orders met an ignored offer, so P95 itself is an ignored offer. Without ignored offers, P95 was 1.80 s before and 4.40 s after, from one run each. What was measured about the cause:

- On a laptop, both versions have a P50 of 0.25 to 0.28 s and a P95 of 0.48 to 0.50 s at the same load.
- Recording every decision and its reasons adds about 7% to the time spent in PostgreSQL and about 5% to the data written.
- In the slower live runs every write was slower, including the payment webhook, whose code did not change: a median of about 500 ms, against 17 and 89 ms in two earlier runs. Reads stayed at 1 ms.

**The cause is the CPU quota of the free container.** During a later live run the API used a steady 0.13 cores, about the whole free allowance (nominally 0.1), and the worker shares it. A process over its quota is paused, so a request with many round trips is paused several times, while a single quick read usually is not. On a laptop with the same limit (0.08 cores), the version before the change and the one after it were both slow and close to each other; see below. An earlier edition of this page suspected the database, which was wrong: its statements average under 0.6 ms.

## Fewer round trips (`32dacba`)

Dispatch, accept and status changes now send several statements per round trip, in the same transactions and with the same locks. Successful offer polls and location pings are no longer logged one by one.

**Live:** the median went from 1.03 and 1.49 s (two runs of `d414d68`) to 0.58 and 0.50 s (two runs of `32dacba`), and P95 from 4.10 and 4.20 s to 3.30 and 1.61 s. P99 did not change: it is the 30 seconds of an ignored offer. The API still uses about 0.12 cores, so the CPU quota is still the limit. Two runs each show the direction, not an exact percentage.

**Local:** same load as above (100 riders, 300 orders, 2 minutes, 3% ignored). All three versions ran at the same time, each limited to 0.08 cores for the API and worker together:

| Version | Assigned | Delivered | P50 | P95 | P99 | API errors | Violations |
|---|---|---|---|---|---|---|---|
| `8e6f80f`, before | 300 | 299 | 1.77 s | 4.15 s | 32.7 s | 0 of 31,016 | 0 |
| `d414d68`, after | 300 | 300 | 1.80 s | 5.93 s | 33.9 s | 13 of 34,096 | 0 |
| Fewer round trips | 300 | 300 | 0.62 s | 3.55 s | 4.15 s | 3 of 30,969 | 0 |

P99 depends on how many offers happen to be ignored, which is random, so it is not a fair comparison. The errors are `503 LOCATION_UNAVAILABLE`, sent when Redis is not reached within two seconds.

With a network delay of 10 ms per round trip and no CPU limit, the median READY request went from 117 to 69 ms, a dispatch from 210 to 106 ms and an accept from 150 to 70 ms.

**Found while testing: too many Redis connections.** One deploy failed and the next waited 11 minutes because the new instance could not reach Redis. Each process could open more than 38 connections, and the free plan allows 50 in total, shared by the old and the new instance during a deploy. With the same limit on a laptop, one instance held 49 connections and a second one got connection errors. Both processes are now capped: 23 connections per instance. The live latency did not change with this fix.

**The run at 11:56.** The laptop lost its network, and 1,996 requests had to be retried. Eleven orders were never reported READY; all 289 that were READY were assigned. The simulator also reported two orders whose rider had not been told "accepted". For one, the server log shows that the accept was answered with 200 and the reply was lost on the way. For the other, no log line was found, so the same explanation is likely but not confirmed. The simulator now counts accepts whose reply was lost separately, and still fails if any other rider holds the order.

**The incomplete run at 10:39.** One network connection between the laptop and Render was reset. The simulator then shared one HTTP/2 connection between all its devices and did not retry, so requests were lost; three orders were never reported READY and two of those were never dispatched. The server had not restarted, returned no 5xx and logged no error. The simulator now uses separate connections and retries when a connection fails, checking whether the first attempt had counted. No connection was lost in the 10:44 run, so the retry path was tested locally instead, by killing the API in the middle of a run: 441 requests were retried and 300 of 300 orders were delivered.

## Bottlenecks and recommendations

- **Ignored offers dominate the tail.** A shorter `OFFER_TTL` would reduce it, but 30 seconds is a requirement.
- **The free CPU quota is the limit.** The same load without a CPU limit has a P50 of about 0.3 s. Most of the CPU goes to riders polling for offers twice a second; with the stream `/api/riders/{id}/offers/stream` instead, the API used 0.045 cores live.
- **The free web service sleeps when idle**, so the first request after a pause is slow. Open `/readyz` a minute before a demonstration, or use a paid instance.
- **One container runs both processes.** On a paid plan, run the worker as its own service.
- **The free database expires on 24 January 2027.**

## Repeat it

The runs above polled for offers. The simulator now uses the offer stream by default, hence `-stream=false`.

```bash
PAYMENT_WEBHOOK_SECRET=… go run ./scripts/simulator.go -url https://tomato-live-onm0.onrender.com -ignore 0.03 -settle 110s -stream=false
```
