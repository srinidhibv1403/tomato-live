# Live load test results

Measured against the deployed service on 25 December 2026. Every number below was printed by [`scripts/simulator.go`](../scripts/simulator.go).

## Setup

| | |
|---|---|
| Target | https://tomato-live-onm0.onrender.com, commit `0416786` |
| Hosting | Render free plan, Singapore: one container running the API and one worker, free PostgreSQL 18, free Redis |
| Client | One laptop over the public internet, HTTPS |
| Load | 100 riders (capacity 2), 10 restaurants, 100 customers, 300 orders spread over 2 minutes |
| Riders | A ping every 5 s, moving towards their next stop; offers polled every 0.5 s and accepted automatically |
| Kitchens | 2 to 6 s between ACCEPTED and READY |
| Misbehaviour | About 3% of offers ignored, then accepted after expiry; about 10% of payments sent twice; about 10% of orders tracked by a stranger |

## Final run (10:44 to 10:47 UTC)

| Metric | Value |
|---|---|
| Orders created | 300 |
| Orders marked READY | 300 |
| Orders assigned | 300 |
| Orders unassigned | 0 |
| Orders delivered | 300 |
| Dispatch latency, average | 1.879s |
| Dispatch latency, P50 | 705ms |
| Dispatch latency, P95 | 2.998s |
| Dispatch latency, P99 | 31.088s |
| Dispatch latency, maximum | 1m3.712s |
| Orders that waited out an expired offer (30 s or more) | 8 |
| Offers received by riders | 309 |
| Offer acceptance rate | 97.09% (300 of 309) |
| Offers left to expire on purpose | 9 |
| Late accept attempts / wrongly accepted | 9 / 0 |
| In-time accepts refused | 0 |
| Duplicate assignments | 0 |
| Rider capacity violations | 0 |
| Payment replays / applied twice | 34 / 0 |
| Foreign tracking attempts / allowed | 34 / 0 |
| Server and client disagree on the rider | 0 |
| Location pings stored | 3500 |
| API error rate | 0.00% (0 of 39784) |
| Connections lost, request retried | 0 |
| Worker unavailable, health samples | 0 of 58 |
| Dispatch errors in the worker | 0 |
| Queue backlog, most overdue jobs / unacked messages | 0 / 5 |
| Dead letters | 0 |

**All correctness targets were met:** no double assignment, no capacity violation, no late accept that succeeded, no payment applied twice and no unauthorised tracking.

Latency is measured on the server from READY to accepted, so it includes the rider's polling interval and the network. The values of 30 s and more belong to the offers that were ignored on purpose: an ignored offer costs its full 30-second lifetime. The one order above 60 s was ignored by two riders in a row.

## Earlier runs of the same version

| | Offers ignored | Assigned | P50 | P95 | P99 | Maximum | Correctness violations |
|---|---|---|---|---|---|---|---|
| 10:36 UTC | 15 | 300 / 300 | 0.80 s | 4.99 s | 32.1 s | 33.3 s | 0 |
| 10:39 UTC | 0 | 298 / 300 | 0.62 s | 1.80 s | 2.91 s | 4.20 s | 0 |

**The incomplete run at 10:39.** One network connection between the laptop and Render was reset. The simulator then shared one HTTP/2 connection between all its devices and did not retry, so requests were lost; three orders were never reported READY and two of those were never dispatched. The server had not restarted, returned no 5xx and logged no error. The simulator now uses separate connections and retries when a connection fails, checking whether the first attempt had counted. No connection was lost in the final run, so the retry path was tested locally instead, by killing the API in the middle of a run: 441 requests were retried and 300 of 300 orders were delivered.

## Bottlenecks and recommendations

- **Ignored offers dominate the tail.** A shorter `OFFER_TTL` would reduce it, but 30 seconds is a requirement.
- **Shared free CPU.** The same load on a laptop has a P50 of about 0.3 s. Part of the difference is network distance; the split was not measured.
- **The free web service sleeps when idle**, so the first request after a pause is slow. Open `/readyz` a minute before a demonstration, or use a paid instance.
- **One container runs both processes.** On a paid plan, run the worker as its own service.
- **The free database expires on 24 January 2027.**

## Repeat it

```bash
PAYMENT_WEBHOOK_SECRET=… go run ./scripts/simulator.go -url https://tomato-live-onm0.onrender.com -ignore 0.03 -settle 110s
```
