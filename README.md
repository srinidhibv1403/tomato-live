# Tomato Live

Backend for food-delivery dispatch and live order tracking: restaurants mark orders READY, the nearest eligible rider gets a 30-second offer, and the customer watches the delivery in real time.

Go, PostgreSQL, Redis. One codebase, two processes (API and worker).

- **Interactive API docs:** `/docs` on any running instance
- **Live load test:** [docs/LIVE_LOAD_TEST_RESULTS.md](docs/LIVE_LOAD_TEST_RESULTS.md)
- **Architecture and failure behaviour:** [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)
- **Design walkthrough:** [docs/WALKTHROUGH.md](docs/WALKTHROUGH.md)

## The problem

A city places 50,000 orders a day. When food is ready, a nearby rider must hear about it within seconds, and the following must hold under concurrency, retries and crashes:

| Guarantee | Enforced by |
|---|---|
| An order never has two riders | Order row lock, plus a partial unique index on `rider_assignments` |
| A rider never exceeds capacity | Conditional `UPDATE`, plus a `CHECK` constraint on `riders` |
| An expired offer is never accepted | Expiry compared with the database clock *after* the row locks are held |
| A payment event is applied once | `payment_events` primary key, written in the same transaction as the order |
| A retry never duplicates an order | `(customer_id, key)` primary key on `idempotency_keys` |
| READY orders survive crashes | A durable `dispatch_jobs` row; Redis carries only wake-ups |

## Architecture

```mermaid
flowchart LR
  C[Customer] & R[Restaurant] & D[Rider app] & P[Payment provider] --> API
  subgraph Processes
    API[API<br/>HTTP + SSE]
    W[Worker<br/>dispatch, expiry, recovery]
  end
  API -->|transactions| PG[(PostgreSQL<br/>source of truth)]
  W -->|transactions| PG
  API -->|ping: GEO + 60s heartbeat| RD[(Redis)]
  API -->|READY wake-up| RD
  RD -->|Streams consumer group| W
  W -->|GEO candidates| RD
  RD -->|Pub/Sub| API
  API -.->|optional| LLM[LLM provider]
```

Redis proposes, PostgreSQL decides. Everything in Redis (positions, wake-ups, notifications) can be lost and rebuilt; every decision is a PostgreSQL transaction.

| Path | Contents |
|---|---|
| `cmd/api`, `cmd/worker` | The two executables |
| `internal/domain` | State machine, money, geometry, errors; no I/O |
| `internal/orders` | Order creation, idempotency, transitions |
| `internal/payments` | Webhook verification and settlement |
| `internal/riders` | Locations (Redis), capacity and offers (PostgreSQL) |
| `internal/dispatch` | Queue, scoring, dispatch engine, worker loops |
| `internal/tracking` | SSE hub, event stream, ETA |
| `internal/support` | AI support: tools, providers, rule-based fallback |
| `internal/analytics` | Metrics, delay classification, integrity audit |
| `internal/httpapi` | Routing, authentication, rate limits, handlers |
| `migrations` | SQL schema, embedded in the binaries |
| `tests` | Integration, concurrency and benchmark suites |
| `scripts/simulator.go` | End-to-end load simulator |

## Run it

With Docker:

```bash
docker compose up --build -d
open http://localhost:8080/docs
PAYMENT_WEBHOOK_SECRET=local-webhook-secret go run ./scripts/simulator.go -riders 20 -orders 40 -duration 20s   # optional demo load
```

Without Docker you need Go 1.27+, PostgreSQL 17 and Redis 7+:

```bash
cp .env.example .env            # then set JWT_SECRET, for example: openssl rand -hex 32
set -a; . ./.env; set +a
go run ./cmd/api                # terminal 1
go run ./cmd/worker             # terminal 2 (load .env there too)
```

**Migrations** run automatically when either process starts, under an advisory lock so that simultaneous starts are safe. To change the schema, add `migrations/0002_*.sql`.

### Configuration

| Variable | Default | Meaning |
|---|---|---|
| `DATABASE_URL`, `REDIS_URL` | required | Use a direct PostgreSQL URL, not a transaction-mode pooler |
| `JWT_SECRET` | required | At least 32 characters |
| `PAYMENT_WEBHOOK_SECRET` | required | HMAC key for webhooks |
| `ENABLE_EVAL_HOOKS` | `false` | Serves `POST /api/eval/actors`, which hands out tokens without a login |
| `ENABLE_MOCK_PAYMENTS` | `false` | Serves the mock payment provider |
| `ADMIN_EMAIL`, `ADMIN_PASSWORD` | none | Creates the admin account on first start |
| `LLM_PROVIDER` | `none` | `anthropic`, `openai` (any compatible endpoint) or `none` |
| `LLM_API_KEY`, `LLM_MODEL` | none | Required with a provider. Take the model id from the provider's current documentation |
| `LLM_BASE_URL` | the provider's | For compatible endpoints. In the container, the `LLM_*` settings may also come from a secret file, `/etc/secrets/.env` |
| `LLM_TIMEOUT` | `20s` | For the whole answer, tool calls included |
| `OFFER_TTL`, `RIDER_HEARTBEAT_TTL` | `30s`, `60s` | Offer lifetime; silence before a rider is offline |
| `RIDER_SILENT_AFTER` | `15s` | Riders quiet for longer are offered orders only if nobody else is available |
| `DISPATCH_RADIUS_KM`, `DISPATCH_MAX_RADIUS_KM` | `5`, `15` | The search widens on every fruitless attempt |
| `DISPATCH_WORKERS`, `DB_MAX_CONNS` | `8`, `20` | Concurrency and connection limits per process |
| `REDIS_POOL_SIZE` | `10` | Redis connections of the API, plus one for live tracking. The worker uses `DISPATCH_WORKERS` + 4. Both together, doubled for the overlap during a deploy, must fit the Redis plan (50 on Render's free plan) |
| `DISPATCH_STRATEGY` | `nearest` | `nearest` or `scored` |
| `SCORE_WEIGHT_*`, `SCORE_BATCH_BONUS`, `DISPATCH_BATCHING` | see `config.go` | Used by `scored` |
| `AVG_SPEED_KMH` | `20` | Used for ETAs |
| `RATE_LIMIT_RPS`, `RATE_LIMIT_BURST` | `50`, `200` | Per user, or per IP when anonymous |
| `CLIENT_IP_HEADER` | none | Set only behind a proxy that overwrites this header |

## Using the API

Send `Authorization: Bearer <jwt>`. Tokens come from `/api/auth/register`, `/api/auth/login` or, on evaluation deployments, `/api/eval/actors`. The token's subject is the actor's id, so riders use their own id in `/api/riders/:id/...`.

| Method and path | Who | Purpose |
|---|---|---|
| `POST /api/orders` | customer | Place an order (needs `Idempotency-Key`) |
| `GET /api/orders`, `GET /api/orders/:id` | participants, admin | Read orders |
| `POST /api/orders/:id/status` | depends on the transition | `PLACED → ACCEPTED → READY → PICKED_UP → DELIVERED`, or `CANCELLED` |
| `GET /api/orders/:id/track` | participants, admin | Live tracking over SSE |
| `POST /api/riders/:id/location` | rider | Position and heartbeat |
| `GET /api/riders/:id/offers` (`/stream`) | rider | Pending offers. Use the stream; poll while it is down |
| `POST /api/riders/:id/offers/:offerId/accept` (`/reject`) | rider | Answer an offer |
| `POST /api/payments/webhook` | signed | Payment events |
| `POST /api/support/ask` | participants, admin | Ask about an order |
| `GET /api/admin/analytics/{overview,dispatch,delays}` | admin | Operational metrics |
| `GET /api/admin/integrity` | admin | Recounts every invariant from source rows |
| `GET /api/admin/orders/:id/dispatch` | admin | Why each rider was chosen |
| `POST /api/admin/orders/:id/redispatch` | admin | Retry a dispatch that was given up |
| `POST /api/eval/actors` | evaluation only | Create test riders, restaurants and customers |

Errors always look like this:

```json
{"error": {"code": "ORDER_ALREADY_ASSIGNED", "message": "This order has already been assigned.", "request_id": "…"}}
```

### A complete order

Needs `jq` and `openssl`, and a server with evaluation hooks on (Docker Compose turns them on).

```bash
URL=http://localhost:8080
PAYMENT_WEBHOOK_SECRET=local-webhook-secret   # the Docker Compose default
A=$(curl -s $URL/api/eval/actors -d '{"riders":5,"restaurants":1,"customers":1,"near":{"lat":12.9716,"lng":77.5946},"rider_capacity":2}')
REST=$(jq -r '.restaurants[0].id' <<<$A); RT=$(jq -r '.restaurants[0].token' <<<$A); CT=$(jq -r '.customers[0].token' <<<$A)

# 1. The customer orders
ORDER=$(curl -s $URL/api/orders -H "Authorization: Bearer $CT" -H 'Idempotency-Key: demo-1' \
  -d "{\"restaurant_id\":\"$REST\",\"items\":[{\"name\":\"Dosa\",\"quantity\":2,\"price\":250}]}" | jq -r .id)

# 2. The provider confirms payment with a signed webhook
BODY="{\"id\":\"evt-$ORDER\",\"type\":\"payment.succeeded\",\"data\":{\"order_id\":\"$ORDER\",\"amount\":500}}"
TS=$(date +%s)
SIG=$(printf '%s.%s' "$TS" "$BODY" | openssl dgst -sha256 -hmac "$PAYMENT_WEBHOOK_SECRET" | sed 's/.*= //')
curl -s $URL/api/payments/webhook -H "X-Signature: t=$TS,v1=$SIG" -d "$BODY"

# 3. The kitchen accepts, then finishes; READY triggers dispatch
for S in ACCEPTED READY; do curl -s $URL/api/orders/$ORDER/status -H "Authorization: Bearer $RT" -d "{\"status\":\"$S\"}" | jq -c '{id,status,total}'; done

# 4. The customer watches (press Ctrl-C to stop)
curl -N $URL/api/orders/$ORDER/track -H "Authorization: Bearer $CT"
```

**Webhook signing.** `X-Signature: t=<unix seconds>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>`. The signature covers the exact bytes sent, and timestamps more than five minutes off are rejected.

**Tracking from a browser.** `EventSource` cannot set headers, so this endpoint also takes the token as a query parameter:

```js
const es = new EventSource(`/api/orders/${id}/track?access_token=${token}`);
for (const type of ["status", "delivery", "location", "eta"])
  es.addEventListener(type, e => render(JSON.parse(e.data)));
es.addEventListener("end", () => es.close());
```

Each of those events is a full snapshot (status, rider location, ETA). After a disconnect the browser sends `Last-Event-ID` and receives the durable events it missed.

**Offers for a rider's app.** Listen to `/api/riders/:id/offers/stream` in the same way. Each `offers` event is the complete list of live offers, sent on connecting and whenever it changes, so a reconnecting rider misses nothing. Polling `/api/riders/:id/offers` keeps working and is the fallback. Details and measurements: [docs/SSE_DISPATCH_OPTIMIZATION.md](docs/SSE_DISPATCH_OPTIMIZATION.md).

## How dispatch works

```mermaid
sequenceDiagram
  participant K as Restaurant
  participant A as API
  participant P as PostgreSQL
  participant R as Redis
  participant W as Worker
  participant D as Rider
  K->>A: status READY
  A->>P: order READY + dispatch_jobs row (one transaction)
  A->>R: XADD wake-up
  A-->>K: 200
  R->>W: XREADGROUP
  W->>R: GEOSEARCH nearby riders with a live heartbeat
  W->>P: lock order, reserve one slot, insert offer (30 s)
  W->>R: XACK, then notify the rider
  alt accepted in time
    D->>A: accept
    A->>P: lock order, check expiry, insert assignment
  else 30 s pass, or the rider rejects
    W->>P: expire offer, release slot
    W->>P: offer to the next rider
  end
```

No goroutine waits 30 seconds. An offer's expiry is stored as `dispatch_jobs.next_attempt_at`; every 500 ms a scheduler re-queues whatever is due. That one indexed query drives expiry, retries (1, 2, 4, then every 5 seconds) and recovery from lost messages.

**Choosing a rider.** Riders who are offline, full, or have already declined or missed this order are excluded. Among the rest **the geographically nearest wins**; equal distances are decided by rider id, so the choice is deterministic. Riders silent for more than 15 seconds (about three missed pings) have a stale position, so they are considered only when no responsive rider is available. Every decision is stored with all candidates and the reason each was or was not chosen; `GET /api/admin/orders/:id/dispatch` returns it.

**Optional scoring.** `DISPATCH_STRATEGY=scored` ranks by a weighted score instead, lowest first. It can prefer a slightly farther rider, so it is off by default:

```
score = 0.80 · distance/3km + 0.10 · eta/10min + 0.04 · slots used/capacity
      + 0.02 · heartbeat age/60s + 0.02 · (1 − acceptance rate) − 0.10 if batchable
```

A trip is batchable if both pickups are within 500 m and serving both drop-offs adds at most 35% to the longer trip.

**Capacity.** `riders.reserved_slots` counts pending offers plus active assignments. Offering takes a slot, accepting carries it over, and expiry, rejection, cancellation or delivery releases it. The release happens only in the statement that moves the offer or assignment out of its live state, so it cannot run twice.

**Crashes.** Messages are acknowledged after the transaction commits. Redis Streams delivers at least once, so processing is idempotent. A dead worker's messages are reclaimed after 15 seconds, and a message that fails five times goes to a dead-letter stream.

## ETA

Remaining preparation + rider to restaurant + restaurant to customer, from straight-line distance × 1.3 at an average speed, scaled by the restaurant's recent delivery times once there are at least five. Every ETA is labelled as an estimate; there is no live traffic source and no road routing. `rider_position` says how good the position behind it is: `live`, `last_known` (no ping for 15 s), `unavailable` (offline, so a typical distance is used) or `no_rider`.

## AI support

`POST /api/support/ask` authorises the caller for one order, then lets the model call read-only tools:

| Question | Tool |
|---|---|
| Order | `get_order_status`, `get_order_details`, `get_order_timeline` |
| Tracking | `get_rider_location` |
| Payment | `get_payment_status` |
| Restaurant | `get_restaurant_status` |
| Delivery estimate | `calculate_delivery_eta` |
| Lateness | `classify_delay_reason` |

The model phrases facts; it does not supply them:

- Each tool call must name exactly the authorised order, and ownership is checked again inside the tool. Any other id, extra field or unknown tool is refused. There is no SQL or general-purpose tool.
- An answer is discarded if no tool was called, if it contains a number that no tool returned, if it names a wrong status code, or if it makes a claim about delivery, cancellation, pickup, assignment, payment, refunds or traffic that contradicts the records. This check is mechanical and does not catch every possible misstatement in prose, so `facts` and `delay` are always returned next to the answer, straight from the database.
- If the model is unavailable, too slow, returns something invalid or is discarded, a rule-based answer is built from the same facts. `source` says which one replied: `llm` comes with `model`, `rules` with `fallback_reason` (`not_configured`, `timeout`, `provider_error` or `ungrounded_answer`).
- One question may use at most five model rounds and twelve tool calls, with one retry per request, within `LLM_TIMEOUT`.

Delay reasons come from comparing recorded timestamps with each stage's normal duration. `TRAFFIC_DELAY` exists in the contract but is never returned, because nothing here measures traffic.

## Tests and load

```bash
export TEST_DATABASE_URL='postgres://tomato:tomato@localhost:5432/tomato?sslmode=disable'
export TEST_REDIS_URL='redis://localhost:6379/1'
go test -race ./...
go test ./tests -run xxx -bench .
PAYMENT_WEBHOOK_SECRET=local-webhook-secret go run ./scripts/simulator.go   # 100 riders, 300 orders, 2 minutes
```

`LLM_PROVIDER=… LLM_API_KEY=… go test ./tests -run TestRealProvider -v` checks a real model.

Outside CI the integration tests are skipped if those variables are not set. Each test uses its own schema and key prefix.

### Measured results

The run against the deployed service is in [docs/LIVE_LOAD_TEST_RESULTS.md](docs/LIVE_LOAD_TEST_RESULTS.md). The figures below are all from one development laptop (Intel i7-13620H, Windows, everything local). They show correctness under load and relative cost, not production capacity.

| Simulator run | Assigned | Duplicate assignments | Capacity violations | READY to accepted, P50 / P95 |
|---|---|---|---|---|
| 100 riders, 300 orders in 2 min, 5% of offers ignored, another run's riders just gone silent (scored strategy) | 300 / 300 | 0 | 0 | 0.28 s / 30.5 s |
| 300 orders in 25 s, worker killed mid-run and restarted 6 s later | 300 / 300 | 0 | 0 | 0.35 s / 5.5 s |
| 1,000 riders, 3,000 orders in 60 s | 3,000 / 3,000 | 0 | 0 | 0.28 s / 0.49 s |

These times include the simulated rider's reaction time (it polled every 0.5 s; the simulator now uses the stream unless given `-stream=false`). The 30.5 s in the first row is the offer lifetime: those orders were first offered to a rider who never answered.

| Benchmark | Per operation |
|---|---|
| Store one location ping (Redis) | 0.12 ms |
| The same ping over HTTP, with JWT | 0.14 ms, about 8,000 requests/s |
| One dispatch decision among 100 riders, committed and explained | 4.6 ms |

The benchmark figures are wall time divided by operations. Location pings run in parallel, dispatch decisions one after another.

## Deployment

[`render.yaml`](render.yaml) is a Render blueprint: *New → Blueprint*, choose this repository, enter `PAYMENT_WEBHOOK_SECRET` when asked, apply. It creates PostgreSQL, Redis and the service, and generates the other secrets. On the free plan the API and the worker are two processes in one container (`PROCESS=all`), because Render has no free background workers; on a paid plan run them as separate services. Free services sleep when idle, free databases expire, and free Redis is not persisted. Losing Redis is recoverable by design, but use paid plans for anything that must last.

`/healthz` says the process is up, `/readyz` that PostgreSQL and Redis answer, and `/workerz` that a worker is alive, with its last processing time, backlog and dead letters.

Any host that runs containers works: start the image with `PROCESS=api` and `PROCESS=worker`, and give both the same environment.

## Known limitations

- Redis is a single node. The Lua scripts touch several keys, so Redis Cluster would need hash tags per city.
- Rate limits are per API instance.
- ETAs use straight-line distance, not a road network.
- Refunds are flagged (`REFUND_PENDING`) but not sent to a provider.
- JWTs cannot be revoked before they expire.
- Evaluation restaurants (`allow_open_items`) accept free-form items with client prices, because test clients cannot know menu ids. Real restaurants are priced only from their menu.
- `/metrics` is public; restrict it at the proxy in production.

## Trade-offs

| Decision | Gained | Given up |
|---|---|---|
| Modular monolith | One schema, local transactions, simple deployment | Independent scaling of modules |
| Reserve capacity when offering | A rider can always honour an offer | A slot is held for up to 30 s |
| Locks and constraints, not Redis locks | Correct even if a process pauses or Redis fails | A few row locks per order |
| One offer at a time | No accept race, fair to the nearest rider | An ignored offer costs 30 s |
| SSE, not WebSockets | Plain HTTP with built-in reconnection | One direction only |

## License

[MIT](LICENSE)
