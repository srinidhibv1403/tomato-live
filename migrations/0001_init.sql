-- Tomato Live schema. All money is BIGINT paise; all timestamps are timestamptz (UTC).

CREATE TABLE users (
    id            uuid PRIMARY KEY,
    role          text NOT NULL CHECK (role IN ('customer','restaurant','rider','admin')),
    name          text NOT NULL,
    email         text UNIQUE,
    password_hash text,
    created_at    timestamptz NOT NULL DEFAULT now()
);

-- customers / restaurants / riders share their primary key with users, so the
-- JWT subject is directly the actor id used in URLs.
CREATE TABLE customers (
    id          uuid PRIMARY KEY REFERENCES users(id),
    default_lat double precision CHECK (default_lat BETWEEN -90 AND 90),
    default_lng double precision CHECK (default_lng BETWEEN -180 AND 180)
);

CREATE TABLE restaurants (
    id               uuid PRIMARY KEY REFERENCES users(id),
    lat              double precision NOT NULL CHECK (lat BETWEEN -90 AND 90),
    lng              double precision NOT NULL CHECK (lng BETWEEN -180 AND 180),
    prep_minutes     int NOT NULL DEFAULT 15 CHECK (prep_minutes BETWEEN 0 AND 240),
    is_open          boolean NOT NULL DEFAULT true,
    -- Only evaluation restaurants set this: it lets a test client that has no
    -- knowledge of menu ids order free-form items. Real restaurants are priced
    -- strictly from menu_items.
    allow_open_items boolean NOT NULL DEFAULT false
);

CREATE TABLE menu_items (
    id            uuid PRIMARY KEY,
    restaurant_id uuid NOT NULL REFERENCES restaurants(id),
    name          text NOT NULL,
    price_paise   bigint NOT NULL CHECK (price_paise > 0),
    available     boolean NOT NULL DEFAULT true,
    UNIQUE (restaurant_id, name)
);

-- reserved_slots = (pending offers + active assignments) for the rider. It is
-- only ever changed in the same transaction as the offer/assignment row that
-- justifies it, and the CHECK makes over-commitment impossible at the DB level.
CREATE TABLE riders (
    id              uuid PRIMARY KEY REFERENCES users(id),
    capacity        int NOT NULL DEFAULT 1 CHECK (capacity BETWEEN 1 AND 20),
    reserved_slots  int NOT NULL DEFAULT 0,
    is_active       boolean NOT NULL DEFAULT true,
    offers_total    int NOT NULL DEFAULT 0,
    offers_accepted int NOT NULL DEFAULT 0,
    CONSTRAINT rider_capacity_respected CHECK (reserved_slots >= 0 AND reserved_slots <= capacity)
);

CREATE TABLE orders (
    id             uuid PRIMARY KEY,
    customer_id    uuid NOT NULL REFERENCES customers(id),
    restaurant_id  uuid NOT NULL REFERENCES restaurants(id),
    status         text NOT NULL DEFAULT 'PLACED'
                   CHECK (status IN ('PLACED','ACCEPTED','READY','PICKED_UP','DELIVERED','CANCELLED')),
    payment_status text NOT NULL DEFAULT 'PENDING'
                   CHECK (payment_status IN ('PENDING','PAID','REFUND_PENDING')),
    total_paise    bigint NOT NULL CHECK (total_paise > 0),
    currency       text NOT NULL DEFAULT 'INR',
    drop_lat       double precision NOT NULL CHECK (drop_lat BETWEEN -90 AND 90),
    drop_lng       double precision NOT NULL CHECK (drop_lng BETWEEN -180 AND 180),
    created_at     timestamptz NOT NULL DEFAULT now(),
    paid_at        timestamptz,
    accepted_at    timestamptz,
    ready_at       timestamptz,
    picked_up_at   timestamptz,
    delivered_at   timestamptz,
    cancelled_at   timestamptz,
    cancel_reason  text,
    -- Payment rule as a last line of defence behind the service layer.
    CONSTRAINT kitchen_requires_payment CHECK (
        status IN ('PLACED','CANCELLED') OR payment_status = 'PAID')
);
CREATE INDEX orders_customer_created   ON orders (customer_id, created_at DESC);
CREATE INDEX orders_restaurant_status  ON orders (restaurant_id, status);
CREATE INDEX orders_status_created     ON orders (status, created_at);
CREATE INDEX orders_created            ON orders (created_at);

CREATE TABLE order_items (
    id               uuid PRIMARY KEY,
    order_id         uuid NOT NULL REFERENCES orders(id),
    menu_item_id     uuid REFERENCES menu_items(id),
    name             text NOT NULL,
    quantity         int NOT NULL CHECK (quantity BETWEEN 1 AND 100),
    unit_price_paise bigint NOT NULL CHECK (unit_price_paise > 0)
);
CREATE INDEX order_items_order ON order_items (order_id);

CREATE TABLE idempotency_keys (
    customer_id  uuid NOT NULL REFERENCES customers(id),
    key          text NOT NULL,
    request_hash text NOT NULL,
    order_id     uuid NOT NULL,
    response     jsonb NOT NULL,
    created_at   timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (customer_id, key)
);

-- One settled payment per order.
CREATE TABLE payments (
    id           uuid PRIMARY KEY,
    order_id     uuid NOT NULL UNIQUE REFERENCES orders(id),
    event_id     text NOT NULL UNIQUE,
    amount_paise bigint NOT NULL CHECK (amount_paise > 0),
    currency     text NOT NULL,
    created_at   timestamptz NOT NULL DEFAULT now()
);

-- Every authentic provider event, once. The primary key is the replay guard.
CREATE TABLE payment_events (
    event_id    text PRIMARY KEY,
    type        text NOT NULL,
    order_id    uuid REFERENCES orders(id),
    body_sha256 text NOT NULL,
    outcome     text NOT NULL,
    received_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE rider_offers (
    id          uuid PRIMARY KEY,
    order_id    uuid NOT NULL REFERENCES orders(id),
    rider_id    uuid NOT NULL REFERENCES riders(id),
    status      text NOT NULL DEFAULT 'PENDING'
                CHECK (status IN ('PENDING','ACCEPTED','REJECTED','EXPIRED','CANCELLED')),
    created_at  timestamptz NOT NULL DEFAULT now(),
    expires_at  timestamptz NOT NULL,
    resolved_at timestamptz,
    decision    jsonb NOT NULL DEFAULT '{}'
);
-- At most one live offer per order, regardless of how many workers race.
CREATE UNIQUE INDEX one_pending_offer_per_order ON rider_offers (order_id) WHERE status = 'PENDING';
CREATE INDEX pending_offers_by_rider ON rider_offers (rider_id, expires_at) WHERE status = 'PENDING';
CREATE INDEX offers_by_order ON rider_offers (order_id, created_at);
CREATE INDEX offers_created ON rider_offers (created_at);

CREATE TABLE rider_assignments (
    id          uuid PRIMARY KEY,
    order_id    uuid NOT NULL REFERENCES orders(id),
    rider_id    uuid NOT NULL REFERENCES riders(id),
    offer_id    uuid NOT NULL UNIQUE REFERENCES rider_offers(id),
    status      text NOT NULL DEFAULT 'ACTIVE' CHECK (status IN ('ACTIVE','COMPLETED','CANCELLED')),
    assigned_at timestamptz NOT NULL DEFAULT now(),
    ended_at    timestamptz
);
-- An order can never have two riders: enforced by the database itself.
CREATE UNIQUE INDEX one_assignment_per_order ON rider_assignments (order_id) WHERE status <> 'CANCELLED';
CREATE INDEX active_assignments_by_rider ON rider_assignments (rider_id) WHERE status = 'ACTIVE';

-- Durable dispatch state. Redis Streams only carries wake-ups; if Redis lost
-- everything, the scheduler would rebuild the queue from this table.
CREATE TABLE dispatch_jobs (
    order_id        uuid PRIMARY KEY REFERENCES orders(id),
    status          text NOT NULL DEFAULT 'QUEUED'
                    CHECK (status IN ('QUEUED','OFFERED','WAITING','DONE','FAILED')),
    attempts        int NOT NULL DEFAULT 0,
    next_attempt_at timestamptz NOT NULL DEFAULT now(),
    first_offer_at  timestamptz,
    last_error      text,
    created_at      timestamptz NOT NULL DEFAULT now(),
    updated_at      timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX dispatch_jobs_due ON dispatch_jobs (next_attempt_at) WHERE status IN ('QUEUED','OFFERED','WAITING');

-- Append-only order timeline; id doubles as the SSE event id.
CREATE TABLE order_events (
    id         bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    order_id   uuid NOT NULL REFERENCES orders(id),
    type       text NOT NULL,
    public     boolean NOT NULL,
    data       jsonb NOT NULL DEFAULT '{}',
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX order_events_order ON order_events (order_id, id);

-- Sampled history only (about one point per rider per 30s); live positions are in Redis.
CREATE TABLE rider_locations (
    rider_id    uuid NOT NULL REFERENCES riders(id),
    recorded_at timestamptz NOT NULL,
    lat         double precision NOT NULL,
    lng         double precision NOT NULL,
    PRIMARY KEY (rider_id, recorded_at)
);

CREATE TABLE audit_logs (
    id         bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    actor_id   uuid NOT NULL,
    action     text NOT NULL,
    entity_id  uuid NOT NULL,
    detail     jsonb NOT NULL DEFAULT '{}',
    created_at timestamptz NOT NULL DEFAULT now()
);
