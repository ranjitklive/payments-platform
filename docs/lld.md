# Low-Level Design (LLD) — Payments Platform

> Companion to the [High-Level Design](hld.md). References use `path:line`.

---

## 1. Module map

```
payments-platform/
├── pkg/
│   ├── env/env.go            Get(k, def) — env var helper
│   ├── model/model.go        Payment, LedgerEntry, request types, status consts
│   ├── events/events.go      Topic names + PaymentEvent payload
│   ├── rpc/rpc.go            JSON gRPC codec, ServiceDesc, server iface, client
│   ├── kafkax/kafkax.go      Producer (Hash balancer) + Consume (at-least-once)
│   └── store/store.go        Cassandra schema, CRUD, LWT idempotency, batches
├── services/
│   ├── payments-api/main.go        gRPC + HTTP, validation, publish
│   ├── gateway-connector/main.go   consume created → processor → settled/failed
│   ├── ledger/main.go              consume settled/failed → ledger + status
│   └── loadgen/main.go             synthetic gRPC client
└── dashboard/                React SPA (Vite build → nginx)
```

Module path: `github.com/example/payments-platform` (`go.mod`). Go 1.26.

---

## 2. Configuration

| Env var | Used by | Default | Meaning |
|---|---|---|---|
| `CASSANDRA_HOSTS` | payments-api, ledger | `localhost` | Comma-separated seeds |
| `KAFKA_BROKERS` | all services | `localhost:29092` | Comma-separated brokers |
| `GRPC_ADDR` | payments-api | `:9090` | gRPC listen addr |
| `HTTP_ADDR` | payments-api | `:8080` | HTTP listen addr |
| `PROCESSOR_URL` | gateway-connector | *(empty)* | If empty, processor is simulated |

Fixed ports: Envoy `:8000` (admin `:9901`), Cassandra `9042`, Kafka external `29092`
(internal `9092`).

---

## 3. API specification

### 3.1 gRPC service

`ServiceName = "payments.v1.Payments"` (`pkg/rpc/rpc.go:23`). Messages are
JSON-encoded (`application/grpc+json`) via a registered codec, selected with
`grpc.CallContentSubtype("json")`.

| Method | Path | Request | Response |
|---|---|---|---|
| CreatePayment | `/payments.v1.Payments/CreatePayment` | `model.CreatePaymentRequest` | `model.Payment` |
| GetPayment | `/payments.v1.Payments/GetPayment` | `model.GetPaymentRequest` | `model.Payment` |

**Error mapping** (`services/payments-api/main.go`):

| Condition | gRPC code |
|---|---|
| Missing/invalid fields (`account_id == ""`, `amount_minor <= 0`, `len(currency) != 3`) | `InvalidArgument` |
| Store failure | `Internal` ("could not store payment") |
| Publish failure after store | `Unavailable` (retry with same idempotency key) |
| Not found | `NotFound` |

### 3.2 HTTP API (read-only, served by payments-api, fronted by Envoy)

| Method + path | Handler | Behavior |
|---|---|---|
| `GET /healthz` | `main.go:76` | `200 ok` (used by probes) |
| `GET /v1/payments?limit=` | `main.go:77` | Recent payments; `limit` clamped to `(0,200]`, default 50 |
| `GET /v1/payments/{id}` | `main.go:89` | Point lookup; 404 on not found |
| `GET /v1/accounts/{id}/ledger` | `main.go:100` | Up to 100 entries for the account |

External path is rewritten: `/api/v1/...` → `/v1/...` by Envoy `prefix_rewrite`.

---

## 4. Data model (Cassandra)

Keyspace `payments`, replication `NetworkTopologyStrategy{datacenter1:1}` (local).
Schema applied idempotently at startup (`pkg/store/store.go:24-40`). Reads/writes use
`LOCAL_QUORUM` (`store.go:72`); bootstrap schema uses `QUORUM`.

| Table | PRIMARY KEY | Clustering | Purpose |
|---|---|---|---|
| `payments` | `id` (timeuuid) | — | Point lookups by id |
| `payments_by_day` | `(day)` | `id DESC` | Dashboard "recent" (day bucket) |
| `ledger_entries` | `(account_id)` | `entry_id DESC` | Account history |
| `idempotency_keys` | `key` (text) | — | LWT insert-if-not-exists |

Columns: `payments`/`payments_by_day` share `account_id, amount_minor, currency,
reference, status, reason, created_at, updated_at`; `ledger_entries` carries
`payment_id, direction, amount_minor, currency`; `idempotency_keys` maps `key → payment_id`.

**Access patterns** (every query names its partition key; no secondary indexes, no joins):
- by payment id; recent by day; by account; idempotency key lookup.

---

## 5. Event contracts (Kafka)

Topics (`pkg/events/events.go`):

| Topic | Producer | Consumers (group) |
|---|---|---|
| `payments.created` | payments-api | gateway-connector |
| `payments.settled` | gateway-connector | ledger |
| `payments.failed` | gateway-connector | ledger |

Payload `PaymentEvent` (JSON): `payment_id, account_id, amount_minor, currency,
reason(omitempty), occurred_at`.

**Keying:** message key = `account_id` → `Hash` balancer → same partition per account →
per-account ordering. Producer uses `RequiredAcks=RequireAll`, `BatchTimeout=10ms`,
`AllowAutoTopicCreation=true` (`kafkax.go:19`).

---

## 6. Component-level design

### 6.1 `pkg/rpc`
- `jsonCodec` implements `Marshal/Unmarshal/Name="json"`, registered in `init()`.
- `desc grpc.ServiceDesc` hand-writes both unary handlers (decode → optional interceptor →
  call). Method paths derived from `ServiceName`.
- `Client` wraps `grpc.ClientConnInterface`; `Invoke(path, in, out, CallContentSubtype("json"))`.
- Server also registers the standard `grpc_health_v1` health service (used by Envoy).

### 6.2 `pkg/store` — algorithms

**Connect** (`store.go:43`): retry cluster connect up to 60× @2s; run idempotent DDL; then
open a keyspace-bound session at `LOCAL_QUORUM`. `day(t) = t.UTC().Format("2006-01-02")`.

**CreatePayment** (`store.go:87`)
1. Generate `id = gocql.TimeUUID()`.
2. If `IdempotencyKey != ""`: LWT `INSERT INTO idempotency_keys ... IF NOT EXISTS`
   (`MapScanCAS`). If not applied → `SELECT payment_id` and return `GetPayment(existing),
   created=false`.
3. Build `Payment{Status: PENDING}`; `LoggedBatch` inserts into `payments` **and**
   `payments_by_day` (both partitions).
4. Return `(p, created=true)`.

> Two-system consistency: the LWT and the payment batch are separate statements (see §10).

**GetPayment** (`store.go:122`): `ParseUUID`; point `SELECT ... WHERE id=?`; `ErrNotFound`
propagates.

**UpdateStatus** (`store.go:135`): logged batch updates `payments` (by id) and
`payments_by_day` (by `day(u.Time()), id`). Idempotent.

**Recent** (`store.go:149`): read today then yesterday partitions (`id DESC`), stop at
`limit`. (Edge: `limit-len(out)` can reach 0 on the second day — see §11.)

**AddLedgerEntries** (`store.go:172`): for each entry `i`, derive a deterministic timeuuid
from the payment's time and encode the index into the clock-seq byte
(`eid = UUIDFromTime(pid.Time()); eid[8] = 0x80|i`); batch insert. Redelivery rewrites
identical rows → idempotent.

**Ledger** (`store.go:188`): `SELECT ... WHERE account_id=? LIMIT ?`, newest-first;
`CreatedAt` recovered from `entry_id.Time()`.

### 6.3 `pkg/kafkax`
- `NewProducer`: `Writer{Addr, Balancer: Hash, RequiredAcks: RequireAll,
  AllowAutoTopicCreation, BatchTimeout: 10ms}`.
- `Consume` (`kafkax.go:42`): `Reader{GroupID, Topic, StartOffset: FirstOffset}`; loop
  `FetchMessage → handle` (on error: log + capped backoff `min(attempt*500ms, 10s)`,
  abort on ctx.Done) `→ CommitMessages`. Commit-after-handle ⇒ **at-least-once**;
  handlers must be idempotent.

### 6.4 `pkg/model`, `pkg/events`, `pkg/env`
- `model`: `Payment`, `LedgerEntry`, `CreatePaymentRequest`, `GetPaymentRequest`;
  `Status{Pending,Settled,Failed}`.
- `events`: topic constants + `PaymentEvent`.
- `env.Get(k, def)`.

### 6.5 `services/payments-api`
- `server{db *store.Store; kp *kafkax.Producer}`.
- `CreatePayment`: validate → `db.CreatePayment` → if `!created` return existing
  (idempotent replay) → else publish `payments.created` keyed by `account_id`; publish
  failure → `Unavailable` (row already stored).
- `GetPayment`: store → map `ErrNotFound`→`NotFound`, else `Internal`.
- HTTP handlers as in §3.2; `limit` clamped.
- Lifecycle: `signal.NotifyContext`; gRPC + HTTP in goroutines; graceful `GracefulStop`
  + 5s `http.Shutdown`.

### 6.6 `services/gateway-connector`
- `submit(ev)` (`main.go:30`): if `PROCESSOR_URL==""`, simulate 50–250ms: 8% decline
  (business fail, `nil` error), 2% timeout (`error` → retry), else settle. Else POST ev
  with `Idempotency-Key: <payment_id>`; `<300`=settled, `<500`=rejected (fail), `>=500`=error
  (retry).
- `handle`: unmarshal (bad JSON → log + `nil` drop); `submit`; publish
  `payments.settled|failed` keyed by account.
- Consumes `payments.created` (group `gateway-connector`).

### 6.7 `services/ledger`
- Two goroutines (WaitGroup), group `"ledger"`, topics settled/failed.
- Settled: `AddLedgerEntries([{account, DEBIT}, {settlement, CREDIT}])` **then**
  `UpdateStatus(SETTLED)` — ledger-first so a crash re-runs deterministic writes.
- Failed: `UpdateStatus(FAILED, reason)`.
- `settlementAccount = "settlement"`. Unmarshal errors dropped (`nil`).

### 6.8 `services/loadgen`
- Flags `-addr/-n/-rate`; gRPC client to Envoy; unique idempotency key per call
  (`loadgen-<unixnano>-<i>`); random account (4) and amount (100–50099); 5s per-call
  timeout.

### 6.9 `dashboard`
- `usePolling(url, ms)` (fetch + `setInterval`, alive-guard cleanup). Payments every 2s
  (`?limit=100`); ledger on account selection every 3s.
- `useMemo` stats: counts by status + settled volume (over fetched page).
- Currency via `Intl.NumberFormat`. `key={id}` reconciliation. Vite dev proxies `/api`
  → Envoy; prod = static nginx.

---

## 7. Envoy configuration (`deploy/envoy/envoy.yaml`)

- Listener `:8000` → HCM (`codec_type: AUTO`).
- Routes (first match wins):
  1. `prefix /payments.v1.Payments/` + `grpc:{}` → `payments_grpc` (`:9090`); timeout 10s;
     retry `unavailable,connect-failure` ×2.
  2. `prefix /api/` → `payments_http` (`:8080`), `prefix_rewrite "/"`, timeout 10s.
  3. `prefix /` → `dashboard` (`:80`).
- Clusters: `payments_grpc` STRICT_DNS/ROUND_ROBIN, **HTTP/2 upstream**, gRPC health check
  (`timeout 2s, interval 5s, unhealthy 2, healthy 1`); `payments_http`; `dashboard`.
- Admin `:9901`.

---

## 8. Concurrency & lifecycle

- Go services use `signal.NotifyContext(SIGINT,SIGTERM)`; goroutine-per-server.
- ledger: one goroutine per topic; `stop()` on consumer error; `wg.Wait()`.
- Consumers: single-threaded per topic; handler retries inline with backoff.
- No shared mutable state across goroutines besides Kafka/Cassandra clients (safe).

---

## 9. Failure modes & invariants

| Failure | Effect | Mitigation / status |
|---|---|---|
| Cassandra write OK, Kafka publish fails | Payment stored `PENDING`, never processed | ❌ gap → outbox/reconciler |
| Crash between idempotency LWT and payment batch | Key → missing payment; retry sees not-found | ❌ gap |
| Duplicate event delivery | No duplicate ledger rows (deterministic IDs) | ✅ |
| Ledger crash between entries and status | Redelivery rewrites identical rows + status | ✅ |
| Processor timeout | Handler error → retry with backoff | ✅ |
| Processor decline / 4xx | Emit `payments.failed` with reason | ✅ |
| Bad Kafka payload | Logged and dropped (`nil`) to avoid poison-pill stall | ✅ |
| Consumer starts before topics exist | Waits for rebalance; self-heals (observed ~2 min) | ✅ (delay) |

**Invariants:** `ledger_entries` for a settled payment = exactly 2 rows (DEBIT account +
CREDIT settlement); total debits == total credits; `status ∈ {PENDING, SETTLED, FAILED}`;
`idempotency_keys` has ≤1 row per key.

---

## 10. Deployment artifacts

- **Dockerfile:** multi-stage; `ARG SERVICE`; `go mod tidy && CGO_ENABLED=0 go build
  ./services/${SERVICE}`; distroless `static-debian12:nonroot`.
- **docker-compose.yml:** Cassandra 4.1 (healthcheck `cqlsh describe keyspaces`), Kafka
  3.8 KRaft (6 partitions), three services (`restart: on-failure`; api/ledger wait for
  Cassandra healthy), dashboard, Envoy. Shared env anchor `*backing`.
- **deploy/k8s:** Namespace `payments`; ConfigMap `backing-services`; Deployments
  (replicas 3/2/2/1/2) with probes/resources; Services (`appProtocol:
  kubernetes.io/h2c` for gRPC); internal NLB LoadBalancer for Envoy; Envoy deployed from
  a `envoy-config` ConfigMap.
- **infra/terraform:** VPC/EKS/MSK/Keyspaces/ECR + Direct Connect gateway (see HLD §8).

---

## 11. Edge cases & known issues

1. **`Recent` LIMIT=0:** `limit-len(out)` can be 0 when the first day fills the limit and
   the loop still runs for yesterday — guard it.
2. **`payments_by_day` day key on update:** `UpdateStatus` uses `day(u.Time())`; correct
   only because the timeuuid encodes creation time (same day as insert). A payment
   updating across midnight still resolves to its creation day — acceptable, but worth a
   comment.
3. **Cross-partition logged batch** (`payments` + `payments_by_day`) is not a distributed
   transaction; relies on batchlog + eventual repair.
4. **`gocql.UUIDFromTime` node bytes are random** each call; determinism comes solely from
   overwriting the clock-seq byte with the entry index — inspect if entry count > 63.
5. **Dashboard stats** are computed over the fetched page (`limit=100`), not the full
   dataset — numbers are "recent", not totals.
6. **No auth/TLS**; internal trust assumption throughout.

---

## 12. Verification notes (local run)

Observed on a live `docker compose up`:
- All 7 containers healthy; Envoy `payments_grpc` upstream `healthy`.
- 160 payments created; 148 `SETTLED`, 12 `FAILED`; **296** ledger entries
  (= 148 × 2, confirms DEBIT+CREDIT pairing).
- 160 payments vs 160 idempotency keys ⇒ no duplicate creation under retries.
- Ledger initially lagged (consumer group joined before topics existed), then caught up
  with lag 0 — consistent with §9.