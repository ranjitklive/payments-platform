# High-Level Design (HLD) — Payments Platform

> Scope: the system as implemented in this repository. For per-function and per-table
> detail, see the companion [Low-Level Design](lld.md).

---

## 1. Purpose & scope

The platform accepts payment instructions, queues them for processing by a third-party
processor, and records the results as an auditable, double-entry ledger.

**In scope**
- Payment intake over gRPC (JSON codec) through a single Envoy front door.
- Asynchronous processing via Kafka events.
- Persistence of payments, idempotency keys, and ledger entries in Cassandra.
- A read-only internal dashboard (React) for operations.

**Out of scope (skeleton / not implemented)**
- Real third-party processor integration (simulated unless `PROCESSOR_URL` is set).
- Authentication/authorization, TLS in transit for backing services.
- Reconciliation/outbox, multi-region Cassandra, capacity planning.
- Provisioned cloud infrastructure (Terraform is a reviewable skeleton).

---

## 2. System context

```
        ┌──────────┐   gRPC (JSON over HTTP/2)      ┌───────────────┐
        │  Client  │ ─────────────────────────────► │               │
        └──────────┘                                │     Envoy     │
        ┌──────────┐   HTTP /api/*                  │  (front door) │
        │ Operator │ ─────────────────────────────► │               │
        │ (React)  │ ◄───────────────────────────── └───────┬───────┘
        └──────────┘                                        │
                                                   ┌────────▼─────────┐
                                                   │   payments-api   │
                                                   └───┬──────┬───────┘
                                          writes       │      │  publish
                                             ┌─────────▼─┐  ┌─▼──────────────┐
                                             │ Cassandra │  │ Kafka          │
                                             └─────────▲─┘  │ payments.created
                                                       │    └─┬──────────────┘
                                   writes              │      │ consume
                                             ┌─────────┴──┐ ┌─▼───────────────┐
                                             │   ledger   │ │ gateway-connector│──► 3rd-party
                                             └────────────┘ └─┬───────────────┘    processor
                                                       ▲        │ publish
                                                       └────────┴── payments.settled / payments.failed
```

Actors: **client** (initiates payments), **operator** (watches dashboard),
**third-party processor** (settles/declines). Infrastructure dependencies:
**Cassandra** (system of record), **Kafka** (event backbone), **Envoy** (edge).

---

## 3. Architecture overview

Three independently deployable services communicate through Kafka events (choreography,
no central orchestrator):

| Layer | Component | Responsibility |
|---|---|---|
| Edge | **Envoy** | Single ingress on `:8000`; routes gRPC, dashboard JSON API, and static UI; retries + health checks |
| Command | **payments-api** | Validate + persist PENDING payment; enforce idempotency; emit `payments.created`; serve read APIs |
| Processing | **gateway-connector** | Consume `payments.created`; call processor; emit `payments.settled` / `payments.failed` |
| Recording | **ledger** | Consume settled/failed; write double-entry rows; update payment status |
| Presentation | **dashboard** | React SPA polling read APIs |
| Tooling | **loadgen** | Synthetic gRPC traffic generator |
| Backing | **Cassandra**, **Kafka** | Durable state and event log |

---

## 4. Primary data flow

1. Client sends `CreatePayment` → Envoy → payments-api.
2. payments-api validates, performs an idempotency LWT, writes `PENDING` payment
   (`payments` + `payments_by_day`), publishes `payments.created` keyed by account.
3. gateway-connector consumes the event, calls the processor, publishes
   `payments.settled` or `payments.failed`.
4. ledger consumes the result, writes DEBIT/CREDIT entries, then updates status.
5. Dashboard polls `GET /api/v1/payments` (and per-account ledger) through Envoy.

---

## 5. Technology choices & rationale

| Concern | Choice | Why |
|---|---|---|
| Service language | Go | Small static binaries, first-class concurrency, strong stdlib HTTP/gRPC |
| RPC | gRPC with a **JSON codec** | Real gRPC semantics (HTTP/2, interceptors, health) without requiring `protoc`; swappable to protobuf |
| System of record | Cassandra | Write-optimized, horizontally scalable, tunable consistency; fits ledger/append workloads |
| Event backbone | Kafka | Durable, partitioned, replayable log; consumer groups for scale-out |
| Edge proxy | Envoy | Centralized routing, retries, health-checking, observability independent of app code |
| UI | React + Vite | Simple polling dashboard; static build served by nginx |
| Packaging | Docker multi-stage → distroless | Small, shell-less runtime images |
| Orchestration | Docker Compose (local), Kubernetes (prod) | Parity between dev and prod topology |
| Cloud (skeleton) | Terraform: VPC, EKS, MSK, Keyspaces, ECR, Direct Connect | Declarative, reproducible infra |

---

## 6. Design principles

- **Idempotency by design.** Client-supplied `idempotency_key` + Cassandra LWT make
  retries safe; the original payment is returned on replay.
- **Double-entry accounting.** Every settlement records equal DEBIT and CREDIT rows
  against a `settlement` account. Balances are derived, never stored.
- **Event-driven choreography.** Services react to events; no orchestrator. Adds
  decoupling and backpressure, at the cost of end-to-end visibility.
- **At-least-once + idempotent consumers.** Offsets commit after handling; consumers are
  idempotent (deterministic ledger IDs, idempotent status update), yielding
  effectively-once outcomes.
- **Query-first data modeling.** Cassandra tables are shaped per access pattern
  (`payments`, `payments_by_day`, `ledger_entries`, `idempotency_keys`), accepting
  duplication over joins.
- **Ordering where it matters.** Events keyed by account ID keep one account's events in
  order within a partition.

---

## 7. Non-functional design

| Attribute | Approach |
|---|---|
| **Availability** | Stateless services behind Envoy; multiple replicas in K8s; retries on `unavailable`/`connect-failure`; health-checked upstreams |
| **Scalability** | Horizontal scale by replicas; Kafka partitions (6) bound consumer parallelism; Cassandra scales by node |
| **Consistency** | LWT for idempotency (linearizable for the key); `LOCAL_QUORUM` reads/writes; status updates idempotent |
| **Durability** | Kafka `RequireAll` acks; Cassandra replication (RF tunable; `datacenter1:1` locally) |
| **Performance** | Point lookups by id; day-partitioned recent reads; logged batches for multi-table writes |
| **Observability** | Structured `slog` logs; Envoy admin (`/stats`, `/clusters`) |
| **Security** | Internal-only trust boundary; **no auth/TLS** — explicitly a gap |

---

## 8. Deployment topology

- **Local:** `docker compose up` — Cassandra, Kafka (KRaft), three Go services, dashboard,
  Envoy. Envoy on `localhost:8000`, admin `:9901`.
- **Kubernetes:** Deployments (payments-api ×3, gateway-connector ×2, ledger ×2,
  dashboard, envoy ×2), Services, ConfigMap for backing services, internal NLB for Envoy,
  readiness/liveness probes.
- **AWS:** VPC (3 AZs), EKS, MSK, Keyspaces, ECR; Direct Connect gateway + BGP for two
  datacenter sites (see [datacenters.md](datacenters.md)).

---

## 9. Known limitations (deliberate gaps)

1. **Dual-write gap:** a successful Cassandra write followed by a failed Kafka publish
   leaves a `PENDING` payment that is never queued. Fix: transactional outbox or a
   reconciler that republishes stale `PENDING` payments.
2. **Idempotency crash window:** the LWT key insert and the payment insert are separate
   statements; a crash between them leaves a key pointing at a missing payment.
3. **No auth/TLS**, MSK `TLS_PLAINTEXT`, single-DC replication locally.
4. **No tests** in the repository.
5. **Ledger late-join:** a consumer started before its topics exist may wait for a
   rebalance before consuming (observed; self-heals).

---

## 10. Productionization roadmap

1. Adopt protobuf + generated stubs (Envoy config unchanged).
2. Add transactional outbox / reconciler; close the idempotency crash window.
3. Enable TLS end-to-end; add mTLS/auth (e.g., OIDC at the edge).
4. Multi-DC `NetworkTopologyStrategy` (RF=3); pin `LOCAL_QUORUM` everywhere.
5. Add metrics/traces (Prometheus + OpenTelemetry), SLOs, alerting.
6. Add a test suite (unit, integration with testcontainers, load).
7. Harden K8s (NetworkPolicies, PDBs, resource limits, HPA).