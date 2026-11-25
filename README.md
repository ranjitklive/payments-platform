# Payments Platform

A small payments pipeline that uses the whole stack:

| Technology | Role here |
|---|---|
| Go | All services (`services/`) and shared packages (`pkg/`) |
| Cassandra | Payments, idempotency keys and the double-entry ledger |
| Kafka | `payments.created` → `payments.settled` / `payments.failed` |
| Envoy | Front door: gRPC routing with retries and health checks, dashboard API, UI |
| Docker + Kubernetes | `Dockerfile`, `docker-compose.yml`, `deploy/k8s/` |
| AWS | Terraform skeleton: VPC, EKS, MSK, Keyspaces, ECR, Direct Connect |
| React | Internal dashboard (`dashboard/`) |
| Datacenters | Design notes in `docs/datacenters.md` |

## Flow

```
client ──gRPC──> Envoy ──> payments-api ──> Cassandra (PENDING)
                                 │
                                 └─> Kafka payments.created
                                         │
                          gateway-connector ──> third party (via datacenter links)
                                         │
                       payments.settled / payments.failed
                                         │
                                      ledger ──> Cassandra (status + ledger entries)

React dashboard ──HTTP /api──> Envoy ──> payments-api (reads Cassandra)
```

## Run locally

Requires Docker, Go 1.24+.

```bash
make tidy     # first time only: resolves Go dependencies and writes go.sum
make up       # Cassandra, Kafka, services, Envoy, dashboard
make load     # send 100 payments over gRPC through Envoy
open http://localhost:8000
```

Cassandra takes about a minute to become healthy on first start.

## Design notes

- **Idempotency:** clients send `idempotency_key`; a Cassandra lightweight transaction (`IF NOT EXISTS`) makes retries safe.
- **Delivery:** consumers commit offsets after handling (at-least-once). Handlers are idempotent; ledger entry IDs are derived from the payment ID.
- **Ordering:** events are keyed by account ID, so one account's events stay in order within a partition.
- **Known gap:** if the Kafka publish fails after the Cassandra write, the payment is stored but not queued. Production should use a transactional outbox or a reconciler that republishes old `PENDING` payments.
- **RPC encoding:** gRPC messages use a JSON codec so the repo builds without `protoc`. Switch to protobuf by generating code and swapping the types in `pkg/rpc`; Envoy config does not change.
- **Cassandra consistency:** replication is single-node `datacenter1` for local use. Change it to `NetworkTopologyStrategy` across your real datacenters/regions before production.
- **Status:** the code has not been compiled or run end to end yet (see below).
