# Datacenter connectivity

Two physical sites, with real cables to third parties, are not something code can create. This document records how the application is designed to sit on top of them.

## Topology

```
 Third party A ══ cross-connect ══╗
                                  ║
 Third party B ══ cross-connect ══╬══ DC1 (routers) ══ Direct Connect ══╗
                                  ║                                      ║
                                  ║                                    AWS VPC ── EKS (services)
                                  ║                                      ║
                                  ╚══ DC2 (routers) ══ Direct Connect ══╝
```

- Each site has its own Direct Connect circuit into the VPC (`infra/terraform/main.tf`), so losing a site, a circuit or a router leaves the other path up.
- BGP advertises the VPC range (`10.20.0.0/16`) to both sites and the third-party ranges back to AWS. Use different local-preference values to pick a primary path.

## How services use it

`gateway-connector` is the only service that talks to third parties. Keep it that way: one place owns the allow-lists, certificates, retries and the idempotency key sent upstream (`Idempotency-Key: <payment_id>`).

- Point `PROCESSOR_URL` at a private DNS name that resolves to the third party's address over the cross-connect.
- Pin `gateway-connector` pods to nodes with a route to the datacenters (node selector or dedicated node group) and egress through fixed IPs the third party has allow-listed.
- Third-party outages must not fail the API. Payments stay `PENDING` in Cassandra and the Kafka consumer retries with backoff; the dashboard shows the backlog.

## Not covered here

Circuit ordering, cross-connect letters of authorization, router configuration, and the third parties' own onboarding all happen outside this repo.
