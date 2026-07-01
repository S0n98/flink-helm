# Kafka (SSL) -> Flink (Kubernetes) -> Iceberg/MinIO streaming test

This is a self-contained test pipeline proving that a PyFlink job running under the
Flink Kubernetes Operator can consume from the host's SSL-secured Kafka broker and
write into an Iceberg table on MinIO, catalogued via Nessie. Confluent Schema
Registry is installed alongside Kafka as independent infrastructure for future
Avro-based topics.

Everything here was built/verified on **2026-07-01** against a single-node RKE2
cluster (node `rag`, `192.168.2.100`) that also runs Kafka, MinIO, Nessie, Trino,
and several unrelated services directly on the host via systemd/Docker.

## Documents

- **[install-doc.md](install-doc.md)** -- full from-scratch install guide:
  every command, file, and config needed to build this pipeline on a fresh
  `flink` namespace, with the reasoning for each non-obvious step inlined.
  Start here if you're reproducing this elsewhere.
- **[architecture.md](architecture.md)** -- diagrams, component inventory (what
  already existed vs. what this work added), data flow, network/security model.
- **[runbook.md](runbook.md)** -- day-2 operations: rebuild/redeploy after a
  change, produce test data, verify output, tear down.
- **[troubleshooting.md](troubleshooting.md)** -- every non-obvious failure hit
  while building this, with root cause and fix. Read this before re-deriving any
  of these from scratch.

## Current status (as of last verification)

```
$ kubectl get flinkdeployment -n flink
NAME                    JOB STATUS   LIFECYCLE STATE
kafka-to-iceberg-demo   RUNNING      STABLE
```

100 test rows produced across two batches are visible in
`iceberg.streaming.orders` via Trino, with correctly parsed `order_time`
values (see [runbook.md](runbook.md#verify) for the query).

## Repo layout

```
/root/flink/
├── docs/                      # you are here
├── operator/values.yaml       # Helm values for flink-kubernetes-operator
├── docker/
│   ├── Dockerfile             # custom Flink image: Kafka + Iceberg + S3 + PyFlink
│   ├── lib/                   # jars baked into /opt/flink/lib
│   ├── plugins/s3-fs-hadoop/  # jar baked into /opt/flink/plugins (isolated CL)
│   ├── jobs/kafka_to_iceberg.py
│   └── schema-registry/       # docker-compose.yml for Confluent Schema Registry
├── manifests/flinkdeployment.yaml
└── scripts/
    ├── build-and-import-image.sh
    ├── create-secrets.sh
    └── produce-test-orders.sh
```
