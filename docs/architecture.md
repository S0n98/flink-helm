# Architecture

## Physical layout

Everything lives on a single host (`rag`, `192.168.2.100`):

- The host OS runs **Kafka** (systemd, KRaft mode, SSL listener) and, now,
  **Schema Registry** (Docker) directly.
- The same host is the sole node of a single-node **RKE2 Kubernetes cluster**,
  which runs Flink (in its own namespace), plus pre-existing MinIO, Nessie, and
  Trino workloads in the `default` namespace.

Because the Kubernetes node *is* the Kafka host, pods reach Kafka over the pod
network -> node's own IP (`192.168.2.100:9092`) without any extra networking
(no NodePort, no Ingress, no VPN). This would need re-architecting (e.g. a
LoadBalancer/ExternalName Service, or exposing Kafka on a routable address) on
a real multi-node cluster.

## Diagram

```mermaid
flowchart TB
    subgraph HOST["Host: rag (192.168.2.100)"]
        subgraph SYSTEMD["systemd"]
            KAFKA["Kafka 4.3.1 (KRaft)<br/>SSL :9092<br/>topics: flink-demo-orders, test-ssl, _schemas"]
        end
        subgraph DOCKER["Docker (host network)"]
            SR["Confluent Schema Registry 7.6.1<br/>:8081"]
        end
        subgraph K8S["RKE2 Kubernetes (namespace: flink)"]
            OPERATOR["Flink Kubernetes Operator 1.15.0"]
            JM["JobManager pod<br/>kafka-to-iceberg-demo"]
            TM["TaskManager pod"]
            SECRETS["Secrets:<br/>kafka-truststore<br/>minio-credentials"]
        end
        subgraph K8SDEFAULT["RKE2 Kubernetes (namespace: default)"]
            NESSIE["Nessie<br/>REST catalog :19120"]
            MINIO["MinIO tenant 'myminio'<br/>S3 API :9000<br/>bucket: lakehouse"]
            TRINO["Trino<br/>(query/verify only)"]
        end
    end

    PRODUCER(["kafka-console-producer<br/>(test data)"]) -->|SSL| KAFKA
    KAFKA -->|SSL, truststore secret| JM
    SR -.->|SSL, schema mgmt<br/>not yet used by this job| KAFKA
    OPERATOR -->|reconciles| JM
    OPERATOR -->|reconciles| TM
    JM <--> TM
    TM -->|Iceberg REST catalog| NESSIE
    TM -->|S3FileIO, data + Parquet| MINIO
    NESSIE -->|table metadata| MINIO
    TRINO -->|reads same table for verification| MINIO
    TRINO --> NESSIE
    SECRETS -.->|mounted / env| JM
    SECRETS -.->|mounted / env| TM
```

## Data flow

1. A producer (`scripts/produce-test-orders.sh`, or anything else) writes JSON
   order records to the `flink-demo-orders` Kafka topic over the SSL listener.
2. The PyFlink job (`docker/jobs/kafka_to_iceberg.py`), running as a Flink
   `FlinkDeployment` in application mode, consumes the topic via the Flink SQL
   Kafka connector (`scan.startup.mode = earliest-offset`).
3. Every 30s (`execution.checkpointing.interval`), the Iceberg sink commits a
   new snapshot to `nessie_catalog.streaming.orders` via the Nessie REST
   catalog, writing Parquet data files straight to MinIO (`s3://lakehouse/...`)
   through `S3FileIO`.
4. Trino (pre-existing, unrelated to this work) can read the same table
   (`iceberg.streaming.orders` in its own catalog config) for verification,
   because it points at the same Nessie catalog + MinIO bucket.

## Component inventory

| Component | Status before this session | What this session did |
|---|---|---|
| Kafka (systemd, SSL) | Already running, pre-existing | Nothing changed. Verified SSL connectivity from pods; discovered the cert's SANs are `localhost`/`rag` only (not the node IP) -- see [troubleshooting.md](troubleshooting.md). |
| `flink-demo-orders` / `test-ssl` topics | Already existed | Used as-is |
| MinIO tenant `myminio`, bucket `lakehouse` | Already running, pre-existing (used by Trino/Spark) | Reused as-is, no changes |
| Nessie REST catalog | Already running, pre-existing (Helm release shows `failed` from a stale upgrade, but the pod itself is healthy and has been serving Trino for weeks) | Reused as-is |
| Trino | Already running, pre-existing | Used only to verify the Flink job's output |
| `flink` namespace + Flink Kubernetes Operator (Helm) | Namespace and operator Helm release already existed (deployed ~1h before this session per timestamps) | Left as-is; operator crashed once mid-session due to node disk pressure (see troubleshooting) and was recovered |
| `kafka-truststore` / `minio-credentials` Secrets | Already created (`scripts/create-secrets.sh` had already been run) | Reused as-is |
| Custom Flink image (`docker/Dockerfile`, `docker/lib/*`, `docker/jobs/kafka_to_iceberg.py`) | Dockerfile, jars, and PyFlink script already scaffolded, but never built | Fixed a `pip3 --break-system-packages` incompatibility, built and imported the image, then fixed two runtime bugs (Hadoop classpath, JSON timestamp format) that only surfaced once the job actually ran -- three rebuild cycles total |
| `manifests/flinkdeployment.yaml` | Referenced in comments elsewhere but did not exist | Written from scratch |
| `scripts/build-and-import-image.sh` | Existed, untested | Fixed the containerd/CRI image-visibility gotcha and the BuildKit attestation-manifest gotcha (both documented in troubleshooting.md) |
| `scripts/produce-test-orders.sh` | Did not exist | Written from scratch; fixed a JSON timestamp-format bug in it |
| Schema Registry (Docker) | Did not exist | Installed (`docker/schema-registry/docker-compose.yml`), wired to Kafka's SSL listener, verified via `/subjects` |
| This documentation | Did not exist (docs/ was empty) | Written from scratch |

## Security model

- **Kafka transport**: SSL only (`ssl.client.auth=none`, i.e. server-side TLS,
  no mutual TLS). Clients need only the CA truststore, not a client cert/key.
- **Hostname verification**: intentionally disabled
  (`ssl.endpoint.identification.algorithm=""`) on every client in this pipeline
  (Flink job, Schema Registry, ad-hoc test scripts), because the broker
  certificate's SANs are `localhost` and `rag`, not the routable IP
  (`192.168.2.100`) that pods and the schema registry container must use to
  reach it. This is a deliberate, documented trade-off, not an oversight --
  see [troubleshooting.md](troubleshooting.md#ssl-hostname-verification) for
  the proper long-term fix (reissue the cert with the IP as a SAN).
- **MinIO / S3**: static access key + secret key (same credentials already
  used by Trino/Nessie/Spark), stored in a Kubernetes Secret
  (`minio-credentials`) rather than the pod spec.
- **Kafka truststore**: stored in a Kubernetes Secret (`kafka-truststore`) for
  Flink, and as a **separate world-readable file copy** under
  `docker/schema-registry/secrets/` for the Schema Registry container (the
  original file on the host is `640 kafka:kafka` and unreadable by the
  container's non-root `uid 1000`).
