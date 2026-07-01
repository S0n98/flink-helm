# Install Guide: Kafka (SSL) -> Flink (Kubernetes) -> Iceberg/MinIO

Step-by-step guide to reproduce everything built in this session, from an
empty `flink` namespace to a running streaming job plus a standalone Schema
Registry. Every command below was actually run to build this pipeline.

For the "why" behind non-obvious steps, see [troubleshooting.md](troubleshooting.md)
(referenced inline where relevant). For diagrams and a what-existed-before
breakdown, see [architecture.md](architecture.md).

## 0. Prerequisites

This guide assumes these already exist and are **not** covered here:

- A Kubernetes cluster reachable via `kubectl` (this was built against a
  single-node RKE2 cluster, node `rag` / `192.168.2.100`).
- Kafka already running with an SSL listener (this was built against Kafka
  4.3.1 in KRaft mode, systemd-managed, SSL on `192.168.2.100:9092`,
  keystore/truststore under `/opt/kafka/ssl/`). If your Kafka's broker cert
  doesn't include your routable IP/hostname in its SAN list, read
  [troubleshooting.md#ssl-hostname-verification](troubleshooting.md#ssl-hostname-verification)
  before you start -- it affects almost every step below.
- MinIO + a MinIO-backed Iceberg REST catalog already running and reachable
  from the cluster (this was built against a pre-existing MinIO tenant
  `myminio` at `myminio-hl.default.svc.cluster.local:9000`, bucket
  `lakehouse`, catalogued via Nessie at
  `nessie.default.svc.cluster.local:19120/iceberg`). Substitute your own
  endpoints throughout.
- Docker installed on the Kafka host (for Schema Registry) and on whatever
  machine builds the Flink image (here, the same host, since this cluster has
  no reachable image registry to push to).
- Outbound internet access to Maven Central, Docker Hub, and GitHub Container
  Registry (used to fetch connector jars and the operator/base images).

Adjust every `192.168.2.100`, `rag`, `myminio-hl.default.svc.cluster.local`,
`nessie.default.svc.cluster.local`, and `lakehouse` below to match your
environment.

## 1. Create the namespace and install the Flink Kubernetes Operator

```bash
kubectl create namespace flink

helm repo add flink-operator-repo https://downloads.apache.org/flink/flink-kubernetes-operator-1.15.0/
helm repo update
```

`operator/values.yaml`:

```yaml
# Flink Kubernetes Operator 1.15.0 -- scoped to the `flink` namespace only.
watchNamespaces:
  - flink

image:
  repository: ghcr.io/apache/flink-kubernetes-operator
  tag: "1.15.0"

# The admission webhook needs cert-manager to issue its serving certificate.
# cert-manager isn't installed on this cluster and installing it cluster-wide
# is out of scope for a single namespaced test job, so the webhook (which only
# does extra validation/mutation of FlinkDeployment specs) is disabled here.
webhook:
  create: false

operatorPod:
  resources:
    limits:
      cpu: "500m"
      memory: "1Gi"
    requests:
      cpu: "250m"
      memory: "512Mi"
```

```bash
helm install flink-kubernetes-operator \
  flink-operator-repo/flink-kubernetes-operator \
  -n flink -f operator/values.yaml

kubectl get pods -n flink -w   # wait for 1/1 Running
```

## 2. Create the Kubernetes Secrets the job needs

The job needs the Kafka truststore (to trust the SSL broker) and MinIO
credentials (to write to S3), as Secrets in the `flink` namespace.

`scripts/create-secrets.sh`:

```bash
#!/usr/bin/env bash
set -euo pipefail

NAMESPACE="${NAMESPACE:-flink}"
KAFKA_TRUSTSTORE="${KAFKA_TRUSTSTORE:-/opt/kafka/ssl/kafka.server.truststore.jks}"
KAFKA_SSL_PASSWORD="${KAFKA_SSL_PASSWORD:-kafka-ssl-password}"

echo "==> kafka-truststore secret (from ${KAFKA_TRUSTSTORE})"
kubectl -n "${NAMESPACE}" create secret generic kafka-truststore \
  --from-file=kafka.truststore.jks="${KAFKA_TRUSTSTORE}" \
  --from-literal=ssl.truststore.password="${KAFKA_SSL_PASSWORD}" \
  --dry-run=client -o yaml | kubectl apply -f -

echo "==> minio-credentials secret (mirrors the one used by Trino/Nessie/Spark in 'default')"
ACCESS_KEY=$(kubectl -n default get secret minio-credentials -o jsonpath='{.data.awsAccessKeyId}' | base64 -d)
SECRET_KEY=$(kubectl -n default get secret minio-credentials -o jsonpath='{.data.awsSecretAccessKey}' | base64 -d)

kubectl -n "${NAMESPACE}" create secret generic minio-credentials \
  --from-literal=awsAccessKeyId="${ACCESS_KEY}" \
  --from-literal=awsSecretAccessKey="${SECRET_KEY}" \
  --dry-run=client -o yaml | kubectl apply -f -

echo "==> done"
kubectl -n "${NAMESPACE}" get secrets kafka-truststore minio-credentials
```

```bash
bash scripts/create-secrets.sh
```

(If you don't already have MinIO credentials in a `default`-namespace Secret
to copy from, just create `minio-credentials` directly with
`--from-literal=awsAccessKeyId=... --from-literal=awsSecretAccessKey=...`.)

## 3. Build the custom Flink image

The stock Flink image needs four things added: the Kafka SQL connector, the
Iceberg Flink runtime + AWS bundle, the S3 filesystem plugin, and a Python
runtime (so the job can be plain PyFlink with no Maven/JVM build step).

Fetch the jars into `docker/lib/` and `docker/plugins/s3-fs-hadoop/`:

```bash
mkdir -p docker/lib docker/plugins/s3-fs-hadoop

curl -sSL -o docker/lib/flink-sql-connector-kafka-3.4.0-1.20.jar \
  https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.4.0-1.20/flink-sql-connector-kafka-3.4.0-1.20.jar

curl -sSL -o docker/lib/iceberg-flink-runtime-1.20-1.11.0.jar \
  https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-flink-runtime-1.20/1.11.0/iceberg-flink-runtime-1.20-1.11.0.jar

curl -sSL -o docker/lib/iceberg-aws-bundle-1.11.0.jar \
  https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-aws-bundle/1.11.0/iceberg-aws-bundle-1.11.0.jar

# Needed to work around an Iceberg/Flink classpath gotcha -- see step 3b below.
curl -sSL -o docker/lib/hadoop-client-api-3.3.6.jar \
  https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-client-api/3.3.6/hadoop-client-api-3.3.6.jar
curl -sSL -o docker/lib/hadoop-client-runtime-3.3.6.jar \
  https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-client-runtime/3.3.6/hadoop-client-runtime-3.3.6.jar

curl -sSL -o docker/plugins/s3-fs-hadoop/flink-s3-fs-hadoop-1.20.1.jar \
  https://repo1.maven.org/maven2/org/apache/flink/flink-s3-fs-hadoop/1.20.1/flink-s3-fs-hadoop-1.20.1.jar
```

`docker/Dockerfile`:

```dockerfile
FROM flink:1.20.1-scala_2.12-java17

USER root

# Connector / runtime jars go straight into Flink's classpath.
COPY lib/flink-sql-connector-kafka-3.4.0-1.20.jar /opt/flink/lib/
COPY lib/iceberg-flink-runtime-1.20-1.11.0.jar /opt/flink/lib/
COPY lib/iceberg-aws-bundle-1.11.0.jar /opt/flink/lib/

# See step 3b: without these, catalog creation fails with
# NoClassDefFoundError: org/apache/hadoop/conf/Configuration.
COPY lib/hadoop-client-api-3.3.6.jar /opt/flink/lib/
COPY lib/hadoop-client-runtime-3.3.6.jar /opt/flink/lib/

# S3 filesystem support must live under plugins/<name>/ (isolated classloader).
COPY plugins/s3-fs-hadoop/flink-s3-fs-hadoop-1.20.1.jar /opt/flink/plugins/s3-fs-hadoop/

# PyFlink runtime for running the job via Flink's built-in PythonDriver.
# Note: no --break-system-packages -- this base image's pip (22.0.2) predates
# that flag and doesn't need it (no PEP 668 restriction here).
RUN apt-get update && \
    apt-get install -y --no-install-recommends python3 python3-pip python3-venv && \
    ln -sf /usr/bin/python3 /usr/bin/python && \
    pip3 install --no-cache-dir apache-flink==1.20.1 && \
    apt-get clean && rm -rf /var/lib/apt/lists/*

COPY jobs/kafka_to_iceberg.py /opt/flink/usrlib/kafka_to_iceberg.py

USER flink
```

### 3a. Why the Hadoop client jars are needed

Iceberg's `FlinkCatalogFactory` unconditionally builds a Hadoop
`Configuration` object, even for a REST catalog + `S3FileIO` setup that needs
no HDFS access. The `flink-s3-fs-hadoop` plugin jar has its own shaded copy of
that class, but Flink loads plugins in an isolated classloader per plugin,
invisible to `iceberg-flink-runtime` running in the main classpath. Skip this
and the job deploys fine but the PyFlink driver crashes on startup with:

```
NoClassDefFoundError: org/apache/hadoop/conf/Configuration
	at org.apache.iceberg.flink.FlinkCatalogFactory.clusterHadoopConf(...)
```

`hadoop-client-api` + `hadoop-client-runtime` are Hadoop's own minimal "thin
client" jars, published specifically to avoid pulling in the full
`hadoop-common` dependency tree.

### 3b. Build it

```bash
cd docker
docker build --provenance=false --sbom=false -t flink-iceberg-demo:1.20.1 .
```

The `--provenance=false --sbom=false` flags matter: BuildKit's default
attestation/SBOM manifests produce a multi-manifest image index that, on this
single-node setup, containerd's CRI image service can't resolve on import
(see step 4).

## 4. Load the image into the cluster (no registry)

This cluster has no reachable image registry, and pushing to one is out of
scope for a single-node test job, so the image is imported straight into
containerd's image store instead of being pulled.

```bash
CONTAINERD_ADDRESS=/run/k3s/containerd/containerd.sock   # find yours with:
                                                          # find /run -iname '*containerd*.sock'

docker save flink-iceberg-demo:1.20.1 | \
  ctr -n k8s.io --address "${CONTAINERD_ADDRESS}" images import --platform linux/amd64 -
```

**This alone is not enough.** `ctr images ls` will show the image as present
and complete, but kubelet won't be able to use it -- a pod referencing it will
sit in `ErrImagePull`/`ImagePullBackOff` even with `imagePullPolicy:
IfNotPresent`, because containerd's CRI plugin (what kubelet actually
queries) doesn't recognize images imported this way until they carry a
specific label:

```bash
ctr -n k8s.io --address "${CONTAINERD_ADDRESS}" images label \
  docker.io/library/flink-iceberg-demo:1.20.1 io.cri-containerd.image=managed
```

This takes effect immediately, no restart needed. Verify with the same tool
kubelet uses (not `ctr`):

```bash
crictl -r "unix://${CONTAINERD_ADDRESS}" images | grep flink-iceberg-demo
```

`scripts/build-and-import-image.sh` wraps steps 3b and 4 together and does
this labeling automatically:

```bash
bash scripts/build-and-import-image.sh
```

## 5. Write and apply the FlinkDeployment

`manifests/flinkdeployment.yaml`:

```yaml
apiVersion: flink.apache.org/v1beta1
kind: FlinkDeployment
metadata:
  name: kafka-to-iceberg-demo
  namespace: flink
spec:
  image: flink-iceberg-demo:1.20.1
  imagePullPolicy: IfNotPresent
  flinkVersion: v1_20
  serviceAccount: flink
  flinkConfiguration:
    taskmanager.numberOfTaskSlots: "1"
    execution.checkpointing.interval: "30s"
    state.checkpoints.dir: file:///opt/flink/checkpoints
    state.backend.type: hashmap
  jobManager:
    resource:
      memory: "1024m"
      cpu: 0.5
  taskManager:
    resource:
      memory: "1024m"
      cpu: 0.5
  podTemplate:
    spec:
      containers:
        - name: flink-main-container
          env:
            - name: KAFKA_BOOTSTRAP_SERVERS
              value: "192.168.2.100:9092"
            - name: KAFKA_TOPIC
              value: "flink-demo-orders"
            - name: KAFKA_TRUSTSTORE_PATH
              value: "/opt/flink/ssl/kafka.truststore.jks"
            - name: KAFKA_TRUSTSTORE_PASSWORD
              valueFrom:
                secretKeyRef:
                  name: kafka-truststore
                  key: ssl.truststore.password
            - name: NESSIE_URI
              value: "http://nessie.default.svc.cluster.local:19120/iceberg"
            - name: ICEBERG_WAREHOUSE
              value: "lakehouse"
            - name: ICEBERG_DATABASE
              value: "streaming"
            - name: ICEBERG_TABLE
              value: "orders"
            - name: S3_ENDPOINT
              value: "http://myminio-hl.default.svc.cluster.local:9000"
            - name: S3_ACCESS_KEY
              valueFrom:
                secretKeyRef:
                  name: minio-credentials
                  key: awsAccessKeyId
            - name: S3_SECRET_KEY
              valueFrom:
                secretKeyRef:
                  name: minio-credentials
                  key: awsSecretAccessKey
          volumeMounts:
            - name: kafka-truststore
              mountPath: /opt/flink/ssl
              readOnly: true
      volumes:
        - name: kafka-truststore
          secret:
            secretName: kafka-truststore
            items:
              - key: kafka.truststore.jks
                path: kafka.truststore.jks
  job:
    jarURI: local:///opt/flink/opt/flink-python-1.20.1.jar
    entryClass: "org.apache.flink.client.python.PythonDriver"
    args: ["-pyclientexec", "/usr/bin/python3", "-py", "/opt/flink/usrlib/kafka_to_iceberg.py"]
    parallelism: 1
    upgradeMode: stateless
```

A couple of fields worth calling out if you're adapting this:

- `job.jarURI` must point at the exact PythonDriver jar name shipped in your
  Flink base image -- check with
  `docker run --rm flink-iceberg-demo:1.20.1 ls /opt/flink/opt/ | grep python`
  (it's `flink-python-1.20.1.jar`, **not**
  `flink-python_2.12-1.20.1.jar` as some older examples show).
- `job.args`'s `-pyclientexec` must match wherever Python actually landed in
  the image (`/usr/bin/python3` here, since it was installed via `apt`, not
  `/usr/local/bin/python3`).

Apply it:

```bash
kubectl apply -f manifests/flinkdeployment.yaml
```

## 6. Verify the job comes up

```bash
kubectl get flinkdeployment kafka-to-iceberg-demo -n flink -w
```

Expect, in order: `RECONCILING`/`DEPLOYED` -> a JobManager pod ->
`CREATED`/`DEPLOYED` -> a TaskManager pod -> `RUNNING`/`STABLE`. From a cold
start this takes a few minutes. If it gets stuck or errors out, check:

```bash
kubectl get pods -n flink
kubectl logs -n flink -l app=kafka-to-iceberg-demo --tail=100
```

and cross-reference [troubleshooting.md](troubleshooting.md) -- most failures
at this stage are one of the gotchas documented there (image not visible to
CRI, the Hadoop classpath error, or the node being under disk pressure).

## 7. Install Schema Registry (Docker)

Independent infrastructure alongside Kafka -- not consumed by the demo job
(which uses plain JSON), but there for any future Avro-based topic.

Copy the truststore somewhere the container's non-root user can read it (the
original Kafka truststore is typically `640 kafka:kafka`):

```bash
mkdir -p docker/schema-registry/secrets
cp /opt/kafka/ssl/kafka.server.truststore.jks docker/schema-registry/secrets/kafka.truststore.jks
chmod 644 docker/schema-registry/secrets/kafka.truststore.jks
```

`docker/schema-registry/docker-compose.yml`:

```yaml
services:
  schema-registry:
    image: confluentinc/cp-schema-registry:7.6.1
    container_name: schema-registry
    restart: unless-stopped
    network_mode: host
    environment:
      SCHEMA_REGISTRY_HOST_NAME: rag
      SCHEMA_REGISTRY_LISTENERS: http://0.0.0.0:8081
      SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS: SSL://192.168.2.100:9092
      SCHEMA_REGISTRY_KAFKASTORE_SECURITY_PROTOCOL: SSL
      SCHEMA_REGISTRY_KAFKASTORE_SSL_TRUSTSTORE_LOCATION: /etc/schema-registry/secrets/kafka.truststore.jks
      SCHEMA_REGISTRY_KAFKASTORE_SSL_TRUSTSTORE_PASSWORD: kafka-ssl-password
      SCHEMA_REGISTRY_KAFKASTORE_SSL_ENDPOINT_IDENTIFICATION_ALGORITHM: ""
      SCHEMA_REGISTRY_KAFKASTORE_TOPIC: _schemas
      SCHEMA_REGISTRY_KAFKASTORE_TOPIC_REPLICATION_FACTOR: 1
      SCHEMA_REGISTRY_SCHEMA_COMPATIBILITY_LEVEL: backward
    volumes:
      - ./secrets/kafka.truststore.jks:/etc/schema-registry/secrets/kafka.truststore.jks:ro
```

`SSL_ENDPOINT_IDENTIFICATION_ALGORITHM: ""` matters here for the same reason
as everywhere else in this pipeline -- see
[troubleshooting.md#ssl-hostname-verification](troubleshooting.md#ssl-hostname-verification).
`TOPIC_REPLICATION_FACTOR: 1` matters because this is a single-broker Kafka
cluster; the default of 3 would make the registry fail waiting for replicas
that will never exist.

```bash
cd docker/schema-registry
docker compose up -d
docker compose logs -f   # watch for "Server started, listening for requests..."
curl -s http://localhost:8081/subjects   # expect: []
```

## 8. Produce test data

`scripts/produce-test-orders.sh` writes JSON order records to the topic over
SSL:

```bash
#!/usr/bin/env bash
set -euo pipefail

BOOTSTRAP="${BOOTSTRAP:-192.168.2.100:9092}"
TOPIC="${TOPIC:-flink-demo-orders}"
TRUSTSTORE="${TRUSTSTORE:-/opt/kafka/ssl/kafka.server.truststore.jks}"
TRUSTSTORE_PASSWORD="${TRUSTSTORE_PASSWORD:-kafka-ssl-password}"
COUNT="${COUNT:-20}"

CLIENT_CONFIG=$(mktemp)
trap 'rm -f "${CLIENT_CONFIG}"' EXIT
cat > "${CLIENT_CONFIG}" <<EOF
security.protocol=SSL
ssl.truststore.location=${TRUSTSTORE}
ssl.truststore.password=${TRUSTSTORE_PASSWORD}
ssl.endpoint.identification.algorithm=
EOF

products=(widget gadget gizmo doohickey thingamajig)

# order_time must include milliseconds AND match the Kafka table's
# json.timestamp-format.standard (ISO-8601, i.e. 'T' separator) -- see
# step 8a below.
{
  for i in $(seq 1 "${COUNT}"); do
    ts=$(date -u +%Y-%m-%dT%H:%M:%S.000)
    product=${products[$((RANDOM % ${#products[@]}))]}
    amount=$(printf '%d.%02d' $((RANDOM % 200 + 1)) $((RANDOM % 100)))
    printf '{"order_id":"order-%04d","customer_id":"cust-%03d","product":"%s","amount":%s,"order_time":"%s"}\n' \
      "${i}" "$((RANDOM % 50))" "${product}" "${amount}" "${ts}"
  done
} | /opt/kafka/bin/kafka-console-producer.sh \
    --bootstrap-server "${BOOTSTRAP}" \
    --topic "${TOPIC}" \
    --producer.config "${CLIENT_CONFIG}"

echo "==> produced ${COUNT} records to ${TOPIC}"
```

```bash
bash scripts/produce-test-orders.sh
```

### 8a. The timestamp-format trap

The job's Kafka source table declares `order_time TIMESTAMP(3)` with
`json.ignore-parse-errors = true`. Flink's JSON format defaults
`json.timestamp-format.standard` to `'SQL'`
(`yyyy-MM-dd HH:mm:ss.SSS`, space-separated). If your producer emits ISO-8601
(`yyyy-MM-ddTHH:mm:ss.SSS`, `T`-separated) like the script above, and the
table DDL doesn't say otherwise, **every `order_time` silently becomes NULL**
-- no error, no log line, nothing. This job's table DDL sets
`'json.timestamp-format.standard' = 'ISO-8601'` explicitly to match the
producer (see `docker/jobs/kafka_to_iceberg.py`); if you write your own
producer with a different format, either match that setting or change it.

## 9. Verify data landed in Iceberg

Using the pre-existing Trino cluster (pointed at the same Nessie catalog +
MinIO bucket):

```bash
kubectl exec -n default deploy/trino-coordinator -- trino \
  --execute "SELECT count(*), count(order_time) FROM iceberg.streaming.orders"

kubectl exec -n default deploy/trino-coordinator -- trino \
  --execute "SELECT * FROM iceberg.streaming.orders ORDER BY order_time DESC LIMIT 10"
```

`count(order_time)` should equal `count(*)`. If it's lower, revisit step 8a --
don't trust "the job is RUNNING and row counts match" as proof the data is
actually correct; `json.ignore-parse-errors` will hide exactly this kind of
bug.

## Done

At this point you should have:

```
$ kubectl get flinkdeployment -n flink
NAME                    JOB STATUS   LIFECYCLE STATE
kafka-to-iceberg-demo   RUNNING      STABLE

$ curl -s http://localhost:8081/subjects
[]

$ kubectl exec -n default deploy/trino-coordinator -- trino \
    --execute "SELECT count(*) FROM iceberg.streaming.orders"
 _col0
-------
   ...
```

For day-2 operations (redeploying after a code change, tearing down, etc.)
see [runbook.md](runbook.md). For anything that goes wrong along the way that
isn't covered above, see [troubleshooting.md](troubleshooting.md) -- in
particular the disk-pressure note, since building/importing images on a
nearly-full host is what triggered the one infrastructure-level incident in
this whole process.
