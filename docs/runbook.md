# Runbook

## Prerequisites (already true on this host)

- RKE2 cluster reachable via `kubectl`, node `rag` has enough free disk (watch
  this -- see [troubleshooting.md](troubleshooting.md#disk-pressure)).
- `flink` namespace exists with the Flink Kubernetes Operator installed
  (`helm -n flink status flink-kubernetes-operator`).
- Kafka running (`systemctl status kafka`) with SSL on `192.168.2.100:9092`.
- `kafka-truststore` and `minio-credentials` Secrets exist in the `flink`
  namespace (`scripts/create-secrets.sh` creates/refreshes them).

## 1. Build and load the custom Flink image

```bash
cd /root/flink
bash scripts/build-and-import-image.sh
```

This builds `flink-iceberg-demo:1.20.1` from `docker/Dockerfile` and imports it
straight into containerd's `k8s.io` namespace (no registry -- see
[troubleshooting.md](troubleshooting.md#containerd-image-visibility) for why
the script also labels the image after import). Takes ~1-2 minutes with a warm
Docker build cache, ~6 minutes cold (the `pip install apache-flink` layer is
the expensive part).

## 2. Deploy the job

```bash
kubectl apply -f manifests/flinkdeployment.yaml
kubectl get flinkdeployment kafka-to-iceberg-demo -n flink -w
```

Wait for `JOB STATUS` to reach `RUNNING` and `LIFECYCLE STATE` to reach
`STABLE`. From a cold deploy this takes ~2-3 minutes (JobManager pod, then
TaskManager pod, then the PyFlink driver actually executing the SQL).

To inspect what's happening:

```bash
kubectl get pods -n flink
kubectl logs -n flink -l app=kafka-to-iceberg-demo -c flink-main-container --tail=100
```

## 3. Produce test data

```bash
bash scripts/produce-test-orders.sh            # 20 records by default
COUNT=100 bash scripts/produce-test-orders.sh  # or however many you want
```

This writes JSON order records straight to the `flink-demo-orders` topic over
the SSL listener using `kafka-console-producer.sh`.

## 4. Verify {#verify}

Checkpoints commit every 30s, so wait ~30-40s after producing, then query via
the already-running Trino cluster (which points at the same Nessie catalog +
MinIO bucket):

```bash
kubectl exec -n default deploy/trino-coordinator -- trino \
  --execute "SELECT count(*), count(order_time) FROM iceberg.streaming.orders"

kubectl exec -n default deploy/trino-coordinator -- trino \
  --execute "SELECT * FROM iceberg.streaming.orders ORDER BY order_time DESC LIMIT 10"
```

`count(order_time)` should equal `count(*)` -- if it's less, something is
producing malformed timestamps (see
[troubleshooting.md](troubleshooting.md#json-timestamp-format)).

## 5. Schema Registry

```bash
cd docker/schema-registry
docker compose up -d      # start
docker compose logs -f    # tail logs
docker compose down       # stop
```

Health check:

```bash
curl -s http://localhost:8081/subjects
```

The demo job itself uses plain JSON (no schemas registered). To use the
registry for real, switch the Kafka table's `'format'` to `'avro-confluent'`
and add `'avro-confluent.url' = 'http://192.168.2.100:8081'` (plus a matching
producer that registers/uses an Avro schema).

## Redeploying after a code/config change

Any change to `docker/jobs/kafka_to_iceberg.py`, the Dockerfile, or the jars
in `docker/lib/` requires a rebuild + reimport + pod restart:

```bash
bash scripts/build-and-import-image.sh
kubectl delete pod -n flink -l app=kafka-to-iceberg-demo
kubectl get flinkdeployment kafka-to-iceberg-demo -n flink -w
```

(`upgradeMode: stateless` in the manifest means there's no savepoint to
restore -- the job just starts over from `earliest-offset` on Kafka and
whatever's already committed in the Iceberg table stays there.) A plain
`kubectl apply` on the manifest does **not** pick up a new image tag with the
same name -- you must delete the pod(s) to force the kubelet to re-resolve the
locally-cached image.

## Tear down

```bash
kubectl delete -f manifests/flinkdeployment.yaml
cd docker/schema-registry && docker compose down
```

This does not touch Kafka, MinIO, Nessie, Trino, or any data already committed
to `iceberg.streaming.orders` -- all of that is pre-existing shared
infrastructure.
