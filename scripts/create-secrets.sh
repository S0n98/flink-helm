#!/usr/bin/env bash
# Creates the Secrets the Flink job needs in the `flink` namespace.
# Reads live source material (Kafka truststore on the host, MinIO creds already
# used by Trino/Nessie/Spark in the `default` namespace) instead of storing any
# secret material in this repo.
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
