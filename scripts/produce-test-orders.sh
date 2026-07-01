#!/usr/bin/env bash
# Produces a handful of sample JSON order records into the flink-demo-orders
# topic over the SSL listener, for exercising the kafka_to_iceberg PyFlink job.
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

# The job's Kafka table declares order_time TIMESTAMP(3) with
# json.ignore-parse-errors=true, so a timestamp string missing the
# milliseconds component (e.g. from `date +%Y-%m-%dT%H:%M:%S` without the
# trailing .000) doesn't fail the row -- it just silently parses to NULL,
# which then breaks the watermark too. Always emit millisecond precision.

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
