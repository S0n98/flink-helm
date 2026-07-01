"""
Test streaming job: SSL-secured Kafka -> Iceberg table (via Nessie REST catalog) on MinIO.

Runs as a plain PyFlink script through Flink's built-in PythonDriver (no Maven/JVM
build required) inside the custom image built from docker/Dockerfile. All connection
details are passed in as environment variables by the FlinkDeployment pod template
(see manifests/flinkdeployment.yaml) rather than hardcoded here.
"""
import os

from pyflink.table import EnvironmentSettings, TableEnvironment

KAFKA_BOOTSTRAP_SERVERS = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
KAFKA_TOPIC = os.environ.get("KAFKA_TOPIC", "flink-demo-orders")
KAFKA_TRUSTSTORE_PATH = os.environ.get("KAFKA_TRUSTSTORE_PATH", "/opt/flink/ssl/kafka.truststore.jks")
KAFKA_TRUSTSTORE_PASSWORD = os.environ["KAFKA_TRUSTSTORE_PASSWORD"]

NESSIE_URI = os.environ.get("NESSIE_URI", "http://nessie.default.svc.cluster.local:19120/iceberg")
ICEBERG_WAREHOUSE = os.environ.get("ICEBERG_WAREHOUSE", "lakehouse")
S3_ENDPOINT = os.environ.get("S3_ENDPOINT", "http://minio.default.svc.cluster.local")
S3_ACCESS_KEY = os.environ["S3_ACCESS_KEY"]
S3_SECRET_KEY = os.environ["S3_SECRET_KEY"]

ICEBERG_DATABASE = os.environ.get("ICEBERG_DATABASE", "streaming")
ICEBERG_TABLE = os.environ.get("ICEBERG_TABLE", "orders")

env_settings = EnvironmentSettings.in_streaming_mode()
t_env = TableEnvironment.create(env_settings)

# Belt-and-braces: Iceberg's Flink sink relies on checkpoints to commit data, so make
# sure checkpointing is on even if it wasn't already set at the cluster level.
t_env.get_config().set("execution.checkpointing.interval", "30 s")

t_env.execute_sql(f"""
    CREATE TABLE kafka_orders (
        order_id STRING,
        customer_id STRING,
        product STRING,
        amount DOUBLE,
        order_time TIMESTAMP(3),
        WATERMARK FOR order_time AS order_time - INTERVAL '5' SECOND
    ) WITH (
        'connector' = 'kafka',
        'topic' = '{KAFKA_TOPIC}',
        'properties.bootstrap.servers' = '{KAFKA_BOOTSTRAP_SERVERS}',
        'properties.security.protocol' = 'SSL',
        'properties.ssl.truststore.location' = '{KAFKA_TRUSTSTORE_PATH}',
        'properties.ssl.truststore.password' = '{KAFKA_TRUSTSTORE_PASSWORD}',
        'properties.ssl.endpoint.identification.algorithm' = '',
        'properties.group.id' = 'flink-kafka-to-iceberg-demo',
        'scan.startup.mode' = 'earliest-offset',
        'format' = 'json',
        'json.ignore-parse-errors' = 'true',
        'json.timestamp-format.standard' = 'ISO-8601'
    )
""")

t_env.execute_sql(f"""
    CREATE CATALOG nessie_catalog WITH (
        'type' = 'iceberg',
        'catalog-type' = 'rest',
        'uri' = '{NESSIE_URI}',
        'warehouse' = '{ICEBERG_WAREHOUSE}',
        'io-impl' = 'org.apache.iceberg.aws.s3.S3FileIO',
        's3.endpoint' = '{S3_ENDPOINT}',
        's3.path-style-access' = 'true',
        's3.access-key-id' = '{S3_ACCESS_KEY}',
        's3.secret-access-key' = '{S3_SECRET_KEY}'
    )
""")

t_env.execute_sql(f"CREATE DATABASE IF NOT EXISTS nessie_catalog.{ICEBERG_DATABASE}")

t_env.execute_sql(f"""
    CREATE TABLE IF NOT EXISTS nessie_catalog.{ICEBERG_DATABASE}.{ICEBERG_TABLE} (
        order_id STRING,
        customer_id STRING,
        product STRING,
        amount DOUBLE,
        order_time TIMESTAMP(3)
    ) WITH (
        'format-version' = '2'
    )
""")

t_env.execute_sql(f"""
    INSERT INTO nessie_catalog.{ICEBERG_DATABASE}.{ICEBERG_TABLE}
    SELECT order_id, customer_id, product, amount, order_time
    FROM kafka_orders
""").wait()
