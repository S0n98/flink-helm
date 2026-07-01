# Custom Flink image for the Kafka(SSL) -> Iceberg/MinIO test job.
#
# Adds to the stock Flink distribution:
#   - Kafka SQL connector (source)
#   - Iceberg Flink runtime + AWS bundle (REST catalog / S3FileIO sink)
#   - S3 filesystem plugin (so Flink can checkpoint to MinIO)
#   - Python3 + apache-flink, so the job can be plain PyFlink (no Maven/JVM build)
#
# Built and loaded straight into containerd on this single-node cluster via
# `scripts/build-and-import-image.sh` -- no image registry involved.
FROM flink:1.20.1-scala_2.12-java17

USER root

# Connector / runtime jars go straight into Flink's classpath.
COPY lib/flink-sql-connector-kafka-3.4.0-1.20.jar /opt/flink/lib/
COPY lib/iceberg-flink-runtime-1.20-1.11.0.jar /opt/flink/lib/
COPY lib/iceberg-aws-bundle-1.11.0.jar /opt/flink/lib/

# Iceberg's FlinkCatalogFactory unconditionally builds a Hadoop Configuration
# object (FlinkCatalogFactory.clusterHadoopConf), even for a REST catalog +
# S3FileIO that needs no HDFS access. The s3-fs-hadoop plugin below has its
# own shaded copy of this class, but it lives in that plugin's isolated
# classloader and isn't visible to iceberg-flink-runtime running in the main
# classpath -- without these two jars in lib/, catalog creation fails with
# NoClassDefFoundError: org/apache/hadoop/conf/Configuration.
COPY lib/hadoop-client-api-3.3.6.jar /opt/flink/lib/
COPY lib/hadoop-client-runtime-3.3.6.jar /opt/flink/lib/

# S3 filesystem support must live under plugins/<name>/ (isolated classloader).
COPY plugins/s3-fs-hadoop/flink-s3-fs-hadoop-1.20.1.jar /opt/flink/plugins/s3-fs-hadoop/

# PyFlink runtime for running the job via Flink's built-in PythonDriver.
RUN apt-get update && \
    apt-get install -y --no-install-recommends python3 python3-pip python3-venv && \
    ln -sf /usr/bin/python3 /usr/bin/python && \
    pip3 install --no-cache-dir apache-flink==1.20.1 && \
    apt-get clean && rm -rf /var/lib/apt/lists/*

COPY jobs/kafka_to_iceberg.py /opt/flink/usrlib/kafka_to_iceberg.py

USER flink
