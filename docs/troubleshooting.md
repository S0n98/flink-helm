# Troubleshooting / gotchas hit while building this

Every one of these was hit for real during setup on 2026-07-01. Recorded so
nobody has to re-diagnose them.

## SSL hostname verification {#ssl-hostname-verification}

**Symptom:** `SSLHandshakeException: No subject alternative names matching IP
address 192.168.2.100 found` when a client connects to
`192.168.2.100:9092`.

**Cause:** the Kafka broker cert's SANs are `localhost` and `rag` (the node
hostname) only -- never the routable IP.

**Fix used here:** every client (Flink job, Schema Registry, ad-hoc
`openssl`/`kafka-topics.sh` checks) sets
`ssl.endpoint.identification.algorithm=` (empty) to disable hostname
verification, while still validating the cert chain against the truststore.
This is fine for a single-node test setup; the correct long-term fix is to
reissue the broker cert with `192.168.2.100` (and/or a stable DNS name) in the
SAN list and re-enable hostname verification everywhere.

## Disk pressure evicted the Flink operator mid-deploy {#disk-pressure}

**Symptom:** `flink-kubernetes-operator` pod suddenly `Evicted`
("The node was low on resource: ephemeral-storage"), then its replacement sat
`Pending` forever with `FailedScheduling: untolerated taint
{node.kubernetes.io/disk-pressure}`.

**Cause:** the host's root filesystem was already at ~90% used *before* this
session touched anything. Building the custom Flink image (~1GB final,
several GB of transient BuildKit build cache) and pulling
`confluentinc/cp-schema-registry` (3.6GB) pushed it over the kubelet's disk
eviction threshold.

**Fix used here:** `docker builder prune -f` reclaimed several GB of stale
BuildKit cache, which cleared the node's `DiskPressure` condition within
~30-60s. No cluster restart was needed. The evicted operator pod had to be
manually deleted once the taint cleared so its ReplicaSet would recreate a
schedulable one.

**Ongoing risk:** this host runs many unrelated large images/volumes
(RagFlow, OpenSearch, Elasticsearch, Superset, etc.) and was already close to
full. Any further large image builds/pulls on this host should check `df -h /`
first and expect to need `docker builder prune` / `docker image prune`
afterward. There is not much slack.

## 35,000+ zombie processes from the `opensearch_db` container

**Observed, not fixed (out of scope, flagged for awareness):** while
diagnosing why a `docker build` was running abnormally slowly, `top` showed
**35,137 zombie processes**, essentially all owned by a single `java` process
(PID varies across restarts) running inside the `opensearch_db` Docker
container (`docker ps` name `opensearch_db`, up 6+ days at time of writing).
This is very likely contributing to general host sluggishness (slow builds,
slow disk I/O, the flaky `kube-scheduler` pod noted below) since it's chewing
through a meaningful fraction of the PID table. **This was not restarted or
otherwise touched** -- it's a long-running service unrelated to this task and
restarting it wasn't authorized. If host performance continues to degrade,
restarting the `opensearch_db` container is the first thing to try.

## `kube-scheduler` pod flakiness

The `kube-scheduler-rag` pod was observed in `Unknown` status with 33 restarts
over 27 days, and pod scheduling was consistently slow (30s-2min) throughout
this session even for trivial pods. Likely related to the zombie-process
issue above rather than anything specific to Flink. Not fixed; just budget
extra wait time when scheduling anything on this cluster.

## containerd image visibility after `ctr images import` {#containerd-image-visibility}

**Symptom:** `docker save | ctr -n k8s.io images import -` completes and
`ctr -n k8s.io images ls` shows the image present and "complete", but a pod
referencing that image (with `imagePullPolicy: IfNotPresent`) gets
`ErrImagePull` / `ImagePullBackOff`, and kubelet's own event log shows it
actively trying (and failing) to pull from `docker.io` as if the image
weren't there at all.

**Cause:** images imported via the raw `ctr images import` path land in
containerd's generic content/image store, but the **CRI plugin** (what
kubelet actually queries, via `crictl`) doesn't recognize them until they
carry the `io.cri-containerd.image=managed` label -- normally set
automatically only when an image is pulled *through* the CRI image service.
`crictl images` / `crictl inspecti <ref>` will confirm the image is invisible
to CRI even though `ctr images ls` sees it fine.

**Fix used here (no restart needed):**

```bash
ctr -n k8s.io images label docker.io/library/flink-iceberg-demo:1.20.1 io.cri-containerd.image=managed
```

This takes effect immediately -- no containerd/kubelet restart required.
`scripts/build-and-import-image.sh` now does this automatically after every
import.

## BuildKit attestation manifests broke the same import

**Symptom (before the fix above was even attempted):** the very first
`ctr images import` attempt produced an image whose manifest type was
`application/vnd.oci.image.index.v1+json` containing an extra "attestation
manifest" (SBOM/provenance) sub-manifest, alongside the real one. This is
Docker BuildKit's default behavior on recent versions.

**Fix:** build with `docker build --provenance=false --sbom=false`, which
produces a plain single-platform `application/vnd.docker.distribution.manifest.v2+json`.
This wasn't strictly required once the CRI-managed label was applied (see
above), but keeping it avoids ambiguity and is baked into
`scripts/build-and-import-image.sh`.

## `pip3 install --break-system-packages` fails on the Flink base image

**Symptom:** `docker build` fails at the PyFlink install step with
`no such option: --break-system-packages`.

**Cause:** the `flink:1.20.1-scala_2.12-java17` base image's Debian pip
(22.0.2) predates the `--break-system-packages` flag (added in pip 23.0.1 /
PEP 668) -- and this base image has no PEP 668 "externally managed"
restriction anyway, so the flag isn't needed.

**Fix:** drop the flag; `pip3 install --no-cache-dir apache-flink==1.20.1`
works as-is.

## `NoClassDefFoundError: org/apache/hadoop/conf/Configuration` at job startup

**Symptom:** the job deploys, the JobManager comes up, but the PyFlink driver
process exits immediately with `Python process exits with code: 1`, and the
real error buried in the log is:

```
py4j.protocol.Py4JJavaError: An error occurred while calling o8.executeSql.
: java.lang.NoClassDefFoundError: org/apache/hadoop/conf/Configuration
	at org.apache.iceberg.flink.FlinkCatalogFactory.clusterHadoopConf(...)
```

**Cause:** Iceberg's `FlinkCatalogFactory` unconditionally builds a Hadoop
`Configuration` object even for a REST catalog + `S3FileIO` setup that needs
no HDFS access at all. The `flink-s3-fs-hadoop` plugin jar *does* contain a
shaded copy of this class, but Flink loads plugins (`/opt/flink/plugins/*`)
in an isolated classloader per plugin, invisible to `iceberg-flink-runtime`
running in the main/usercode classloader in `/opt/flink/lib/`.

**Fix:** add `hadoop-client-api-3.3.6.jar` and
`hadoop-client-runtime-3.3.6.jar` (from Maven Central) to `/opt/flink/lib/`
directly (see `docker/Dockerfile`). These are the minimal "thin client" jars
Hadoop publishes specifically to avoid pulling in the full `hadoop-common`
dependency tree.

## JSON timestamp format silently nulls out instead of failing {#json-timestamp-format}

**Symptom:** the job runs fine, data lands in the Iceberg table, row counts
match what was produced -- but every `order_time` value is `NULL`, and (less
obviously) the watermark that depends on it is broken too.

**Cause:** Flink's JSON format connector defaults
`json.timestamp-format.standard` to `'SQL'`, which expects
`yyyy-MM-dd HH:mm:ss.SSS` (space-separated). The test producer emits proper
ISO-8601 (`yyyy-MM-ddTHH:mm:ss.SSS`, `T`-separated). Because the Kafka table
DDL sets `'json.ignore-parse-errors' = 'true'` (needed so unrelated malformed
rows don't kill the whole job), a field-level parse failure is silently
swallowed into `NULL` rather than surfacing as an error anywhere -- there is
**no log line, no exception, nothing** to indicate this happened. The only
way to catch it is to actually query the output and notice a suspiciously
common `NULL`.

**Fix:** added `'json.timestamp-format.standard' = 'ISO-8601'` to the Kafka
source table DDL in `docker/jobs/kafka_to_iceberg.py`, matching the
producer's format (rather than reformatting every producer to match Flink's
SQL-style default).

**Takeaway:** when `json.ignore-parse-errors = true` is set, always
sanity-check a real value made it through end-to-end (e.g.
`count(*) = count(<field>)`) -- don't assume "the job is RUNNING and row
counts match" means the data is actually correct.
