# Event Relay

A self-hosted Rust event collector. It accepts a subset of Jitsu browser SDK and Segment batch requests, writes them to a local write-ahead log on disk, and delivers to ClickHouse or Mixpanel. It does not implement a management UI, transforms, or scheduled syncs.

## Ingest

Ingest appends every accepted request to a write-ahead log (segment files under `ANALYTICS_WAL_DIR`) and acknowledges once a group `fdatasync` has put it on disk, so many concurrent requests share one flush. For each sink in `ANALYTICS_DELIVERY_SINKS` (for example `clickhouse mixpanel`), ingest tails the same files, so a new event reaches the sink's worker within a couple of milliseconds, and keeps a cursor per sink in that directory. It POSTs each record to the worker at `ANALYTICS_<SINK>_WORKER_URL` and moves the cursor only after the worker answers 200, which it does only once the sink has accepted the record. Workers are stateless and hold the sink credentials (see Deliver). A worker that is down or a sink that is rate limiting is retried with exponential backoff (250 ms up to 30 s, honouring `Retry-After`) from the same cursor, so nothing is lost. A batch the sink rejects for good (bad credentials, schema mismatch) is logged at `error` level and retried from the cursor every 30 seconds without stopping ingest or the other sink, so alert on that log line. Run several ingest instances for availability. Delivered segments are deleted once every listed sink has passed them; with none listed nothing is kept. When the log reaches `ANALYTICS_WAL_MAX_BYTES` (default 8 GiB) ingest answers 503 and `/ready` fails until delivery catches up. Set `ANALYTICS_WAL_SYNC=false` to skip the flush: acknowledged events then survive a process crash but not a power or node loss. The container runs on Linux amd64 and includes the pinned Jitsu browser SDK at `/p.js`.

```sh
export ANALYTICS_SOURCES='[{"id":"demo","key":"demo:fixture","client":"browser"}]'

docker run --rm -p 127.0.0.1:3049:3049 -v event-relay-wal:/var/lib/event-relay \
  -e ANALYTICS_WAL_DIR=/var/lib/event-relay -e ANALYTICS_SOURCES \
  ghcr.io/serversidehannes/event-relay:edge
```

For repeatable deploys, pin the image by digest. Use your own write keys outside the example and terminate TLS at a reverse proxy. The browser SDK requires `key:secret` format. Browser keys are exposed to browser clients; use different keys for server sources. Set `ANALYTICS_CORS_ORIGINS` to a space-separated list of allowed browser origins when the collector is cross-origin.

```sh
key=demo:fixture
curl -fsS http://localhost:3049/api/s/track \
  -H 'Content-Type: application/json' -H "X-Write-Key: $key" \
  --data '{"event":"demo","anonymousId":"visitor","properties":{"plan":"test"}}'
```

To use the browser SDK, load `<script async src="http://localhost:3049/p.js" data-write-key="demo:fixture"></script>` from an allowed origin. The SDK tracks the initial page view; use `window.jitsuQ` to register a callback and send additional events.

By default Event Relay uses the socket peer IP. If the collector is reachable only through proxies you control, set `ANALYTICS_TRUSTED_PROXIES` to a space-separated list of their CIDRs. Each trusted proxy must append the address of its immediate peer to `X-Forwarded-For` or replace the header with an authoritative chain. Relay walks from the right and stops at the first untrusted address. Never trust a shared pod or client network: anyone in that range can supply forwarding headers.

Server sources use `POST /v1/batch` with `{"batch":[{"type":"track","event":"demo","userId":"test"}]}` and a server write key. `/ready` checks that the log is writable and not full, not delivery to a sink.

## Kubernetes

The [Helm chart](charts/event-relay) runs on amd64 nodes. In the same namespace as the release, create a Secret containing your source configuration. These commands use a disposable write key:

```sh
kubectl create secret generic event-relay-ingest \
  --from-literal='ANALYTICS_SOURCES=[{"id":"demo","key":"demo:fixture","client":"browser"}]'
helm upgrade --install event-relay oci://ghcr.io/serversidehannes/charts/event-relay \
  --version 0.5.0
kubectl port-forward svc/event-relay-ingest 3049:3049
```

The chart runs a StatefulSet of `replicas` independent pods (default 2). Each ingest pod is one container with its own log volume (`wal-<release>-ingest-<n>`, sized by `wal.size`, default 10Gi, with `wal.storageClassName`), and pods are spread over nodes. Pods do not coordinate: the Service load-balances requests across ready pods, so losing a pod does not stop ingest, and each pod delivers only the events it accepted. Workers are a separate Deployment (`workerReplicas`, default 2) with one container per enabled sink, no volume, and one Service that exposes each sink on its own port; any worker pod can take any batch, and one sink's container failing never affects the other. Events accepted by a pod that dies stay in its volume and are delivered when the pod is rescheduled, so use a storage class whose volume can reattach elsewhere if you need to survive node loss, such as a replicated Longhorn volume. Order across pods is not preserved, and ClickHouse and Mixpanel must tolerate that and duplicates (`ReplacingMergeTree`, Mixpanel `$insert_id`). A pod holds data only until its workers deliver it, normally one or two 64 MiB files; if a sink is down the log grows until `wal.maxBytes` (default 8 GiB), then that pod answers 503 and the other pods keep accepting. At about 360 bytes per minimal test event that is roughly 20M events per pod; real browser events are larger. A rolling restart updates one pod at a time and, in a test with 600 requests/s through three pods, dropped about 0.02% of requests from a client that does not retry; clients that retry see no loss. Scaling down or uninstalling keeps the volumes (including undelivered events) so nothing is lost silently: scale back up, or drain the pod's sinks, before deleting an orphaned `wal-*` claim.

To enable a worker, create a Secret with the sink settings and `ANALYTICS_DELIVERY_SOURCES` (see below). For example, use `--set-string workers.clickhouse-json=event-relay-clickhouse` on the Helm command. The chart supports `clickhouse-json`, `clickhouse`, and `mixpanel`. Create the destination table before enabling ClickHouse. A pod that fails is restarted by Kubernetes and ingest resumes from its cursors, so accepted events are not lost; there is no hot standby for a single pod's log, which is why the chart defaults to two pods. Moving from chart 0.4: events still in Kafka are not read by this version, so let every consumer group reach zero lag before upgrading.

Non-secret settings can live in a ConfigMap instead: set `ingest.configMap` or `workerConfigMaps.<worker>` to its name. It is loaded before the Secret, so a key in the Secret overrides the same key in the ConfigMap. Keep credentials in the Secret.

The chart only references existing Kubernetes Secrets and ConfigMaps. If you use External Secrets Operator, manage your ExternalSecret separately and pass the name of the resulting Secret to the chart. Set `workerInitContainers.<mode>` to a list of Kubernetes init containers if a worker needs a startup task; they run in the worker pods.

Set `logLevel` (for example `event_relay=debug,warn`) to pass `RUST_LOG` to every deployment; it is unset by default, so the image logs at `info`.

To publish a chart release, bump its `version` in `charts/event-relay/Chart.yaml` and merge to `main`. Published versions are not overwritten.

## Deliver

A worker is a stateless HTTP server started with one of these commands. Set `ANALYTICS_DELIVERY_SOURCES` (space-separated source IDs; records from other sources are acknowledged and skipped), `ANALYTICS_SINK_URL` and `ANALYTICS_BIND` (default `127.0.0.1:3050`). It accepts `POST /deliver` with one log record and answers 200 once the sink accepted it, 503 (with `Retry-After` when the sink sent one) for a transient failure, or 422 for a rejection that retrying will not fix. There is no authentication, so keep workers reachable only from ingest, as the chart's namespace-scoped network policies do. Each ingest pod keeps `<sink>.cursor` in `ANALYTICS_WAL_DIR`; a fresh cursor starts at the oldest retained event, and deleting the cursor files replays what the log still holds.

- `worker clickhouse-json`: inserts the complete normalized event into a `payload String` column. For example, `CREATE TABLE default.events (payload String) ENGINE = MergeTree ORDER BY tuple()`.
- `worker clickhouse`: inserts a flattened row with strict column matching. See the [schema fixture](src/tests/delivery.rs) for examples of the generated columns.
- `worker mixpanel`: sends events to the configured Mixpanel region and writes profile updates.

Both ClickHouse modes use `ANALYTICS_CLICKHOUSE_DATABASE` and `ANALYTICS_CLICKHOUSE_TABLE`. To authenticate, set `ANALYTICS_CLICKHOUSE_USER` and `ANALYTICS_CLICKHOUSE_PASSWORD`. Scope the worker's permissions to its destination.

The flat writer is strict by default. To allow new string columns, set `ANALYTICS_CLICKHOUSE_STRING_COLUMN_PREFIXES` to a space-separated list of narrow prefixes ending in `_`, such as `experiment_`. The worker needs access to column metadata and `ALTER ADD COLUMN` on the destination table. It adds eligible columns before inserting, with a limit of 64 matching columns including existing ones. Use one schema-evolving writer per table. Other unknown fields still stop delivery rather than being dropped. This setting does not affect `clickhouse-json`.

Set `ANALYTICS_CLICKHOUSE_PRESERVE_UNMAPPED=true` to keep unknown flattened fields and incompatible String, Boolean, or numeric values in a writable `_unmapped_data String` column. If present as `Int64`, `unmapped_column_count` records how many fields were moved. Eligible String columns still evolve within the configured limit; excess fields go to the fallback column. Missing required event metadata, other ClickHouse errors, and malformed records still stop delivery. This is off by default, does not affect `clickhouse-json`, and does not change cursor identity.

Mixpanel uses `ANALYTICS_MIXPANEL_PROJECT_ID`, `ANALYTICS_MIXPANEL_TOKEN`, `ANALYTICS_MIXPANEL_USER`, `ANALYTICS_MIXPANEL_PASSWORD`, and `ANALYTICS_MIXPANEL_GROUP_KEY`. Use the HTTPS endpoint for your project region. Set `ANALYTICS_MIXPANEL_FILTER_BOTS=true` to skip events with Jitsu's bot user-agent keywords, and `ANALYTICS_MIXPANEL_SEND_IDENTIFY_EVENTS=true` to send an `Identify` event after updating the profile. Both are off by default.

Ingest acknowledges after the log is flushed to disk, and returns 503 while the log is unwritable or full. A request that returns 503 may still have been stored, so a client retry can duplicate it. Delivery is at least once: the cursor advances after sink acknowledgement and is written to a `.live` file without fsync after every record, so a killed process replays at most the record in flight; the durable cursor file is fsynced every 32 records, every 100 ms and when the worker goes idle, so a power loss can replay that many records. A torn record at the end of the log from a crash is cut off when ingest starts. If the log is corrupt, delivery stops with an error instead of skipping events.

## Logging

Logs go to stderr. Set `RUST_LOG` to control verbosity (default `info`; for example `RUST_LOG=event_relay=debug,warn`). Set `ANALYTICS_LOG_FORMAT=json` for one JSON object per line. Request rejections log at `warn`, log and sink failures at `warn` or `error`, and per-request and per-record detail at `debug`. Write keys and event contents are never logged.

Set the optional `producer` field on a source in `ANALYTICS_SOURCES` (for example `"producer":"backend"`) to label records from that key in ingest and delivery logs. Use 1–32 ASCII letters, numbers, underscores, or hyphens. Keys can share a routing `id` while having distinct producer labels; clients that share a key also share its label. Records without a label log `producer=unknown`. Labels do not affect routing or cursor identity.

Delivery logs include the sink, log position (`segment:offset`), number of events processed, rows written to ClickHouse or events acknowledged by Mixpanel, bot-filtered events, and profile updates. ClickHouse failures include a numeric exception code when available and a schema hint when an incompatible field can be identified without logging event values.

## Develop

Use `cargo test --locked` or build the container with `docker build .`. The ignored tests need a disposable ClickHouse: set `TEST_CLICKHOUSE_URL` (an HTTP endpoint with the fixture user `analytics-test` and password `analytics-test`) and run `cargo test --locked -- --ignored --test-threads=1`. Never point these tests at shared services.

Event Relay is MIT-licensed. The bundled Jitsu browser SDK has its own [MIT notice](licenses/jitsu-js.txt).
