# Event Relay

A self-hosted Rust event collector. It accepts a subset of Jitsu browser SDK and Segment batch requests, writes them to a local write-ahead log on disk, and delivers to ClickHouse or Mixpanel. It does not implement a management UI, transforms, or scheduled syncs.

## Ingest

Ingest appends every accepted request to a write-ahead log (segment files under `ANALYTICS_WAL_DIR`) and acknowledges once a group `fdatasync` has put it on disk, so many concurrent requests share one flush. During a burst the writer gives the next group at most the previous sync time (capped at 4 ms) to fill. The window starts when the previous sync completes, not when a new request arrives. Delivery workers tail the same files and keep their own cursors in the same directory. ClickHouse normally waits up to two seconds for 128 records or 256 KiB. It drains queued records up to 4,096 records or 2 MiB per insert. Mixpanel normally sends queued track and page records immediately, grouping up to 2,000 records or 1 MiB. It sends records containing profile updates separately and limits imports to 2,000 events per request. After a batch of at least 128 records or 256 KiB, either worker groups the next burst for up to 100 ms, flushing sooner if the queue stays empty for 20 ms. A smaller batch or an idle worker restores the normal behavior. Both sinks send a single oversized log record on its own. Ingest and its delivery workers must run on the same machine with that directory mounted (in Kubernetes, containers of one pod with a shared volume); run several such instances for availability. Delivered segments are deleted once every worker listed in `ANALYTICS_WAL_CONSUMERS` has passed them; with no consumers listed nothing is kept. When the log reaches `ANALYTICS_WAL_MAX_BYTES` (default 8 GiB) ingest answers 503 and `/ready` fails until delivery catches up. The container runs on Linux amd64 and includes the pinned Jitsu browser SDK at `/p.js`.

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

The relay serves the SDK with a small addition: an event that fails with a network error or HTTP 408, 429 or 5xx is kept in the page's `localStorage` and sent again until it succeeds, also after a reload. It keeps up to 1 million characters per site, dropping the oldest event first, for up to seven days. Events keep their original `timestamp` and `messageId`.

By default Event Relay uses the socket peer IP. If the collector is reachable only through proxies you control, set `ANALYTICS_TRUSTED_PROXIES` to a space-separated list of their CIDRs. Each trusted proxy must append the address of its immediate peer to `X-Forwarded-For` or replace the header with an authoritative chain. Relay walks from the right and stops at the first untrusted address. Never trust a shared pod or client network: anyone in that range can supply forwarding headers.

Server sources use `POST /v1/batch` with `{"batch":[{"type":"track","event":"demo","userId":"test"}]}` and a server write key. Use RFC 3339 for `sentAt` and `timestamp`. Both the request and its normalized log record must fit within 2 MiB. `/ready` checks that the log is writable and not full, not delivery to a sink.

## Kubernetes

The [Helm chart](charts/event-relay) runs on amd64 nodes. In the same namespace as the release, create a Secret containing your source configuration. These commands use a disposable write key:

```sh
kubectl create secret generic event-relay-ingest \
  --from-literal='ANALYTICS_SOURCES=[{"id":"demo","key":"demo:fixture","client":"browser"}]'
helm upgrade --install event-relay oci://ghcr.io/serversidehannes/charts/event-relay \
  --version 0.6.0
kubectl port-forward svc/event-relay-ingest 3049:3049
```

The chart runs a StatefulSet of `replicas` pods (default 2), spread over nodes. Each pod runs ingest and every enabled sink as containers sharing its own log volume (`wal-<release>-ingest-<n>`, `wal.size` default 10Gi, `wal.storageClassName`). Pods do not coordinate: the Service balances requests across ready pods, and each pod delivers only the events it accepted.

- A failed pod restarts and its workers resume from their cursors. Its undelivered events wait in its volume, so to survive node loss use a storage class that can reattach elsewhere, such as replicated Longhorn.
- Order across pods is not preserved and delivery can repeat events, so destinations must tolerate both (`ReplacingMergeTree`, Mixpanel `$insert_id`).
- While a sink is down or its worker cannot run, the pod stays ready and its log grows until `wal.maxBytes` (default 8 GiB); then that pod answers 503 and the others keep accepting. Keep `wal.maxBytes` at least 1 GiB below `wal.size`, which leaves room for both quarantine files.
- Pods stay ready with a broken worker, so a rollout does not stop on wrong sink settings. Containers read their Secrets only when they start: restart the pods after fixing one.
- Rolling restarts update one pod at a time; clients that retry lose nothing.
- Scaling down or uninstalling keeps the volumes. Scale back up, or let the pod's sinks drain, before deleting an orphaned `wal-*` claim.

To enable a sink, create a Secret with its settings and `ANALYTICS_DELIVERY_SOURCES` (see below) and set `workers.<sink>` to its name, for example `--set-string workers.clickhouse=event-relay-clickhouse`. Supported sinks are `clickhouse` and `mixpanel`; create the ClickHouse table first. Non-secret settings can go in a ConfigMap named by `workerConfigMaps.<sink>`; keys in the Secret override it. The chart only references existing Secrets and ConfigMaps, so manage ExternalSecrets separately.

Set `ingress.host` to publish the browser endpoints (`/p.js` and `/api/s/*`) through a Traefik `IngressRoute` on `ingress.entryPoints` (default `websecure`), with TLS from `ingress.tlsSecret`. Server batches (`/v1/batch`) stay internal. List the accepted browser keys in `ingress.writeKeys` by key ID, the part before `:`, to reject other keys at the edge; add `origin` to a key to also require that `Origin` header. With no keys listed, every POST is forwarded and ingest checks the key.

Set `ingest.trustedProxies` to pass `ANALYTICS_TRUSTED_PROXIES` (see Ingest): behind Traefik, list the pod CIDR Traefik runs in plus every proxy in front of it, or every event gets Traefik's address.

Set `logLevel` (for example `event_relay=debug,warn`) to pass `RUST_LOG` to every container; unset, the image logs at `info`.

To publish a chart release, bump its `version` in `charts/event-relay/Chart.yaml` and merge to `main`. Published versions are not overwritten.

## Deliver

Run the worker next to ingest, mounting the same `ANALYTICS_WAL_DIR`, with one of these commands. Set `ANALYTICS_WAL_DIR`, `ANALYTICS_DELIVERY_SOURCES` (space-separated source IDs), and `ANALYTICS_SINK_URL`. Each worker keeps `<sink>.cursor` in that directory (the sink name is the cursor name that `ANALYTICS_WAL_CONSUMERS` refers to) and refuses to start if another process holds it. A fresh cursor starts at the oldest retained event; delete the cursor files to replay what the log still holds. A cursor whose segment was deleted while its worker was not listed in `ANALYTICS_WAL_CONSUMERS` also resumes at the oldest retained event.

- `deliver clickhouse`: inserts a flattened row. See the [schema fixture](src/tests/delivery.rs) for examples of the generated columns.
- `deliver mixpanel`: sends events to the configured Mixpanel region and writes profile updates.

An event that the sink will never take does not hold back the ones behind it. The worker finds it by splitting the refused batch, appends it to `<sink>.quarantine.jsonl` in `ANALYTICS_WAL_DIR`, flushes that file to disk and only then moves on. This covers malformed events, events and profile updates that Mixpanel refuses, and values that ClickHouse cannot store. Each line holds the whole event, the reason, the time and the log position. A replayed delivery can write an event twice, so compare `messageId`. The file is never deleted or shortened. At 512 MiB per sink the worker stops, with events waiting in the log, until you move the file away.

Any other error, such as wrong credentials, a missing table or an unreachable sink, is retried from the cursor with a delay that doubles up to 30 seconds. Nothing is skipped. A worker that cannot start or panics is restarted inside its process, because a container that exits would make the pod unready and stop ingest.

Pod readiness therefore says nothing about delivery. Ingest serves Prometheus metrics for every sink in `ANALYTICS_WAL_CONSUMERS` at `/metrics` on the same port, also when a worker is not running. The chart's `IngressRoute` does not publish that path.

- `event_relay_undelivered_bytes{sink}`: log bytes the sink still has to deliver.
- `event_relay_last_delivery_timestamp_seconds{sink}`: when the sink last moved through the log. A sink is stuck when this is old while undelivered bytes stay above zero.
- `event_relay_quarantine_bytes{sink}`: size of the quarantine file. Growth means new rejected events.
- `event_relay_log_bytes`: size of the log on disk.

The reasons are in these `error` logs:

- `event quarantined`: an event needs a look.
- `delivery stopped, retrying from the cursor`: a sink is stuck.
- `delivery worker failed, restarting it`: a worker cannot run.

ClickHouse uses `ANALYTICS_CLICKHOUSE_DATABASE` and `ANALYTICS_CLICKHOUSE_TABLE`. To authenticate, set `ANALYTICS_CLICKHOUSE_USER` and `ANALYTICS_CLICKHOUSE_PASSWORD`. Scope the worker's permissions to its destination.

The table needs a `_unmapped_data String` column. Fields without a matching column, and String, Boolean, or numeric values that do not fit their column's type, are kept there as JSON instead of blocking delivery. If present as `Int64`, `unmapped_column_count` records how many fields were moved. The worker needs access to column metadata and re-reads it every 30 seconds. A required column that is missing, other ClickHouse errors, and unreadable log records still block delivery.

To add real String columns for new fields instead, set `ANALYTICS_CLICKHOUSE_STRING_COLUMN_PREFIXES` to a space-separated list of narrow prefixes ending in `_`, such as `experiment_`. The worker then also needs `ALTER ADD COLUMN` on the table. It adds eligible columns before inserting, with a limit of 64 matching columns including existing ones; excess fields go to `_unmapped_data`. Use one schema-evolving writer per table.

Mixpanel uses `ANALYTICS_MIXPANEL_PROJECT_ID`, `ANALYTICS_MIXPANEL_TOKEN`, `ANALYTICS_MIXPANEL_USER`, `ANALYTICS_MIXPANEL_PASSWORD`, and `ANALYTICS_MIXPANEL_GROUP_KEY`. Use the HTTPS endpoint for your project region. Events with Jitsu's bot user-agent keywords are skipped, and each `identify` also sends an `Identify` event after updating the profile. Strings in event properties are cut to 255 characters, as Mixpanel does itself, so that one long value does not push the event over Mixpanel's 1 MB limit.

Ingest acknowledges after the log is flushed to disk, and returns 503 while the log is unwritable or full. A request that returns 503 or loses its connection may still have been stored. Reuse the same `messageId` on retry. The relay requests a TCP backlog of 512, but the OS may cap it lower. Reuse HTTP connections and bound simultaneous first requests below the effective listen queue; on a host capped at 128, 96 leaves room for other callers. Delivery is at least once: the cursor advances after sink acknowledgement and is written to a `.live` file without fsync after every delivery. A killed process can replay an in-flight batch. The durable cursor is fsynced at delivery boundaries after 32 records or 100 ms, and when the worker goes idle. Ingest truncates an incomplete final frame on startup. A checksum mismatch stops recovery or blocks delivery without deleting the damaged frame or later events.

## Logging

Logs go to stderr. Set `RUST_LOG` to control verbosity (default `info`; for example `RUST_LOG=event_relay=debug,warn`). Request rejections log at `warn`, log and sink failures at `warn` or `error`, and per-request and per-record detail at `debug`. Write keys and event contents are never logged.

Delivery logs include the sink, log position (`segment:offset`), number of events processed, rows written to ClickHouse or events acknowledged by Mixpanel, bot-filtered events, profile updates, and quarantined events. ClickHouse failures include a numeric exception code when available.

## Develop

Use `cargo test --locked` or build the container with `docker build .`. The ignored tests need a disposable ClickHouse: set `TEST_CLICKHOUSE_URL` (an HTTP endpoint with the fixture user `analytics-test` and password `analytics-test`) and run `cargo test --locked -- --ignored --test-threads=1`. Never point these tests at shared services.

Event Relay is MIT-licensed. The bundled Jitsu browser SDK has its own [MIT notice](licenses/jitsu-js.txt).
