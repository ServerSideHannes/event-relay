# Event Relay

A self-hosted Rust event collector. It accepts a subset of Jitsu browser SDK and Segment batch requests, buffers events in Kafka, and delivers to ClickHouse or Mixpanel. It does not implement a management UI, transforms, or scheduled syncs.

## Ingest

Create a dedicated Kafka topic with **one partition** and configure retention for the longest delivery outage you expect. Use a private Kafka listener; the current client uses plaintext without broker authentication. The container runs on Linux amd64 and includes the pinned Jitsu browser SDK at `/p.js`.

```sh
export ANALYTICS_KAFKA_BOOTSTRAP_SERVERS=kafka:9092
export ANALYTICS_KAFKA_TOPIC=analytics.events
export ANALYTICS_SOURCES='[{"id":"demo","key":"demo:fixture","client":"browser"}]'

docker run --rm --network analytics -p 127.0.0.1:3049:3049 \
  -e ANALYTICS_KAFKA_BOOTSTRAP_SERVERS -e ANALYTICS_KAFKA_TOPIC -e ANALYTICS_SOURCES \
  ghcr.io/serversidehannes/event-relay:edge
```

This example assumes the `analytics` Docker network and broker already exist. For repeatable deploys, pin the image by digest. Use your own write keys outside the example and terminate TLS at a reverse proxy. The browser SDK requires `key:secret` format. Browser keys are exposed to browser clients; use different keys for server sources. Set `ANALYTICS_CORS_ORIGINS` to a space-separated list of allowed browser origins when the collector is cross-origin.

```sh
key=demo:fixture
curl -fsS http://localhost:3049/api/s/track \
  -H 'Content-Type: application/json' -H "X-Write-Key: $key" \
  --data '{"event":"demo","anonymousId":"visitor","properties":{"plan":"test"}}'
```

To use the browser SDK, load `<script async src="http://localhost:3049/p.js" data-write-key="demo:fixture"></script>` from an allowed origin. The SDK tracks the initial page view; use `window.jitsuQ` to register a callback and send additional events.

By default Event Relay uses the socket peer IP. If the collector is reachable only through proxies you control, set `ANALYTICS_TRUSTED_PROXIES` to a space-separated list of their CIDRs. Each trusted proxy must append the address of its immediate peer to `X-Forwarded-For` or replace the header with an authoritative chain. Relay walks from the right and stops at the first untrusted address. Never trust a shared pod or client network: anyone in that range can supply forwarding headers.

Server sources use `POST /v1/batch` with `{"batch":[{"type":"track","event":"demo","userId":"test"}]}` and a server write key. `/ready` checks Kafka, not delivery to a sink.

## Kubernetes

The [Helm chart](charts/event-relay) runs on amd64 nodes. Create the Kafka topic before installing. In the same namespace as the release, create a Secret containing your source configuration. These commands use a disposable write key:

```sh
kubectl create secret generic event-relay-ingest \
  --from-literal='ANALYTICS_SOURCES=[{"id":"demo","key":"demo:fixture","client":"browser"}]'
helm upgrade --install event-relay oci://ghcr.io/serversidehannes/charts/event-relay \
  --version 0.2.0 --set-string kafka.bootstrapServers=kafka:9092
kubectl port-forward svc/event-relay-ingest 3049:3049
```

The chart defaults to `analytics.events`; change it with `kafka.topic`. For browser access, set `ingress.host` and, if needed, `ingress.className`, `ingress.tlsSecret`, and `ingest.corsOrigins`. Supply DNS and the TLS Secret separately. On Traefik, set `ingress.traefik.enabled=true` to render an IngressRoute instead (`ingress.className` is ignored) that exposes only `GET /p.js` and `OPTIONS`/`POST` on `/api/s/{page,track,identify,group}`; set `ingress.traefik.writeKeyId` to also require `X-Write-Key` to start with `<id>:`. Use the collector host at its root path, or configure your gateway to rewrite paths before forwarding.

To enable a worker, create a Secret with the sink settings and `ANALYTICS_DELIVERY_SOURCES` (see below). For example, use `--set-string workers.clickhouse-json=event-relay-clickhouse` on the Helm command. The chart supports `clickhouse-json`, `clickhouse`, and `mixpanel`. Create the destination table before enabling ClickHouse. All enabled workers run as separate containers in one `<release>-delivery` Deployment with `delivery.replicas` replicas (default 2) and a PodDisruptionBudget. Replicas elect an active deliverer per sink through a Kafka consumer group named `<release>-<worker>`, so a failed pod is replaced by a standby within about 10 seconds. The topic has one partition, so replicas add failover, not throughput. Offsets are stored in Kafka, not on disk. When upgrading from chart 0.3, set each new group's offset to the old `cursor.json` `next` value before rolling out, for example `kafka-consumer-groups.sh --group <release>-<worker> --topic <topic>:0 --reset-offsets --to-offset <next> --execute`; otherwise delivery restarts at the beginning of the topic.

Non-secret settings can live in a ConfigMap instead: set `ingest.configMap` or `workerConfigMaps.<worker>` to its name. It is loaded before the Secret, so a key in the Secret overrides the same key in the ConfigMap. Keep credentials in the Secret.

The chart only references existing Kubernetes Secrets and ConfigMaps. If you use External Secrets Operator, manage your ExternalSecret separately and pass the name of the resulting Secret to the chart. Set `workerInitContainers.<mode>` to a list of Kubernetes init containers if a worker needs a startup task.

Set `logLevel` (for example `event_relay=debug,warn`) to pass `RUST_LOG` to every deployment; it is unset by default, so the image logs at `info`.

To publish a chart release, bump its `version` in `charts/event-relay/Chart.yaml` and merge to `main`. Published versions are not overwritten.

## Deliver

Run a separate instance of the same image with one of these commands. Set `ANALYTICS_KAFKA_BOOTSTRAP_SERVERS`, `ANALYTICS_KAFKA_TOPIC`, `ANALYTICS_DELIVERY_SOURCES` (space-separated source IDs), and `ANALYTICS_SINK_URL`. Instances that share `ANALYTICS_DELIVERY_GROUP` (default `event-relay-deliver-<sink>`) take turns: one delivers and the rest stand by. Give each sink its own group, and pick a new group to replay a topic from the start.

- `deliver clickhouse-json`: inserts the complete normalized event into a `payload String` column. For example, `CREATE TABLE default.events (payload String) ENGINE = MergeTree ORDER BY tuple()`.
- `deliver clickhouse`: inserts a flattened row with strict column matching. See the [schema fixture](src/tests/delivery.rs) for examples of the generated columns.
- `deliver mixpanel`: sends events to the configured Mixpanel region and writes profile updates.

Both ClickHouse modes use `ANALYTICS_CLICKHOUSE_DATABASE` and `ANALYTICS_CLICKHOUSE_TABLE`. To authenticate, set `ANALYTICS_CLICKHOUSE_USER` and `ANALYTICS_CLICKHOUSE_PASSWORD`. Scope the worker's permissions to its destination.

The flat writer is strict by default. To allow new string columns, set `ANALYTICS_CLICKHOUSE_STRING_COLUMN_PREFIXES` to a space-separated list of narrow prefixes ending in `_`, such as `experiment_`. The worker needs access to column metadata and `ALTER ADD COLUMN` on the destination table. It adds eligible columns before inserting, with a limit of 64 matching columns including existing ones. Use one schema-evolving writer per table. Other unknown fields still stop delivery rather than being dropped. This setting does not affect `clickhouse-json`.

Set `ANALYTICS_CLICKHOUSE_PRESERVE_UNMAPPED=true` to keep unknown flattened fields and incompatible String, Boolean, or numeric values in a writable `_unmapped_data String` column. If present as `Int64`, `unmapped_column_count` records how many fields were moved. Eligible String columns still evolve within the configured limit; excess fields go to the fallback column. Missing required event metadata, other ClickHouse errors, and malformed records still stop delivery. This is off by default, does not affect `clickhouse-json`, and does not change cursor identity.

Mixpanel uses `ANALYTICS_MIXPANEL_PROJECT_ID`, `ANALYTICS_MIXPANEL_TOKEN`, `ANALYTICS_MIXPANEL_USER`, `ANALYTICS_MIXPANEL_PASSWORD`, and `ANALYTICS_MIXPANEL_GROUP_KEY`. Use the HTTPS endpoint for your project region. Set `ANALYTICS_MIXPANEL_FILTER_BOTS=true` to skip events with Jitsu's bot user-agent keywords, and `ANALYTICS_MIXPANEL_SEND_IDENTIFY_EVENTS=true` to send an `Identify` event after updating the profile. Both are off by default.

Ingest acknowledges after Kafka acknowledges. Delivery is at least once: the group offset is committed after sink acknowledgement, so a crash or failover between those steps can replay one record. A new group starts at the earliest offset. If the committed offset has expired from Kafka, delivery stops with an offset gap error instead of skipping events. Monitor consumer lag and Kafka retention.

## Logging

Logs go to stderr. Set `RUST_LOG` to control verbosity (default `info`; for example `RUST_LOG=event_relay=debug,warn`). Set `ANALYTICS_LOG_FORMAT=json` for one JSON object per line. Request rejections log at `warn`, Kafka and sink failures at `warn` or `error`, and per-request and per-record detail at `debug`. Write keys and event contents are never logged.

Set the optional `producer` field on a source in `ANALYTICS_SOURCES` (for example `"producer":"backend"`) to label records from that key in ingest and delivery logs. Use 1–32 ASCII letters, numbers, underscores, or hyphens. Keys can share a routing `id` while having distinct producer labels; clients that share a key also share its label. Existing Kafka records log `producer=unknown`. Labels do not affect routing or cursor identity.

Delivery logs include the sink, offset, number of events processed, rows written to ClickHouse or events acknowledged by Mixpanel, bot-filtered events, and profile updates. ClickHouse failures include a numeric exception code when available and a schema hint when an incompatible field can be identified without logging event values.

## Develop

Use `cargo test --locked` or build the container with `docker build .`. The ignored tests require disposable Docker containers. Set `TEST_KAFKA_BOOTSTRAP_SERVERS`, `TEST_KAFKA_CONTAINER` (the broker test pauses and restarts it), and `TEST_CLICKHOUSE_URL` (an HTTP endpoint with the fixture user `analytics-test` and password `analytics-test`). Run `cargo test --locked -- --ignored --test-threads=1`. Never point these tests at shared services.

Event Relay is MIT-licensed. The bundled Jitsu browser SDK has its own [MIT notice](licenses/jitsu-js.txt).
