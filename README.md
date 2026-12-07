# Event Relay

A self-hosted Rust event collector. It accepts a subset of Jitsu browser SDK and Segment batch requests, buffers events in Kafka, and delivers to ClickHouse or Mixpanel. It does not implement a management UI, transforms, or scheduled syncs.

## Ingest

Create a dedicated Kafka topic with **one partition** and configure retention for the longest delivery outage you expect. Use a private Kafka listener; the current client uses plaintext without broker authentication. The container runs on Linux amd64 and includes the pinned Jitsu browser SDK at `/p.js`.

```sh
export ANALYTICS_KAFKA_BOOTSTRAP_SERVERS=kafka:9092
export ANALYTICS_KAFKA_TOPIC=analytics.events
export ANALYTICS_SOURCES='[{"id":"demo","key":"demo-only","client":"browser"}]'

docker run --rm --network analytics -p 127.0.0.1:3049:3049 \
  -e ANALYTICS_KAFKA_BOOTSTRAP_SERVERS -e ANALYTICS_KAFKA_TOPIC -e ANALYTICS_SOURCES \
  ghcr.io/serversidehannes/event-relay:edge
```

This example assumes the `analytics` Docker network and broker already exist. For repeatable deploys, pin the image by digest. Use your own write keys outside the example and terminate TLS at a reverse proxy. Browser keys are exposed to browser clients; use different keys for server sources. Set `ANALYTICS_CORS_ORIGINS` to a space-separated list of allowed browser origins when the collector is cross-origin.

```sh
key=demo-only
curl -fsS http://localhost:3049/api/s/track \
  -H 'Content-Type: application/json' -H "X-Write-Key: $key" \
  --data '{"event":"demo","anonymousId":"visitor","properties":{"plan":"test"}}'
```

Server sources use `POST /v1/batch` with `{"batch":[{"type":"track","event":"demo","userId":"test"}]}` and a server write key. `/ready` checks Kafka, not delivery to a sink.

## Deliver

Run a separate instance of the same image with one of these commands. Give each worker a separate persistent cursor file and write access to its directory. Set `ANALYTICS_KAFKA_BOOTSTRAP_SERVERS`, `ANALYTICS_KAFKA_TOPIC`, `ANALYTICS_DELIVERY_SOURCES` (space-separated source IDs), `ANALYTICS_DELIVERY_CURSOR` (absolute file path), and `ANALYTICS_SINK_URL`.

- `deliver clickhouse-json`: inserts the complete normalized event into a `payload String` column. For example, `CREATE TABLE default.events (payload String) ENGINE = MergeTree ORDER BY tuple()`.
- `deliver clickhouse`: inserts a flattened row with strict column matching. See the [schema fixture](src/tests/delivery.rs) for examples of the generated columns.
- `deliver mixpanel`: sends events to the configured Mixpanel region and writes profile updates.

Both ClickHouse modes use `ANALYTICS_CLICKHOUSE_DATABASE` and `ANALYTICS_CLICKHOUSE_TABLE`. To authenticate, set `ANALYTICS_CLICKHOUSE_USER` and `ANALYTICS_CLICKHOUSE_PASSWORD`. Give the worker insert access only to its destination.

Mixpanel uses `ANALYTICS_MIXPANEL_PROJECT_ID`, `ANALYTICS_MIXPANEL_TOKEN`, `ANALYTICS_MIXPANEL_USER`, `ANALYTICS_MIXPANEL_PASSWORD`, and `ANALYTICS_MIXPANEL_GROUP_KEY`. Use the HTTPS endpoint for your project region.

Ingest acknowledges after Kafka acknowledges. Delivery is at least once: the cursor advances after sink acknowledgement, so a crash between those steps can replay events. A fresh cursor starts at offset zero. Keep it on disk and monitor consumer lag and Kafka retention.

## Develop

Use `cargo test --locked` or build the container with `docker build .`. The ignored tests require disposable Docker containers. Set `TEST_KAFKA_BOOTSTRAP_SERVERS`, `TEST_KAFKA_CONTAINER` (the broker test pauses and restarts it), and `TEST_CLICKHOUSE_URL` (an HTTP endpoint with the fixture user `analytics-test` and password `analytics-test`). Run `cargo test --locked -- --ignored --test-threads=1`. Never point these tests at shared services.

Event Relay is MIT-licensed. The bundled Jitsu browser SDK has its own [MIT notice](licenses/jitsu-js.txt).
