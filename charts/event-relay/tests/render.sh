#!/usr/bin/env bash
# Renders the chart with helm and checks the delivery topology. Run from the repository root.
set -euo pipefail
chart=charts/event-relay
base=(--set-string buffer.url=http://clickhouse:8123)
workers=(--set-string workers.clickhouse=ch-secret --set-string workers.mixpanel=mp-secret)
fail=0

render() { helm template r "$chart" "${base[@]}" "$@"; }
check() {
  local name=$1 expected=$2 actual=$3
  if [[ "$actual" != "$expected" ]]; then
    echo "FAIL $name: expected '$expected', got '$actual'" >&2
    fail=1
  else
    echo "ok   $name"
  fi
}
check_rejected() {
  local name=$1; shift
  if render "$@" >/dev/null 2>&1; then
    echo "FAIL $name must be rejected" >&2
    fail=1
  else
    echo "ok   $name rejected"
  fi
}
count() { grep -cE "$1" || true; }

none=$(render)
check "no workers: ingest only" "1" "$(count '^kind: Deployment' <<<"$none")"
check "no workers: no cursor volumes" "0" "$(count 'PersistentVolumeClaim|ANALYTICS_DELIVERY_CURSOR' <<<"$none")"
check "no workers: no notification targets" "0" "$(count 'ANALYTICS_NOTIFY_URLS' <<<"$none")"

out=$(render "${workers[@]}")
check "a deployment per worker plus ingest" "3" "$(count '^kind: Deployment' <<<"$out")"
check "workers are singletons that never overlap" "2" "$(count '^    type: Recreate$' <<<"$out")"
check "one cursor volume per worker" "2" "$(count '^kind: PersistentVolumeClaim' <<<"$out")"
check "workers listen for notifications" "2" "$(count 'ANALYTICS_NOTIFY_BIND' <<<"$out")"
check "ingest notifies every worker" "1" "$(count 'value: "http://r-clickhouse:3050 http://r-mixpanel:3050"' <<<"$out")"
check "worker secrets are mounted" "2" "$(count 'name: "(ch|mp)-secret"' <<<"$out")"
check "no Kafka settings remain" "0" "$(grep -ci kafka <<<"$out" || true)"

check "RUST_LOG unset by default" "0" "$(count 'RUST_LOG' <<<"$out")"
logged=$(render "${workers[@]}" --set-string 'logLevel=event_relay=debug\,warn')
check "RUST_LOG reaches ingest and both sinks" "3" "$(count 'value: "event_relay=debug,warn"' <<<"$logged")"

init=$(render "${workers[@]}" --set 'workerInitContainers.mixpanel[0].name=wait' --set 'workerInitContainers.mixpanel[0].image=busybox')
check "init container only for an enabled worker" "1" "$(count 'name: wait' <<<"$init")"
other=$(render --set-string workers.clickhouse=ch-secret --set 'workerInitContainers.mixpanel[0].name=wait' --set 'workerInitContainers.mixpanel[0].image=busybox')
check "init container of a disabled worker is skipped" "0" "$(count 'name: wait' <<<"$other")"

check "no ConfigMap reference by default" "0" "$(count 'configMapRef' <<<"$out")"
cm=$(render "${workers[@]}" --set-string ingest.configMap=ing-cm --set-string workerConfigMaps.mixpanel=mp-cm)
check "ConfigMaps reach ingest and the named worker only" "2" "$(count 'name: "(ing|mp)-cm"' <<<"$cm")"
check "Secrets are still mounted beside ConfigMaps" "3" "$(count 'name: "(ch|mp)-secret"|name: "event-relay-ingest"' <<<"$cm")"
check_rejected "ConfigMap for a disabled worker" --set-string workers.clickhouse=ch-secret --set-string workerConfigMaps.mixpanel=mp-cm
check_rejected "unsupported worker" --set-string workers.bogus=x
check_rejected "non-string worker secret" --set workers.clickhouse=true
check_rejected "empty buffer table" --set-string buffer.table=

labels=$(render "${workers[@]}" --set-string ingress.host=x.example)
check "recommended labels on every resource" "9" "$(count 'helm.sh/chart: event-relay-' <<<"$labels")"
check "pod templates carry no chart version" "0" "$(awk '/^  template:/{t=1} /^    spec:/{t=0} t' <<<"$labels" | count 'helm.sh/chart')"

exit $fail
