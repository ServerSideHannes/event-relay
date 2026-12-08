#!/usr/bin/env bash
# Renders the chart with helm and checks the delivery topology. Run from the repository root.
set -euo pipefail
chart=charts/event-relay
base=(--set-string kafka.bootstrapServers=kafka:9092)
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
count() { grep -cE "$1" || true; }

none=$(render)
check "no workers: ingest only" "1" "$(count '^kind: Deployment' <<<"$none")"
check "no workers: no delivery deployment" "0" "$(count 'name: r-delivery' <<<"$none")"

out=$(render "${workers[@]}")
check "ingest plus one delivery deployment" "2" "$(count '^kind: Deployment' <<<"$out")"
check "two replicas by default" "1" "$(count '^  replicas: 2$' <<<"$out")"
check "a container per sink" "2" "$(count '^        - name: (clickhouse|mixpanel)$' <<<"$out")"
check "one consumer group per sink" "2" "$(count 'value: "r-(clickhouse|mixpanel)"$' <<<"$out")"
check "pod disruption budget" "1" "$(count '^kind: PodDisruptionBudget' <<<"$out")"
check "no cursor volumes" "0" "$(count 'PersistentVolumeClaim|ANALYTICS_DELIVERY_CURSOR|persistentVolumeClaim' <<<"$out")"
check "worker secrets are mounted" "2" "$(count 'name: "(ch|mp)-secret"' <<<"$out")"

single=$(render "${workers[@]}" --set delivery.replicas=1)
check "single replica has no budget" "0" "$(count '^kind: PodDisruptionBudget' <<<"$single")"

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
if render --set-string workers.clickhouse=ch-secret --set-string workerConfigMaps.mixpanel=mp-cm >/dev/null 2>&1; then
  echo "FAIL ConfigMap for a disabled worker must be rejected" >&2
  fail=1
else
  echo "ok   ConfigMap for a disabled worker rejected"
fi

if render --set-string workers.bogus=x >/dev/null 2>&1; then
  echo "FAIL unsupported worker must be rejected" >&2
  fail=1
else
  echo "ok   unsupported worker rejected"
fi
labels=$(render "${workers[@]}" --set-string ingress.host=x.example)
check "recommended labels on every resource" "5" "$(count 'helm.sh/chart: event-relay-' <<<"$labels")"
check "pod templates carry no chart version" "0" "$(awk '/^  template:/{t=1} /^    spec:/{t=0} t' <<<"$labels" | count 'helm.sh/chart')"

check_rejected() {
  local name=$1; shift
  if render "$@" >/dev/null 2>&1; then
    echo "FAIL $name must be rejected" >&2
    fail=1
  else
    echo "ok   $name rejected"
  fi
}
check_rejected "non-integer delivery.replicas" --set-string delivery.replicas=two
check_rejected "zero delivery.replicas" --set delivery.replicas=0
check_rejected "non-string worker secret" --set workers.clickhouse=true

exit $fail
