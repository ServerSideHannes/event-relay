#!/usr/bin/env bash
# Renders the chart with helm and checks the pod topology. Run from the repository root.
set -euo pipefail
chart=charts/event-relay
token=(--set-string stream.tokenSecret=tok)
workers=(--set-string workers.clickhouse=ch-secret --set-string workers.mixpanel=mp-secret "${token[@]}")
fail=0

render() { helm template r "$chart" "$@"; }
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
check "no workers: one StatefulSet" "1" "$(count '^kind: StatefulSet' <<<"$none")"
check "no workers: only the ingest container" "1" "$(count '^        - name: (event-relay|delivery)$' <<<"$none")"
check "no workers: no log consumers" "1" "$(count 'ANALYTICS_WAL_CONSUMERS' <<<"$none")"

out=$(render "${workers[@]}")
check "every pod runs ingest and every sink" "1" "$(count '^kind: StatefulSet' <<<"$out")"
check "ingest pods run only the ingest container" "1" "$(count '^        - name: event-relay$' <<<"$out")"
check "one stateless delivery Deployment runs every sink" "1" "$(count '^          args: \[deliver, "clickhouse", "mixpanel"\]$' <<<"$out")"
check "delivery is a single replica that never overlaps itself" "1" "$(count '^    type: Recreate$' <<<"$out")"
check "a single sink still renders one delivery process" "1" "$(count '^          args: \[deliver, "mixpanel"\]$' <<<"$(render --set-string workers.mixpanel=mp-secret "${token[@]}")")"
check "delivery pulls from every ingest pod" "1" "$(count 'value: http://r-ingest-0.r-ingest-pods:3050 http://r-ingest-1.r-ingest-pods:3050$' <<<"$out")"
check "delivery pulls from five pods when scaled" "1" "$(count 'r-ingest-4.r-ingest-pods:3050$' <<<"$(render "${workers[@]}" --set replicas=5)")"
check "stream is on the pod Service only, never the public one" "1" "$(count '^      port: 3050$' <<<"$out")"
check "no stream without workers" "0" "$(count '3050' <<<"$none")"
check "token reaches ingest and delivery from a Secret" "2" "$(count '^                  name: "tok"$' <<<"$out")"
check "two independent pods by default" "1" "$(count '^  replicas: 2$' <<<"$out")"
check "pods start and fail independently" "1" "$(count 'podManagementPolicy: Parallel' <<<"$out")"
check "ingest drains before stopping" "1" "$(count 'command: \[sleep, "5"\]' <<<"$out")"
check "pods spread over nodes" "1" "$(count 'topologyKey: kubernetes.io/hostname' <<<"$out")"
check "one pod may be disrupted at a time" "1" "$(count '^  maxUnavailable: 1$' <<<"$out")"
single=$(render --set replicas=1)
check "no disruption budget for one pod" "0" "$(count 'kind: PodDisruptionBudget' <<<"$single")"
check "replicas override" "1" "$(count '^  replicas: 5$' <<<"$(render --set replicas=5)")"
check "each pod gets its own volume" "1" "$(count '^  volumeClaimTemplates:' <<<"$out")"
check "claim template is fully specified, so Argo CD sees no drift" "2" "$(count '^    - apiVersion: v1$|^      kind: PersistentVolumeClaim$' <<<"$out")"
check "no standalone volume claim" "0" "$(count '^kind: PersistentVolumeClaim' <<<"$out")"
check "only ingest mounts the log volume" "1" "$(count 'mountPath: /var/lib/event-relay' <<<"$out")"
check "ingest gates log cleanup on both sinks" "1" "$(count 'value: "clickhouse mixpanel"' <<<"$out")"
check "worker secrets are mounted" "2" "$(count 'name: "(ch|mp)-secret"' <<<"$out")"
check "no Kafka settings remain" "0" "$(grep -ci kafka <<<"$out" || true)"
check "volumes survive uninstall and scale-down" "2" "$(count 'when(Deleted|Scaled): Retain' <<<"$out")"

check "RUST_LOG unset by default" "0" "$(count 'RUST_LOG' <<<"$out")"
logged=$(render "${workers[@]}" --set-string 'logLevel=event_relay=debug\,warn')
check "RUST_LOG reaches ingest and delivery" "2" "$(count 'value: "event_relay=debug,warn"' <<<"$logged")"

init=$(render "${workers[@]}" --set 'workerInitContainers.mixpanel[0].name=wait' --set 'workerInitContainers.mixpanel[0].image=busybox')
check "init container only for an enabled worker" "1" "$(count 'name: wait' <<<"$init")"
other=$(render --set-string workers.clickhouse=ch-secret "${token[@]}" --set 'workerInitContainers.mixpanel[0].name=wait' --set 'workerInitContainers.mixpanel[0].image=busybox')
check "init container of a disabled worker is skipped" "0" "$(count 'name: wait' <<<"$other")"

check "no ConfigMap reference by default" "0" "$(count 'configMapRef' <<<"$out")"
cm=$(render "${workers[@]}" --set-string ingest.configMap=ing-cm --set-string workerConfigMaps.mixpanel=mp-cm)
check "ConfigMaps reach ingest and the named worker only" "2" "$(count 'name: "(ing|mp)-cm"' <<<"$cm")"
check "Secrets are still mounted beside ConfigMaps" "3" "$(count 'name: "(ch|mp)-secret"|name: "event-relay-ingest"' <<<"$cm")"
check_rejected "ConfigMap for a disabled worker" --set-string workers.clickhouse=ch-secret "${token[@]}" --set-string workerConfigMaps.mixpanel=mp-cm
check_rejected "unsupported worker" --set-string workers.bogus=x "${token[@]}"
check_rejected "workers without a stream token" --set-string workers.mixpanel=mp-secret
check_rejected "non-string worker secret" --set workers.clickhouse=true "${token[@]}"
check_rejected "non-numeric log size limit" --set-string wal.maxBytes=lots
check_rejected "zero replicas" --set replicas=0
check_rejected "unknown sync mode" --set-string wal.sync=maybe

labels=$(render "${workers[@]}" --set-string ingress.host=x.example)
check "recommended labels on every resource" "6" "$(count 'helm.sh/chart: event-relay-' <<<"$labels")"
check "pod templates carry no chart version" "0" "$(awk '/^  template:/{t=1} /^    spec:/{t=0} t' <<<"$labels" | count 'helm.sh/chart')"

exit $fail
