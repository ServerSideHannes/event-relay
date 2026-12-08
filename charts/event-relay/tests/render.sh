#!/usr/bin/env bash
# Renders the chart with helm and checks the pod topology. Run from the repository root.
set -euo pipefail
chart=charts/event-relay
workers=(--set-string workers.clickhouse=ch-secret --set-string workers.mixpanel=mp-secret)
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
check "no workers: only the ingest container" "1" "$(count '^        - name: (event-relay|clickhouse|mixpanel)$' <<<"$none")"
check "no workers: no log consumers" "1" "$(count 'ANALYTICS_WAL_CONSUMERS' <<<"$none")"

out=$(render "${workers[@]}")
check "every pod runs ingest and every sink" "1" "$(count '^kind: StatefulSet' <<<"$out")"
check "a container per sink plus ingest" "3" "$(count '^        - name: (event-relay|clickhouse|mixpanel)$' <<<"$out")"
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
check "every container mounts the log volume" "3" "$(count 'mountPath: /var/lib/event-relay' <<<"$out")"
check "ingest gates log cleanup on both sinks" "1" "$(count 'value: "clickhouse mixpanel"' <<<"$out")"
check "worker secrets are mounted" "2" "$(count 'name: "(ch|mp)-secret"' <<<"$out")"

check "volumes survive uninstall and scale-down" "2" "$(count 'when(Deleted|Scaled): Retain' <<<"$out")"

check "trusted proxies reach ingest" "1" "$(count 'value: "10.42.0.0/16"' <<<"$(render --set-string ingest.trustedProxies=10.42.0.0/16)")"
check "RUST_LOG unset by default" "0" "$(count 'RUST_LOG' <<<"$out")"
logged=$(render "${workers[@]}" --set-string 'logLevel=event_relay=debug\,warn')
check "RUST_LOG reaches ingest and both sinks" "3" "$(count 'value: "event_relay=debug,warn"' <<<"$logged")"

check "no ConfigMap reference by default" "0" "$(count 'configMapRef' <<<"$out")"
cm=$(render "${workers[@]}" --set-string workerConfigMaps.mixpanel=mp-cm)
check "a ConfigMap reaches the named worker only" "1" "$(count 'name: "mp-cm"' <<<"$cm")"
check "Secrets are still mounted beside ConfigMaps" "3" "$(count 'name: "(ch|mp)-secret"|name: "event-relay-ingest"' <<<"$cm")"
check_rejected "ConfigMap for a disabled worker" --set-string workers.clickhouse=ch-secret --set-string workerConfigMaps.mixpanel=mp-cm
check_rejected "unsupported worker" --set-string workers.bogus=x
check_rejected "non-string worker secret" --set workers.clickhouse=true
check_rejected "non-numeric log size limit" --set-string wal.maxBytes=lots
check_rejected "zero replicas" --set replicas=0

check "no route without a host" "0" "$(count '^kind: IngressRoute' <<<"$out")"
route=$(render --set-string ingress.host=x.example --set-string 'ingress.writeKeys[0].id=pub' --set-string 'ingress.writeKeys[1].id=app' --set-string 'ingress.writeKeys[1].origin=https://app.example')
check "route admits each listed key" "1" "$(count 'HeaderRegexp\(`X-Write-Key`, `\^pub:`\) \|\| \(Header\(`Origin`, `https://app.example`\) && HeaderRegexp\(`X-Write-Key`, `\^app:`\)\)' <<<"$route")"
check "route admits any key when none are listed" "1" "$(count '\(Method\(`POST`\)\)' <<<"$(render --set-string ingress.host=x.example)")"
check_rejected "full write key in the route" --set-string ingress.host=x.example --set-string 'ingress.writeKeys[0].id=pub:secret'
check_rejected "origin with a path" --set-string ingress.host=x.example --set-string 'ingress.writeKeys[0].id=pub' --set-string 'ingress.writeKeys[0].origin=https://x.example/`) || Host(`y'

labels=$(render "${workers[@]}" --set-string ingress.host=x.example)
check "recommended labels on every resource" "5" "$(count 'helm.sh/chart: event-relay-' <<<"$labels")"
check "pod templates carry no chart version" "0" "$(awk '/^  template:/{t=1} /^    spec:/{t=0} t' <<<"$labels" | count 'helm.sh/chart')"

exit $fail
