#!/usr/bin/env bash
# For an isolated, disposable Actions runner only.
set -euo pipefail
: "${RUNNER_TEMP:?}" "${GITHUB_RUN_ID:?}"
curl -fsSL --retry 3 https://redplanetlabs.s3.us-west-2.amazonaws.com/rama/rama-1.10.0.zip -o "$RUNNER_TEMP/rama.zip"
unzip -q "$RUNNER_TEMP/rama.zip" -d "$RUNNER_TEMP/distribution"
launcher=$(find "$RUNNER_TEMP/distribution" -type f -name rama -print -quit)
test -f "$launcher"
chmod +x "$launcher"
export RAMA_HOME="$(dirname "$launcher")"
mkdir -p "$RAMA_HOME/logs"
cat >"$RAMA_HOME/rama.yaml" <<YAML
conductor.host: "127.0.0.1"
supervisor.host: "127.0.0.1"
local.dir: "$RUNNER_TEMP/rama-data"
zookeeper.servers: ["127.0.0.1"]
conductor.child.opts: "-Xmx1024m -Xss16m -Djava.net.preferIPv4Stack=true"
supervisor.child.opts: "-Xmx1024m -Djava.net.preferIPv4Stack=true"
worker.child.opts: "-Xmx4096m -Xss32m -Djava.net.preferIPv4Stack=true"
worker.max.direct.memory.size: "2g"
YAML
wait_log() {
  for i in {1..120}; do
    if grep -q "$1" "$RAMA_HOME/logs/conductor.log" 2>/dev/null; then return; fi
    sleep 1
  done
  tail -n 25 "$RAMA_HOME"/logs/* || true
  exit 1
}
for service in devZookeeper conductor supervisor; do
  (cd "$RAMA_HOME" && exec ./rama "$service") &
done
wait_log 'Conductor started successfully'
bash deploy.sh
wait_log 'Launch of module chart.module/Chart complete'
mkdir -p runs
clojure -M:+default:dev scripts/test-access.clj
clojure -M:+default:dev scripts/test-rollup.clj
if [[ "${WORKLOAD:-all}" != mixed ]]; then clojure -M:+default:dev scripts/test-strict.clj; fi
commands=(bench bench-access bench-finance bench-strict bench-three bench-declarative)
if [[ "${WORKLOAD:-all}" == mixed ]]; then commands=(bench-mixed); fi
if [[ "${WORKLOAD:-all}" == strict ]]; then commands=(bench-strict); fi
if [[ "${WORKLOAD:-all}" == three ]]; then commands=(bench-three); fi
if [[ "${WORKLOAD:-all}" == declarative ]]; then commands=(bench-declarative); fi
for cmd in "${commands[@]}"; do
  if [[ "$cmd" == bench-declarative ]]; then
    clojure -M:+default:dev scripts/test-projection.clj
    clojure -J-Xmx3g -M:+default:dev -m chart.experiment | tee "$RUNNER_TEMP/run.log"
    tail -1 "$RUNNER_TEMP/run.log" | jq -e --arg sha "$GITHUB_SHA" --arg run "$GITHUB_RUN_ID" '
      select(.workload=="declarative" and (.results|length)==36) | . + {sha:$sha, run:$run}' > "runs/$GITHUB_RUN_ID-$cmd.json"
    continue
  fi
  if [[ "$cmd" == bench-mixed || "$cmd" == bench-three || "$cmd" == bench-strict ]]; then
    clojure -J-Xmx3g -M:+default:dev -m chart.main "$cmd" | tee "$RUNNER_TEMP/run.log"
    tail -1 "$RUNNER_TEMP/run.log" | jq -e --arg cmd "$cmd" --arg sha "$GITHUB_SHA" --arg run "$GITHUB_RUN_ID" '
      select(if $cmd=="bench-strict" then .workload=="paired" and (.results|length)==24
             elif $cmd=="bench-three" then .workload=="three-way" and (.results|length)==48
             else .workload=="mixed" and (.results|length)==12 end) | . + {sha:$sha, run:$run}' > "runs/$GITHUB_RUN_ID-$cmd.json"
    continue
  fi
  phases=6
  if [[ "$cmd" == bench-finance ]]; then phases=8; fi
  clojure -J-Xmx3g -M:+default:dev -m chart.main "$cmd" | tee "$RUNNER_TEMP/run.log"
  tail -1 "$RUNNER_TEMP/run.log" | jq -e --argjson phases "$phases" --arg sha "$GITHUB_SHA" --arg run "$GITHUB_RUN_ID" '
    select((.results | length)==$phases and all(.results[]; .errors==0 and (.samples|length)==(if .clients==1 then 50 else 40 end)))
    | . + {sha:$sha, run:$run}' > "runs/$GITHUB_RUN_ID-$cmd.json"
done
python3 scripts/pages.py
