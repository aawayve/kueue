#!/usr/bin/env bash
# Run historical borrowing visualization specs twice against an already
# running kind cluster: first with borrowingHistoryWeight: 0 (plain DRS
# ordering) as a baseline, then with the e2e config. The second run embeds the
# baseline, so each HTML page compares the two policies on the same scenario.
# Baseline specs that assert history-driven behavior are expected to fail.
#
# FOCUS selects the specs (default: the ClusterQueue recency spec, ~1 minute
# per run); FOCUS= runs all of them (~2.5 minutes per run).
#
# Needs the cluster from `make test-e2e-hb-viz E2E_MODE=dev` (see the comment on
# that target in hack/make/test.mk for macOS/Colima setup and known issues) and
# uses the current kubectl context, e.g. `kubectl config use-context kind-hb-e2e`.
set -o errexit
set -o pipefail
set -o nounset

cd "$(git rev-parse --show-toplevel)"

export PATH="$PWD/bin:/usr/local/go/bin:/opt/homebrew/bin:/usr/bin:/bin"

CONFIG="test/e2e/config/historicalborrowing/controller_manager_config.yaml"
OUT_DIR="${OUT_DIR:-artifacts/hbviz-drs-baseline}"
FOCUS="${FOCUS-team-a accrues, then team-b}"
BASELINE_DIR="$PWD/$OUT_DIR/baseline"
COMPARE_DIR="$PWD/$OUT_DIR/compare"
mkdir -p "$BASELINE_DIR" "$COMPARE_DIR"

deploy_config() {
  kubectl create configmap kueue-manager-config -n kueue-system \
    --from-file=controller_manager_config.yaml=/dev/stdin \
    --dry-run=client -o yaml | kubectl apply -f -
  kubectl rollout restart deploy/kueue-controller-manager -n kueue-system
  kubectl rollout status deploy/kueue-controller-manager -n kueue-system --timeout=180s
  # The suite rejects a terminating old replica, so wait until only one is left.
  until [ "$(kubectl get pods -n kueue-system --no-headers | wc -l | tr -d ' ')" = 1 ]; do sleep 2; done
  sleep 8
}

run_suite() {
  bin/ginkgo run --procs=4 --focus="$FOCUS" --timeout=30m -v ./test/e2e/singlecluster/historicalborrowing/... 2>&1 | tee "$1.log"
}

trap 'echo "=== restoring $CONFIG ==="; deploy_config < "$CONFIG"' EXIT

echo "=== baseline: borrowingHistoryWeight: 0 ==="
sed 's/borrowingHistoryWeight: .*/borrowingHistoryWeight: 0/' "$CONFIG" | deploy_config
ARTIFACTS="$BASELINE_DIR" run_suite "$BASELINE_DIR" || true

echo "=== historical borrowing: $CONFIG ==="
deploy_config < "$CONFIG"
trap - EXIT
ARTIFACTS="$COMPARE_DIR" HBVIZ_BASELINE_DIR="$BASELINE_DIR" run_suite "$COMPARE_DIR"

echo "Comparison pages:"
ls -la "$COMPARE_DIR"/*.html
