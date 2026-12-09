#!/usr/bin/env bash
set -euo pipefail

# Run only the regression group affected by the current change. The complete
# repository suite remains available through `all` for release checkpoints.
feature="${1:-}"
repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$repo_root"

if [[ -f .env ]]; then
    set -a
    # shellcheck disable=SC1091
    source .env
    set +a
fi

run() {
    echo "RUN: $*"
    cargo test --offline "$@"
}

run_vllm() {
    if [[ -z "${HEART_VLLM_BASE_URL:-}" || -z "${HEART_VLLM_API_KEY:-}" || -z "${HEART_VLLM_MODEL:-}" ]]; then
        echo "SKIP: $* (set HEART_VLLM_BASE_URL, HEART_VLLM_API_KEY and HEART_VLLM_MODEL)"
        return 0
    fi
    run "$@"
}

run_embedding() {
    if [[ -z "${HEART_EMBED_API_KEY:-}" ]]; then
        echo "SKIP: $* (set HEART_EMBED_API_KEY)"
        return 0
    fi
    run "$@"
}

case "$feature" in
    agent)
        run --no-fail-fast --test agent_react
        run_vllm --no-fail-fast --test agent_real_acceptance -- --ignored --nocapture --test-threads=1
        run_vllm --no-fail-fast --test agent_stream_real_acceptance -- --ignored --nocapture --test-threads=1
        ;;
    workflow)
        run --no-fail-fast --test workflow_code
        run --no-fail-fast --test workflow_events
        run --no-fail-fast --test workflow_concurrency
        run_vllm --no-fail-fast --test workflow_real_acceptance -- --ignored --nocapture --test-threads=1
        ;;
    checkpoint)
        run --no-fail-fast --test unit checkpoint
        run_vllm --no-fail-fast --test agent_real_acceptance checkpoint -- --ignored --nocapture --test-threads=1
        run_vllm --no-fail-fast --test workflow_real_acceptance checkpoint -- --ignored --nocapture --test-threads=1
        ;;
    memory)
        run --no-fail-fast --test agent_memory
        run --no-fail-fast --test memory_background_recovery
        run_embedding --no-fail-fast --test memory_vector_real_acceptance -- --ignored --nocapture --test-threads=1
        ;;
    team)
        run_vllm --no-fail-fast --test team_real_acceptance -- --ignored --nocapture --test-threads=1
        ;;
    protocol)
        run_vllm --no-fail-fast --test server_a2a_real_acceptance -- --ignored --nocapture --test-threads=1
        run --no-fail-fast --test mcp_http_acceptance
        run --no-fail-fast --test mcp_stdio_acceptance
        ;;
    all)
        cargo check --all-targets
        cargo test --all-targets --no-fail-fast
        ;;
    *)
        cat >&2 <<'EOF'
usage: scripts/test-feature.sh <agent|workflow|checkpoint|memory|team|protocol|all>

Use a feature group after a focused change. Use `all` only at a release or
architecture checkpoint. Real tests remain environment-gated and are not
replaced with mocks.
EOF
        exit 2
        ;;
esac
