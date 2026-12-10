# Shared helpers for the agy wrappers. Source it; do not execute it.

# run_agy ARGS... : runs agy, prints its output, and fails (exit 3) when agy produced no answer.
# agy 1.5.27 exits 0 even when headless mode auto-denies a tool and cancels the run.
run_agy() {
  local out status
  set +e
  out="$(agy "$@" 2>&1)"
  status=$?
  set -e
  printf '%s\n' "$out"
  if [[ $status -ne 0 ]]; then
    return "$status"
  fi
  if [[ -z "${out//[[:space:]]/}" ]] || grep -q 'no output produced' <<<"$out"; then
    echo "error: agy produced no answer (a tool was likely denied; see the message above)" >&2
    return 3
  fi
}
