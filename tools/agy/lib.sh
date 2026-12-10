# Shared helpers for the agy wrappers. Source it; do not execute it.

# run_agy ARGS... : runs agy, replays its stdout and stderr on their own streams, and fails (exit 3)
# when agy produced no answer. agy 1.5.27 exits 0 even when headless mode auto-denies a tool and
# cancels the run; it then prints a "jetski: no output produced" diagnostic instead of an answer.
# Does not change the caller's shell options.
run_agy() {
  local out_file err_file status=0
  out_file="$(mktemp)"
  err_file="$(mktemp)"
  if agy "$@" >"$out_file" 2>"$err_file"; then status=0; else status=$?; fi
  cat -- "$err_file" >&2
  cat -- "$out_file"
  local first_line=""
  IFS= read -r first_line <"$out_file" || true
  local blank=0
  if ! grep -q '[^[:space:]]' "$out_file"; then blank=1; fi
  rm -f -- "$out_file" "$err_file"
  if [[ $status -ne 0 ]]; then
    return "$status"
  fi
  if [[ $blank -eq 1 || "$first_line" == "jetski: no output produced"* ]]; then
    echo "error: agy produced no answer (a tool was likely denied; see the message above)" >&2
    return 3
  fi
  return 0
}
