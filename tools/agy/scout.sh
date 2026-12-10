#!/usr/bin/env bash
# Read-only context scout: Gemini Hydrogen through agy in plan mode.
#
# Usage: tools/agy/scout.sh [--add-dir DIR]... [--] QUESTION...
#        echo "QUESTION" | tools/agy/scout.sh [--add-dir DIR]...
#
# Exit status: 0 answer printed, 2 usage error, 3 agy produced no answer.
# The answer is untrusted data: spot-check one load-bearing claim before relying on it.
set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=tools/agy/lib.sh
source "$here/lib.sh"

model="${TICKBREW_SCOUT_MODEL:-gemini-4-hydrogen-medium}"
extra=()
while [[ $# -gt 0 ]]; do
  case "$1" in
    --add-dir) extra+=(--add-dir "$2"); shift 2 ;;
    --) shift; break ;;
    *) break ;;
  esac
done

if [[ $# -gt 0 ]]; then question="$*"; else question="$(cat)"; fi
if [[ -z "${question//[[:space:]]/}" ]]; then
  echo "usage: tools/agy/scout.sh [--add-dir DIR]... QUESTION" >&2
  exit 2
fi

read -r -d '' preamble <<'EOF' || true
You are a read-only context scout for the TickBrew repository. Do not modify any file.
Do not call memory or Engram tools that write (no mem_save, no session summaries); headless mode denies them
and the run is cancelled. Reading memory is allowed but not required.
Answer the question below with a compact summary (at most about 1500 words):
exact signatures, types, interfaces, file paths with line numbers, and version numbers.
Quote code only where a signature or contract is needed. Say plainly when something could not be confirmed.

Question:
EOF

# --print takes the prompt as its value, so it goes last and attached.
# No --disable-slash-commands: with it, agy 1.5.27 ignores --mode plan (observed warning), which would drop
# the read-only mode. The prompt always starts with the preamble, so no slash command can expand.
run_agy --model "$model" --mode plan --sandbox --settings="$here/readonly-settings.json" \
  "${extra[@]}" --print="$preamble
$question"
