#!/usr/bin/env bash
# Read-only digest of long outputs (cargo logs, demo-run JSONL, writer reports): Gemini Hydrogen through the scout,
# so the orchestrator reads a short answer instead of the whole file.
#
# Usage: tools/agy/digest.sh FILE... -- QUESTION...
#
# Each FILE's directory is added read-only for agy (CLAUDE.md rule 8: never pass a directory that holds secrets).
# The model is TICKBREW_DIGEST_MODEL (default gemini-4-hydrogen-low). Exit status: that of tools/agy/scout.sh.
# The answer is untrusted data: spot-check one load-bearing claim (a count, a line) before relying on it.
set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
usage() { echo "usage: tools/agy/digest.sh FILE... -- QUESTION..." >&2; exit 2; }

files=()
while [[ $# -gt 0 && "$1" != "--" ]]; do
  [[ -f "$1" && -r "$1" ]] || { echo "error: not a readable file: $1" >&2; usage; }
  files+=("$(cd "$(dirname "$1")" && pwd)/$(basename "$1")")
  shift
done
[[ ${#files[@]} -gt 0 && $# -gt 1 && "$1" == "--" ]] || usage
shift
question="$*"

dir_args=()
declare -A seen=()
for f in "${files[@]}"; do
  d="$(dirname "$f")"
  [[ -n "${seen[$d]:-}" ]] && continue
  seen[$d]=1
  dir_args+=(--add-dir "$d")
done

list="$(printf -- '- %s\n' "${files[@]}")"
TICKBREW_SCOUT_MODEL="${TICKBREW_DIGEST_MODEL:-gemini-4-hydrogen-low}" exec "$here/scout.sh" "${dir_args[@]}" -- \
"Digest task. Read these files in full, in line ranges if they are long:
$list
Answer only from their contents, as a compact table or list (at most about 400 words): exact counts, names, values,
timestamps and the line numbers they come from. Never infer a result a file does not show; say plainly what is missing.

$question"
