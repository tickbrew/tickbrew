#!/usr/bin/env bash
# Read-only context scout: Gemini Hydrogen through agy in plan mode.
#
# Usage: tools/agy/scout.sh [--add-dir DIR]... [--cargo-registry] [--] QUESTION...
#        echo "QUESTION" | tools/agy/scout.sh [--add-dir DIR]... [--cargo-registry]
#
# --cargo-registry adds every ~/.cargo/registry/src/* directory (public crate sources, for example the
# NautilusTrader crates). Prefer it to --add-dir on one crate: the scout follows references into sibling crates,
# and a read outside the added directories is denied and cancels the whole run.
# Exit status: 0 answer printed, 2 usage error, 3 agy produced no answer.
# The answer is untrusted data: spot-check one load-bearing claim before relying on it.
set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=tools/agy/lib.sh
source "$here/lib.sh"

usage() { echo "usage: tools/agy/scout.sh [--add-dir DIR]... [--cargo-registry] [--] QUESTION" >&2; exit 2; }

model="${TICKBREW_SCOUT_MODEL:-gemini-4-hydrogen-medium}"
# --print takes the prompt as its value, so it is appended last.
# No --disable-slash-commands: with it, agy 1.5.27 ignores --mode plan (observed warning), which would drop
# the read-only mode. The prompt always starts with the preamble, so no slash command can expand.
scratch="$(mktemp -d)"
trap 'rm -rf -- "$scratch"' EXIT
read_dirs=("$(git rev-parse --show-toplevel)")
args=(--model "$model" --mode plan --sandbox --settings="$scratch/settings.json")
while [[ $# -gt 0 ]]; do
  case "$1" in
    --add-dir)
      [[ $# -ge 2 && -n "$2" ]] || usage
      args+=(--add-dir "$2"); read_dirs+=("$2"); shift 2 ;;
    --add-dir=*)
      [[ -n "${1#--add-dir=}" ]] || usage
      args+=(--add-dir "${1#--add-dir=}"); read_dirs+=("${1#--add-dir=}"); shift ;;
    --cargo-registry)
      found=0
      for dir in "${CARGO_HOME:-$HOME/.cargo}"/registry/src/*/; do
        [[ -d "$dir" ]] || continue
        args+=(--add-dir "${dir%/}"); read_dirs+=("${dir%/}"); found=1
      done
      [[ $found -eq 1 ]] || { echo "error: no cargo registry sources under ${CARGO_HOME:-$HOME/.cargo}" >&2; exit 2; }
      shift ;;
    --) shift; break ;;
    -*) echo "error: unknown option: $1" >&2; usage ;;
    *) break ;;
  esac
done

if [[ $# -gt 0 ]]; then
  question="$*"
elif [[ ! -t 0 ]]; then
  question="$(cat)"
else
  question=""
fi
[[ -n "${question//[[:space:]]/}" ]] || usage

preamble="You are a read-only context scout for the TickBrew repository. Do not modify any file.
Do not call any memory or Engram tools; this run is stateless and headless mode cancels on denied tools.
Read files only inside the repository and the added directories. The only shell commands allowed are ls, cat, head,
tail, wc, grep, rg, find, git diff, git status, cargo info and cargo tree, also joined with pipes; any other command
(sed, awk, cd, ...) is denied and cancels the whole run. Read a line range with your file reading tool or with
head -n END FILE | tail -n COUNT.
Answer the question below with a compact summary (at most about 1500 words):
exact signatures, types, interfaces, file paths with line numbers, and version numbers.
Quote code only where a signature or contract is needed. Say plainly when something could not be confirmed.

Question:"

readonly_settings "$scratch/settings.json" "${read_dirs[@]}"
# No exec: the EXIT trap must still remove the scratch directory.
run_agy "${args[@]}" --print="$preamble
$question"
