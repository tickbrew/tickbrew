#!/usr/bin/env bash
# Boilerplate writer: Gemini Hydrogen through agy in accept-edits mode.
#
# Usage: tools/agy/boilerplate.sh PROMPT_FILE
#
# PROMPT_FILE must contain an "## Allowed edit surfaces" section listing the exact paths or narrow globs
# the writer may touch. The orchestrator reviews the resulting diff against that list before accepting it.
# Exit status: 0 run finished, 2 usage error, 3 agy produced no answer.
set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=tools/agy/lib.sh
source "$here/lib.sh"

model="${TICKBREW_BOILERPLATE_MODEL:-gemini-4-hydrogen-medium}"
if [[ $# -ne 1 || ! -f "$1" || ! -r "$1" ]]; then
  echo "usage: tools/agy/boilerplate.sh PROMPT_FILE (one readable file)" >&2
  exit 2
fi
prompt_file="$1"
if ! grep -q -- '^## Allowed edit surfaces' "$prompt_file"; then
  echo "error: $prompt_file has no '## Allowed edit surfaces' section" >&2
  exit 2
fi

preamble="You are a boilerplate writer for the TickBrew repository. Read CLAUDE.md first.
Write only files that match the \"Allowed edit surfaces\" section below. Never commit, push, install
system packages, or run repository-wide formatters. Do not call any memory or Engram tools.
When done, list every file you changed and every command you ran with its observed result."

# --print takes the prompt as its value, so it goes last and attached.
# accept-edits, not auto: agy has no auto mode on this account and would fall back to the default mode, where a
# headless run cancels on the first file edit.
run_agy --model "$model" --mode accept-edits --sandbox --disable-slash-commands \
  --print="$preamble

$(cat -- "$prompt_file")"
