#!/usr/bin/env bash
# Boilerplate writer: Gemini Hydrogen through agy in auto mode, sandboxed.
#
# Usage: tools/agy/boilerplate.sh PROMPT_FILE
#
# PROMPT_FILE must contain an "## Allowed edit surfaces" section listing the exact paths or narrow globs
# the writer may touch. The orchestrator reviews the resulting diff against that list before accepting it.
set -euo pipefail

model="${TICKBREW_BOILERPLATE_MODEL:-gemini-4-hydrogen-medium}"
prompt_file="${1:-}"
if [[ -z "$prompt_file" || ! -f "$prompt_file" ]]; then
  echo "usage: tools/agy/boilerplate.sh PROMPT_FILE" >&2
  exit 2
fi
if ! grep -q '^## Allowed edit surfaces' "$prompt_file"; then
  echo "error: $prompt_file has no '## Allowed edit surfaces' section" >&2
  exit 2
fi

read -r -d '' preamble <<'EOF' || true
You are a boilerplate writer for the TickBrew repository. Read CLAUDE.md first.
Write only files that match the "Allowed edit surfaces" section below. Never commit, push, install
system packages, or run repository-wide formatters. When done, list every file you changed and every
command you ran with its observed result.

EOF

# --print takes the prompt as its value, so it goes last and attached.
exec agy --model "$model" --mode auto --sandbox --disable-slash-commands \
  --print="$preamble$(cat "$prompt_file")"
