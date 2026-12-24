#!/usr/bin/env bash
# Primary code writer: Claude Sonnet through agy in accept-edits mode, with an explicit command allow-list
# (write-settings.json), in the live worktree. It spends the agy quota first; when it fails (nonzero exit, quota or
# a cancelled run) the orchestrator relaunches the same prompt on the Claude Code `tickbrew-writer` sub-agent.
#
# Usage: tools/agy/write.sh PROMPT_FILE
#
# PROMPT_FILE is the same prompt a `tickbrew-writer` launch would get; it must contain an
# "## Allowed edit surfaces" section. The writer rules come from .claude/agents/tickbrew-writer.md.
# agy has no auto mode on this account, and --sandbox does not confine writes: the orchestrator checks the
# resulting diff against the declared surfaces before accepting it.
# Exit status: 0 report printed, 2 usage error, 3 agy produced no answer, 4 answer without a "## Report" section
# (a tool was likely denied mid-run).
set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=tools/agy/lib.sh
source "$here/lib.sh"

model="${TICKBREW_WRITER_MODEL:-claude-sonnet-5-5-medium}"
if [[ $# -ne 1 || ! -f "$1" || ! -r "$1" ]]; then
  echo "usage: tools/agy/write.sh PROMPT_FILE (one readable file)" >&2
  exit 2
fi
prompt_file="$1"
if ! grep -q -- '^## Allowed edit surfaces' "$prompt_file"; then
  echo "error: $prompt_file has no '## Allowed edit surfaces' section" >&2
  exit 2
fi

repo_root="$(git rev-parse --show-toplevel)"
# The writer rules, without the sub-agent front matter (everything after the second '---' line).
rules="$(awk 'f>=2{print} /^---$/{f++}' "$repo_root/.claude/agents/tickbrew-writer.md")"

preamble="$rules

Running under agy: do not call any memory or Engram tools (headless mode cancels on denied tools).
Allowed terminal commands (each call one simple command, run from the repository root): cargo, npm, npx, node,
mktemp, cp, curl, kill, ps, pgrep, sleep, ls, cat, head, tail, wc, grep, rg, find, stat, diff, sort, uniq, tr, cut,
echo, pwd, which, realpath, du, df, date, rustc, git status, git diff. Never cd, never chain or pipe commands
(no &&, no semicolons, no pipes), no shell (bash/sh), no env prefixes, no git stash/checkout/commit: a command
outside this list cancels the whole run. To show RED, write the test first and run it before implementing.
Read files (read_file, list and search tools) only inside $repo_root and the cargo registry sources: any other path,
/tmp, a scratch directory, ../ or the home directory included, cancels the whole run. Show a scratch file with cat.
Build and test commands already run with CARGO_BUILD_JOBS=2 from the environment.
Start your final report with the line: ## Report"

answer="$(mktemp)"
settings="$(mktemp)"
trap 'rm -f -- "$answer" "$settings"' EXIT
# agy asks a permission for its read_file tool: the worktree and the public dependency sources, nothing else.
read_dirs=("$repo_root")
registry="${CARGO_HOME:-$HOME/.cargo}/registry/src"
[[ -d "$registry" ]] && read_dirs+=("$registry")
settings_with_reads "$here/write-settings.json" "$settings" "${read_dirs[@]}"
status=0
cd "$repo_root"
# --print takes the prompt as its value, so it goes last and attached.
CARGO_BUILD_JOBS=2 run_agy --model "$model" --mode accept-edits --sandbox --settings="$settings" \
  --disable-slash-commands --print="$preamble

$(cat -- "$prompt_file")" >"$answer" || status=$?
cat -- "$answer"
if [[ $status -ne 0 ]]; then
  exit "$status"
fi
if ! grep -q '^## Report' "$answer"; then
  echo "error: the writer returned no '## Report' section (a tool was likely denied mid-run)" >&2
  exit 4
fi
