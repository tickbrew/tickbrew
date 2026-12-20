#!/usr/bin/env bash
# Token and quota usage of one `codex exec` run, from its session file (~/.codex/sessions/**/rollout-*-<id>.jsonl).
#
# Usage: tools/codex/usage.sh SESSION_ID_OR_LOG
#   SESSION_ID_OR_LOG is the session id, or the stderr log of tools/codex/write.sh (its "session id:" line is read).
# Prints one line: model, input, cached input, uncached input, output, reasoning output, total tokens, and the 5-hour
# and weekly quota percentages used at the first and last token count of the run.
# Reads only the session file of that run; prints no account names or emails.
set -euo pipefail

if [[ $# -ne 1 ]]; then
  echo "usage: tools/codex/usage.sh SESSION_ID_OR_LOG" >&2
  exit 2
fi
id="$1"
if [[ -f "$id" ]]; then
  id="$(grep -m1 -oE 'session id: [0-9a-f-]+' "$id" | awk '{print $3}')"
fi
[[ -n "$id" ]] || { echo "error: no session id" >&2; exit 2; }
file="$(find "${CODEX_HOME:-$HOME/.codex}/sessions" -name "rollout-*-$id.jsonl" -print -quit)"
[[ -n "$file" ]] || { echo "error: no session file for $id" >&2; exit 2; }

python3 -I - "$file" <<'EOF'
import json, sys
model, first, last = "?", None, None
with open(sys.argv[1]) as f:
    for line in f:
        try:
            d = json.loads(line)
        except ValueError:
            continue
        p = d.get("payload") or {}
        if isinstance(p, dict) and p.get("model"):
            model = p["model"]
        if isinstance(p, dict) and p.get("type") == "token_count" and p.get("info"):
            first = first or p
            last = p
if not last:
    sys.exit("error: no token count in the session file")
u = last["info"]["total_token_usage"]
def pct(ev, key):
    r = (ev.get("rate_limits") or {}).get(key) or {}
    return r.get("used_percent", "?")
print(f"model={model} input={u['input_tokens']} cached={u['cached_input_tokens']} "
      f"uncached={u['input_tokens'] - u['cached_input_tokens']} output={u['output_tokens']} "
      f"reasoning={u['reasoning_output_tokens']} total={u['total_tokens']} "
      f"quota_5h_used%={pct(first, 'primary')}->{pct(last, 'primary')} "
      f"quota_week_used%={pct(first, 'secondary')}->{pct(last, 'secondary')}")
EOF
