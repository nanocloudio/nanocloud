#!/usr/bin/env bash
# Every baked Chronicle param must still match the .plan it was compiled from.
#
# A compiled decision carried in a graph has no link back to its source. Edit
# the .plan and the graph keeps the old bytes — and a stale decision does NOT
# error, it decides something else. Moving two key parts between fields, say,
# leaves a graph probing `/replicasets.apps/default` instead of
# `.../default/web`: every owner looks absent and a live-owned pod is
# collected, visible only to a test that asserts that exact case.
#
# So every graph carrying a param declares its provenance:
#
#     # chronicle-source: <path-to-.plan> <entry>
#     decision: {hex: "<hex>"}
#
# and this recompiles each one and compares. The param stays baked in the graph
# because a deb ships no compiler; this is what stops it drifting silently.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
. "$ROOT/scripts/fluxor-env.sh"
. "$ROOT/scripts/chronicle-params.sh"
command -v fluxor >/dev/null || { echo "FAIL: fluxor CLI not on PATH"; exit 1; }

checked=0
fails=0
while IFS= read -r graph; do
  # Pair each `chronicle-source:` marker with the param line that follows —
  # a decision container (`program:` or a store module's `decision:`) OR a
  # stage IR container (`ir:` or store_watch's `ir_stages:`), whichever comes
  # FIRST. Matching only one key was not merely incomplete: a marker sitting
  # above the other kind of param would scan past it and pair with the NEXT node's
  # decision, so one param went unchecked and another was checked against the
  # wrong source.
  python3 - "$graph" > /tmp/nc-drift-$$.txt <<'PY'
import re, sys
lines = open(sys.argv[1]).read().split("\n")
for i, l in enumerate(lines):
    # A decode program: `# rd-source: <path.rd>` above `decode: {hex: "<hex>"}`.
    r = re.search(r'rd-source:\s*(\S+)', l)
    if r:
        for j in range(i + 1, min(i + 12, len(lines))):
            d = re.search(r'decode:\s*\{hex:\s*"([0-9a-f]+)"\}', lines[j])
            if d:
                print(r.group(1), "-", "decode", d.group(1))
                break
        continue
    m = re.search(r'chronicle-source:\s*(\S+)\s+(\S+)', l)
    if not m:
        continue
    for j in range(i + 1, min(i + 12, len(lines))):
        d = re.search(r'(?<![a-z_])(decision|program|ir_stages|ir|count_where):\s*\{hex:\s*"([0-9a-f]*)"\}', lines[j])
        if d:
            # An EMPTY param is one never baked (a graph landed from a tree
            # whose compiler was behind the ABI): refused here, not skipped.
            print(m.group(1), m.group(2), d.group(1), d.group(2) or "-unbaked-")
            if d.group(1) in ("ir_stages", "ir"):
                k = re.search(r'stage_kinds:\s*\{hex:\s*"([0-9a-f]*)"\}', lines[j + 1] if j + 1 < len(lines) else "")
                print(m.group(1), m.group(2), "stage_kinds", k.group(1) if k else "-")
            break
PY
  while read -r plan entry kind baked; do
    [ -n "$baked" ] || continue
    checked=$((checked + 1))
    if [ "$baked" = "-unbaked-" ]; then
      echo "   FAIL $graph: $plan $entry is NOT BAKED (an empty param) — run scripts/chronicle-rebake.sh $graph"
      fails=$((fails + 1)); continue
    fi
    if [ "$kind" = "decode" ]; then
      fresh="$(python3 "$ROOT/scripts/rdasm.py" "$ROOT/$plan")"
    elif [ "$kind" = "ir_stages" ] || [ "$kind" = "ir" ]; then
      fresh="$(nc_stages "$ROOT/$plan" "$entry")"
    elif [ "$kind" = "stage_kinds" ]; then
      fresh="$(nc_stage_kinds "$ROOT/$plan" "$entry")"; fresh="${fresh:--}"
    else
      fresh="$(nc_decision "$ROOT/$plan" "$entry")"
    fi
    if [ -z "$fresh" ]; then
      echo "   FAIL $graph: could not compile $plan $entry"; fails=$((fails + 1)); continue
    fi
    if [ "$fresh" != "$baked" ]; then
      echo "   FAIL $graph: the baked param is STALE against $plan $entry"
      echo "        recompile and update the graph — a stale decision does not error, it decides something else"
      fails=$((fails + 1)); continue
    fi
    echo "   ok   $(basename "$graph") <- $(basename "$plan") $entry ($kind)"
  done < /tmp/nc-drift-$$.txt
  rm -f /tmp/nc-drift-$$.txt
done < <(
  # The shipped graphs, and every E2E that composes its own graph with baked
  # params inline — a stale param there makes the test prove the wrong chain.
  grep -rl 'chronicle-source:' "$ROOT/packaging" 2>/dev/null
  grep -l 'chronicle-source:' "$ROOT"/scripts/*-e2e.sh 2>/dev/null | grep -v '/chronicle-param-drift-e2e.sh$'
)

[ "$checked" -gt 0 ] || { echo "FAIL: no chronicle-source markers found — the guard would pass vacuously"; exit 1; }
[ "$fails" -eq 0 ] || { echo "FAIL: $fails baked param(s) drifted"; exit 1; }
echo "== E2E green: all $checked baked Chronicle param(s) match their source =="
