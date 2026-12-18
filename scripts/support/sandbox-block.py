#!/usr/bin/env python3
"""The container runtime block of packaging/debian/fluxor-sandbox.yaml.

    sandbox-block.py mods|wire [<graph>]  print the modules / wiring block
    sandbox-block.py sync <graph>...      rewrite each graph's embedded copy

The runtime (sandbox.plan and volume.plan over workload_effect) is stated
once, in that graph, between `# ── sandbox` markers. A graph that runs
sandboxes carries the same block between the same markers; `sync` makes each
copy the source's again after it changes. `mods` and `wire` read <graph>
when given: an e2e passes the lowered copy ($NC_GRAPHS/debian/), whose
programs are the bytes their build steps make, since the block it splices
runs in a graph elsewhere.
"""
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
START, END = "  # ── sandbox ─", "  # ── sandbox end"


def block(src, part):
    section = src[src.index("modules:\n"):src.index("\nwiring:")] if part == "mods" else src[src.index("wiring:\n"):]
    return section[section.index(START):section.index(END)].rstrip("\n")


SOURCE = os.path.join(ROOT, "packaging/debian/fluxor-sandbox.yaml")
given = sys.argv[2] if sys.argv[1] in ("mods", "wire") and len(sys.argv) > 2 else SOURCE
src = open(given).read()
if sys.argv[1] in ("mods", "wire"):
    print(block(src, sys.argv[1]))
elif sys.argv[1] == "sync":
    for path in sys.argv[2:]:
        text = open(path).read()
        out, rest = "", text
        for part in ("mods", "wire"):
            a = rest.index(START)
            b = rest.index(END, a)
            out += rest[:a] + block(src, part) + "\n"
            rest = rest[b:]
        open(path, "w").write(out + rest)
        print(f"{path}: synced")
