#!/usr/bin/env python3
"""Lower graphs: every build step a graph gives a blob param, replaced by the
bytes it builds, and nothing else changed.

    lower_graphs.py <root> <out-dir> <graph>...

Writes each graph to <out-dir>/<its directory's name>/<its name>. The source
graphs give each program as a build step (`build: "@plan_compiler"`, `from:` a
plan beside the source); what ships, what the rig boots and what the E2Es
run are these copies, so no node compiles and every consumer runs the bytes
one build made.

Fluxor's own resolve pass (`fluxor build --emit=graph`) writes the bytes, so
they are exactly what building the source graph would carry. That pass
writes a whole graph anew, though, and a node's graph is still assembled from
these files as text (packaging/debian/nanocloud-graph.sh splices fragments
and templates that are not graphs on their own). So the steps are lifted out
into one graph of their own, one module each of the type that carries the
param, resolved there in one command (alike steps run once, the rest side by
side, each cached by its inputs), and each step's lines are replaced in place
by `<param>: {hex: "…"}`. Every other line is kept as written.

Nothing is done when no input changed since the last lowering: `<out-dir>/
.inputs` holds the digest of every graph, every file a step builds from, the
lock and this file. Under `FLUXOR_ASSET_CACHE=verify` (as `fluxor ci` runs
everything) the steps are run again and held to the bytes their cache holds,
once for those inputs (`<out-dir>/.verified`), so the first e2e of a run pays
for it and the rest read the copies.
"""
import hashlib
import os
import re
import subprocess
import sys

STEP_KEY = re.compile(r'^(\s*)([a-z_][a-z_0-9]*):\s*$')
BUILD = re.compile(r'^(\s*)build:\s*"?(@[A-Za-z_][\w-]*)"?\s*$')
FROM = re.compile(r'^(\s*)from:\s*(.+?)\s*$')
ITEM = re.compile(r'^(\s*)- name:\s*"?([^"\s]+)"?\s*$')
TYPE = re.compile(r'^(\s*)type:\s*"?([^"\s]+)"?\s*$')
TARGET = re.compile(r'^target:\s*"?([^"\s]+)"?\s*$', re.M)


def fail(msg):
    sys.stderr.write(f"lower-graphs: {msg}\n")
    sys.exit(1)


def indent(line):
    return len(line) - len(line.lstrip(" "))


def steps_of(path, lines):
    """Each step: (first line, end line, key indent, key, module type, block lines)."""
    out = []
    i = 0
    while i < len(lines):
        k = STEP_KEY.match(lines[i])
        b = BUILD.match(lines[i + 1]) if k and i + 1 < len(lines) else None
        if not (k and b and indent(lines[i + 1]) > len(k.group(1))):
            if re.match(r'^\s*(- )?build:', lines[i]) and not (i and STEP_KEY.match(lines[i - 1])):
                fail(f"{path}:{i + 1}: a build step in a form this lowering does not read "
                     "(write it as `<param>:` then `build:`, `from:`, `params:` beneath)")
            i += 1
            continue
        ind = len(k.group(1))
        j = i + 1
        while j < len(lines) and lines[j].strip() and indent(lines[j]) > ind:
            j += 1
        # The module the param belongs to: the nearest `- name:` above it,
        # less indented; its type is its `type:`, or its name.
        mtype = None
        for u in range(i - 1, -1, -1):
            m = ITEM.match(lines[u])
            if m and len(m.group(1)) < ind:
                mtype = m.group(2)
                for w in range(u + 1, len(lines)):
                    if w == i:
                        continue
                    t = TYPE.match(lines[w])
                    if t and len(t.group(1)) == len(m.group(1)) + 2:
                        mtype = t.group(2)
                        break
                    nxt = ITEM.match(lines[w])
                    if (nxt and len(nxt.group(1)) <= len(m.group(1))) or (
                            lines[w].strip() and indent(lines[w]) <= len(m.group(1)) and not lines[w].lstrip().startswith("#")
                            and not lines[w].lstrip().startswith("- ")):
                        break
                break
        if mtype is None:
            fail(f"{path}:{i + 1}: a build step outside any module")
        out.append((i, j, ind, k.group(2), mtype, lines[i + 1:j]))
        i = j
    return out


def absolute_from(block, base):
    res = []
    for l in block:
        m = FROM.match(l)
        if m:
            v = m.group(2).strip('"\'')
            if not v.startswith("@") and not v.startswith("${") and not os.path.isabs(v):
                v = os.path.normpath(os.path.join(base, v))
            l = f'{m.group(1)}from: "{v}"'
        res.append(l)
    return res


def sources_of(block, base):
    for l in block:
        m = FROM.match(l)
        if m:
            v = m.group(2).strip('"\'')
            if not v.startswith("@") and not v.startswith("${"):
                yield v if os.path.isabs(v) else os.path.normpath(os.path.join(base, v))


def main():
    if len(sys.argv) < 4:
        fail("usage: lower_graphs.py <root> <out-dir> <graph>...")
    root, outdir, graphs = os.path.abspath(sys.argv[1]), os.path.abspath(sys.argv[2]), sys.argv[3:]
    texts, found = {}, {}
    for g in graphs:
        g = os.path.abspath(g)
        texts[g] = open(g).read().split("\n")
        found[g] = steps_of(g, texts[g])

    h = hashlib.sha256()
    for extra in (os.path.join(root, "fluxor.lock"), os.path.abspath(__file__)):
        h.update(open(extra, "rb").read())
    for g in sorted(texts):
        h.update(g.encode() + b"\0" + "\n".join(texts[g]).encode())
        for s in found[g]:
            for src in sources_of(s[5], os.path.dirname(g)):
                if os.path.isfile(src):
                    h.update(src.encode() + b"\0" + open(src, "rb").read())
    digest = h.hexdigest()
    verify = os.environ.get("FLUXOR_ASSET_CACHE") == "verify"
    stamp = os.path.join(outdir, ".verified" if verify else ".inputs")
    if os.path.exists(stamp) and open(stamp).read().strip() == digest:
        return

    # One graph of every step, per target: a step checks its program for the
    # target of the graph it is in (`${build:runtime}`).
    by_target = {}
    for g in sorted(texts):
        tm = TARGET.search("\n".join(texts[g]))
        tgt = tm.group(1) if tm else "linux"
        for n, s in enumerate(found[g]):
            by_target.setdefault(tgt, []).append((g, n, s))
    work = os.path.join(root, "target", "nanocloud", "lower")
    os.makedirs(work, exist_ok=True)
    bytes_of = {}
    for tgt, steps in sorted(by_target.items()):
        doc = [f"target: {tgt}", "modules:"]
        for idx, (g, n, s) in enumerate(steps):
            base = len(s[5][0]) - len(s[5][0].lstrip(" "))
            doc += [f"  - name: s{idx}", f"    type: {s[4]}", f"    {s[3]}:"]
            doc += ["      " + l[base:] for l in absolute_from(s[5], os.path.dirname(g))]
        doc.append("wiring: []")
        src = os.path.join(work, f"steps-{tgt}.yaml")
        dst = os.path.join(work, f"steps-{tgt}.resolved.yaml")
        open(src, "w").write("\n".join(doc) + "\n")
        r = subprocess.run(["fluxor", "build", src, "--emit=graph", "-o", dst, "--target", tgt],
                           cwd=root, capture_output=True, text=True)
        if r.returncode != 0:
            sys.stderr.write(r.stdout + r.stderr)
            fail(f"the steps of {len(steps)} param(s) for {tgt} did not build ({src})")
        import yaml
        resolved = {m["name"]: m for m in yaml.safe_load(open(dst))["modules"]}
        for idx, (g, n, s) in enumerate(steps):
            v = resolved.get(f"s{idx}", {}).get(s[3])
            if not isinstance(v, dict) or "hex" not in v:
                fail(f"{g}:{s[0] + 1}: {s[3]} resolved to no bytes")
            bytes_of[(g, n)] = v

    for g in sorted(texts):
        lines = list(texts[g])
        for n, s in reversed(list(enumerate(found[g]))):
            v = bytes_of[(g, n)]
            val = f'{{hex: "{v["hex"]}"'
            if v.get("requires"):
                val += ", requires: [" + ", ".join(v["requires"]) + "]"
            val += "}"
            lines[s[0]:s[1]] = [" " * s[2] + f"{s[3]}: {val}"]
        out = os.path.join(outdir, os.path.basename(os.path.dirname(g)), os.path.basename(g))
        os.makedirs(os.path.dirname(out), exist_ok=True)
        tmp = out + ".tmp"
        open(tmp, "w").write("\n".join(lines))
        os.replace(tmp, out)
    open(os.path.join(outdir, ".inputs"), "w").write(digest + "\n")
    if verify:
        open(stamp, "w").write(digest + "\n")


main()
