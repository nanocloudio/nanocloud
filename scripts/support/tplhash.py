"""A Deployment's pod-template-hash, as the Deployment controller computes it.

The hash is FNV-1a (32-bit) of the bytes of `spec.template` exactly as the
object is stored, written as 8 hex digits (store_source's `hash`,
_shared/rollout.rs). The Deployment's ReplicaSet for that template is
`<deployment>-<hash>`, and its Pods `<deployment>-<hash>-<i>`.

    python3 -B scripts/support/tplhash.py < deployment.json      # one hash
    python3 -B scripts/support/tplhash.py '<json>'                # the same
"""
import sys


def skip(b, i):
    """The index past the JSON value starting at `i`."""
    c = b[i:i + 1]
    if c == b'"':
        i += 1
        while i < len(b) and b[i:i + 1] != b'"':
            i += 2 if b[i:i + 1] == b"\\" else 1
        return i + 1
    if c in (b"{", b"["):
        depth, i = 0, i
        while i < len(b):
            ch = b[i:i + 1]
            if ch == b'"':
                i = skip(b, i)
                continue
            if ch in (b"{", b"["):
                depth += 1
            elif ch in (b"}", b"]"):
                depth -= 1
                if depth == 0:
                    return i + 1
            i += 1
        return i
    while i < len(b) and b[i:i + 1] not in (b",", b"}", b"]"):
        i += 1
    return i


def member(b, i, key):
    """The start of `key`'s value in the object at `i`, or None."""
    i += 1
    while i < len(b):
        while b[i:i + 1] in (b" ", b"\n", b"\t", b"\r", b","):
            i += 1
        if b[i:i + 1] == b"}":
            return None
        e = skip(b, i)
        k = b[i + 1:e - 1]
        i = e
        while b[i:i + 1] in (b" ", b":"):
            i += 1
        if k == key:
            return i
        i = skip(b, i)
    return None


def template_bytes(doc):
    s = member(doc, doc.index(b"{"), b"spec")
    t = member(doc, s, b"template")
    return doc[t:skip(doc, t)]


def fnv1a(data):
    h = 0x811C9DC5
    for x in data:
        h ^= x
        h = (h * 0x01000193) & 0xFFFFFFFF
    return "%08x" % h


if __name__ == "__main__":
    raw = sys.argv[1].encode() if len(sys.argv) > 1 else sys.stdin.buffer.read()
    print(fnv1a(template_bytes(raw)))
