"""The Deployment rollout scenarios, driven through the API.

deployment-rollout-e2e.sh runs the shipped control plane and calls this
with the API's port and an operator's bearer token. Every object is created
and changed through the API; a Pod turns Ready by a PATCH of its status,
as a kubelet reports it. Exits non-zero, saying why, at the first broken
expectation.

    python3 -B scripts/support/rollout_drv.py <port> <token-file>
"""
import json
import os
import socket
import ssl
import sys
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import tplhash  # noqa: E402

PORT = int(sys.argv[1])
TOKEN = open(sys.argv[2]).read().strip()
NS = "default"
APPS = f"/apis/apps/v1/namespaces/{NS}"
CORE = f"/api/v1/namespaces/{NS}"
MERGE = "application/merge-patch+json"


class Failed(Exception):
    pass


def request(method, path, body=None, ctype="application/json"):
    """One request over a fresh TLS connection: (status, raw body)."""
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    ctx.check_hostname = False
    ctx.verify_mode = ssl.CERT_NONE
    ctx.minimum_version = ssl.TLSVersion.TLSv1_3
    b = b"" if body is None else (body if isinstance(body, bytes) else json.dumps(body, separators=(",", ":")).encode())
    try:
        raw = socket.create_connection(("127.0.0.1", PORT), timeout=10)
        s = ctx.wrap_socket(raw, server_hostname="localhost")
        s.sendall((f"{method} {path} HTTP/1.1\r\nHost: localhost\r\n"
                   f"Authorization: Bearer {TOKEN}\r\nContent-Type: {ctype}\r\n"
                   f"Content-Length: {len(b)}\r\nConnection: close\r\n\r\n").encode() + b)
        buf = b""
        s.settimeout(10)
        try:
            while True:
                chunk = s.recv(65536)
                if not chunk:
                    break
                buf += chunk
        except (socket.timeout, ssl.SSLError):
            pass
        s.close()
    except OSError:
        return 0, b""
    head, _, rest = buf.partition(b"\r\n\r\n")
    if not head:
        return 0, b""
    status = int(head.split(b"\r\n", 1)[0].split(b" ", 2)[1])
    if b"transfer-encoding: chunked" in head.lower():
        out, p = b"", 0
        while True:
            e = rest.find(b"\r\n", p)
            if e < 0:
                break
            n = int(rest[p:e].split(b";")[0] or b"0", 16)
            if n == 0:
                break
            out += rest[e + 2:e + 2 + n]
            p = e + 2 + n + 2
        rest = out
    return status, rest


def call(method, path, body=None, ctype="application/json", ok=(200, 201)):
    st, raw = request(method, path, body, ctype)
    if st not in ok:
        raise Failed(f"{method} {path} -> {st}: {raw[:300]!r}")
    return raw


def jget(path):
    st, raw = request("GET", path)
    if st != 200:
        return None
    try:
        return json.loads(raw)
    except ValueError:
        return None


def until(what, fn, secs=90, tick=0.3, step=None):
    """fn() until it returns a truthy value; `step` runs before each try."""
    end = time.time() + secs
    last = None
    while time.time() < end:
        if step:
            step()
        try:
            last = fn()
        except Failed as e:
            last = None
            why = str(e)
        else:
            why = None
        if last:
            return last
        time.sleep(tick)
    raise Failed(f"timed out: {what}" + (f" ({why})" if why else ""))


def say(msg):
    print("   " + msg, flush=True)


# --- objects -------------------------------------------------------------

def template(app, image):
    return {"metadata": {"labels": {"app": app}},
            "spec": {"containers": [{"name": "web", "image": image}]}}


def deployment(name, replicas, image, **spec):
    s = {"replicas": replicas, "selector": {"matchLabels": {"app": name}}}
    s.update(spec)
    s["template"] = template(name, image)
    return {"apiVersion": "apps/v1", "kind": "Deployment",
            "metadata": {"name": name, "namespace": NS}, "spec": s}


def dep(name):
    d = jget(f"{APPS}/deployments/{name}")
    if d is None:
        raise Failed(f"GET deployment {name}")
    return d


def dep_hash(name):
    """The hash of the Deployment's template, from the bytes the API serves."""
    return tplhash.fnv1a(tplhash.template_bytes(call("GET", f"{APPS}/deployments/{name}")))


def replicasets(name):
    """The ReplicaSets the Deployment owns, by name."""
    lst = jget(f"{APPS}/replicasets") or {}
    out = {}
    for rs in lst.get("items", []):
        md = rs.get("metadata", {})
        if md.get("deletionTimestamp"):
            continue
        owners = md.get("ownerReferences") or []
        if any(o.get("kind") == "Deployment" and o.get("name") == name for o in owners):
            out[md["name"]] = rs
    return out


def pods(app):
    lst = jget(f"{CORE}/pods?labelSelector=app%3D{app}") or {}
    return [p for p in lst.get("items", []) if not p.get("metadata", {}).get("deletionTimestamp")]


def is_ready(p):
    return any(c.get("type") == "Ready" and c.get("status") == "True"
               for c in (p.get("status") or {}).get("conditions") or [])


def make_ready(app, limit=None):
    """The live Pods of `app` (at most `limit`) reported Ready, as their
    kubelet would."""
    todo = [p for p in pods(app) if not is_ready(p)][:limit]
    for p in todo:
        now = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        request("PATCH", f"{CORE}/pods/{p['metadata']['name']}/status",
                {"status": {"phase": "Running",
                            "conditions": [{"type": "Ready", "status": "True",
                                            "lastTransitionTime": now}]}}, MERGE)
    return len(todo)


def cond(d, kind):
    for c in (d.get("status") or {}).get("conditions") or []:
        if c.get("type") == kind:
            return c
    return {}


def revision(obj):
    return ((obj.get("metadata") or {}).get("annotations") or {}).get("deployment.kubernetes.io/revision")


def spec_rep(rs):
    return (rs.get("spec") or {}).get("replicas", 1)


def complete(name, want, h):
    """The Deployment at `want` Pods of template `h`, every count settled."""
    d = dep(name)
    st = d.get("status") or {}
    sets = replicasets(name)
    new = sets.get(f"{name}-{h}")
    if new is None or spec_rep(new) != want:
        return None
    if any(spec_rep(rs) != 0 or (rs.get("status") or {}).get("replicas", 0) != 0
           for n, rs in sets.items() if n != f"{name}-{h}"):
        return None
    if (st.get("replicas"), st.get("updatedReplicas"), st.get("readyReplicas"),
            st.get("availableReplicas")) != (want, want, want, want):
        return None
    if st.get("unavailableReplicas", 0) != 0:
        return None
    if cond(d, "Available").get("status") != "True":
        return None
    p = cond(d, "Progressing")
    if (p.get("status"), p.get("reason")) != ("True", "NewReplicaSetAvailable"):
        return None
    gen = (d.get("metadata") or {}).get("generation", 0)
    if st.get("observedGeneration", 0) != gen:
        return None
    return d, sets


def check_new_rs(name, h, rev):
    """The template's ReplicaSet: named, selected and labelled by the hash."""
    rs = replicasets(name)[f"{name}-{h}"]
    sel = ((rs.get("spec") or {}).get("selector") or {}).get("matchLabels") or {}
    if sel.get("pod-template-hash") != h or sel.get("app") != name:
        raise Failed(f"{name}-{h}'s selector is {sel}")
    if revision(rs) != rev:
        raise Failed(f"{name}-{h} is at revision {revision(rs)}, not {rev}")
    if revision(dep(name)) != rev:
        raise Failed(f"deployment {name} is at revision {revision(dep(name))}, not {rev}")
    for p in pods(name):
        if p["metadata"]["labels"].get("pod-template-hash") == h:
            if not p["metadata"]["name"].startswith(f"{name}-{h}-"):
                raise Failed(f"pod {p['metadata']['name']} does not carry its ReplicaSet's name")


def roll(name, want, h, bounds=None, secs=120):
    """Pods made Ready until the rollout to `h` completes. With `bounds`, one
    Pod turns Ready a step and the bounds are sampled between, so the
    rollout walks through every step it takes."""
    def step():
        if bounds:
            bounds()
            make_ready(name, limit=1)
            bounds()
        else:
            make_ready(name)
    return until(f"{name} complete at {want} x {h}", lambda: complete(name, want, h),
                 secs=secs, step=step)


def wait_api():
    until("the API", lambda: request("GET", "/version")[0] == 200, secs=60, tick=1)
    # The seeded key reaches the verifier through the replicated log: a 503
    # or 403 in the first seconds is that import, not a verdict.
    until("an authenticated list", lambda: request("GET", f"{APPS}/deployments")[0] == 200,
          secs=90, tick=1)


def keep_node(name="node-1"):
    """The seeded node renews its lease, as its kubelet would, so the
    scheduler keeps a node to place Pods on: its status written ready with
    a new heartbeat every 5 s (a lease runs 30 s)."""
    def beat():
        while True:
            request("PATCH", f"/api/v1/nodes/{name}/status",
                    {"status": {"ready": True, "heartbeat": int(time.monotonic() * 1000)}}, MERGE)
            time.sleep(5)
    threading.Thread(target=beat, daemon=True).start()


# --- scenarios -----------------------------------------------------------

def rolling():
    """RollingUpdate 4 replicas, maxSurge 1, maxUnavailable 1; then undo."""
    name, want, surge, unav = "web", 4, 1, 1
    call("POST", f"{APPS}/deployments", deployment(
        name, want, "nginx:1",
        strategy={"type": "RollingUpdate",
                  "rollingUpdate": {"maxSurge": surge, "maxUnavailable": unav}}))
    h1 = dep_hash(name)
    roll(name, want, h1)
    check_new_rs(name, h1, "1")
    say(f"v1: {name}-{h1} at 4, status 4/4/4/4, Available, NewReplicaSetAvailable, revision 1")

    call("PATCH", f"{APPS}/deployments/{name}",
         {"spec": {"template": {"spec": {"containers": [{"name": "web", "image": "nginx:2"}]}}}}, MERGE)
    h2 = dep_hash(name)
    if h2 == h1:
        raise Failed("a changed template kept its hash")
    seen = {"max_rs": 0, "min_ready": want, "samples": 0}

    def bounds():
        sets = replicasets(name)
        total = sum(spec_rep(rs) for rs in sets.values())
        ready = sum(1 for p in pods(name) if is_ready(p))
        seen["max_rs"] = max(seen["max_rs"], total)
        seen["min_ready"] = min(seen["min_ready"], ready)
        seen["samples"] += 1
        if total > want + surge:
            raise SystemExit(f"FAIL: the ReplicaSets hold {total} replicas, past {want} + maxSurge {surge}: "
                             + str({n: spec_rep(r) for n, r in sets.items()}))
        if ready < want - unav:
            raise SystemExit(f"FAIL: {ready} Ready Pods, below {want} - maxUnavailable {unav}")
    roll(name, want, h2, bounds=bounds)
    check_new_rs(name, h2, "2")
    if revision(replicasets(name)[f"{name}-{h1}"]) != "1":
        raise Failed(f"{name}-{h1} lost its revision")
    say(f"v2: {name}-{h2} at 4, {name}-{h1} at 0; over {seen['samples']} samples at most "
        f"{seen['max_rs']} replicas (<= 5) and at least {seen['min_ready']} Ready (>= 3)")

    # Undo, as kubectl does it: the previous ReplicaSet's template put back.
    # A PUT states the resourceVersion it read: a status written since is a
    # 409, and the read is taken again.
    def put_back():
        d = dep(name)
        d["spec"]["template"] = template(name, "nginx:1")
        d.pop("status", None)
        st, raw = request("PUT", f"{APPS}/deployments/{name}", d)
        if st not in (200, 201, 409):
            raise Failed(f"PUT deployment {name} -> {st}: {raw[:300]!r}")
        return st != 409
    until("the v1 template put back", put_back, secs=30)
    h = dep_hash(name)
    if h != h1:
        raise Failed(f"the v1 template put back hashes {h}, not {h1}")
    _, sets = roll(name, want, h1)
    if set(sets) != {f"{name}-{h1}", f"{name}-{h2}"}:
        raise Failed(f"undo made a ReplicaSet: {sorted(sets)}")
    check_new_rs(name, h1, "3")
    say(f"undo: {name}-{h1} scaled back to 4 and renumbered revision 3; no new ReplicaSet")
    return name, want, h1, h2


def paused_and_history(name, want, h1, h2):
    call("PATCH", f"{APPS}/deployments/{name}", {"spec": {"paused": True}}, MERGE)
    call("PATCH", f"{APPS}/deployments/{name}",
         {"spec": {"template": {"spec": {"containers": [{"name": "web", "image": "nginx:3"}]}}}}, MERGE)
    h3 = dep_hash(name)
    until("Progressing Unknown DeploymentPaused",
          lambda: (cond(dep(name), "Progressing").get("status"),
                   cond(dep(name), "Progressing").get("reason")) == ("Unknown", "DeploymentPaused"))
    time.sleep(4)
    sets = replicasets(name)
    if f"{name}-{h3}" in sets:
        raise Failed("a paused Deployment made a ReplicaSet for its new template")
    if spec_rep(sets[f"{name}-{h1}"]) != want:
        raise Failed("a paused Deployment moved its ReplicaSet")
    say(f"paused: template changed, no {name}-{h3}; Progressing Unknown DeploymentPaused")

    call("PATCH", f"{APPS}/deployments/{name}", {"spec": {"paused": False}}, MERGE)
    roll(name, want, h3)
    check_new_rs(name, h3, "4")
    say(f"resumed: {name}-{h3} at 4, revision 4")

    sets = replicasets(name)
    if set(sets) != {f"{name}-{h1}", f"{name}-{h2}", f"{name}-{h3}"}:
        raise Failed(f"revisionHistoryLimit 10 kept {sorted(sets)}")
    call("PATCH", f"{APPS}/deployments/{name}", {"spec": {"revisionHistoryLimit": 1}}, MERGE)
    until(f"{name}-{h2} deleted past revisionHistoryLimit 1",
          lambda: set(replicasets(name)) == {f"{name}-{h1}", f"{name}-{h3}"}, secs=60)
    time.sleep(2)
    if set(replicasets(name)) != {f"{name}-{h1}", f"{name}-{h3}"}:
        raise Failed(f"revisionHistoryLimit 1 left {sorted(replicasets(name))}")
    say(f"revisionHistoryLimit 1: {name}-{h2} (revision 2) deleted, {name}-{h1} (revision 3) kept")


def recreate():
    name, want = "rec", 2
    call("POST", f"{APPS}/deployments", deployment(name, want, "nginx:1", strategy={"type": "Recreate"}))
    h1 = dep_hash(name)
    roll(name, want, h1)
    call("PATCH", f"{APPS}/deployments/{name}",
         {"spec": {"template": {"spec": {"containers": [{"name": "web", "image": "nginx:2"}]}}}}, MERGE)
    h2 = dep_hash(name)
    seen = {"overlap": 0, "samples": 0}

    def bounds():
        hs = [p["metadata"]["labels"].get("pod-template-hash") for p in pods(name)]
        seen["samples"] += 1
        if h1 in hs and h2 in hs:
            raise SystemExit(f"FAIL: Recreate ran Pods of both templates at once: {hs}")
        sets = replicasets(name)
        new = sets.get(f"{name}-{h2}")
        old = sets.get(f"{name}-{h1}")
        if new and old and spec_rep(new) > 0 and spec_rep(old) > 0:
            raise SystemExit("FAIL: Recreate scaled the new ReplicaSet up before the old one was down")
    roll(name, want, h2, bounds=bounds)
    say(f"Recreate: {name}-{h1} down before {name}-{h2} up ({seen['samples']} samples, no overlap)")


def deadline():
    name = "slow"
    call("POST", f"{APPS}/deployments", deployment(name, 1, "nginx:1", progressDeadlineSeconds=3))
    h = dep_hash(name)
    until("unavailableReplicas 1 before the deadline",
          lambda: (dep(name).get("status") or {}).get("unavailableReplicas") == 1, secs=30)
    t0 = time.time()
    until("Progressing False ProgressDeadlineExceeded",
          lambda: (cond(dep(name), "Progressing").get("status"),
                   cond(dep(name), "Progressing").get("reason")) == ("False", "ProgressDeadlineExceeded"),
          secs=60)
    if cond(dep(name), "Available").get("status") != "False":
        raise Failed("Available is not False with no Pod available")
    say(f"progressDeadlineSeconds 3: ProgressDeadlineExceeded {time.time() - t0:.1f} s after the Pod was counted")
    roll(name, 1, h)
    say("the Pod Ready: Progressing True NewReplicaSetAvailable again")


def min_ready():
    """minReadySeconds 3: a Ready Pod counts as available 3 s later."""
    name = "mr"
    call("POST", f"{APPS}/deployments", deployment(name, 1, "nginx:1", minReadySeconds=3))
    h = dep_hash(name)
    rsn = f"{name}-{h}"
    until(f"{rsn} with minReadySeconds 3",
          lambda: (replicasets(name).get(rsn, {}).get("spec") or {}).get("minReadySeconds") == 3)
    until(f"a Pod of {rsn}", lambda: pods(name))
    st = lambda: (replicasets(name).get(rsn, {}).get("status") or {})
    # t0: the last time the Pod was reported Ready, its condition's time.
    t = {"t0": time.time()}

    def report():
        if make_ready(name):
            t["t0"] = time.time()
    try:
        until(f"{rsn} readyReplicas 1", lambda: st().get("readyReplicas") == 1, secs=30, step=report)
    except Failed:
        print("   pods:", json.dumps([(p["metadata"]["name"], p.get("status")) for p in pods(name)])[:800])
        print("   rs status:", json.dumps(st())[:400])
        print("   nodes:", json.dumps([(n["metadata"]["name"], n.get("status"))
                                       for n in (jget("/api/v1/nodes") or {}).get("items", [])])[:600])
        raise
    t0 = t["t0"]
    if st().get("availableReplicas", 0) != 0 and time.time() - t0 < 1.5:
        raise Failed(f"{rsn} counted its Pod available as soon as it was Ready")
    until(f"{rsn} availableReplicas 1", lambda: st().get("availableReplicas") == 1, secs=30, tick=0.2)
    took = time.time() - t0
    if took < 2.0:
        raise Failed(f"{rsn}'s Pod counted available {took:.1f} s after Ready, inside minReadySeconds 3")
    roll(name, 1, h)
    say(f"minReadySeconds 3: Ready, then available {took:.1f} s later; the Deployment complete")


def main():
    wait_api()
    keep_node()
    try:
        name, want, h1, h2 = rolling()
        paused_and_history(name, want, h1, h2)
        recreate()
        deadline()
        min_ready()
    except Failed as e:
        print(f"FAIL: {e}", flush=True)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
