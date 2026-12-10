# Rooted E2Es

The graph E2Es here start a node as root: a `rooted` node
(`fluxor/.context/rfc_rootless_workloads.md`), which splits root across its own
identity and the `nanocloud-provider` and `nanocloud-secret` accounts. They
drive what only such a node has: block-device volumes, the host's network,
cgroup limits and the service unit.

They are not part of `make ci` or `make test`. `fluxor.toml`'s
`[ci.test] scripts` glob (`scripts/*-e2e.sh`) does not reach this directory,
so the ordinary gate needs no sudo and no system accounts. Run them on demand,
on a host set up for them:

```bash
sudo packaging/debian/nanocloud-layout.sh accounts rooted   # once per host
scripts/rooted/run.sh                     # every rooted E2E, one at a time
scripts/rooted/run.sh pod-spec volumes    # only these
```

The runner refuses to start without passwordless sudo and the accounts,
builds the modules, runs each E2E alone with `NANOCLOUD_REQUIRE_E2E=1` (a skip
fails), and names the log of every failure.

An E2E belongs here only while it needs `rooted`. A `user` node (the default
profile) runs isolated workloads and declares TUN devices, routes and egress
without root, so an E2E that can run on one moves back to `scripts/`.
