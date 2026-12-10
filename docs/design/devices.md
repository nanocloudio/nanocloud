# Devices: claim tokens and the device signer

A customer's `Device` (`nanocloud.io/v1`, namespaced) is a microcontroller the
customer adopts into a namespace: it gets an identity, a certificate for its own
key, and a place on the namespace's MQTT broker. This is the contract Acorn's
managed cells expose (Acorn `docs/design/nanocloud-cells.md`); `device_pki`
(`modules/app/device_pki`) implements it, and its manifest is the wire contract.

```yaml
apiVersion: nanocloud.io/v1
kind: Device
metadata: {name: sensor-1, namespace: workshop}
spec:
  class: pico2w                      # a customer Device: adopted by claim
  certificate:
    lifetime: 24h                    # the default; clamped by the cell
    maxOffline: 720h                 # optional; unset = re-enroll however late
  revoked: false                     # true: no redemption, no re-enrollment
status:
  phase: Enrolled                    # Claimable, Enrolled, Revoked
  lastSeen: "2026-12-06T18:00:30Z"   # its latest enrollment or re-enrollment
  identity:
    spiffeId: spiffe://<td>/device/workshop/sensor-1
    keyFingerprint: sha256:<hex>     # of the 65-byte P-256 point
    certificateNotAfter: "2026-12-07T18:00:30Z"
    certificateLifetime: 24h         # what the certificate issued lasts
  mqtt:
    broker: mqtts://192.168.1.20:18831   # the namespace's broker, once Ready
    topicPrefix: t/<16 hex>/devices/sensor-1/
  conditions: [{type: Claimed, status: "True"}, {type: CertificateValid, status: "True"}]
```

The status never carries the token, the private key or the certificate itself.
`<16 hex>` is the start of the SHA-256 of the namespace's `metadata.uid`: unique
across namespaces and cells, naming neither.

## Adoption

1. **Claim.** Within a second of a Device with a `spec.class` appearing,
   `device_pki` mints a claim token `<id>.<secret>` (the bootstrap-token shape,
   `[a-z0-9]{6}.[a-z0-9]{16}`, from the CSPRNG), good for 24 hours. The offer it
   is checked against, `/device-claims/<id>`, holds the secret only as a hash and
   names the Device's namespace, name and uid. The Device reads `Claimable`.
2. **Claim.** `GET …/devices/<name>/claim` returns a `DeviceClaim`: the
   token and everything else a board needs (the API and broker endpoints, their
   CA and server names, the topic prefix) as a flat `provision` map that `fluxor
   provision` writes into the board's provisioning record (below). The customer
   builds their own graph, which includes the `nanocloud_device` stack; the
   cell never builds or serves an image, and Wi-Fi settings never reach it. The
   board's side is Acorn's `docs/design/device-provisioning.md`.
3. **Redeem.** On first boot the device makes a P-256 key and sends one request:

   ```http
   POST /apis/certificates.k8s.io/v1/certificatesigningrequests
   Authorization: Bearer <id>.<secret>

   {"apiVersion":"certificates.k8s.io/v1","kind":"CertificateSigningRequest",
    "metadata":{"name":"device-<id>"},
    "spec":{"signerName":"nanocloud.io/device","request":"<base64 PEM PKCS#10>"}}
   ```

   The 201 carries `status.certificate` (base64 PEM) and an `Approved`
   condition. The identity comes from the offer, never from the request; the
   request's own signature proves the key. The first key to redeem a token
   binds it: another key under it is 403.
4. **Retry.** The same request again is 409 `AlreadyExists`, and
   `GET …/certificatesigningrequests/device-<id>` under the same token reads the
   CSR back. A device that lost the answer does that.
5. The Device reads `Enrolled` and the token is emptied from the plane.

A Device deleted and created again under its name is a new uid: it is minted a
new token and the earlier one is withdrawn (401).

`status.lastSeen` is when the Device last enrolled or re-enrolled (RFC 3339):
the cheap liveness there is until the broker reports a connection.

## The claim

```http
GET /apis/nanocloud.io/v1/namespaces/workshop/devices/sensor-1/claim
```

```json
{"apiVersion":"nanocloud.io/v1","kind":"DeviceClaim",
 "device":{"namespace":"workshop","name":"sensor-1","uid":"<uid>"},
 "expires":"2026-12-02T10:00:00Z",
 "provision":{
   "device.name":"sensor-1",
   "enroll.authority":"192.168.1.20:7443",
   "enroll.server_name":"kubernetes.default.svc.cluster.local",
   "enroll.ca":"-----BEGIN CERTIFICATE-----\n…","enroll.token":"abc123.0123456789abcdef",
   "mqtt.authority":"192.168.1.20:18831","mqtt.server_name":"mqtt.<td>",
   "mqtt.ca":"-----BEGIN CERTIFICATE-----\n…",
   "mqtt.topic_prefix":"t/<16 hex>/devices/sensor-1/","mqtt.client_id":"sensor-1"}}
```

Every value is a string and the CAs are PEM. `expires` is the token's expiry.
Once the token is redeemed `enroll.token` is `""` and `expires` is omitted, and
the claim still provisions the same board, which re-enrolls by its key. The
key stays, empty: on the board a `${provision:enroll.token}` whose key is
missing leaves the whole `device_enroll` module unconstructed, while an empty
value writes no param entry, which is no token. It is a read with
no side effects, answered by `device_pki` on the request path after `rbac`
(between `scoped` and `gate`), under its own RBAC resource `devices/claim`:
`get` on `devices` does not reach it (403). A Device of any `spec.class` is
claimed alike: a board (`pico2w`) or a customer's tool (`host`).

- `enroll.*` are `device_pki`'s params: `enroll_authority` (the API's
  `host:port` as a board dials it), `enroll_server_name` (the name its
  certificate carries; `kubernetes.default.svc.cluster.local` in the packaged
  graph) and `enroll_ca` (PEM, or `"${file:<pem>}"`). With `enroll_ca` unset
  the CA is the cell authority's own, asked once of `certificate_endpoint`
  (`GET /pki/ca`): the one the API's certificate chains to when the node's
  peer trust is the authority.
- **Where a board dials** is rendered per node, as every other per-host
  value of the packaged graph is (`nanocloud-graph.sh`, from
  `/etc/nanocloud.io/cluster.env` or the environment):
  `NANOCLOUD_DEVICE_ADDRESS`, by default `NANOCLOUD_NODE_ADDRESS` (the
  source address of the node's default route). `enroll_authority` is
  `<it>:<the API's port>` (the template's `http` port, 7443), and on a node
  that runs Pods `device_broker`'s `broker_host`/`broker_node` are it and
  this node (`NANOCLOUD_DEVICE_BROKER_HOST`/`_NODE` name another: a control
  plane that runs no Pods leaves the brokers off without them). With no
  address the values render empty and the claim answers 503.
- **Names, not addresses.** `enroll.server_name` and `mqtt.server_name` are
  DNS names, each in its certificate's SAN: the board's `tls` takes them as
  `verify_hostname`, which must be a name (an address there is refused at
  construction) and is matched against `dNSName`s alone. So a board dials
  the address and checks the name. For any other client that dials the
  address and checks it (mosquitto, `openssl -verify_ip`, kubectl at
  `https://<ip>`), the API's and the brokers' certificates also carry that
  address as an `iPAddress` SAN when it is IPv4 (node_pki's `ip`,
  device_broker's `broker_host`; kagi's `certificate_endpoint` issues them
  under `ip_sans: 1`).
- `mqtt.*` are the namespace's broker record (`/device-brokers/<ns>`, below);
  the topic prefix is the claim's.
- **503** with `Retry-After` until the broker record reads `Ready`, the claim
  is minted, the API's CA is known, and `enroll_authority` and the record's
  `authority` are each a dialable `host:port` (never an empty one, a bare
  host, port 0 or an unrendered placeholder); the Status says which, and `details.retryAfterSeconds` 5, which the
  HTTP front carries as `Retry-After: 5` (a 503 whose Status names no wait
  gets the front's default, 1). **404** for no such Device or one without `spec.class`,
  **409** for a revoked one, **405** for any verb but `get`.

The same record gives the Device's `status.mqtt.broker`, `mqtts://<authority>`,
once it is `Ready`; until then the status names `device_pki`'s `broker` param
(empty in the packaged graph).

## Lifetime, and never stranded

A certificate lasts the Device's `spec.certificate.lifetime` (a duration:
`24h`, `720h`, `90m`), a day when unset, clamped to the cell's `device_pki`
`min_lifetime_s`/`max_lifetime_s` (an hour and 90 days by default), and asked of
the authority per request (kagi's `lifetime_s`, itself clamped by the
authority's own bounds). `status.identity.certificateLifetime` reports what the
certificate issued actually lasts, read from it. Industrial users want it short;
a consumer device may sit unpowered for weeks.

So expiry never strands a device. A device **re-enrolls** with one request
signed by the key it enrolled, and needs neither a token nor a valid
certificate:

```http
POST /apis/certificates.k8s.io/v1/certificatesigningrequests

{"metadata":{"name":"device-<first 16 hex of SHA-256(point)>"},
 "spec":{"signerName":"nanocloud.io/device","request":"<base64 PEM PKCS#10, same key>"}}
```

It is answered 201 with a fresh certificate when the request's signature proves
the key, the key is the one the Device records (`/device-keys/<fp>` names the
Device, its claim names the key), the Device is the same uid, and it is not
revoked (`spec.revoked`). With `spec.certificate.maxOffline` set, it is refused
(403) once that long has passed since the last certificate expired: the
industrial choice, where a device gone that long is to be adopted again. Unset,
a device re-enrolls however late. Nothing is kept per re-enrollment but the
claim's facts, so a lost answer is the same request sent again.

**Renewal** is the same request while the certificate is valid, and a device
may present that certificate to the API's `tls` as it sends it (the listener
asks for one and requires none, `verify_peer: 2`): verified against the cell's
authority, it is accepted beside the request's own proof of the key, which is
what decides. An expired certificate is refused at the handshake, and the device
re-enrolls without one.

**Why this is safe.** Whoever holds the key could renew while the certificate was
valid anyway: a certificate adds nothing to the proof the key itself gives, so
requiring an unexpired one would only strand honest devices, not stop a thief.
What bounds a lost or revoked device is elsewhere. Revocation (`spec.revoked`,
or deleting the Device) stops every re-enrollment at once. The broker checks only
the CA and the expiry and is told of no revocation, so a revoked device keeps
broker access until its current certificate expires, and no longer: the
lifetime is that bound, and a short one makes it tight. `maxOffline` bounds the
other case, a key found in a device that was shelved: past it, the key buys
nothing.

| Answer | When |
| --- | --- |
| 201 | issued |
| 400 | `spec.request` is not a P-256 PKCS#10, or its signature does not verify |
| 401 | not a claim token, unknown or withdrawn, a wrong secret, or expired before it was bound |
| 403 | another key under a bound token; a signer other than `nanocloud.io/device`; a name other than `device-<id>` (re-enrollment: `device-<fp16>`); the Device recreated or revoked; another CSR read under the token; a re-enrollment by a key the Device does not record, or past `maxOffline` |
| 409 | issued already under this token and key |
| 503 | the store or the authority did not answer; the same request again finishes it |

A node's own link-end Devices (namespace `nanocloud-peers`, written by
`node_pki`) keep the older path: naming `spec.publicKey` is enough there, because
only the join's ServiceAccount may write them. Anywhere else a named key is
certified by nothing (`device.plan`).

`scripts/device-adoption-e2e.sh` proves all of the above on the packaged control
plane with openssl as the device: `enroll_authority` rendered per node (the
address given, the node's own by default, empty with none), the claim (503
until a broker record it seeds reads Ready and while that names no dialable
authority, 403 to a caller that may only get Devices, a TLS dial with its
`enroll.*` reaching the API, the API's certificate verified as `127.0.0.1` by
its iPAddress SAN, no token once redeemed, a `host` Device
claimed alike), `lastSeen`, the lifetime by the certificates issued (a
day by default, the floor and the ceiling), `maxOffline` by setting the claim's
recorded `notAfter` in the past, and expiry for real: with the floors lowered in
its graph, a 90 s certificate renewed under itself over mTLS, then refused at the
handshake once expired, and its key re-enrolled. `scripts/device-e2e.sh` proves
the `nanocloud-peers` path.

## The broker (device_broker)

`device_broker` (`modules/app/device_broker`) gives a namespace its MQTT
broker when the namespace has its first customer Device (a `spec.class`,
outside `nanocloud-peers`). Every second it walks the Devices and brings each
such namespace one write closer to:

1. **A port** from `broker_ports` (`<lo>-<hi>`), claimed with a create that
   only one claimant wins (`/device-broker-ports/<port>` = the namespace),
   and the record device_pki reads:

   ```json
   /device-brokers/<ns> = {"phase":"Pending"|"Ready","authority":"<broker_host>:<port>",
                           "serverName":"mqtt.<td>","ca":"<PEM>","port":<u16>,
                           "pod":"nanocloud-brokers/<ns>"}
   ```

   `ca` is the cell CA, the one that also signs `nanocloud.io/device`
   certificates, so a board trusts its broker by the CA it enrolled under.
   `pod` is an addition to the contract; readers ignore it.
2. **A server certificate.** A P-256 key drawn in the module, certified by
   kagi's `certificate_endpoint`, the cell CA (one instance per vault key:
   its `dns_suffix` is `.local`, which covers both the API's
   `kubernetes.default.svc.cluster.local` and `mqtt.nanocloud.local`; a
   trust domain outside `.local` needs it widened): `DNS:mqtt.<td>`,
   `IP:<broker_host>` when that is an IPv4 address (a client dialling the
   address checks it; a board checks the name), and the URI SAN the
   endpoint gives every leaf, `spiffe://<td>/device/nanocloud-brokers/<ns>`,
   under no customer's prefix. It is the Secret `nanocloud-brokers/<ns>-tls`
   (`tls.crt` leaf and CA, `tls.key`, `ca.crt`; the names it carries in its
   `nanocloud.io/device-broker-sans` annotation), issued again with a new key
   in the last third of `cert_lifetime_s` (90 days) or when `broker_host` or
   those names change. The key sits in the store's clear, as a claim token
   does, until KEK sealing exists.
3. **The Pod** `nanocloud-brokers/<ns>`: `runtimeClassName: fluxor`, the
   image `broker_image` (the same for every namespace), `LISTEN_PORT` the
   port and the port again as its container's `ports` (`containerPort`,
   TCP), `SERVER_CERT`, `SERVER_KEY` and `CLIENT_CA` the Secret's files at
   `/run/broker` (the Secret lent read-only), `DEVICE_URI`
   `spiffe://<td>/device/<ns>/`, and `spec.nodeName` `broker_node`, the node
   `broker_host` addresses. A Pod whose `nanocloud.io/device-broker-spec`
   annotation no longer matches (an image, port, trust domain or node
   changed) is deleted and made again.
4. **Ready** while the Pod is Running; `Pending` otherwise.

Every step reads before it writes, so a restart re-converges. A broker is
not removed when its namespace's last Device goes.

**Why `nanocloud-brokers`, not the customer's namespace.** The broker's Pod
and the Secret holding its key are the cell's. In a namespace no customer
Policy names, the customer can neither see nor change them whatever their
Policy grants in their own namespace, the Pod is outside their quota, and
deleting their objects cannot take the broker with it. Isolation between
tenants is the broker per namespace and its `DEVICE_URI`: `tls` admits a
client only under `spiffe://<td>/device/<ns>/` and chained to the cell CA.

**One image, the port the Pod's.** A graph Pod listens only where it is
granted (the node's `net.endpoint` admission), and Pods of the node share its
addresses, so each broker needs its own port and its own grant. The grant is
the Pod's: `pod_resolve` records a graph Pod's container `ports` in its node
record (`/pod-specs/<uid>`, aligned `protocols=`/`ports=`), and the node's
`workload_effect` grants them at CREATE beside whatever the image (or Graph)
declares itself (each once, at most 8; ports it cannot state are the Pod's
config error, said before any CREATE). The image is Quantum's
`quantum-tenant-broker` package graph as a workload (`fluxor build
--emit=workload`) with every param, its `listen_port` among them, bound to
the Pod's environment, and no endpoint of its own: built once, it serves
every namespace on the port its Pod names.

**Params** (`packaging/debian/fluxor-controlplane.yaml`): `broker_host` (the
address boards dial, rendered per node; empty leaves the module idle),
`broker_ports` (`18831-18930`), `broker_image`
(`nanocloud/quantum-tenant-broker:1`), `broker_namespace`
(`nanocloud-brokers`), `broker_node` (rendered per node), `trust_domain`,
`cert_lifetime_s`.

Not yet: an IPv6 `broker_host` gets no iPAddress SAN (the authority issues
IPv4 ones); renewing on a new cell CA (a vault that cannot keep keys mints
one each boot, and the broker's certificate is not reissued for it);
removing an unused broker.

`scripts/device-broker-e2e.sh` proves it on the packaged control plane with
the node's graph-pod slice: two namespaces each get a port, a certificate
naming `mqtt.<td>` and the node's address, and a running broker, both from
the one image (`LISTEN_PORT` and the container port their own); the broker
verifies as `mqtt.<td>` and as `127.0.0.1` (`openssl -verify_ip`, and
mosquitto checking the address it dials); a certificate redeemed for
`workshop` connects over mTLS and a retained command on
`t/<16 hex>/devices/x/cmd` reaches a subscriber; `other`'s certificate, and
none, are refused; and after a power cut the record reads Ready again on the
same port with the same certificate.

## Not yet

- **The board (MVP, Acorn `.context/planning/mvp-final-push.md`).** The claim
  and the broker are built (above). `device_enroll` (re-enroll by key, else
  redeem the token; the answer on `identity_cert`), `cmd_switch` and the
  `nanocloud_device` stacks are written and host-tested, and Acorn's
  `scripts/mvp-e2e.sh` runs the whole flow with a Linux board. Acorn's
  `scripts/mvp-pico.sh` runs it on a real pico2w (A5). The image fits the
  RP2350's default 240 KiB state arena with both `tls` instances the
  `stream_client` variant and `ip` `small_table`, under the default fault
  policy. Per-board values come
  from Fluxor's provisioning record by key name, not the RP parameter store,
  which keys overrides by module index.
- **The token sealed.** `/device-claim-of/<ns>/<name>` keeps the token in the
  control-plane store until redeemed, as an enrollment grant is kept, readable
  by the plane's own graph alone and answered by the claim; it is to be
  KEK-sealed (after the MVP).
- **Cleanup.** A deleted Device's offer, claim and key index are not swept (a
  recreated one is a new uid, which they do not match).
- **kubectl.** `/apis` lists `certificates.k8s.io`, so stock kubectl maps the
  kind: `kubectl --token <claim token> create -f csr.json -o
  jsonpath='{.status.certificate}'` redeems (proved in the e2e).
