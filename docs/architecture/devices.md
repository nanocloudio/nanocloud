# Devices

This document describes how a customer adopts a microcontroller into a
namespace as a Device: the claim token, its redemption for a certificate by
the `nanocloud.io/device` signer, re-enrolment by key, how long a
certificate lasts and what bounds a lost device, the namespace's MQTT broker,
and the board's side. [security.md](security.md) owns the cluster's
authority, which signs every Device certificate.

A Device (`nanocloud.io/v1`, namespaced) with a `spec.class` is a customer's
Device, adopted by claim. It gets an identity, a certificate for a key it
made itself, and a place on its namespace's MQTT broker. Two modules do the
work: `device_pki` issues the claim and signs the certificate it is redeemed
for, and `device_broker` gives each namespace its broker. Their manifests
are the wire contract. The Devices in the namespace `nanocloud-peers` are a
different use: each names a store replica's link key
([security.md](security.md#peer-trust)).

```yaml
apiVersion: nanocloud.io/v1
kind: Device
metadata: {name: sensor-1, namespace: workshop}
spec:
  class: pico2w
  certificate:
    lifetime: 24h
    maxOffline: 720h
  revoked: false
status:
  phase: Enrolled
  lastSeen: "2026-12-06T18:00:30Z"
  identity:
    spiffeId: spiffe://nanocloud.local/device/workshop/sensor-1
    keyFingerprint: sha256:<hex>
    certificateNotAfter: "2026-12-07T18:00:30Z"
    certificateLifetime: 24h
  mqtt:
    broker: mqtts://192.168.1.20:18831
    topicPrefix: t/<16 hex>/devices/sensor-1/
  conditions: [{type: Claimed, status: "True"}, {type: CertificateValid, status: "True"}]
```

- `spec.class`: marks a customer Device; any value is claimed alike, a board
  (`pico2w`) or a customer's tool (`host`).
- `spec.certificate.lifetime`: how long each certificate lasts; a day when
  unset.
- `spec.certificate.maxOffline`: how long past its last certificate's expiry
  the Device may still re-enrol; unset, however late.
- `spec.revoked`: true refuses every redemption and re-enrolment.
- `status.phase`: `Claimable`, `Enrolled` or `Revoked`.
- `status.lastSeen`: the latest enrolment or re-enrolment, RFC 3339.
- `status.identity.keyFingerprint`: the SHA-256 of the key's 65-byte P-256
  point.
- `status.identity.certificateLifetime`: what the issued certificate lasts,
  read from it.

`CertificateValid` turns False when the certificate expires. The status
never carries the token, the private key or the certificate. `<16 hex>` is
the start of the SHA-256 of the namespace's `metadata.uid`: unique across
namespaces and clusters, and naming neither.

Source: `modules/app/device_pki/`.

## Adoption

A Device is adopted in five steps, from the token's mint to enrolment, and
the board then reaches its namespace's broker:

<p align="center">
  <img src="../diagrams/device-adoption.svg"
       alt="A customer creates a Device and reads its claim through the request chain; device_pki mints the claim token and records the offer in the store. The customer writes the claim into the board's provisioning record with fluxor provision. On first boot the board's nanocloud_device stack makes a key and sends a certificate signing request with the token, or later by its key alone; device_pki checks it and has the authority certify the key. device_broker gives the namespace a broker port, a server certificate and a graph-backed broker Pod, which the board then reaches over mutual TLS under its topic prefix."
       width="920">
</p>

1. Mint. Within a second of a Device with a `spec.class` appearing,
   `device_pki` mints a claim token `<id>.<secret>` in the bootstrap-token
   shape, `[a-z0-9]{6}.[a-z0-9]{16}`, from the CSPRNG, good for 24 hours.
   The offer it is checked against, `/device-claims/<id>`, holds the secret
   only as a hash and names the Device's namespace, name and uid. The
   Device reads `Claimable`.
2. Read the claim. `GET …/devices/<name>/claim` returns a `DeviceClaim`
   with the token and everything else a board needs, as a flat `provision`
   map that `fluxor provision --values <claim.json>` writes into the board's
   provisioning record. The customer builds their own graph, which includes
   the `nanocloud_device` stack. The cluster never builds or serves a board
   image, and Wi-Fi settings never reach it.
3. Redeem. On first boot the board makes a P-256 key and sends one request:

   ```http
   POST /apis/certificates.k8s.io/v1/certificatesigningrequests
   Authorization: Bearer <id>.<secret>

   {"apiVersion":"certificates.k8s.io/v1","kind":"CertificateSigningRequest",
    "metadata":{"name":"device-<id>"},
    "spec":{"signerName":"nanocloud.io/device","request":"<base64 PEM PKCS#10>"}}
   ```

   The 201 carries `status.certificate`, base64 PEM, and an `Approved`
   condition. The identity, `spiffe://<trust domain>/device/<ns>/<name>`,
   comes from the offer, never from the request, and the request's own
   signature proves the key. The first key to redeem a token binds it, and
   another key under it is 403.
4. Retry. The same request again is 409 `AlreadyExists`, and
   `GET …/certificatesigningrequests/device-<id>` under the same token reads
   the CSR back, which is what a board that lost the answer does.
5. The Device reads `Enrolled`, and the token is emptied from the store.

`certificates.k8s.io` is in discovery, so stock kubectl maps the kind, and
`kubectl --token <claim token> create -f csr.json -o
jsonpath='{.status.certificate}'` redeems a token as a board does.

A Device deleted and created again under its name is a new uid: it is minted
a new token, and the earlier one is withdrawn, answered 401.

Source: `modules/app/device_pki/` (MINT, REDEEM),
`modules/app/_chronicle/apiplane_admit.plan`.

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
   "mqtt.authority":"192.168.1.20:18831","mqtt.server_name":"mqtt.nanocloud.local",
   "mqtt.ca":"-----BEGIN CERTIFICATE-----\n…",
   "mqtt.topic_prefix":"t/<16 hex>/devices/sensor-1/","mqtt.client_id":"sensor-1"}}
```

Every value is a string and the CAs are PEM. `expires` is the token's
expiry, and `mqtt.client_id` is the Device's name. Once the token is
redeemed, `enroll.token` is `""` and `expires` is omitted, and the claim
still provisions the same board, which re-enrols by its key. The key stays,
empty: on the board a `${provision:enroll.token}` whose key is missing
leaves `device_enroll` unconstructed, while an empty value is no token.

The claim is a read with no side effects. `device_pki` answers it on the
request path after authorisation, under its own RBAC resource
`devices/claim`, so `get` on `devices` does not reach it (403).

- `enroll.*` come from `device_pki`'s params: `enroll_authority`, the API's
  `host:port` as a board dials it (by default the node's own address and the
  API's port); `enroll_server_name`, the DNS name the API's certificate
  carries (`kubernetes.default.svc.cluster.local`); and `enroll_ca`, PEM.
  With `enroll_ca` unset, the CA is the cluster authority's own, asked once
  of `certificate_endpoint`.
- `mqtt.*` come from the namespace's broker record, `/device-brokers/<ns>`,
  and the topic prefix is the claim's.
- Server names are DNS names, each in its certificate's SAN. A board's `tls`
  takes a name as `verify_hostname` and refuses an address there, so a board
  dials the address and checks the name. For a client that dials the address
  and checks it, the API's and the brokers' certificates also carry an IPv4
  address as an iPAddress SAN.

| Answer | When |
|---|---|
| 200 | the claim |
| 503, `Retry-After: 5` | the claim is not minted, the broker record is not `Ready`, the API's CA is not known, or `enroll_authority` or the broker's authority is not a dialable `host:port`; the Status says which |
| 404 | no such Device, or one without `spec.class` |
| 409 | a revoked Device |
| 405 | any verb but `get` |

A claim never hands out an empty authority. A node with no device address
leaves `enroll_authority` empty, and its claims answer 503. The Device's
`status.mqtt.broker` is `mqtts://<authority>` of the same record once it is
`Ready`, and `device_pki`'s `broker` param until then, empty in the
packaged graph.

Source: `modules/app/device_pki/` (CLAIM),
`packaging/debian/fluxor-controlplane.yaml` (`device_pki`).

## Lifetime and re-enrolment

A certificate lasts the Device's `spec.certificate.lifetime` (a duration
such as `24h`, `720h` or `90m`), a day when unset, clamped to
`device_pki`'s `min_lifetime_s` and `max_lifetime_s`, an hour and 90 days in
the packaged graph. It is asked of the authority per request as kagi's
`lifetime_s`, which the authority clamps again by its own bounds. Industrial
users want it short; a consumer device may sit unpowered for weeks.

So expiry never strands a device. A device re-enrols with one request signed
by the key it enrolled, with neither a token nor a valid certificate:

```http
POST /apis/certificates.k8s.io/v1/certificatesigningrequests

{"metadata":{"name":"device-<first 16 hex of SHA-256(point)>"},
 "spec":{"signerName":"nanocloud.io/device","request":"<base64 PEM PKCS#10, same key>"}}
```

It is answered 201 with a fresh certificate when the request's signature
proves the key, `/device-keys/<fingerprint>` names the Device and its claim
names the key, the Device is the same uid, and it is not revoked. With
`spec.certificate.maxOffline` set, it is refused 403 once that long has
passed since the last certificate expired, and 503 while the node has no
trusted clock to judge that by. Nothing is kept per re-enrolment but the
claim's facts, so a lost answer is the same request sent again.

Renewal is the same request while the certificate is valid. The API asks
every client for a certificate and requires none, so a device may present
its current one as it sends the request: verified against the cluster's
authority, it is accepted beside the request's own proof of the key, which
is what decides. An expired certificate fails the handshake, and the device
re-enrols without one.

| Answer | When |
|---|---|
| 201 | issued |
| 400 | `spec.request` is not a P-256 PKCS#10, or its signature does not verify |
| 401 | not a claim token, unknown or withdrawn, a wrong secret, or expired before it was bound |
| 403 | another key under a bound token; a signer other than `nanocloud.io/device`; a name other than `device-<id>`, or `device-<fp16>` for a re-enrolment; the Device recreated or revoked; another CSR read under the token; a key the Device does not record, or past `maxOffline` |
| 404 | a CSR read under the token that names none issued |
| 409 | issued already under this token and key |
| 503 | the store or the authority did not answer, or no trusted clock; the same request again finishes it |

Source: `modules/app/device_pki/` (RE-ENROLL, LIFETIME).

## Revocation

Whoever holds the key could renew while the certificate was valid anyway, so
requiring an unexpired certificate would only strand honest devices. What
bounds a lost or revoked device is elsewhere:

- `spec.revoked: true`, or deleting the Device, stops every redemption and
  re-enrolment at once.
- The broker checks only the CA and the expiry and is told of no
  revocation, so a revoked device keeps broker access until its current
  certificate expires. The lifetime is that bound, and a short one makes it
  tight.
- `maxOffline` bounds a key found in a device that was shelved: past it, the
  key buys nothing.

Source: `modules/app/device_pki/`, `modules/app/device_broker/`.

## The namespace's broker

`device_broker` gives a namespace its MQTT broker when the namespace has its
first customer Device. Every second it walks the Devices and brings each
such namespace one write closer to:

1. A port from `broker_ports`, claimed with a create only one claimant wins
   (`/device-broker-ports/<port>` names the namespace), and the record
   `device_pki` reads:

   ```text
   /device-brokers/<ns> = {"phase":"Pending"|"Ready","authority":"<broker_host>:<port>",
                           "serverName":"mqtt.<trust domain>","ca":"<PEM>","port":<u16>,
                           "pod":"nanocloud-brokers/<ns>"}
   ```

   `ca` is the cluster's authority, the one that signs `nanocloud.io/device`
   certificates, so a board trusts its broker by the CA it enrolled under.
2. A server certificate: a P-256 key drawn in the module and certified by
   kagi's `certificate_endpoint`, with `DNS:mqtt.<trust domain>`, the
   `broker_host` as an iPAddress SAN when it is IPv4, and the URI SAN
   `spiffe://<trust domain>/device/nanocloud-brokers/<ns>`, under no
   customer's prefix. It is the Secret `nanocloud-brokers/<ns>-tls`
   (`tls.crt` the leaf and CA, `tls.key`, `ca.crt`), issued again with a new
   key in the last third of `cert_lifetime_s` or when `broker_host` or its
   names change.
3. The Pod `nanocloud-brokers/<ns>`, a graph-backed Pod
   (`runtimeClassName: fluxor`) running quantum's tenant broker, the same
   image for every namespace. Its environment gives `LISTEN_PORT` the port,
   `SERVER_CERT`, `SERVER_KEY` and `CLIENT_CA` the Secret's files at
   `/run/broker`, and `DEVICE_URI` the namespace's identity prefix
   `spiffe://<trust domain>/device/<ns>/`. Its container states the port as
   its `containerPort`, which is the Pod's grant to listen there, and
   `spec.nodeName` is `broker_node`, the node `broker_host` addresses. A Pod
   whose image, port, trust domain or node differs from what it would write
   is deleted and made again.
4. `Ready` while the Pod is Running, `Pending` otherwise.

Every step reads before it writes, so a restart re-converges. The broker
admits a client only with a certificate chained to the cluster's authority
whose identity is under the namespace's `DEVICE_URI`, so one namespace's
Devices cannot reach another namespace's broker.

The broker's Pod and Secret live in `nanocloud-brokers`, not the customer's
namespace. No customer's policy names it, so a customer can neither see nor
change them whatever they are granted in their own namespace, the Pod is
outside their quota, and deleting their objects cannot take the broker with
it.

| Param | Packaged value | What it is |
|---|---|---|
| `broker_host` | the node's device address | the address boards dial; empty leaves the module idle |
| `broker_ports` | `18831-18930` | the range each namespace's port is claimed from |
| `broker_image` | `nanocloud/quantum-tenant-broker:1` | the broker's workload image |
| `broker_namespace` | `nanocloud-brokers` | where the brokers' Pods and Secrets live |
| `broker_node` | the node's name | the node the brokers' Pods run on |
| `trust_domain` | `nanocloud.local` | the SPIFFE trust domain and the server name's suffix |
| `cert_lifetime_s` | 7776000 | the server certificate's lifetime, 90 days |

A control plane that runs no Pods has no broker node of its own, and leaves
the brokers off unless another node is named.

Source: `modules/app/device_broker/`,
`packaging/debian/fluxor-controlplane.yaml` (`device_broker`).

## The board

The board's side is the `nanocloud_device` stack, for an RP2350 board such
as a Pico 2 W, and `nanocloud_device_linux`, the same device as a virtual
board on a Linux machine. Everything that makes one board itself is a
`${provision:<key>}` from its provisioning record, the claim's keys, plus
the `wifi.ssid` and `wifi.psk` the board's network stack asks for. The
stack holds:

- two `tls` clients: one to the API with no client certificate, and one to
  the broker over mutual TLS with the device key;
- the key vault, the device key made on the board from the RP2350's random
  number generator and kept in the flash data store, which an application
  image never writes;
- `sntp`, the clock both sessions check, on the RP2350; a Linux virtual board
  uses the machine's clock;
- `device_enroll`, which turns the broker `tls`'s certificate request into a
  certificate;
- an MQTT client whose topics are all under the board's topic prefix.

`device_enroll` answers each certificate request `tls` makes, every second
while uncertified and again at two thirds of the certificate's lifetime, by
re-enrolling by key first, redeeming the token on 401 or 403, and reading
the CSR back on 409. A 401, or a 403 with no token left to try, is retried
every 10 minutes; a 503, any other 5xx, a 429 or a failed connection backs
off from 2 seconds, doubling, to 5 minutes. Nothing is written to flash: a
redeemed token stays in the provisioning record, bound to the key and
useless to anyone else.

`cmd_switch` is the example application behind the stack's exports: a
command of `on` or `off` on the board's command topic sets the switch, which
it publishes on `state` and shows on the Pico 2 W's LED.

The device key is kept unsealed (`seal: none`) in the flash data store, and
whoever reads the flash holds it. `hardware` would need the board's OTP
programmed, an irreversible step the stack never takes. A Linux virtual
board keeps its key the same way, in a host file.

Source: `packaging/stack/nanocloud_device.yaml`,
`packaging/stack/nanocloud_device_linux.yaml`, `modules/app/device_enroll/`,
`modules/app/cmd_switch/`.

## Limits

- The claim token is held in the clear in the control-plane store, at
  `/device-claim-of/<ns>/<name>`, until it is redeemed, readable only by the
  control plane's own graph.
- A broker's server key is held in the clear in its Secret.
- A deleted Device's offer, claim and key index are not swept; a Device
  recreated under the name is a new uid, which they do not match.
- A broker is not removed when its namespace's last Device goes.
- A broker's certificate is not reissued when the cluster's authority is
  rotated ([security.md](security.md#one-authority-every-voter)).
- An IPv6 `broker_host` gets no iPAddress SAN; the authority issues IPv4
  ones only.
- `lastSeen` is the latest enrolment; the broker reports no connections.

Source: `modules/app/device_pki/manifest.toml`,
`modules/app/device_broker/manifest.toml`.

## Related documentation

- [security.md](security.md): the cluster's authority and the API's TLS
- [runtimes.md](runtimes.md): graph-backed Pods, as the broker runs
- [resources.md](resources.md): the Device kind among the `nanocloud.io/v1`
  kinds
- [api.md](api.md): the request path the claim and the signer sit on
