# The request path and the API surface

This document describes how the control plane answers a Kubernetes API
request, stage by stage, from the TLS handshake to the reply, and what the
API serves: its groups, resources, subresources and the paths outside the
resource tree. [model.md](model.md#a-request) gives the request path in five
steps; this is the detail behind them. What each field of each resource
means is [compatibility.md](compatibility.md)'s.

The apiserver is a chain, not a module. Two Fluxor modules terminate the
connection, one connector turns each HTTP exchange into a record, and every
stage after that is a Chronicle program, run by a Chronicle engine or by a
store connector that carries it. A verdict reached at any stage rides the
same record to the reply, so the chain has one path to the encoder, whatever
the request and whatever its answer.

<p align="center">
  <img src="../diagrams/request-path.svg"
       alt="Clients reach fluxor's tls, then wave's http on port 7443, which hands each exchange to http_chain. The request chain runs decode, route, discovery, credential (which ends with ident selecting the identity), fence, authorise (one grant probe by rbac), escalation, scope, admission, write, answer and reply, and reply envelopes go back to http_chain. The write stage reads and writes the store; the store's changes drive the watch chain, which feeds the same reply stage. Stages that read the store run their programs inside store connectors."
       width="920">
</p>

## The ingress

The control plane listens on port 7443. Fluxor's `tls` terminates TLS 1.3,
wave's `http` terminates HTTP behind it, and `http` hands each request on its
application routes to `http_chain` as an exchange: `http` is the requester
and `http_chain` the provider, over Fluxor's exchange contract. The routes
are `/api/`, `/apis/` and the exact paths `/api`, `/apis`, `/version`,
`/openapi/`, `/metrics` and `/healthz`. `http` answers any other path itself.

`http_chain` gives the chain one request envelope per exchange and turns the
chain's reply envelopes into the exchange's response:

```text
request  [cid u32][method u8][flags u8][target_len u16][hdr_len u16][body_len u16]
         target | headers | body | peer trailer
reply    [cid u32][status u16][flags u8][ct_len u8][hdr_len u16][body_len u16]
         content type | headers | body
```

- `cid`: `http_chain`'s correlation for the exchange, never 0 or
  `0xFFFFFFFF`. A reply to `0xFFFFFFFF`, or to an exchange already gone,
  answers no one.
- `method`: the request's HTTP verb (GET 1, POST 3, PUT 4, PATCH 5,
  DELETE 6). The headers follow as `name: value` lines, names in lower case.
- request `flags`: `0x02` when a verified client certificate's identity
  follows the body as a trailer, `0x04` when the body was staged.
- reply `flags`: `0x01` when more envelopes follow for the exchange, `0x04`
  when the response is held open on purpose, as a watch is.

The exchange is a module's job rather than the chain's because it holds state
across records: an exchange id is 14 opaque bytes where a chain record
carries an integer, a watch answers one exchange with many records past the
credit the server grants, and a large body travels by reference. `http_chain`
holds 64 exchanges at once, which bounds the API's concurrent watches and
requests together; reads and watches are further bounded by the watch
connector's 32 registrations, one held by every GET, LIST and WATCH while it
is served. An exchange that ends before its last reply envelope, because the
client went away or the exchange was aborted, has its registration deleted
(`http_chain`'s `release_prefix`, `/watch-reg/`), so the slot frees when the
connection does. What the server has not taken of a response is held, up to
4 MiB an exchange; past that the exchange is aborted as too slow rather than
held in front of every other exchange.

Source: `modules/app/http_chain/manifest.toml`, `modules/app/_shared/http_chain.rs`,
`packaging/debian/fluxor-controlplane.yaml`.

### Bodies

A request body is streamed to `http_chain` on the credit it grants, up to
3 MiB, and a larger one is refused 413. A body of at most 512 bytes rides the
request envelope. A larger one is staged in the store at
`/blobs/sha256/<hex>`, with its expiry, five minutes on, at `/blobs/at/<hex>`,
and the envelope carries `sha256:<hex>` in its place. A record that carries a
body is copied several times on its way (the request, the stored object, the
answer), and a Chronicle record is bounded, so only a small body rides
inline. The stages that need the staged body read it from the store: the
writer sends it as the document, the escalation check reads the rules it
grants, and `se_body` reads the name, data sizes and Pod requests a create
needs. A blob chain (`gc_src`, `gc_blob`, `gc_at`) deletes each staged body
at its expiry.

`http_chain` refuses 503 when every exchange slot is taken or its arena
cannot hold the request, and 500 when the store refuses a staged body.

Source: `modules/app/http_chain/manifest.toml`, `modules/app/_chronicle/blob_gc.plan`.

### Protobuf bodies

A body sent as `application/vnd.kubernetes.protobuf`, which kubectl's typed
generators send (`kubectl create configmap`, `kubectl create deployment` and
the like), is transcoded at the ingress into the JSON object it stands for,
and its content type becomes `application/json`. The chain reads JSON alone.

The body is Kubernetes' envelope: the magic `k8s\0`, then a
`runtime.Unknown` whose `raw` is the object's own message. The object is
decoded against a field schema generated from Kubernetes' `generated.proto`
files and written as the JSON the same object has: proto field names, which
Kubernetes keeps equal to the JSON keys; maps as objects; bytes as base64;
and Time, MicroTime, Duration, Quantity, IntOrString and RawExtension as
Kubernetes writes them. A field the schema does not know is skipped. A body
that does not decode, or whose `contentEncoding` is set, is refused 415; one
whose JSON passes twice the body bound is refused 413. Responses are JSON.

Source: `modules/app/_shared/k8s_proto.rs`, `modules/app/_shared/k8s_proto_schema.rs`,
`modules/app/_shared/http_chain.rs`.

## Decoding a request

Three Chronicle `pipeline` engines turn the envelope into the request
record, each running a decode program (`.rd`) and a stage program:

- `kube_decode` (`kube.rd`): the method, body, target split into path and
  query, the bearer credential with its scheme stripped, the content type,
  whether the `Accept` header asks for a server-side Table, the writer's
  field manager (`fieldManager` from the query, else the `User-Agent`'s
  product), the `Nanocloud-Authority-Epoch` header, a client certificate's
  identity from the trailer, the path's first eight segments, and a
  store-key candidate for each path shape.
- `kube_sel` (`kube_sel.rd`): a collection GET's query as facts: the resume
  revision, `timeoutSeconds`, bookmarks, `limit` and `continue`, the field
  selector's name and namespace, `sendInitialEvents`, and the label selector
  parsed into up to four requirements (key, operator, values), so no later
  stage parses selector text.
- `kube_facts` (`kube_facts.rd`): for a GET, the registration the watch
  chain serves it from: the resource's kind and apiVersion, and for a
  collection its List head. The kind comes from a literal table, and a
  resource the table does not name lists as the generic `List`. Its stage
  program folds a PATCH's content type into the method, so the stages after
  it carry one number: 5 merge patch, 15 JSON Patch, 25 strategic merge
  patch, 35 server-side apply. The same program marks a write with its
  field manager (and `force=true`), and a dry run (`dryRun=All` in the query
  or a delete's options) with `!`.

Source: `modules/app/_chronicle/kube.rd`, `modules/app/_chronicle/kube_sel.rd`,
`modules/app/_chronicle/kube_facts.rd`, `modules/app/_chronicle/kube.plan`.

## Path resolution

`kube_route` (`kube.plan`) reads the path's shape, not a list of kinds, and
emits the resource, API group, namespace, name and store key:

| Path | Names |
|---|---|
| `/api/v1/<res>` | a collection across every namespace, or of a cluster-scoped kind |
| `/api/v1/<res>/<name>` | a cluster-scoped object |
| `/api/v1/namespaces/<ns>/<res>[/<name>]` | a namespaced collection or object |
| `/apis/<group>/<version>/…` | the same shapes in a named group |
| `…/<name>/<sub>` | a subresource: resource `<res>/<sub>`, as RBAC names it |

A core object, and one in a built-in group other than `apps` and `batch`, is
keyed `/<res>/[<ns>/]<name>`. `apps`, `batch`, `nanocloud.io` and every
custom group are keyed `/<res>.<group>/[<ns>/]<name>`, so a custom group's
`secrets` can never be the core Secrets: RBAC checks the group, and the key
keeps the store apart too. The built-in groups include `policy`,
`autoscaling` and upstream's dotted groups, such as
`rbac.authorization.k8s.io` and `networking.k8s.io`. A subresource is the
object's own key read or written through a view, `<key>#<sub>`. A create
names its object in the body, so a key whose path holds no name takes
`metadata.name` from it.

Any other target, such as a discovery document, passes with the resource,
name and key empty, and the next stage answers it by target or refuses it
404. A query of `watch=true` or `watch=1` marks the request a watch.

Source: `modules/app/_chronicle/kube.plan`.

## Credentials

`admit` (`apiplane_admit.plan`) chooses what to verify, and keeps the request
as carry beside it. It answers first the requests that need no credential:
the discovery documents, `/version` and `/healthz`. `oapi`, the stage after
it, answers OpenAPI (see [Discovery](#discovery)). An absent credential is
not refused here: it takes the same path as a credential that does not
verify, and reaches the same refusal.

### Bearer tokens

`kagi_verify` asks kagi's `token_verify` to check a bearer token, and the
signature check is kagi's alone: a second verifier here would be a second
answer to whether a credential is genuine. `kagi_verify` sends one exchange
per credential and takes back a typed identity. It accepts tokens for the
audience `nanocloud` from the issuer `https://kubernetes.default.svc`, signed
under a key announced in the store at `/authn-keys/sa` or
`/authn-keys/node`. `ident` (`apiplane.plan`) then selects the identity: a
ServiceAccount token's subject is `system:serviceaccount:<ns>:<name>`.

The refusals: 503 when there is no verification key, and 401 Unauthorized
for a token that is malformed, expired or rejected. No credential is stored:
a token is admitted because its signature verifies, not because a record of
it exists. ServiceAccount tokens, and how they are minted, are
[security.md](security.md)'s.

Source: `modules/app/kagi_verify/`, `modules/app/_chronicle/apiplane.plan`.

### Client certificates

The listener asks a client for a certificate and requires none. A
certificate is verified against the cluster's own authority, and against the
client CA bundle when the node holds one; it must carry the clientAuth
extended key usage. A certificate that does not chain ends the handshake, so
it never reaches the API. An accepted one gives the session an identity,
which wave's `http` carries on each exchange and `http_chain` puts in the
request envelope's trailer. The identity is `peer:<hex>`, the SHA-256 of the
leaf's raw subject public key (for P-256, the 65-byte point), not its
subject or SANs, which whoever issued it chose.

A certificate is already authenticated, so `admit` skips the token check for
it and `ident` takes `peer:<hex>` as the identity. The prefix keeps it apart
from every ServiceAccount subject: two authentication methods never produce
the same subject string, so a binding written for one grants nothing to the
other. A RoleBinding or ClusterRoleBinding with the User subject
`peer:<hex>` grants it.

Source: `modules/app/_chronicle/apiplane_admit.plan`,
`packaging/debian/fluxor-controlplane.yaml` (`tls`).

### Secrets that are not tokens

Three requests carry a bearer credential that is not a token, and `admit`
does not send it to kagi:

- the join (`POST /apis/nanocloud.io/v1/join`): the credential is a node's
  single-use join secret. The writer takes the record stored under it,
  which `node_pki` wrote, and answers with it, so the secret answers once; a
  secret with nothing stored under it is 401. Holding the secret is the
  authorisation. [security.md](security.md) describes the join.
- an enrolment (`POST …/managementbindings/<b>/enroll`): the credential is
  the binding's one-time grant, and the body names the cluster UID and the
  bootstrap-envelope digest. [management.md](management.md) describes it.
- a certificate signing request for the `nanocloud.io/device` signer: the
  credential is a Device's claim token, which `device_pki` checks.
  [devices.md](devices.md) describes it.

Source: `modules/app/_chronicle/apiplane_admit.plan`, `modules/app/_chronicle/apiplane.plan`.

## The authority-epoch fence

A management plane acts in the cluster under one credential per
ManagementBinding, and names the authority epoch it acts under on every write
in the `Nanocloud-Authority-Epoch` header. The fence stops a management
writer that has lost its authority: it refuses a write behind the newest
epoch the cluster has committed for that credential, whatever the writer's
own compare-and-swap did.

The committed epochs are keys, `/authority-epochs/<subject>/<epoch>`, a set
that only grows, and the committed epoch is the greatest. `fence`, a store
connector, counts the caller's committed epochs newer than its header;
`fenced` decides, for a write:

| Case | Answer |
|---|---|
| no epoch committed for the caller | not a managed credential: passed on |
| a newer epoch committed | 409 Conflict |
| epochs committed, no header | 403 Forbidden |
| a header that is not a decimal number | 400 BadRequest |
| the committed epochs could not be read | 503 |

Reads are not fenced, and a newer header commits nothing. An epoch is
committed only through the binding's own path,
`POST …/managementbindings/<b>/epoch`, which the fence checks against that
binding's committed epochs whoever calls it, and which the writer commits
and answers with a fresh credential. [management.md](management.md) is the
contract.

Source: `modules/app/_chronicle/apiplane_fence.plan`.

## Authorisation

Authorisation is one store probe. `rbac`, a store connector carrying
`apiplane.plan`'s `authz` program, asks the grant index whether a grant
covers the request, in one `EXISTS_ANY`. The verb comes from the request,
not from the identity that authenticated it:

| Request | Verb |
|---|---|
| GET of a named object | `get` |
| GET of a collection | `list` |
| GET with `watch=true` | `watch` |
| POST | `create` |
| PUT | `update` |
| PATCH, of any type | `patch` |
| DELETE | `delete` |

`watch` is its own verb, as upstream's, so a role that grants `list` does not
grant `watch`. A create names no object, so its name is probed as `*`,
except a create on a subresource (`serviceaccounts/<n>/token`,
`pods/<n>/eviction`), which acts on the object its path names and probes
that name. A non-resource path the API guards, `/metrics`, is probed as a
`nonResourceURLs` grant. No grant is 403 Forbidden.

Source: `modules/app/_chronicle/apiplane.plan`.

### The grant index

The RBAC chains expand every Role, ClusterRole, RoleBinding and
ClusterRoleBinding into rows:

```text
/rbac-g/<identity>/<scope>|<verb>|<group>|<resource>|<name>
```

A rule's `resourceNames` fill the last part, and a rule without them grants
`*` there. A `nonResourceURLs` grant is `~|<verb>|~|<url>|~`, cluster scope
only. The probe matches a row exactly or with the scope, verb, group,
resource or name as `*`, and never widens a `~`. A ClusterRole with an
`aggregationRule` is never rewritten: each of its bindings is mirrored as a
binding of each ClusterRole its selectors match, to a depth of four.

Every derived row is pruned when the object it came from stops producing
it, and the chains follow the RBAC objects by watch. Nothing between a
request and the index holds a grant, so a role emptied, a binding deleted or
a subject removed denies the next request a few chained store writes after
the write that revoked it. Like upstream's informer-fed authoriser the index
is eventually consistent. An edited role is derived again whole, because its
rows are keyed by its digest, so for those few writes a verb the edit keeps
can be denied: the gap fails closed, never wider than the old role or the
new one.

Source: `modules/app/_chronicle/rbac_rules.plan`, `modules/app/_chronicle/rbac_grants.plan`,
`modules/app/_chronicle/rbac_agg.plan`, `modules/app/_chronicle/rbac_prune.plan`.

## The escalation check

Authorisation answered whether the caller may write a Role, ClusterRole,
RoleBinding, ClusterRoleBinding or ManagementBinding at all. `esc` then asks
whether the object grants only what its writer already holds, as upstream
refuses privilege escalation:

- a Role or ClusterRole: every verb, group, resource and name its rules
  grant, and each `nonResourceURL` (cluster-wide only), is probed in the
  writer's own grant index, as `rbac` would probe the request it grants, in
  the Role's namespace or cluster-wide for a ClusterRole. Otherwise the
  writer holds `escalate` on that role by name. An `aggregationRule` can
  gather anything, so setting one needs full authority, `*` on `*.*` and
  every non-resource URL.
- a RoleBinding or ClusterRoleBinding: the role its `roleRef` names is read
  from the store and its rules must be held in the binding's namespace
  (cluster-wide for a ClusterRoleBinding), with every role an aggregating
  ClusterRole gathers. Otherwise the writer holds `bind` on that role's
  name. A `roleRef` naming no role is 404.
- a ManagementBinding is a ClusterRole and its ClusterRoleBinding in one, so
  both rules apply: its rules held cluster-wide, or both `escalate` and
  `bind` on the ClusterRole `nanocloud-management:<b>`.

A patch, of any type, is checked on its result: the stored object patched as
the store will patch it, so a patch that keeps rules the writer does not hold
is refused. A delete is not checked. A body a reader could read two ways, a
duplicated or escaped member key, is 422, and one past the check's bounds
(4096 permissions, 32 gathered roles) is 413: the check refuses rather than
admits on a partial read. Any other failure of the check is 503. The check
reads the same grant index `rbac` trusts, so it carries the index's lag: a
permission granted to the writer a moment ago may not be held yet.

The rule cannot be one probe, so it runs as a shared core compiled into the
store writers rather than as a program
([model.md](model.md#what-is-not-a-program)).

Source: `modules/app/_chronicle/apiplane_esc.plan`, `modules/app/_shared/rbac_cover.rs`.

## Scope

Every kind is namespaced or cluster-scoped, and the path says which it was
addressed as. `scope`, `disc` and `scoped` refuse 404 a cluster-scoped kind
on a namespaced path, and a namespaced kind on the cluster path with a name
or a write: the cluster path of a namespaced kind is its list and watch
across namespaces, and nothing else.

A built-in kind's scope is fixed: the cluster-scoped kinds are the ones the
document engine keys by name alone, and every other built-in kind is
namespaced. A custom kind's scope is its CustomResourceDefinition's, read
from its row at `/crd-scope/<plural>.<group>`, and a custom kind with no row
is no kind at all: 404, as upstream answers a resource it does not serve. The
same stage LISTs the discovery documents the store holds (see
[Discovery](#discovery)).

Source: `modules/app/_chronicle/apiplane_scope.plan`.

## Admission

`gate` turns authorisation's answer into an admission call. Only a create
or an update presents an object; a read or a delete has none, and goes
through admission untouched. Admission then runs in two parts.

The first is a policy and a count, before a staged body is read: `ad_pol`
reads the resource's policy at `/admission-policy/<resource>`, `ad_cnt`
counts the resource's live objects in the namespace when the policy sets a
quota, and `ad_dec`'s
decode program applies the policy's defaults and then looks up each required
field in the defaulted object, mutate then validate, upstream's order. A
policy is one row:

```text
required=<path>,…;defaults=<path>=<json>,…;quota=<n>
```

It holds up to three defaults and four required fields, at fixed positions,
because a program has no loop. `ad_ver` answers 403 `missing <path>` for the
first absent required field, 403 `quota exceeded` for a create at its quota,
and otherwise passes the object as admitted, defaults applied. A resource
with no policy row is admitted as it came, and the packaged control plane
writes none. JSON is read and written by the decode program; no decision
parses it.

The second is Kubernetes' own admission, once `se_body` has the body in
hand:

- `ad_q`: a create of a namespaced object counts the ResourceQuotas of its
  namespace it would exceed, from the usage the quota chains keep. One that
  would exceed any is 403 "exceeded quota", and a Pod that states no request
  or limit a quota tracks is refused, as upstream refuses it.
- `ev_get`, `ev_cnt`, `ev_pdb`, `ev_dec`: an Eviction
  (`POST …/pods/<name>/eviction`) reads the Pod's labels, counts the
  PodDisruptionBudgets of its namespace that select it, and reads that
  budget's `disruptionsAllowed`. While it allows one, the eviction spends it
  with a JSON Patch that checks the figure it read and writes one less, so two
  evictions in flight cannot both spend the last disruption.
- `ad_fin`: the verdict. An eviction is 404 when the Pod is gone, 500 when
  more than one budget selects it, 429 TooManyRequests when its budget allows
  no disruption or another eviction spent it first, and otherwise becomes the
  Pod's delete.

Source: `modules/app/_chronicle/admission.plan`, `modules/app/_chronicle/admission.rd`,
`modules/app/_chronicle/admission_k8s.plan`.

## The write

`se_probe` is the API's writer. It is a `store_doc` connector carrying
`apiplane.plan`'s `probe` program, and each write leaves it as one JSON
document request to lattice's document engine, whose schema is the Kubernetes
object lifecycle. The store decides what upstream decides from state, so
nothing is read first and the request body never rides the carry:

| Request | Store operation | Answered |
|---|---|---|
| create | CREATE, refused when the object exists | 201 and the object as stored; 409 AlreadyExists |
| update | REPLACE, conditional on the body's `resourceVersion` when it states one | 200; 409 Conflict for a stale version |
| merge, JSON or strategic merge patch | applied where the object is; a merge or strategic merge patch is conditional on a `resourceVersion` it states | 200; 404 for no object; 409 Conflict |
| server-side apply | APPLY: creates an absent object, merges into a present one | 200, or 201 when it created |
| delete | DELETE, leaving a tomb for the watch's DELETED event | 200 Success; 404 for no object |
| get, list or watch | a registration the watch chain answers | see [Reads and watches](#reads-and-watches) |

The document engine stamps what a create stamps (`uid`,
`creationTimestamp`, a name from `generateName` plus five characters), keeps
what a replace keeps, records each writer's fields in `managedFields` and
answers an apply's field conflicts with upstream's Status, holds a delete
behind `metadata.finalizers`, and writes every object as JSON at its own
key, the key every other connector reads. A dry run computes and answers the
write and stores nothing. Every object answered carries its store revision
as `metadata.resourceVersion`. A Secret's `stringData` is folded into `data`.
Which of these behaviours each resource honours, field by field, is
[compatibility.md](compatibility.md)'s, and the document engine's operations
are [store.md](store.md)'s.

`probe` also refuses what the store need not see: a write of a ZoneSummary
(405 MethodNotAllowed), a ConfigMap or Secret whose data passes 1 MiB (422),
and a watch asking `sendInitialEvents` (400), which a client answers by
falling back to list then watch. A TokenRequest
(`POST …/serviceaccounts/<name>/token`) writes nothing: the ServiceAccount is
read, 404 when it does not exist, and the request goes on to the mint.

Source: `modules/app/_chronicle/apiplane.plan`, `packaging/debian/fluxor-controlplane.yaml`
(`se_probe`, `doc_json_dialect`).

## The reply

The stages after the write decide what the client receives:

- `se_act` (`apiplane_reply.plan`): the answer from what the write did. A
  delete of nothing is NotFound, an apply that created is 201, and a write
  the store refused overrules the answer decided before it.
- `se_ans`: a write of a staged body answers with the object it stored,
  registered as a GET the watch chain serves.
- `tk_api` and `tk_mint`: a TokenRequest's mint call. The token is signed by
  the cluster's one issuer, the same `token_mint` and vault key the
  store-driven tokens use. `spec.expirationSeconds` is honoured from
  upstream's floor of 600 seconds (shorter is 422) and is an hour when
  absent, and the token's audience is the first of `spec.audiences`, or
  `nanocloud` when it names none. Every other record passes the mint
  untouched.
- `reply`: the status and body. Every refusal answers Kubernetes' `Status`
  envelope, as every success answers its object, so a client parses one
  shape whatever happened and reads `reason` to decide whether to retry. A
  write the store could not decide in time is 503, which a client retries.
- `enc_http`: the reply envelope and its content type: `application/json`,
  except `/healthz` (`text/plain`) and `/metrics`
  (`text/plain; version=0.0.4`). One encoder writes a complete response and
  the first slice of a held stream alike: the envelope's flags are a field of
  the record.

A status of 0 means there is nothing to send, as for a LIST the watch chain
answers instead. The encoder still writes an envelope, addressed to
`0xFFFFFFFF`, so it answers no one.

Source: `modules/app/_chronicle/apiplane_reply.plan`, `modules/app/_chronicle/apiplane_token.plan`.

## Reads and watches

Every GET, whether of one object, a collection or a watch, is answered by a
second chain driven by the store, not by the client. The request chain
authorises the read and registers the connection at `/watch-reg/<cid>` with
the facts `kube_sel` and `kube_facts` parsed, then sends nothing itself.
`ws_evt`, a `store_watch` connector, serves every registration, and
`ws_emit` writes each line into the same reply stage the request chain
uses:

| Read | Served as |
|---|---|
| GET of an object | the object, or a 404 Status |
| LIST | a stream: the typed List's head, the items that pass, then `metadata` with the revision the listing was read at, and `continue` when `limit` cut it |
| WATCH | the store's change feed strictly after the registration's cursor: ADDED, MODIFIED and DELETED, BOOKMARK when asked, 410 Expired past the history, and the end at `timeoutSeconds`; the exchange is held open between events |

Each candidate passes a filter first: every label-selector requirement holds,
and the field selector's name and namespace, when named, match. A DELETED
event carries the object's last state, from its tomb, whatever its size. A
read the store refuses ends with a 500 Status. Registrations a previous run
left are deleted unserved when the connector opens, so no connection
outlives its runtime.

The connector also renders two views. A server-side Table, which
`kubectl get` asks for in its `Accept` header, is built from a column list
per kind, as upstream prints them. A Scale (`…/scale`) is rendered from the
object's `spec.replicas`, `status.replicas` and selector, and a Pod's log
(`pods/<name>/log`, with `tailLines` and `limitBytes`) is the output tail its
node records; with `follow` it is held open as a watch of that tail.
`pods/<name>/exec` and `pods/<name>/attach` upgrade to a WebSocket whose
channels relay to the Pod's terminal session ([node.md](node.md#logs-exec-and-terminals)).

A watch is a projection of the store's revision stream, so it is as exact as
the store's own revisions. What the store's change feed holds is
[store.md](store.md)'s.

Source: `modules/app/_chronicle/apiplane_watch.plan`, `packaging/debian/fluxor-controlplane.yaml`
(`ws_evt`).

## Discovery

Discovery is data. The documents a client reads before it can authenticate
are answered without a credential, by `admit` and `oapi`:

| Path | Answered by |
|---|---|
| `/api` | a literal: `APIVersions` with `v1` |
| `/api/v1`, `/apis/<group>/<version>` for a built-in group | a literal `APIResourceList` in `admit` |
| `/apis` | a LIST of the store's `/discovery-groups/` rows, as an `APIGroupList` |
| `/apis/<group>/<version>` for a custom group | a LIST of `/discovery-res/<group>/<version>/`, or 404 when there is none |
| `/openapi/v3`, `/openapi/v3/<group-version>` | literals in `oapi`, one document per built-in group-version |
| `/version` | `{"major":"1","minor":"29","gitVersion":"v1.29.0-nanocloud"}` |

The built-in groups are one row of `/discovery-groups/`, `~builtin`, which
the CRD chain writes. Each CustomResourceDefinition group adds one row of its
own, so `/apis` lists the built-in groups and every custom group in one
document. A group the server starts serving is added to that row and to
`admit`'s literals.

`admit` answers discovery and `oapi`, the stage after it, answers OpenAPI,
because together the documents pass the 16 KiB one compiled decision holds.
Each OpenAPI PATCH path names its kind and takes the `fieldValidation` query
parameter, which is what kubectl checks before it hands validation to the
server. `/openapi/v2` is not served: kubectl asks it for protobuf, and a
JSON answer there fails every validating apply.

`apiextensions.k8s.io` is advertised in `/apis`, with a resource list for
`customresourcedefinitions`.

Source: `modules/app/_chronicle/apiplane_admit.plan`, `modules/app/_chronicle/crd.plan`,
`modules/app/_chronicle/apiplane_scope.plan`.

## CustomResourceDefinitions

A CustomResourceDefinition makes the API serve a custom kind. The kind's
objects need nothing from the CRD to be stored: the path keys them
`/<plural>.<group>/[<ns>/]<name>`, and the document engine takes the id from
the key's depth. What the API needs from the CRD is two facts, which the CRD
chains keep as rows:

- scope: `/crd-scope/<plural>.<group>`, `Cluster` or `Namespaced`, which the
  scope stage reads.
- discovery: one `APIResource` per served version at
  `/discovery-res/<group>/<version>/<plural>/<digest>`, with rows of its own
  for the version's status and scale subresources when it serves them; one
  row per served group-version, ranked as upstream prefers a group's
  versions (GA, then beta, then alpha, each newest first), so the first is
  the preferred version; and one `/discovery-groups/<group>` entry per group.

A CRD is served only as upstream admits one: its name is
`<plural>.<group>`, its group dotted, its scope `Cluster` or `Namespaced`, and
its names free of quotes and backslashes. Any other CRD is stored and serves
nothing. Every row is pruned when what it was derived from stops
producing it; a resource row carries its CRD's digest, so a changed CRD's old
rows are stale by key.

A custom kind's `status` subresource writes only `status`, and its `scale`
subresource reads and writes `spec.replicas`, as a built-in kind's do. What
a custom object's fields mean is its owner's; the API stores them as given.

Source: `modules/app/_chronicle/crd.plan`, `modules/app/_chronicle/crd_groups.plan`.

## The served surface

Discovery advertises these resources. Every resource takes `create`,
`delete`, `get`, `list`, `patch`, `update` and `watch`, except where the
table says otherwise. A `/status` subresource takes `get`, `patch` and
`update` and writes only the object's `status`; a `/scale` subresource takes
the same verbs and is an `autoscaling/v1` Scale.

| Group | Resources | Subresources |
|---|---|---|
| core `v1` | pods, services, configmaps, secrets, serviceaccounts, endpoints, events, persistentvolumeclaims, persistentvolumes, namespaces, nodes, resourcequotas | `pods/status`, `pods/log` (get), `pods/exec` and `pods/attach` (create, upgraded to a WebSocket), `pods/eviction` (create, a `policy/v1` Eviction), `services/status`, `serviceaccounts/token` (create, a TokenRequest), `persistentvolumeclaims/status`, `persistentvolumes/status`, `namespaces/status`, `nodes/status`, `resourcequotas/status` |
| `apps/v1` | deployments, replicasets, statefulsets, daemonsets | `deployments/scale`, `replicasets/scale`, `statefulsets/scale`, and `/status` on each |
| `batch/v1` | jobs, cronjobs | `jobs/status`, `cronjobs/status` |
| `autoscaling/v1` | horizontalpodautoscalers | none |
| `rbac.authorization.k8s.io/v1` | roles, clusterroles, rolebindings, clusterrolebindings | none |
| `scheduling.k8s.io/v1` | priorityclasses | none |
| `policy/v1` | poddisruptionbudgets | `poddisruptionbudgets/status` |
| `networking.k8s.io/v1` | ingresses, ingressclasses, networkpolicies | `ingresses/status` |
| `discovery.k8s.io/v1` | endpointslices | none |
| `certificates.k8s.io/v1` | certificatesigningrequests (create, get) | none |
| `apiextensions.k8s.io/v1` | customresourcedefinitions | none |
| `nanocloud.io/v1` | graphs, devices, zonesummaries (get, list, watch), managementbindings | `devices/status`, `devices/claim` (get, a DeviceClaim), `managementbindings/enroll` and `managementbindings/epoch` (create, each a TokenRequest) |

A path in a built-in group that discovery does not list is resolved and
stored by the same rules, and a custom group's resource is served once a
CustomResourceDefinition defines it. Certificate signing requests are signed
only for the `nanocloud.io/device` signer. [resources.md](resources.md)
describes the `nanocloud.io/v1` kinds and the signer.

Source: `modules/app/_chronicle/apiplane_admit.plan`.

### Paths outside the resource tree

| Path | Credential | Answer |
|---|---|---|
| `/healthz` | none | `ok` |
| `/version` | none | the version document |
| `/api`, `/apis`, `/openapi/v3/…` | none | discovery and OpenAPI |
| `/metrics` | a grant of `get` on the non-resource URL `/metrics` | the gauge `nanocloud_apiserver_up 1`, as Prometheus text |
| `POST /apis/nanocloud.io/v1/join` | a join secret | what the node stored under the secret |

A node's own counters are Fluxor's telemetry, not this endpoint's.

Source: `modules/app/_chronicle/apiplane_admit.plan`, `modules/app/_chronicle/apiplane.plan`.

## The stages, as wired

The request chain in the order the control plane's graph wires it. Each
program is named as `<file> <pipeline>`, its files in
`modules/app/_chronicle/`.

| Stage | Type | Program | What it does |
|---|---|---|---|
| `http_chain` | connector | none | each exchange one request envelope; the reply envelopes its response |
| `kube_decode` | pipeline | `kube.rd`, `kube.plan kd_pass` | the envelope as a record |
| `kube_sel` | pipeline | `kube_sel.rd`, `kube.plan ks_pass` | the query's facts and label selector |
| `kube_facts` | pipeline | `kube_facts.rd`, `kube.plan kd_facts` | a GET's registration; a PATCH's type folded into its method |
| `kube_route` | decision | `kube.plan kd_route` | the path's shape: resource, group, namespace, name, key |
| `admit` | decision | `apiplane_admit.plan admit` | discovery and the version answered; which credential to verify |
| `oapi` | decision | `apiplane_admit.plan oapi` | the OpenAPI documents |
| `device_pki` | connector | none | a Device's certificate signing request answered; everything else passed on |
| `kagi_verify` | connector | none | the bearer token, verified by kagi's `token_verify` |
| `ident` | decision | `apiplane.plan ident` | the identity: a token's subject or a certificate's `peer:<hex>` |
| `fence` | store_effect | `apiplane_fence.plan fence`, `fence_newer` | counts the caller's committed epochs newer than its header |
| `fenced` | decision | `apiplane_fence.plan fenced` | a stale managed write refused |
| `rbac` | store_effect | `apiplane.plan authz` | the verb, and one probe of the grant index |
| `esc` | store_big | `apiplane_esc.plan esc` | an RBAC or ManagementBinding write checked against what its writer holds |
| `escd` | decision | `apiplane_esc.plan escd` | the check's refusal as the verdict |
| `scope` | store_effect | `apiplane_scope.plan scope` | a custom kind's scope row read; `/apis` listed |
| `disc` | store_effect | `apiplane_scope.plan disc` | a custom group-version's resources listed |
| `scoped` | decision | `apiplane_scope.plan scoped` | a kind at the wrong scope, or no such kind, refused 404 |
| `device_pki` | connector | none | a Device's claim answered once RBAC granted it |
| `gate` | decision | `apiplane.plan gate` | the admission call; `/metrics` answered |
| `ad_pol` | store_effect | `admission.plan ad_pol` | the resource's admission policy read |
| `ad_cnt` | store_effect | `admission.plan ad_cnt` | the live objects counted for a policy quota |
| `ad_dec` | pipeline | `admission.rd`, `admission.plan ad_dec` | defaults applied, required fields looked up |
| `ad_ver` | decision | `admission.plan ad_dec` | the object as admitted, or 403 |
| `se_body` | store_big | `apiplane_watch.plan w_body` | a staged body's name and data sizes |
| `ad_q` | store_stamped | `admission_k8s.plan qa_p`, `qx_p` | the ResourceQuotas a create would exceed |
| `ev_get` | store_stamped | `admission_k8s.plan eg_p` | an evicted Pod's labels |
| `ev_cnt` | store_effect | `admission_k8s.plan ec_p`, `pb_p` | the PodDisruptionBudgets that select it |
| `ev_pdb` | store_effect | `admission_k8s.plan ep_p` | the budget's `disruptionsAllowed` |
| `ev_dec` | store_big | `admission_k8s.plan ed_p` | the disruption spent by a conditional patch |
| `ad_fin` | decision | `admission_k8s.plan fin_p` | the quota and eviction verdict |
| `se_probe` | store_doc | `apiplane.plan probe` | the write, through lattice's document engine; a read registered |
| `se_act` | decision | `apiplane_reply.plan act` | the answer, from what the write did |
| `se_ans` | store_effect | `apiplane_watch.plan w_ans` | a staged write answered with the object stored |
| `tk_api` | decision | `apiplane_token.plan tk_api` | a TokenRequest's mint call |
| `tk_mint` | connector | none | the token, signed by kagi's `token_mint` |
| `reply` | decision | `apiplane_reply.plan reply` | the status and body |
| `enc_http` | pipeline | `apiplane_reply.plan encode` | the reply envelope |

Behind `se_probe`, lattice's document engine applies the write to the
stored object and answers what it did. The watch chain is `ws_evt`
(store_watch, `apiplane_watch.plan w_filter`) and `ws_emit` (store_effect,
`apiplane_watch.plan w_emit`), feeding `reply`.

Source: `packaging/debian/fluxor-controlplane.yaml`.

## Why one path

A refused request does not leave the chain. Every stage checks the verdict
first and passes a non-zero one through untouched, so a 401 decided at the
credential stage reaches the encoder through the same stages as a 201: the
store connectors run no operation for it, and admission skips it. A graph
edge cannot choose between two destinations, so a second path would be a
second chain to keep in step with the first, and a stage it forgot would
silently answer nothing. One path costs a few idle stages per refusal and
holds the invariant that matters: every exchange is answered, once.

## Why not an apiserver module

What a path names, which verb a method means, whether a credential is good
enough, what a refusal answers and which store operation a verb implies are
the API's meaning. Each is a program, so changing one is a new param, not a
new module, and the same evaluator runs it on every node. The modules on the
path move bytes and cross seams: `http_chain` holds exchanges, `kagi_verify`
reaches kagi, and the store connectors reach the store. The Kubernetes
rules on the path that a program cannot hold are shared cores compiled into
those connectors, among them protobuf transcoding in `http_chain`, the
escalation check in the store writers, and a Pod's graceful deletion in the
writer; [model.md](model.md#what-is-not-a-program) names every one.

## Related documentation

- [model.md](model.md): programs, connectors, contracts and the store
- [store.md](store.md): keys, revisions, the change feed and the document engine
- [security.md](security.md): trust roots, tokens, the join and RBAC
- [compatibility.md](compatibility.md): each resource and field, honoured, refused or not served
- [resources.md](resources.md): the `nanocloud.io/v1` kinds and the device signer
- [management.md](management.md): ManagementBinding, enrolment and authority epochs
- [devices.md](devices.md): Device adoption, the claim and the signer
- [controllers.md](controllers.md): the chains that act on what the API writes
