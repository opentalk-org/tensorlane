# Auth

How a shared cluster keeps organizations apart, and how one shares a table with another
(design §6). The code is `crates/store/src/auth`, the
coordinator's checks in `crates/coordinator/src/server.rs`, the node runtime's in
`crates/node/src/node.rs`, and the CLI in `apps/fg`.

## Who may connect

- **No token yet.** While a cluster has no token at all, the coordinator serves connections
  from its own machine (loopback) without credentials. That is a single user's local
  cluster. Every other connection is refused with `PermissionDenied`.
- **Tokens.** Once `fg token create` has made one token, every connection needs one,
  sent in `Hello`:

  | Command | Token | Allows |
  | --- | --- | --- |
  | `fg token create --org O` | organization | a client of every project of O: define, run, query |
  | `fg token create --node --org O --hosts H [--policy F]` | node | a node runtime for O only, with host labels H; a worker of O started by hand (`fg worker start --connect fg://`) |
  | `fg token create --node --hosts H [--policy F]` | operator node | a node runtime for every organization, labels H, within policy F |
  | `fg token create --owner` | owner | a client of every organization; its `fg.projects` and `fg.nodes` list every project and node |

- Clients read `FG_TOKEN`, else `token` in `~/.fieldgraph/credentials` (JSON, with the
  cluster CA as `ca`). Nodes and `fg worker start` read `FG_TOKEN`.
- `fg token create` and `fg store set` run on the coordinator's machine. They write
  `$FG_STATE_DIR/auth.json` (mode 0600), which `fg server` reads at every check. The file
  holds BLAKE3 hashes of token secrets, never the secrets.

## TLS

- Every TCP connection uses TLS with the cluster CA (`$FG_STATE_DIR/tls/ca.pem`).
- A node gets a certificate when it joins and keeps it in its run directory
  (`identity.json`). The coordinator records which token each certificate was issued to.
- A node presents that certificate on its next connection; one issued to another token
  is refused.
- A node's data port requires a certificate from the cluster CA (mutual TLS) from peer
  nodes. It asks the coordinator which organization the node behind that certificate serves
  (`check_peer`; `*` for an operator node) and refuses batches of other organizations' jobs.
- A client connects to a node's data port without a certificate, with the one-time ticket
  `data_node` gave it ([workers.md](workers.md#processes)); the node serves it only the
  ticket's project, and only if the node's own token serves that project's organization.
- A worker started by hand on another machine (`fg worker start --connect fg://host:port NAME`)
  authenticates like a node: it gets a certificate for its node token from the
  coordinator, then dials the node's data port with it. The node takes it only for a
  project of the organization that token serves ([workers.md](workers.md#processes) for
  `FG_PROJECT`). A client token gets no certificate.
- The coordinator and a node's data port check a peer before they answer its `Hello`. A
  peer that fails the check gets one `Error` (`PermissionDenied`) and the connection
  closes: it learns nothing about the process it dialed. A node's token goes only to the
  coordinator, in the node's own `Hello`.

## The organization boundary

- An organization is the boundary. A project groups tables, ops and jobs inside one
  organization. The coordinator keys every project `org.project` (`acme.speech`), fixed
  when the client connects (`Access::qualify`).
- A client names its project in its `Hello`:
  - `speech`: the project of that name in its token's organization;
  - `acme.speech`: allowed for its own organization; another organization's name answers
    `PermissionDenied`;
  - an owner token serves every organization, so it must write `acme.speech`; a bare name
    fails with an error naming `"<org>.speech"`;
  - a cluster without tokens (and test mode) uses the organization `local`
    (`local.speech`).
- Organization and project names use letters, digits, `_` and `-` (no `.`). `fg`,
  `iceberg`, `delta`, `parquet`, `datafusion` and `public` are reserved in any case, as SQL
  takes them for system tables, external tables, DataFusion's own catalog and shares to
  every organization (`check_name`).
- A node acts for the organization its token grants, or for every one (an operator node),
  checked on every message that names a project.
- Jobs (`p.job`, `status`, `wait`, `cancel`, `pin`, `progress`) and blobs (`p.get`, FGP
  `Fetch`) of another organization's project answer `PermissionDenied`, the same answer as
  for a job or blob that exists nowhere.
- `fg.projects` and `fg.nodes` show an organization token the projects of its organization
  and the node runtimes whose token serves it, with only that organization's leases. The
  coordinator learns a client's view from its token when it hands out the data ticket
  (`check_ticket` returns it), and it answers a node's `fleet` request for every
  organization only when the node holds an operator token or the cluster has none: an
  organization's node token never gets other organizations' rows. An owner's data
  connection goes to an operator node when one serves its project; through a node of one
  organization only, it sees that organization alone.
- Each project has its own store, catalog rows, secrets, disk-cache directory and worker
  processes. Edits, cancels and job ends go only to nodes that serve the project's
  organization.

## Reading other projects

- SQL names `project.table` for a table of another project of the caller's organization
  (design §3.7). The node runtime that runs the query asks the coordinator for that
  project's store, catalog and credentials (`project_store`) and opens it there. The
  coordinator answers only for a project a client opened before (`Server::readable`):
  SQL never creates a project.
- `org.project.table` names a table another organization shares. The owning organization
  shares it with `fg share P.T --to ORG|public [--revoke]`, run with its own `FG_CLUSTER`,
  `FG_TOKEN` and `FG_CA`; `P` is a project of that organization.
  - The grant is a row of the `shares` table in the owning project's catalog; `public`
    means every organization. `fg.tables` lists each table's grants in `shared`.
  - `project_store` checks the grant on every query, so `--revoke` holds from the next one.
  - An unshared table, a missing table and a missing project answer the same
    `PermissionDenied` (`<org>.<project>.<table> is not shared with organization "<o>"
    (fg share)`).
  - The node runtime must serve both organizations. A node of one organization gets
    `PermissionDenied` naming the need for an operator node.

## Host policies

`fg node --policy FILE` (or the policy of an operator node's token, which wins) is JSON:

```json
{"ops": {"train_tts": ["<op key>"], "decode": []}, "envs": [null, "envs/hf"], "variables": ["HF_TOKEN"]}
```

- `ops` maps op names to the op keys the host accepts; an empty list accepts any version.
- `envs` lists the accepted `p.worker(env=...)` values; `null` is `env=None`.
- `variables` names the variables of the node's environment that its workers get (an
  `fg.secret` resolves from them). Process workers on a host without a policy get the
  node's environment without its `FG_*` variables, memory settings and cloud credentials
  ([secrets.md](secrets.md)).
- An operator node token serves every organization. With `--runtime process` such a node
  refuses to start unless it has `fg node --policy F`: its workers would run as the node's
  user, beside its credentials and other organizations' files. `--runtime docker` and
  `k3s` start without one. A policy in the token alone does not satisfy this check.
- Unknown fields are errors.
- The coordinator places each worker only on hosts that accept all its ops and its env.
  Unplaced ops (the `default` worker), unstored steps and fused graphs follow the same
  rule, so a rejected step runs on an accepting host and streams to its reader. If no host
  accepts a worker, `p.run` fails with a planning error naming each host's reason.
- On a policy host, workers run the node's own Python and `PYTHONPATH`; the client's code
  bundle is never unpacked or put on `sys.path`. Call sites are unpickled with a restricted
  unpickler: every function and class is imported from the node's env, and code shipped by
  value (ops defined in the client's script) is refused.

## Client-owned stores

- Without one, a project's store is `<org>/<project>` under the coordinator's
  `fg server --store`.
- `fg store set ORG --role ARN` registers the role that opens the organization's store.
- The organization's first client names the bucket: `fg.project("speech",
  store="s3://bucket/prefix", cluster=...)`. Each project of the organization is
  `<bucket uri>/<project>` (`s3://bucket/prefix/speech`). An organization keeps that
  bucket: a client naming another one is refused, and so is one naming a bucket for an
  organization without `fg store set`.
- The coordinator assumes the role (STS `AssumeRole`) with its own AWS credentials, for
  `FG_STORE_SESSION_SECONDS` (default 3600). The endpoint and region come from its
  `AWS_ENDPOINT_URL` and `AWS_REGION`.
- Each lease carries the current short-lived credentials. A node asks the coordinator for
  new ones (`store_credentials`) five minutes before they expire. Nodes hold no long-lived
  keys.

## Limits

What the organization boundary does not cover (a process worker's uid, the operator
store's credentials, docker networking, the trusted node runtime) is listed once, in
[design.md §10](../design.md#10-deliberately-left-out-and-known-limits).

## Not implemented

- Revoking a token (delete it from `auth.json` by hand; running connections stay open).
- Client-owned stores on GCS or Azure (S3 API only, which includes R2 and MinIO).
- A test against a real STS or MinIO. `tests/test_auth.py` runs a client-owned store on
  moto; no test lets lease credentials expire and checks their refresh.
