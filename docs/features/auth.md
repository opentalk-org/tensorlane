# Auth

How a shared cluster keeps projects apart (design §6). The code is `features/auth`, the
coordinator's checks in `features/jobs/src/server.rs`, the node runtime's in
`features/workers/src/node.rs`, and the CLI in `apps/fg`.

## Who may connect

- **No token yet.** While a cluster has no token at all, the coordinator serves connections
  from its own machine (loopback) without credentials. That is a single user's local
  cluster. Every other connection is refused with `PermissionDenied`.
- **Tokens.** Once `fg token create` has made one token, every connection needs one,
  sent in `Hello`:

  | Command | Token | Allows |
  | --- | --- | --- |
  | `fg token create --project P` | project | a client of P: define, run, query |
  | `fg token create --node --project P --hosts H` | node | a node runtime for P only, with host labels H; a worker of P started by hand (`fg worker --connect fg://`) |
  | `fg token create --node --hosts H [--policy F]` | operator node | a node runtime for every project, labels H, within policy F |
  | `fg token create --owner` | owner | a client of every project; its `fg.projects` and `fg.nodes` list every project and node |

- Clients read `FG_TOKEN`, else `token` in `~/.fieldgraph/credentials` (JSON, with the
  cluster CA as `ca`). Nodes and `fg worker` read `FG_TOKEN`.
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
  nodes. It asks the coordinator which projects the node behind that certificate serves and
  refuses batches of other projects' jobs.
- A client connects to a node's data port without a certificate, with the one-time ticket
  `data_node` gave it ([workers.md](workers.md#processes)); the node serves it only the
  ticket's project, and only if the node's own token serves that project.
- A worker started by hand on another machine (`fg worker NAME --connect fg://host:port`)
  authenticates like a node: it gets a certificate for its node token from the
  coordinator, then dials the node's data port with it. The node takes it only for a
  project that token serves. A project token gets no certificate.
- The coordinator and a node's data port check a peer before they answer its `Hello`. A
  peer that fails the check gets one `Error` (`PermissionDenied`) and the connection
  closes: it learns nothing about the process it dialed. A node's token goes only to the
  coordinator, in the node's own `Hello`.

## The project boundary

- A client acts for the project in its `Hello`; a node, for the projects its token grants,
  checked on every message that names a project.
- Jobs (`p.job`, `status`, `wait`, `cancel`, `pin`, `progress`) and blobs (`p.get`, FGP
  `Fetch`) of another project answer `PermissionDenied`, the same answer as for a job or
  blob that exists nowhere.
- `fg.projects` and `fg.nodes` show a project token its project and the node runtimes
  whose token serves it, with only that project's leases. The coordinator learns a client's
  view from its token when it hands out the data ticket (`check_ticket` returns it), and it
  answers a node's `fleet` request for every project only when the node holds an operator
  token or the cluster has none: a project's node token never gets other projects' rows.
  Such a client's data connection goes to a node runtime serving every project when one
  serves its project; through a node of one project only, it sees that project alone.
- Each project has its own store, catalog rows, secrets, disk-cache directory and worker
  processes. Edits, cancels and job ends go only to nodes that serve the project.

## Host policies

`fg node --policy FILE` (or the policy of an operator node's token, which wins) is JSON:

```json
{"ops": {"train_tts": ["<op key>"], "decode": []}, "envs": [null, "envs/hf"], "variables": ["HF_TOKEN"]}
```

- `ops` maps op names to the op keys the host accepts; an empty list accepts any version.
- `envs` lists the accepted `p.worker(env=...)` values; `null` is `env=None`.
- `variables` names the variables of the node's environment that its workers get (an
  `fg.secret` resolves from them). Workers on a host without a policy get the node's whole
  environment except its `FG_*` variables.
- Unknown fields are errors.
- The coordinator places each worker only on hosts that accept all its ops and its env.
  Unplaced ops (the `default` worker), `store=False` steps and fused graphs follow the same
  rule, so a rejected step runs on an accepting host and streams to its reader. If no host
  accepts a worker, `p.run` fails with a planning error naming each host's reason.
- On a policy host, workers run the node's own Python and `PYTHONPATH`; the client's code
  bundle is never unpacked or put on `sys.path`. Call sites are unpickled with a restricted
  unpickler: every function and class is imported from the node's env, and code shipped by
  value (ops defined in the client's script) is refused.

## Client-owned stores

- `fg store set P --role ARN` registers the role that opens P's store.
- The project's first client names the bucket: `fg.project("P", store="s3://bucket/p",
  cluster=...)`. A project keeps that store. A client naming another bucket is refused, and
  so is one naming a bucket for a project without `fg store set`.
- The coordinator assumes the role (STS `AssumeRole`) with its own AWS credentials, for
  `FG_STORE_SESSION_SECONDS` (default 3600). The endpoint and region come from its
  `AWS_ENDPOINT_URL` and `AWS_REGION`.
- Each lease carries the current short-lived credentials. A node asks the coordinator for
  new ones (`store_credentials`) five minutes before they expire. Nodes hold no long-lived
  keys.

## Not implemented

- Revoking a token (delete it from `auth.json` by hand; running connections stay open).
- Client-owned stores on GCS or Azure (S3 API only, which includes R2 and MinIO).
- A test against a real STS or MinIO. `tests/test_auth.py` runs a client-owned store on
  moto; no test lets lease credentials expire and checks their refresh.
