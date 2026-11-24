# Secrets

How `fg.secret("NAME")` values are stored and resolved (design §3.2). The code is
`crates/coordinator/src/secrets.rs` and `python/fieldgraph/workers`.

- **Resolution.** The worker resolves a secret when it calls the op: the environment
  variable `NAME` of the worker process first, then the value stored with `fg secret set NAME`
  for the project. An unresolved secret fails every row of that call with `SecretNotSet`,
  recorded in `fg.errors` with the secret's name.
- **Worker environment.** A `process`-mode worker gets the environment of its `fg node`
  without the node's `FG_*` variables (its token, catalog and settings), the memory
  settings it sets for itself (`fg_core::MEMORY_SETTINGS`) and its cloud credentials,
  plus the variables the node sets for it (`start_process` in
  `crates/node/src/node.rs`). The credentials left out are
  `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_SESSION_TOKEN`, `AWS_SECURITY_TOKEN`,
  `AWS_PROFILE`, `AWS_WEB_IDENTITY_TOKEN_FILE`, `AWS_CONTAINER_CREDENTIALS_FULL_URI`,
  `AWS_CONTAINER_CREDENTIALS_RELATIVE_URI`, `GOOGLE_APPLICATION_CREDENTIALS` and every
  `AZURE_*` variable. An op that needs such a key reads it with `fg.secret("NAME")`, its
  value stored with `fg secret set NAME`. On a host with a policy a worker gets only the
  variables the policy names ([auth.md](auth.md#host-policies)), credentials included if it
  names them. `docker` and `k3s`
  workers get only the variables the node sets; their secrets come from `fg secret set`.
- **Keys and history.** Only the name enters op keys, cell keys, `fg.ops` and `fg.jobs`.
  Changing a secret's value keeps every cache entry.
- **Storage.** `fg secret set NAME` reads the value from stdin (never from the command line)
  and stores it sealed in the catalog, per project (`FG_PROJECT`; with `FG_CLUSTER`, named
  as `fg.project` names it, within the token's organization): a BLAKE3 keyed keystream with a random
  nonce and a BLAKE3 MAC bound to the name. The 32-byte key is the file
  `FG_SECRET_KEY_FILE`, or `$XDG_CONFIG_HOME/fieldgraph/secret.key`
  (`~/.config/fieldgraph/secret.key`), created with mode 0600 on first use. It lives outside
  the store and the catalog.
- **Logs.** Fieldgraph never writes a secret's value. Lines a user function prints go to
  `fg.logs` as printed: a function that prints a secret stores it there.
