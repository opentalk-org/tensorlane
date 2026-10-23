# Secrets

How `fg.secret("NAME")` values are stored and resolved (design §3.2). The code is
`features/secrets` and `python/fieldgraph/workers`.

- **Resolution.** The worker resolves a secret when it calls the op: the environment
  variable `NAME` of the worker process first, then the value stored with `fg secret set NAME`
  for the project. An unresolved secret fails every row of that call with `SecretNotSet`,
  recorded in `fg.errors` with the secret's name.
- **Worker environment.** A `process`-mode worker gets the environment of its `fg node`
  without the node's `FG_*` variables (its token, catalog and settings), plus the
  variables the node sets for it. On a host with a policy it gets only the variables the
  policy names ([auth.md](auth.md#host-policies)). `docker` and `k3s` workers get only the variables the node
  sets; their secrets come from `fg secret set`.
- **Keys and history.** Only the name enters op keys, cell keys, `fg.ops` and `fg.jobs`.
  Changing a secret's value keeps every cache entry.
- **Storage.** `fg secret set NAME` reads the value from stdin (never from the command line)
  and stores it sealed in the catalog, per project: a BLAKE3 keyed keystream with a random
  nonce and a BLAKE3 MAC bound to the name. The 32-byte key is the file
  `FG_SECRET_KEY_FILE`, or `$XDG_CONFIG_HOME/fieldgraph/secret.key`
  (`~/.config/fieldgraph/secret.key`), created with mode 0600 on first use. It lives outside
  the store and the catalog.
- **Logs.** Fieldgraph never writes a secret's value. Lines a user function prints go to
  `fg.logs` as printed: a function that prints a secret stores it there.
