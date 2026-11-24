# Transport

This page covers how to see the FGP messages a process sends and receives. The transports
themselves (direct call, shared-memory arena, Unix socket, TCP with TLS) are described in
`docs/design.md` §6 and in the comments of `crates/protocol/src/transport/`.

## Message trace

`FG_LOG=fgp=trace` logs one line per FGP message, sent or received, to stderr. Combine it
with other directives as usual: `FG_LOG=warn,fgp=trace`.

- Set it on `fg server` and `fg node`. A node starts its workers without its own `FG_*`
  variables, so workers do not trace; the node logs both directions of every worker
  connection.
- Test mode (`fg.project(store=...)`) calls its workers inside the client process and
  opens no FGP connection, so it logs nothing.
- With the target off, each message costs one `enabled!` check.

A line looks like this:

```
TRACE fgp: conn=7 recv Hello transport=unix seq=- frame=279 body=none body_bytes=0 process=2630348 role=worker project=c19fa636e worker=Some("default") ops=[] language=python cpu=0 gpu=0 memory=0 transports=["shm", "unix"] host=h1 labels=[] listen=None token=set code={}
```

| Field | Meaning |
| --- | --- |
| `conn` | The connection, numbered per process. Its first line is always `Hello` |
| `send` / `recv` | The direction, seen from this process |
| message | The type, as on the wire (`Hello`, `Assign`, `Batch`, `Result`, `Fetch`, …) |
| `transport` | `direct`, `shm`, `unix` or `tcp` (`unix` until the `Hello` reply settles `shm`) |
| `seq` | The request or reply sequence number; `-` for messages without one |
| `frame` | Bytes on the socket: length prefix excluded, header and inline body included; 0 for `direct` |
| `body`, `body_bytes` | How rows travel and their size: `none`, `inline` (Arrow IPC in the frame), `shm` (a segment), `buffers` (an arena region), `direct` (an in-process batch, its Arrow memory size) |

`Hello` and `Assign` lines also carry their fields. A `Hello` shows its token only as `set`
or `unset`. Other messages show no field values, because requests can carry secrets
(`fg secret set`) and bodies carry rows.

A Python worker the node starts sends its definition's ops and resources in its `Hello`;
a worker with no ops listed (the `default` worker above) or started by hand with
`fg worker start` sends `ops=[]` and zero resources. The node tells each worker its work with
`Assign`.
