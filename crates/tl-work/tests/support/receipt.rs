//! A sealed two-parent expansion. Its logical batch has four children.
pub const EVENT: &str = r#"{
  "lease": {
    "owner_term": 2, "authorization": "user", "eviction_epoch": 3, "generation": 1, "job": "expand", "run": "run-19",
    "store": "demo", "worker": "node-a"
  },
  "sequence": 1,
  "update": {"Committed": {
    "node": "54f61fb06beae7ac590cc1b6c473cf6180c13e9e9a655f0b14221e91d0b5ea9a",
    "unit": {"Chunk":"ba747f24b7640b704aa681856cfb7aa91819a5055fb64581612dfd75485334a3"},
    "execution": "expand-result", "dependencies": "selection", "attempt": 1,
    "coverage": {"root":"parents","scopes":2,"completed":2,"order":"logical","routes":null},
    "ports":{"":{"rows":4,"offsets":"offsets","blobs":null,
      "artifact":"540dbd8baf71dd9e73d143a67bf82ded0a97d8d1155e5e3b77cf18be697eb3b1"}}
  }}
}"#;
