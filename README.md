# Rafter Runtime

A synchronous, durable runtime for the Rafter consensus kernel.
`DurableRaftNode` persists Raft state changes before returning the protocol
outputs that depend on them. [Rafter kernel](https://github.com/zraftz/rafter)

Use `FileRaftNodeStores` to open a file-backed replica. On restart, recover the
node and process its committed replay outputs before serving requests. The
embedding owns networking, application state, and application durability.

| Crate | Purpose |
| --- | --- |
| [`rafter-runtime`](crates/rafter-runtime) | Durable stepping, recovery, and snapshot handling |
| [`rafter-runtime-api`](crates/rafter-runtime-api) | The `PersistedRaftRuntime` contract |
| [`rafter-storage`](crates/rafter-storage) | Hard-state, log, and snapshot stores |
| [`rafter-crc32`](crates/rafter-crc32) | CRC-32 checksums |

[Embedding guide and persistent example](docs/embedding.md) · [Release checklist](RELEASE.md) · [Apache-2.0 license](LICENSE)
