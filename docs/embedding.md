# Embed the durable runtime

Run the single-voter counter in a dedicated directory on a filesystem that
supports file and directory synchronization.

```sh
mkdir -p ./counter-replica
cargo run --locked -p rafter-runtime --example persistent_counter -- ./counter-replica
```

The counter persists a value and its applied log index in one replacement
file, publishes a Raft snapshot, and commits another command. It drops the
first runtime before applying that command. The second runtime restores the
snapshot, replays the committed suffix, and serves a quorum-confirmed read.
The example uses a single voter so it can demonstrate the recovery contract
without a network.

## Startup and recovery

1. Open the replica directory with `FileRaftNodeStores`. The bundle owns the
   directory exclusively and fences the adopted files before returning.
2. Load the application's durable applied index and pass it to
   `recover_with_storage_and_snapshot_store_applied_through`. If the
   application is behind the installed Raft snapshot, fetch that descriptor's
   payload from the snapshot source and durably restore it first.
3. Consume `recovery_outputs` in order. Begin serving traffic only when
   snapshot restoration and committed replay have completed.

The core's `dispatched_index()` tells you how far Raft prepared outputs.
Your application must persist its effects and applied index together. In the
example, a synchronized replacement file and directory sync make those two
values a single checkpoint.

## Stepping and serving reads

Drive one durable runtime owner with ticks, authenticated peer messages, and
client inputs. After a successful step, process the returned effects in order.
The runtime has already persisted the Raft operations and staged or promoted
snapshot bytes. The embedding applies application commands, restores snapshots,
and dispatches messages. Consume any `ApplySnapshot` payload before stepping
again. Split batches at inputs that can promote snapshots.

WAL storage splits large log batches across 64 MiB records. When increasing
the kernel append budget, keep each encoded entry within one record, including
its framing overhead.

A `ReadIndexGranted` supplies a committed barrier. Wait until the
application's durable applied index reaches
`committed_application_index_through(read_index)` before answering. The barrier
itself may point at a no-op or membership entry with no application callback.

An async embedding should run the synchronous storage owner on a dedicated
thread or blocking executor. Send it ordered inputs over a bounded queue, and
hold client acknowledgments until the relevant application effects are durable.
Authenticate the sending peer and require its identity to match the protocol
message. Enforce admission and removed-peer fencing in the transport or
routing layer.

On a fatal persistence error, stop serving and drop the runtime and its stores.
Reopen from disk and follow the startup sequence again. The example exits on
I/O failure, so running the same command reopens the directory.
