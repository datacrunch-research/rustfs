# KV Cache Buckets

**Use this when:** you design, implement, or review storage for an LLM KV cache (an inference engine's offloaded attention and state pages) in RustFS, change the lockless cache-bucket path, or need to know which object-store guarantees a cache bucket gives up and what replaces them.

Status: the `kv-cache` bucket engine, the first engine on the [bucket engine framework](bucket-engines.md), implements this design in `crates/kvcache` (store core) and `rustfs/src/kvcache_engine` (routing, batches, RDMA, peers), built with the `bucket-engines` feature. Not implemented yet: a second copy (`replication` must be 1), the memory tier, per-prefix capacity shares, and per-NIC transfer limits (the server bounds RDMA transfers in flight in total, `RUSTFS_NIXL_MAX_INFLIGHT`). The lockless mode (`RUSTFS_LOCKLESS_CACHE_BUCKETS`, `crates/ecstore/src/bucket/lockless_cache.rs`) is a separate, lighter option that keeps the erasure-coded object layout.

## Why a separate engine

A KV cache stores pages of a model's attention keys and values and its recurrent state, keyed by a hash of the token prefix they encode. Three properties separate it from object storage:

- A key always names the same bytes. Writers of one key race only to store identical content, so there is nothing to serialize.
- Any entry may disappear. A missing, stale, or corrupt entry costs a recompute, never a wrong answer, as long as corruption is detected.
- Entries are numerous, written once, and read in prefix order and in large batches: a prompt's pages are only useful up to the first missing one.

The erasure-coded object layer is built for the opposite workload. Each cache page becomes an object sliced across every drive of an erasure set, so every PUT, GET, HEAD, and DELETE fans out to all nodes, takes namespace locks, reads quorum metadata, and writes per-drive metadata. Under KV-offload load that produced bucket-wide lock contention (fixed by the reader-count widening in `crates/lock/src/fast_lock/state.rs` and by the lockless mode), one quorum metadata read per page lookup, millions of small objects per benchmark hour, and per-object deletes slow enough that cleanup fell behind writes and drives filled. The `kv-cache` engine replaces that layout instead of tuning it.

## Contract

A bucket bound to the `kv-cache` engine:

- Stores each entry whole on one drive of one owner node, with no slicing and no parity. Capacity overhead is the entry header only.
- Lets every client reach every key: any node accepts any request, and data moves once, between the owner and the client.
- Never returns bytes that differ from what was written for that key: every read verifies a per-entry checksum and turns a mismatch into a miss.
- May lose any entry at any time: owner unavailable, drive lost, eviction, or a torn write after a crash. Clients treat every failure as a miss.
- Takes no distributed locks and keeps no cross-node metadata. A write of a key that already exists is a no-op that succeeds.
- Bounds its own disk usage: it evicts before any of its drives reaches the high watermark and refuses writes rather than filling a drive.
- Serves only the operations it declares to the framework. It rejects versioning, Object Lock, quota, replication, lifecycle rules, notifications, and table catalogs, and gives no consistency guarantee for listing. The engine binding is fixed when the bucket is created.

Model weights and every other bucket keep the erasure-coded object layer and its guarantees.

## Placement

- **Targets:** every cache drive of every node is a target. The engine's view of targets is the framework's placement view (ordered nodes from the configured endpoints, local drives).
- **Owner:** rendezvous (highest-random-weight) hashing of the entry key over the targets selects the owning target, and so the owner node. Every node and every client computes the same owner without coordination, and adding or removing a target remaps only that target's share of keys.
- **Replication factor:** 1 by default. With 2, the entry is also written to the second-ranked target on a different node. The two writes are independent and idempotent; there is no chain, no version, and no resync. A missing copy is a miss on that copy only.
- **Failure scope:** a down node or a lost drive turns only the keys it owns into misses. In the erasure layout, by contrast, a cache written with parity below the per-node drive count becomes unavailable as a whole when one node is down.

## Cross-node access

Ownership decides where an entry's bytes live, not who can reach them. The cache is one distributed store:

- **Any client reaches any key.** An inference process on any node can query, read, and write every key, whichever node owns it. An acknowledged write is visible to clients on every node.
- **Any RustFS node accepts any request.** Clients route to owners directly (the fast path) or send a whole batch to any node. A node that receives keys it does not own splits the batch by owner and hands each part to its owner through the framework's internode engine call; it never proxies entry data.
- **Data moves once, owner to client.** Requests carry the client's NIXL agent metadata and buffer descriptors. The owner initiates every transfer: it pulls written values from the client with an RDMA read and pushes read values to the client with an RDMA write, even when the request arrived at another node.
- **Batches spanning owners run in parallel.** A prompt's pages hash to all owners, so one restore draws on every node's drives, memory tier, and NICs at once; the prefix query fans out to the owners concurrently and returns the combined longest prefix.
- **Replicas share reads.** With a replication factor of 2, either copy may serve a read, chosen by availability and load.

## Routing and membership

- The placement view carries a version that changes when targets join, leave, or go offline. Clients cache it and stamp every request with it; an owner rejects requests stamped with an older version, and the client refreshes its view and retries.
- Clients refresh the view by asking any node for the current version (pull if newer) on a timer and after a rejection.
- A target that cannot be reached is skipped for writes and treated as a miss for reads until the view changes. There is no recovery protocol: a returning target serves whatever its segments still hold.

## Storage format

- **Location:** each owner keeps its data under the framework's engine directory on each cache drive, `.rustfs.sys/engines/kv-cache/<bucket-incarnation>/`. The scanner, heal, bucket listing, and the delete-recovery volume walk skip it.
- **Segments:** a segment is one preallocated file (`fallocate`) of fixed size, written append-only by one writer per drive with `O_DIRECT` aligned I/O and sealed when full or old. A background allocator keeps a small number of empty segments ready on each drive so allocation never waits on the filesystem.
- **Entries:** each entry is a header (format version, key, value length, value checksum, write time) followed by the value, aligned to the I/O block size so values can be read straight into registered memory. The checksum is CRC32C. A sealed segment ends with a footer that lists its entries.
- **Index:** each owner keeps an in-memory map from key to (drive, segment, offset, length) for the keys it holds, plus per-segment age and live-byte counts. At startup it rebuilds the map from sealed-segment footers and by scanning the open segment's headers; entries that fail their checksum are dropped. There is no persistent metadata store and no write-ahead log.
- **Write-if-absent:** a write of a key already in the index returns success without writing. Concurrent writers of a new key may both append; the index keeps the first complete entry and the other copy is reclaimed with its segment.
- **Durability:** no fsync per entry by default. A crash loses unsynced data in open segments, which the index rebuild discards as torn entries.
- **Readers and eviction:** segments are reference counted. An in-flight read holds its segment, so eviction can unlink a segment at any time without racing an RDMA transfer that is still reading from it; the space is returned when the last reader finishes.

## Data path

- Reads: the owner reads a whole value with io_uring (`rustfs-uring`'s `read_at_into`) straight from its segment file into the NIXL staging chunks the RDMA writes send from, a few chunks in flight, so a value moves from NVMe into registered memory and then to the client with no intermediate copy, and the disk reads, checksums and RDMA writes of its chunks overlap. Each chunk is checksummed as it arrives and the checksums are combined; a mismatch removes the key from the index and the read reports a miss, so the client ignores what landed in its buffer. Ranged reads, and every read when io_uring is unavailable or turned off with `RUSTFS_KV_CACHE_URING_READ=false`, read the whole value through the store, verify it, and copy it into staging. Code: `rustfs/src/kvcache_engine/rdma.rs`.
- Buffer ownership on reads: a read replies only once none of its RDMA writes into the client's buffer is in flight, also when it fails (a failed chunk stops new chunks and waits for the ones in flight), so after any reply but one the client owns its buffer again. The exception is a write still running after the reply: one that timed out (`RUSTFS_NIXL_TRANSFER_TIMEOUT_SECS`, which the server keeps until the library ends it rather than waiting on a dead link), or one an owner may be making after a forwarded read got no answer from it. A single read then fails with the S3 code `RdmaTransferPending` (HTTP 500, not the retryable 503), and a batch read still reports its hits, which are complete, with `"pending": true`; either way the client must not reuse that buffer until it knows the writes ended, for example by registering a fresh one. A client whose request ended without a reply (it timed out or disconnected) must assume the same.
- Writes move the other way: the owner reserves every staging chunk a value needs at once (so writes competing for the pool never hold some while waiting for the rest), RDMA-reads the value from the client into them a few at a time, checksums each chunk, zero-pads the last one to the block, and writes the entry header and the chunks to the open segment with one vectored `O_DIRECT` write, so the value is never copied. A key that is already stored is answered without moving its value. A value larger than the staging pool, or a chunk size that is not a multiple of the block, is pulled into one buffer and copied instead.
- Each owner limits concurrent RDMA transfers per NIC, and a client limits how many owners may push into it at once, so many owners answering one client cannot overrun that client's NIC.
- Clients group a batch by owner, cap each request by operation count and bytes, and keep a bounded number of requests in flight per owner and in total. Writes are batched like reads.

## Request surface

Batch operations are custom operations of the engine. The framework authorizes each request once with SigV4 and the bucket policy action S3 would require (`s3:GetObject` for queries and reads, `s3:PutObject` for writes) before calling the engine.

- **Prefix query:** ordered entry keys in, the length of the longest stored prefix and each entry's location out. One round trip per owner replaces one metadata lookup per page.
- **Batch read:** keys in; values out inline in the response, or, when the request carries the NIXL headers, over RDMA: the client registers one buffer for the request and gives each key a slot (offset and capacity) in it, every owner pushes its keys' values into their slots, and the response lists each key's size (`null` for a miss or a value larger than its slot).
- **Batch write:** items (key, size) in; values inline after the request header, or, over RDMA, at each item's offset in the client's registered buffer, from which every owner pulls its items. Each item gets its own result; a key that is already stored is answered as such without moving its value.
- Over RDMA, a node forwards the keys it does not own to their owners in one message per owner, carrying the client's agent and buffer, so values still move once between owner and client. Code: `rustfs/src/kvcache_engine/batch.rs`.
- **S3 operations:** GetObject, HeadObject, PutObject, and DeleteObject on single keys stay available for debugging and tooling, served by the owner. ListObjects (v1 and v2, with or without a delimiter) is best effort over the owners' indexes: every node lists its own keys, rolling keys up to common prefixes in the same pass, and the pages are merged, so a key written during a listing may be missing from it.

## Memory tier

Each owner may keep a bounded set of recently written and recently read entries in RDMA-registered memory and serve batch reads from it without disk I/O. The tier caches segment contents; it is never the only copy. Dropping an entry from memory loses nothing, and evicting a segment removes its entries from memory too.

## Eviction and deletion

Deletion is bulk and local by construction, so it cannot fall behind writes the way per-object deletes do.

- **Unit of eviction:** an entry of a sealed segment. Evicting it removes the key from the index at once, then frees its blocks by punching a hole (`fallocate(PUNCH_HOLE)`, neighbouring entries in one punch, at most `MAX_EVICTIONS_PER_DRIVE_PASS` entries per drive and pass); a segment with no live entry left is unlinked instead. Other entries keep their offsets, and a read racing with a punch sees zeros that fail the checksum, so it reports a miss. A punch waits for the reads in flight on its file and new reads of the file wait for it, so in a segment written or read in the last 5 s a pass punches at most 8 ranges and leaves the rest for later passes (the evicted entries are gone from the index at once; only their space comes back later); above the emergency watermark nothing is deferred. Measured with 27 MiB entries and 16 readers on the punched files: 16 punches a second left read latency unchanged, while bursts of up to 256 per pass raised p99 by about one read's duration. Recovery skips footer entries whose range is a hole (`lseek(SEEK_DATA)`). The open segment is never punched. No locks, no quorum, no delete records, and no other node is involved. Hole punching needs ext4 or XFS; where it is unsupported, space comes back only when a segment empties.
- **Capacity:** every few seconds each owner reads `statvfs` for each cache drive, so data that does not belong to RustFS counts too. Above the high watermark it evicts that drive's least recently used entries until usage falls below the low watermark. Above the emergency watermark it refuses new entries on that drive with a distinct cache-full error that clients treat as a skipped write.
- **Last access:** every index entry keeps its last read time in memory (seeded with the write time, refreshed at most once a second); eviction picks entries by it, oldest first. Only reads of a value (GET, batch-read) count: HEAD, prefix queries and listings do not, since clients check existence before every read. Nothing is written to disk for it, so after a restart eviction follows write order until reads refresh it.
- **Age:** entries unused for longer than the bucket's maximum age (`max_age_secs`, idle time) are evicted even when space remains, so stale model or prompt versions do not linger; an open segment idle that long is sealed so its entries can age out.
- **Hot prefixes survive:** eviction follows reads, so prefixes in use stay wherever they were written and only cold ones go. Restoring page N reads pages 0 to N, so a prompt's head is always at least as recent as its tail: eviction removes prefix tails before the heads they depend on, and prompt heads shared by many conversations are the last to go.
- **Namespaces:** per-model or per-tenant key prefixes may carry their own share of capacity; the evictor drops the over-share prefix's oldest segments first, which requires those prefixes to write to their own segments.
- **Explicit deletes:** deleting a key writes a tombstone and removes it from the index; the next maintenance pass frees its bytes the same way as an evicted entry's (a punch, or with its segment once the segment is empty), and a delete in the open segment is freed once that segment is sealed. Deleting a key prefix does the same for every matching index entry. Purging the bucket removes the engine directories for the bucket incarnation on every node.
- **Bytes per entry:** clients should store recurrent-state snapshots only at the boundaries they restore from. Snapshots dominate the bytes of hybrid attention and state-space models, so this matters more than the eviction policy.

## Failure behavior

| Event | Effect |
|---|---|
| Owner node down | Its keys miss and writes for them are skipped. The rest of the cache is unaffected. A read forwarded to it by another node reports the transfer as pending, since the node that got no answer cannot tell a dead owner from one still writing. |
| Drive lost or unreadable | The first I/O error that means the device or its filesystem failed (`EIO`, `ENXIO`, `ENODEV`, `EROFS`, `EUCLEAN`), or any I/O error while the drive is read at attach, marks the drive down: its entries leave the index and miss, and writes for its keys go to the node's other drives (a per-key rendezvous order, so they spread), where reads find them through the index; placement, clients and forwarding do not change. Every 30 s a maintenance pass probes the drive with a synced write; once that succeeds it returns empty and takes its keys' new writes again, while entries written elsewhere stay where they are. A marker left on the other drives makes a drive that was down start empty after a restart too, since deletes and writes made meanwhile never reached it. A failure the store has not seen yet (the drive is idle) is found by the next read or write. |
| Drive above the emergency watermark | New entries on it are refused as cache full; reads continue. |
| Crash during a write | Unsynced and torn entries in open segments are discarded at index rebuild. |
| Checksum mismatch on read | The entry is reported as a miss and removed from the index. |
| Placement view changes | Requests with the old version are rejected and retried; keys owned by a changed target miss until rewritten. |

## Configuration

The engine config lives in the bucket's engine entry ([bucket-engines.md](bucket-engines.md)). Its fields are the replication factor, the cache drives to use, segment size and maximum age, the number of preallocated segments per drive, the memory-tier budget, the high, low, and emergency watermarks, per-prefix capacity shares, and the transfer concurrency limits.

## Lessons from 3FS

DeepSeek's 3FS also serves KV caches from SSDs over RDMA, as ordinary files on a general-purpose distributed file system. Its design informed this engine as follows.

| Adopted | How it appears here |
|---|---|
| Preallocated extents | Fixed-size segment files created ahead of need by a background allocator; space comes back per entry by hole punching, and a segment is unlinked once nothing in it is live |
| Reference-counted data positions | Segment reference counts let eviction run while RDMA reads are in flight; a read racing a punch sees zeros that fail the checksum and reports a miss |
| One registered buffer pool for disk I/O and RDMA | Reads go from NVMe into the NIXL staging chunks with io_uring, and writes go from staging chunks to the segment with one vectored write, so values are never copied |
| Server-initiated RDMA in both directions, with per-NIC limits and receiver-side admission control | Owners pull writes and push reads; the server bounds transfers in flight in total (per-NIC limits are not implemented) |
| Client batches grouped by node with operation and byte caps | `batch-read` and `batch-write` over RDMA: one client buffer per request, a slot per key, one message per owner |
| Versioned routing information with server-side rejection of stale requests | The versioned placement view |
| Per-disk `statvfs` checks that stop allocation near full | Capacity watermarks that evict first and refuse writes only at the emergency mark |
| Write-if-absent chunk creation | Writes of an existing key succeed without writing |
| Eviction by last access and idle time instead of per-file deletes | Per-entry LRU by last read and idle age, freed by hole punching without touching the index of any other entry |

| Not needed for an immutable, losable cache | Why |
|---|---|
| Chain replication with pending and committed versions, chunk locks, and version checks | Entries never change; replicas are independent idempotent writes |
| Resync, target state machine, and recovery read balancing | A lost or stale copy is a miss; liveness and rehashing are enough |
| Copy-on-write, partial writes, truncation, and compaction by copying | Entries are written whole once; eviction punches whole entries out in place |
| Size-class slot reuse, which avoids hole punching | Punching 27 MiB entries next to entries being read, at about 512 punches per second on one drive, left read p50 and p99 unchanged (`kvcache_bench --punch-secs`) |
| A transactional metadata store and a synced write-ahead log | The index is rebuilt from segment footers; a crash only loses cache entries |
| A global namespace with directories and file-length tracking | Keys are content hashes with no hierarchy |

## Relationship to the object layer

- Bucket metadata (existence, policy, engine entry) stays in `.rustfs.sys` and goes through the normal bucket metadata paths; only entry data and the index belong to the engine.
- The engine shares the server's drives, NIXL agents, and registered memory with the object layer, and its watermarks account for the object layer's usage of the same filesystems.
- The lockless mode is the step before this engine: it keeps the erasure-coded layout but removes the locks and per-request metadata reads that a cache does not need. A bucket uses one or the other.
