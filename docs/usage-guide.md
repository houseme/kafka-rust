# rustfs-kafka Usage Guide

This guide covers common usage for both:

- `rustfs-kafka` (sync APIs)
- `rustfs-kafka-async` (tokio-based async wrapper)

## 1. Add Dependencies

```toml
[dependencies]
rustfs-kafka = "1.6.1"
rustfs-kafka-async = "1.6.1"
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

If you only need synchronous APIs, `rustfs-kafka-async` and `tokio` are not required.

## 2. Synchronous Client (`rustfs-kafka`)

### Create a Client

```rust,no_run
use rustfs_kafka::client::KafkaClient;

fn main() -> rustfs_kafka::error::Result<()> {
    let mut client = KafkaClient::new(vec!["127.0.0.1:9092".to_owned()]);
    client.load_metadata_all()?;
    Ok(())
}
```

### Produce Messages

```rust,no_run
use rustfs_kafka::producer::{Producer, Record, RequiredAcks};
use std::time::Duration;

fn main() -> rustfs_kafka::error::Result<()> {
    let mut producer = Producer::from_hosts(vec!["127.0.0.1:9092".to_owned()])
        .with_required_acks(RequiredAcks::All)
        .with_ack_timeout(Duration::from_secs(1))
        .create()?;

    producer.send(&Record::from_value("demo-topic", b"hello"))?;
    Ok(())
}
```

### Consume Messages

```rust,no_run
use rustfs_kafka::consumer::{Consumer, FetchOffset, GroupOffsetStorage};

fn main() -> rustfs_kafka::error::Result<()> {
    let mut consumer = Consumer::from_hosts(vec!["127.0.0.1:9092".to_owned()])
        .with_topic("demo-topic".to_owned())
        .with_group("demo-group".to_owned())
        .with_fallback_offset(FetchOffset::Latest)
        .with_offset_storage(Some(GroupOffsetStorage::Kafka))
        .create()?;

    for ms in consumer.poll()?.iter() {
        for m in ms.messages() {
            println!("message: {:?}", m.value);
        }
        consumer.consume_messageset(&ms)?;
    }
    consumer.commit_consumed()?;
    Ok(())
}
```

## 3. Asynchronous Client (`rustfs-kafka-async`)

### Async Producer

```rust,no_run
use rustfs_kafka::producer::Record;
use rustfs_kafka_async::AsyncProducer;

#[tokio::main]
async fn main() -> rustfs_kafka::error::Result<()> {
    let producer = AsyncProducer::builder(vec!["127.0.0.1:9092".to_owned()])
        .with_client_id("demo-async-producer".to_owned())
        .build()
        .await?;
    producer.send(&Record::from_value("demo-topic", b"hello async")).await?;
    producer.flush().await?;
    producer.close().await?;
    Ok(())
}
```

For a batch, call `producer.send_all(&records).await?`. Records are grouped by broker, topic, and partition;
each broker receives one Produce request and each partition retains input order. Empty batches succeed immediately.
All batches are encoded before sending Produce, so a codec error sends no Produce requests. A failure after sending
starts can leave earlier brokers with accepted records. The batch is not atomic across brokers; retrying the whole
batch can duplicate delivery. Acknowledged sends require a complete, unique set of partition confirmations.

When a cached route cannot resolve a partition, the async producer checks the result of each allowed metadata
refresh before returning a routing error.

### Async Consumer

Supply a nonempty group ID to load and commit group offsets.

```rust,no_run
use rustfs_kafka_async::AsyncConsumer;

#[tokio::main]
async fn main() -> rustfs_kafka::error::Result<()> {
    let mut consumer = AsyncConsumer::builder(vec!["127.0.0.1:9092".to_owned()])
        .with_group("demo-group".to_owned())
        .with_topic("demo-topic".to_owned())
        .build()
        .await?;

    let messages = consumer.poll().await?;
    for ms in messages.iter() {
        for m in ms.messages() {
            println!("async message: {:?}", m.value);
        }
    }
    consumer.commit().await?;
    consumer.close().await?;
    Ok(())
}
```

## 4. Delivery, Routing, and Recovery

Sync consumers exclude paused partitions from both normal and oversized-message retry fetches. Paused retries
remain pending until `resume`; pausing every partition makes `poll` return an empty result. Resuming retains the
partition's next fetch offset. A committed offset equal to the earliest retained offset is a valid starting point.
Sync consumers publish offsets, retry buffer changes, and retry queue updates only after all partition responses
succeed. Transport errors, partition errors, and oversized-message errors preserve progress and pending retries;
a response that omits the retried partition also leaves that retry pending.

Async consumers query committed group offsets before applying `Earliest`, `Latest`, or `ByTime` to partitions
without a committed offset. Metadata refreshes preserve established positions. Progress advances after all broker
responses for a poll succeed, immediately before the returned message sets are delivered. Failed or cancelled polls
leave progress for undelivered messages unchanged. Call `commit` only after successfully processing the returned
messages; polling still advances the in-memory position before application processing.

`Consumer::seek` accepts non-negative positions only and requires an assigned topic/partition. `consume_message`
also requires that the partition be assigned before adding a dirty commit. If `OffsetOutOfRange` arrives with a
negative/unknown high watermark, `poll` returns the broker error and preserves fetch and retry state rather than
turning the sentinel into a future Fetch offset.

Sync transport writes complete request frames and flushes TCP/TLS before reading the response. Both transports
reserve at most 1 MiB initially and grow the response buffer geometrically as it fills. A truncated stream
therefore only needs space for the chunks reached so far. A full frame and decompressed records can still
require more memory.

Both clients reject a nonzero top-level Fetch error before using any returned records. Unknown codes map to
`KafkaCode::Unknown`. Callers using the low-level `convert_fetch_response` helpers directly should check
`FetchResponse::error_code` first. A failed response exposes that error on each returned partition, but an
empty response has nowhere to store it in the owned representation.

Native async Fetch uses the same record decoder as sync Fetch. Empty compacted batches do not hide later
batches. Kafka can end a partition's [log slice](https://github.com/apache/kafka/blob/4.2.0/storage/src/main/java/org/apache/kafka/storage/internals/log/LogSegment.java#L406-L421)
inside a later batch. At the exact requested partition byte limit, the clients defer that fragment only when
the verified complete batches advance the requested offset and the high watermark indicates more data.
Consumers resume from the verified cursor. The fragment never contributes a message or an offset.
An incomplete first batch, a short response below the limit, or a corrupt complete batch still fails the poll.
The standalone conversion helpers lack request limits and reject incomplete tails.

Poll request routing borrows cached broker/topic names instead of copying them for every partition. OffsetFetch
coordinator errors (`NotCoordinatorForGroup`, `GroupCoordinatorNotAvailable`, `GroupLoadInProgress`) invalidate
the coordinator cache, retry within the configured limit, and retain offsets and uncommitted progress. An exhausted
attempt also invalidates the cache so a later poll can discover the coordinator again.

Kafka can return a complete record batch containing records before the requested position. High-level sync and
async consumers filter that prefix before delivery, so seeking or restoring a committed position inside a batch
does not redeliver older records. Every record is validated before filtering: negative or maximum `i64` message
offsets are codec errors, while `i64::MAX - 1` can advance to the valid next position `i64::MAX`. Failed polls retain
existing fetch progress and pending commits. Async progress maps store each topic key once across its partitions.

Fetch filters transaction control records from application messages. High-level consumers retain transactional
business records in their current read-uncommitted mode, including aborted transaction data; this does not add a
high-level read-committed option. Verified batch boundaries advance the fetch position through control-only, empty,
and trailing compacted batches, instead of relying on the last visible record or jumping to the high watermark.
Sync consumption is still explicit: skipping a batch does not mark business messages consumed. Native async poll
can commit the safe skipped position under its existing progress semantics.

The adapter checks batch offset bounds, timestamp arithmetic and strictly increasing partition records while
permitting compaction gaps. A timestamp delta that overflows the signed 64-bit sum is a codec error.
SDK CRC/decompression and content parsing are retained; borrowed record framing checks also require complete body
and individual record consumption before trusting a cursor. An invalid later batch rejects the entire partition,
and no broker's progress is published when a poll fails. Existing owned DTO fields remain unchanged; the optional
`client::fetch_kp::convert_fetch_response_with_progress` returns an opaque sidecar aligned with response indices.
Use `into_parts()` to obtain the response and progress; filtering messages preserves this alignment. The SDK's
existing unsupported legacy magic behavior remains unchanged.

Native async initialization batches fallback ListOffsets queries by leader broker, including partitions from different
topics, and publishes starting positions only after every committed/fallback lookup succeeds. Failed or cancelled
initialization retains existing positions and pending commits. Sync initialization also resets stale consumed markers
when the configured fallback changes the starting position, so consuming records below an old invalid checkpoint can
establish and commit new progress.

Raw ListOffsets results preserve Kafka's `-1` unknown-offset sentinel and its returned timestamp. High-level consumers
need a concrete position: an unknown fallback result returns the non-retriable `OffsetOutOfRange` error during sync
creation or async poll, including a ByTime query with no matching record. The timestamp condition is preserved; a
later explicit async poll can query again. Successful positions below `-1` are malformed, while `i64::MAX` remains a
valid next position. Sync ListOffsets queries deduplicate input topic names and require complete, unique responses for
the partitions actually sent to each broker; different brokers can contribute different partitions of the same topic.

Use `message_sets.iter_ref()` to process borrowed sets without allocating topic strings or cloning message vectors.
Each view exposes `topic()`, `partition()`, and `messages()`. Sync callers can mark a view with
`consumer.consume_messageset_ref(&view)`. `view.to_owned()` produces the existing owned `MessageSet` when it must
outlive the response; `iter()` and `IntoIterator` retain their owned behavior.

`StickyPartitioner` keeps its batch state per topic and chooses another available partition if the previous one
loses its leader. Explicit record partitions remain unchanged. Calling `with_partitioner` on either sync producer
builder preserves previously selected TLS, client ID, and acknowledgement settings. The regular producer also
retains its timestamp setting, and the batch producer retains its batching settings. Builder options and the producer
client accessors remain available after selecting a custom partitioner.

Enable `producer_timestamp` and select `ProducerTimestamp::CreateTime` to include the current Unix milliseconds
in sync Produce batches. One clock sample applies to every broker and partition in that call, including
transactional batches. The default `None` retains zero timestamps. Producers constructed from a client inherit
its setting; the regular producer can override it with `with_timestamp`. `LogAppendTime` belongs to the broker's `message.timestamp.type` policy;
selecting it on a sync producer returns a configuration error before sending metadata or transaction requests.

Sync and async producers share record batch encoding. Uncompressed batches reserve space based on the
key, value and header sizes. Both retain contiguous relative offsets within each partition. Async sends
resolve each run of adjacent records with the same explicit topic and partition once. Automatic routing
still advances round robin per record.

Async producer cache hits borrow partition routes instead of copying all partition metadata. A
`NotLeaderForPartition`, `LeaderNotAvailable`, or `UnknownTopicOrPartition` response clears that topic's route.
The failed call returns the broker error; the next send reloads metadata. Application retries still need to account
for uncertain delivery after network errors.

Batch producer `flush` retains its buffer after transport failure. With acknowledgements enabled, it removes only
partitions with unique successful confirmations; failed, missing, or duplicate confirmations keep those partitions
pending. The returned confirmation list exposes broker partition errors. Automatic flush propagates them as errors.
Unexpected topic or partition confirmations return a codec error; uniquely confirmed requested partitions are
still retired. Buffered topic names are shared across their partitions and records.
An ACK with error code zero and a negative base offset becomes a failed `Unknown` partition confirmation; buffered
records for that partition remain pending while other uniquely confirmed successes retire.
While unconfirmed records remain after a failure, `send` rejects new records before enqueuing them. Explicit `flush`
retries pending records, and `clear` discards them. Earlier brokers may have accepted records before a transport
failure, so explicit retries still require an application decision about duplicates. With `acks=0`, a successful
complete write clears the batch without claiming broker confirmation.

Async typed requests retain pending correlation IDs across send/receive, reject mismatched IDs or extra response
bytes, and retire failed or cancelled connections before their next use. Raw `send` and `read_exact` preserve their
individual IO semantics; callers own protocol boundaries across separate raw operations. Raw `request_response`
protects the complete frame exchange and returns the payload for caller decoding. Async bootstrap failover continues
after connection setup errors, but after sending begins only explicitly read-only APIs may try another bootstrap host;
mutating and unknown raw typed requests return uncertain delivery errors without automatic replay.

Sync typed requests also validate pending correlation IDs, use the actual request version for decoding, and
reject trailing payload bytes. Invalid responses close the connection. Group v1 responses use generated layouts
and Kafka's API keys. A Fetch input containing an unknown topic or partition fails before any broker request;
refresh metadata before retrying it. Async exact reads fill reserved storage directly and stop at the requested
frame boundary, retaining the same cancellation and EOF recovery rules.

`list_offsets` returns the broker's timestamp, including `-1` when no timestamp is available. `fetch_offsets` keeps
its existing offset-only return type. Sync pool checkout selects the oldest connection, tries another on failure,
and updates only the chosen connection's checkout time.

`RetryPolicy::next_delay` returns no delay for a disabled retry or an invalid multiplier (non-finite or
nonpositive). Valid exponent overflow saturates at `max`; shrinking multipliers and zero delays remain
supported. The delay is deterministic and does not include jitter.

Sync Produce borrows broker grouping keys, groups adjacent records with the same target, and maps generated ACKs
directly to confirmations. Every ordinary broker request is encoded before opening a connection, so a local codec
or frame error cannot leave an earlier broker's records sent. This retains all encoded broker frames until sending
begins and can increase peak memory for a multi-broker batch. Produce metrics count input records and value bytes
once per topic for a completed transport call, including `acks=0`.

Admin requests try another bootstrap broker if connection setup fails. After a sending attempt, mutations and
unclassified API keys return uncertain delivery errors to the caller; application retries require a delivery
decision. Explicitly read-only queries retain failover. Frame encoding happens before connection setup.
Sync response buffers use checked size conversion and fallible reservation; failed allocation or exact reads
close the connection and clear pending response context. Consumer responses containing unknown cached topics or
partitions return codec errors while retaining fetch progress and pending retries.

Successful OffsetFetch and OffsetCommit replies must acknowledge every requested topic/partition exactly once.
Missing, duplicated, or extra acknowledgements return codec errors without fallback or clearing pending commits;
malformed commit acknowledgements are not automatically replayed. OffsetFetch `-1` explicitly means unset; values
below `-1` are invalid. Calling `consume_message` with a negative offset or `i64::MAX` returns a configuration error
before changing consumed state. Local invalid pending commit values are also rejected before IO.

Full metadata refresh fetches and validates the replacement before publishing it. A network or malformed snapshot
leaves existing metadata and coordinator caches available; successful replacement clears caches tied to reset broker
slots. Incremental refresh preserves those caches. FindCoordinator can update a broker's endpoint without changing
its slot, so existing references follow the reported host/port. Invalid broker descriptors or partition IDs fail
before publishing any metadata.

Native async routing also validates broker descriptors, requested topic identities, partition IDs, and coordinator
endpoints before publishing them. Healthy partitions remain available when sibling metadata entries report errors;
invalid or entirely leaderless replacements retain the previous snapshot. Missing routes are probed again using the
configured retry backoff, while healthy partitions remain fetchable between probes. Leader transport failures and
explicit leader errors force metadata refresh, including after the retry budget is exhausted. Coordinator RPC transport failures and final coordinator
rejections invalidate only the coordinator cache, so a later manual call can discover its current endpoint. Existing
bounded retry rules still apply; malformed response acknowledgements do not gain automatic retries.

Ordinary `Producer` builders reject idempotence or transaction IDs at `create`; use `TransactionalProducer` for the
implemented transaction flow. Kafka supports ordered duplicate header keys, but the current record codec uses a map
and cannot preserve them. Producers now return a configuration error before routing or sending such records.
`Headers::validate_unique` and `producer::validate_unique_headers` expose the same check. Unique keys, empty values,
and key case remain unchanged; local rejection retains active transaction state and buffered delivery obligations.
For two to four keys, successful duplicate-key preflight uses borrowed comparisons without constructing a HashSet;
larger inputs retain hash-based validation. This changes the guard's work, not the encoded header representation.

Ordinary Producer sends require each resolved topic/partition to be acknowledged exactly once. Empty, missing,
duplicated, or unexpected acknowledgements return codec errors rather than panicking or reporting success. Different
brokers may contribute distinct partitions of the same topic. Valid partition errors remain in the confirmation
vector; no-ack mode continues to complete after successful writes without reading confirmations. Batch producers
retain their existing partial-success retirement and explicit retry rules.

A custom partitioner can modify message headers, so Batch and Transactional producers validate the resulting headers
again before buffering or transaction enrollment. Local rejection preserves existing buffers and active transactions.
Batch counters check arithmetic before mutation and cache partition payload totals for partial retirement. Their
byte limit keeps its existing key/value/header payload definition; it is not a total heap or wire-size limit.

Async Produce encodes every complete broker frame before opening Produce connections or writing Produce bytes;
metadata queries can still occur during routing. Prepared requests retain lightweight ACK identities instead of
encoded-record bodies, and each completed write releases its frame before waiting for its acknowledgement. A local
frame encoding error on a later broker therefore does not leave earlier Produce frames sent. Input or transport
errors do not acquire automatic replay. Preflight retains unsent broker frames together, so it can increase concurrent
wire-buffer storage; no total response or producer heap budget is implied.

### Transactional Producer

Use `TransactionalProducer::from_client(client).with_transactional_id(id).create()` with a configured plain or
secure client. The producer discovers a transaction coordinator independently from group coordinators and initializes
a producer ID/epoch with a 60-second transaction timeout. `with_ack_timeout_ms` controls Produce acknowledgement
timeout. `begin`, `send`, and `commit`/`abort` carry the actual transaction context; sequences advance after valid
confirmation and remain continuous across successful transactions. Empty transactions complete locally, and a
second `begin` while active returns an error.

Initialization retries only explicit coordinator-loading, coordinator-unavailable, coordinator-moved, or
concurrent-transaction rejections according to the client's retry policy. A moved coordinator is rediscovered.
Transport and codec failures during initialization are returned.

Before sending a record, a complete single-partition AddPartitions response that explicitly rejects the operation
as a concurrent transaction can be retried within the configured policy. No Produce is sent before that partition
is accepted. Other AddPartitions errors and unknown IO outcomes are returned without replaying records.

After creation, any transaction RPC failure reports its error and blocks subsequent `begin`, `send`, `commit`, and `abort`
on that instance. Recreate the producer with the same transaction ID to acquire a new epoch. The API does not
silently replay an uncertain Produce or EndTxn operation. The producer exposes no transactional offset-commit
workflow; high-level consumers currently read uncommitted data. Validate abort visibility using a Kafka
`read_committed` consumer.

`GroupCoordinator::join_group` discovers the coordinator for a fresh client and sends a versioned subscription.
The leader loads the union of all members' topics, preserves empty subscriptions, and associates custom assignor
results with their member IDs. Duplicate, unknown, missing, or malformed assignments fail before Sync. Followers
send an empty assignment list. Subscription and assignment decoding validates complete known schemas while
retaining compatibility with future appended fields.

Call `heartbeat` periodically and use `leave_group` to exit manually. Explicit coordinator errors invalidate the
cache and return the current error; the next manual call rediscovers the coordinator. No idle logging worker is
spawned. Constructor heartbeat/max-poll parameters remain accepted for API compatibility. Applications schedule
heartbeats and enforce their max-poll policy. Full group lifecycle, transactional
consumer offsets, high-level read-committed consumers, and broader protocol-version negotiation remain tracked in
[rustfs/backlog#2713](https://github.com/rustfs/backlog/issues/2713).

## 5. TLS and Feature Flags

### Low-Level Protocol Building Blocks

`KafkaClient::send_raw_protocol_request` and
`AsyncKafkaClient::send_raw_protocol_request` expose advanced typed access to
generated `kafka-protocol` request/response pairs. `TelemetrySession` tracks
broker telemetry subscriptions and builds compatible push options, while
`ShareConsumerSession` composes share-group heartbeat, fetch, and acknowledgement
options from local member/assignment state.

Both clients also expose `streams_group_heartbeat`, `describe_streams_groups`,
`update_streams_group_topology_description`, and `unregister_controller`.
Pass the target group coordinator or controller as `host:port`, a supported
wire version, and the matching generated request. Heartbeat and describe accept
versions 0 and 1. Topology update and controller unregistration accept version 0.
Batch describe group IDs by coordinator. The returned response retains Kafka
error codes. The caller drives Streams membership and heartbeat scheduling.

- Default TLS feature: `security` (rustls + aws-lc-rs).
- To enable TLS and SASL with default features disabled, add `security` to your feature list.
- Default trust roots come from `webpki-roots`; configure private or enterprise CAs with
  `SecurityConfig::with_ca_cert`.
- Disable all default features:

```toml
rustfs-kafka = { version = "1.6.1", default-features = false }
```

- Default builds enable gzip, snappy, lz4, and zstd record batch codecs through
  `compression`.
- Smaller builds can opt into individual codecs:

```toml
rustfs-kafka = { version = "1.6.1", default-features = false, features = ["security", "gzip"] }
```

## 6. Integration Testing and Protocol Benchmarks

The repository includes Docker-based integration tests:

The default compression matrix covers NONE, SNAPPY, GZIP, LZ4, and ZSTD through the crate's `compression` feature.

```bash
cd crates/rustfs-kafka/tests
./run-all-tests
```

Examples:

```bash
./run-all-tests 4.2.0
SECURES=secure ./run-all-tests 3.9.2
COMPRESSIONS=NONE:SNAPPY:GZIP:LZ4:ZSTD ./run-all-tests 3.9.2:4.1.2:4.2.0:4.3.2:4.4.0
```

Async secure SASL acceptance checks:

```bash
./run-sync-secure-tests
./run-async-secure-tests
```

Run the protocol benchmarks from the workspace root.

```bash
cargo bench -p rustfs-kafka --bench protocol_serialization
cargo bench -p rustfs-kafka --bench protocol_serialization -- validated_fetch_decode
```

The generated benchmarks time Produce frame encoding and multi-batch Fetch decoding. The
`validated_fetch_decode` group also runs the client adapter shared by both consumers. It verifies keys,
values, offsets and the final cursor before timing each case. It includes the response payload decoder,
batch checks, owned conversion and drop, and excludes network IO and consumer state updates.

### Concurrent writes and verified readback

Use an existing, dedicated plaintext topic with no other writers, no compaction and at least one partition
per worker. The example **appends data** to partitions starting at zero. It leaves the topic and records in
place and never commits group offsets.

```bash
cargo test --locked -p rustfs-kafka-async --example roundtrip-stress
cargo run --locked --release -p rustfs-kafka-async --example roundtrip-stress -- localhost:9092 kafka-rust-test 2 128 100 1024
```

Arguments after the host and topic are worker count, records per batch, rounds per worker, value bytes and
an optional per-partition Fetch limit in bytes (default 4 MiB, maximum 64 MiB). The example above uses
the defaults and exercises multiple Fetch pages. Each independent producer warms its route with one acknowledged
record before timing. The measured run sends 25,600 records with `acks=all` and no compression. Throughput
includes task startup and sequence generation. Batch P50/P95/P99 in microseconds measure `send_all` through
acknowledgement. Each send has a 30-second timeout. A failed or timed-out send may already have reached Kafka.

The sync reader checks the change in each end offset and reads all 25,602 records, including warmup.
It verifies contiguous offsets, sequence keys and partition-specific values. Unexpected records, missing
progress or an incorrect count fail the run. Fetch throughput includes verification. Compare identical
settings on a quiet host and broker and keep all four A1-B1-B2-A2 measurements. Treat results as
inconclusive if either revision drifts by more than 15 percent.

### Isolated CPU measurements

Run the ignored consumer progress CPU measurement separately, with no concurrent builds or broker tests:

```bash
KAFKA_PROGRESS_BENCH_VARIANT=candidate cargo test -p rustfs-kafka-async --release --lib consumer::consumer_progress_bench::native_consumer_progress_cpu_bench -- --ignored --exact --nocapture --test-threads=1
```

Set `KAFKA_PROGRESS_BENCH_VARIANT` to `baseline` or `candidate` to label samples. The default is `local`.
This measures the production Fetch identity/offset validation, prefix filtering, staging, and progress publication
for two layouts of 1000 topic/partition pairs with populated progress maps. Setup, decoding, network IO, commit,
map reset, and result verification are outside timing. The default is 256 warmup calls and nine samples of 1024
calls; every sample verifies all published offsets. Compare revisions in separate Cargo target directories, verify
the source and executable for each revision, and retain all A1-B1-B2-A2 samples. A baseline drift above 15 percent
precludes a performance conclusion. This measurement does not establish allocation counts or broker throughput.

Measure the actual successful header guard separately:

```bash
cargo test -p rustfs-kafka --release --lib producer::header_validation_bench::header_validation_cpu_bench -- --ignored --exact --nocapture --test-threads=1
```

The fixed cases contain 0, 1, 2, 4, 8, and 16 unique headers with prebuilt names and values. Each case warms 10,000 calls
and records nine samples of 100,000 calls. The timed loop includes common black-box/result-counting work; construction
and verification stay outside timing. Compare immutable revisions using isolated target directories and verified
executables, retain every ABBA sample, and apply the 15 percent baseline drift gate separately to each case. The result
measures the successful guard for these inputs, rather than producer throughput, duplicate-error cost, or allocation
counts. The smallest cases can be dominated by the common measurement loop.

Measure the production Produce builder and complete frame encoder with isolated release test executables:

```bash
KAFKA_PRODUCE_ENCODING_VARIANT=candidate KAFKA_PRODUCE_ENCODING_PHASE=B1 KAFKA_PRODUCE_ENCODING_OUTPUT=/tmp/produce-encoding-B1.jsonl cargo test -p rustfs-kafka --release --no-default-features --lib protocol::produce::produce_encoding_bench::produce_encoding_cpu_bench -- --ignored --exact --nocapture --test-threads=1
```

Use unused absolute output paths for each leg. The six fixed cases use 1, 32, or 1024 records in contiguous or
interleaved partition layouts with shared 64-byte values and prebuilt keys; an empty case and both one-record
layouts expose common overhead. Timing includes the actual builder, frame encoding, allocation, drop, and result
counting. Fixture construction, real SDK decoding checks, output, and network IO remain outside timing. Each case
requires at least 150 ms of measured warmup and three adjacent 64-call windows within 10 percent, bounded by two
seconds. Preserve every warmup window and nine samples. Compare immutable revisions with identical fixtures,
features and profiles in separate target directories, verify each source and executable, and run one serial ABBA
pass without concurrent builds or broker tests. A warmup failure or drift above 15 percent in either revision
precludes attribution for that case; a comparison covering all cases requires every case to pass. These CPU
measurements do not establish allocation counts or end-to-end throughput.

Compare sequential acknowledged sends with native batching against an existing plaintext topic:

```bash
cargo run -p rustfs-kafka-async --release --example batch-throughput -- localhost:9092 kafka-rust-test 128 16
```

The example sends 1 KiB values to partition 0 with `acks=all`, warms metadata and IO, and measures A1-B1-B2-A2.
Warmup is bounded to 12 reference windows and requires three consecutive adjacent windows within 10 percent.
It reports no speedup conclusion if warmup fails to stabilize or sequential baseline drift exceeds 15 percent.
