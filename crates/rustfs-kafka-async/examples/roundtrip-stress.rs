//! Exercise one independent async producer per partition, then verify every
//! record through the sync Fetch adapter. Use a dedicated plaintext test topic
//! with no other writers. This appends data and never commits group offsets.

use std::time::{Duration, Instant};

use rustfs_kafka::client::fetch_kp::OwnedMessage;
use rustfs_kafka::client::{FetchOffset, FetchPartition, KafkaClient};
use rustfs_kafka::producer::{Record, RequiredAcks};
use rustfs_kafka_async::AsyncProducer;
use tokio::task::JoinSet;
use tokio::time::timeout;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;
const TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Clone, Copy)]
struct Load {
    workers: usize,
    batch: usize,
    rounds: usize,
    bytes: usize,
    fetch_bytes: i32,
}

impl Load {
    fn parse(args: &[String]) -> Result<Self> {
        let mut values = [2, 128, 100, 1024, 4 * 1024 * 1024];
        if args.len() > values.len() {
            return Err("too many arguments".into());
        }
        for (value, arg) in values.iter_mut().zip(args) {
            *value = arg.parse::<usize>()?;
        }
        let [workers, batch, rounds, bytes, fetch_bytes] = values;
        if !(1..=64 * 1024 * 1024).contains(&fetch_bytes) {
            return Err("Fetch limit must be between 1 byte and 64 MiB".into());
        }
        if !(1..=64).contains(&workers)
            || !(1..=8192).contains(&batch)
            || !(1..=100_000).contains(&rounds)
            || !(1..=900_000).contains(&bytes)
        {
            return Err(
                "expected 1–64 workers, 1–8192 records, 1–100000 rounds and 1–900000 value bytes"
                    .into(),
            );
        }
        if (bytes + 32).saturating_mul(batch) > 900_000 {
            return Err("batch exceeds 900000 bytes with 32 bytes of overhead per record".into());
        }
        if workers * rounds > 1_000_000 || (workers * rounds).checked_mul(batch).is_none() {
            return Err("too many records or more than 1000000 latency samples".into());
        }
        Ok(Self {
            workers,
            batch,
            rounds,
            bytes,
            fetch_bytes: i32::try_from(fetch_bytes)?,
        })
    }
}

fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let [host, topic, settings @ ..] = args.as_slice() else {
        return Err(
            "usage: roundtrip-stress HOST TOPIC [WORKERS] [BATCH] [ROUNDS] [VALUE_BYTES] [FETCH_BYTES]".into(),
        );
    };
    let load = Load::parse(settings)?;
    let mut client = KafkaClient::builder()
        .with_hosts(vec![host.clone()])
        .with_conn_rw_timeout(TIMEOUT.as_secs())
        .with_fetch_max_bytes_per_partition(load.fetch_bytes)
        .build();
    client.load_metadata_all()?;
    let starts = positions(&mut client, topic, load.workers)
        .map_err(|e| format!("reading initial offsets for {topic} failed with {e}"))?;
    let total = load.workers * load.batch * load.rounds;
    println!(
        "workers={} batch={} rounds={} value_bytes={} fetch_bytes={} acks=all warmup_records={} measured_records={total}",
        load.workers, load.batch, load.rounds, load.bytes, load.fetch_bytes, load.workers
    );
    let (elapsed, mut samples) =
        tokio::runtime::Runtime::new()?.block_on(produce(host, topic, load))?;
    samples.sort_unstable();
    let ends = positions(&mut client, topic, load.workers)
        .map_err(|e| format!("reading final offsets for {topic} failed with {e}"))?;
    let expected = i64::try_from(load.batch * load.rounds + 1)?;
    let start = Instant::now();
    for (partition, (first, end)) in starts.into_iter().zip(ends).enumerate() {
        if end - first != expected {
            return Err(format!(
                "partition {partition} expected {expected} new offsets, got {}",
                end - first
            )
            .into());
        }
        verify(
            &mut client,
            topic,
            i32::try_from(partition)?,
            first,
            end,
            load.bytes,
        )?;
    }
    let verified = total + load.workers;
    let read_time = start.elapsed().as_secs_f64();
    println!(
        "produce_records_s={:.0} produce_mib_s={:.2} batch_us_p50={} batch_us_p95={} batch_us_p99={}",
        total as f64 / elapsed.as_secs_f64(),
        total as f64 * load.bytes as f64 / 1048576.0 / elapsed.as_secs_f64(),
        percentile(&samples, 50),
        percentile(&samples, 95),
        percentile(&samples, 99)
    );
    println!(
        "verified_records={verified} fetch_and_verify_records_s={:.0}",
        verified as f64 / read_time
    );
    Ok(())
}

fn positions(client: &mut KafkaClient, topic: &str, workers: usize) -> Result<Vec<i64>> {
    let offsets = client.fetch_topic_offsets(topic, FetchOffset::Latest)?;
    (0..workers)
        .map(|index| {
            let partition = i32::try_from(index)?;
            offsets
                .iter()
                .find(|p| p.partition == partition && p.offset >= 0)
                .map(|p| p.offset)
                .ok_or_else(|| {
                    format!("no usable end offset for {topic} partition {partition}").into()
                })
        })
        .collect()
}

async fn produce(host: &str, topic: &str, load: Load) -> Result<(Duration, Vec<Duration>)> {
    let mut producers = Vec::with_capacity(load.workers);
    for index in 0..load.workers {
        let partition = i32::try_from(index)?;
        let producer = timeout(
            TIMEOUT,
            AsyncProducer::builder(vec![host.to_owned()])
                .with_required_acks(RequiredAcks::All)
                .build(),
        )
        .await??;
        let value = vec![u8::try_from(index)?; load.bytes];
        let warmup = Record::from_key_value(topic, &[0u8; 8][..], value.as_slice())
            .with_partition(partition);
        timeout(TIMEOUT, producer.send(&warmup))
            .await?
            .map_err(|e| format!("warmup on partition {partition} failed with {e}"))?;
        producers.push((producer, partition, value));
    }

    let mut tasks = JoinSet::new();
    let mut samples = Vec::with_capacity(load.workers * load.rounds);
    let start = Instant::now();
    for (producer, partition, value) in producers {
        let topic = topic.to_owned();
        tasks.spawn(async move {
            let mut records: Vec<_> = (0..load.batch)
                .map(|_| {
                    Record::from_key_value(&topic, vec![0; 8], value.as_slice())
                        .with_partition(partition)
                })
                .collect();
            let mut times = Vec::with_capacity(load.rounds);
            let mut sequence = 0i64;
            for round in 1..=load.rounds {
                for record in &mut records {
                    sequence += 1;
                    record.key.copy_from_slice(&sequence.to_be_bytes());
                }
                let sent = Instant::now();
                timeout(TIMEOUT, producer.send_all(&records))
                    .await?
                    .map_err(|e| format!("partition {partition} batch {round} failed with {e}"))?;
                times.push(sent.elapsed());
            }
            producer.close().await?;
            Result::Ok(times)
        });
    }
    while let Some(task) = tasks.join_next().await {
        samples.extend(task??);
    }
    Ok((start.elapsed(), samples))
}

fn percentile(sorted: &[Duration], percent: usize) -> u128 {
    sorted[(sorted.len() * percent).div_ceil(100) - 1].as_micros()
}

fn verify(
    client: &mut KafkaClient,
    topic: &str,
    partition: i32,
    first: i64,
    end: i64,
    size: usize,
) -> Result<()> {
    let value = vec![u8::try_from(partition)?; size];
    let mut next = first;
    while next < end {
        let request = FetchPartition::new(topic, partition, next);
        let responses = client
            .fetch_messages_for_partition(&request)
            .map_err(|e| format!("Fetch partition {partition} offset {next} failed with {e}"))?;
        let before = next;
        for part in responses
            .into_iter()
            .flat_map(|r| r.topics)
            .flat_map(|t| t.partitions)
        {
            let data = part.data.map_err(|e| {
                format!("decoding partition {partition} offset {next} failed with {e}")
            })?;
            for message in data.messages {
                if next >= end || !matches_record(&message, next, first, &value) {
                    return Err(format!(
                        "unexpected record for partition {partition} at expected offset {next}"
                    )
                    .into());
                }
                next += 1;
            }
        }
        if next == before {
            return Err(format!("no Fetch progress for partition {partition} at {next}").into());
        }
    }
    Ok(())
}

fn matches_record(message: &OwnedMessage, next: i64, first: i64, value: &[u8]) -> bool {
    message.offset == next
        && message.key.as_ref() == (next - first).to_be_bytes()
        && message.value.as_ref() == value
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bounds_are_checked_before_connecting() {
        assert!(Load::parse(&[]).is_ok());
        for args in [
            ["0", "1", "1", "1"],
            ["1", "8192", "1", "1024"],
            ["64", "1", "100000", "1"],
            ["1", "1", "1", "0"],
        ] {
            assert!(Load::parse(&args.map(str::to_owned)).is_err());
        }
        assert!(Load::parse(&[usize::MAX.to_string()]).is_err());
        assert!(Load::parse(&["1", "1", "1", "1", "0"].map(str::to_owned)).is_err());
    }

    #[test]
    fn verifies_sequence_offset_and_payload_independently() {
        let message = OwnedMessage {
            offset: 103,
            key: 3i64.to_be_bytes().to_vec().into(),
            value: vec![1; 8].into(),
        };
        assert!(matches_record(&message, 103, 100, &[1; 8]));
        assert!(!matches_record(&message, 104, 101, &[1; 8]));
        assert!(!matches_record(&message, 103, 101, &[1; 8]));
        assert!(!matches_record(&message, 103, 100, &[2; 8]));
    }

    #[test]
    fn latency_uses_nearest_rank_even_for_small_runs() {
        let samples = [Duration::from_micros(2), Duration::from_micros(8)];
        assert_eq!(percentile(&samples, 50), 2);
        assert_eq!(percentile(&samples, 99), 8);
    }
}
