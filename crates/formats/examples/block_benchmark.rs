//! Synthetic Parquet block benchmark and PyArrow fixture writer (FMT-002).
//!
//! Usage:
//!   cargo run --release -p open-engage-formats --example block_benchmark -- [--n 100000] [--runs 5]
//!   cargo run --release -p open-engage-formats --example block_benchmark -- --fixture /path/block.parquet

use std::error::Error;
use std::time::{Duration, Instant};

use chrono::{DateTime, TimeZone, Utc};
use open_engage_domain::{
    canonicalize, CanonicalJson, CustomerId, EventEnvelope, EventId, EventSource, EventType,
    IngestSeq, MessageId, SubjectRef,
};
use open_engage_formats::{
    BlockCodec, BlockCodecV1, BlockWriteOptions, ColumnProjection, PromotedColumn, PromotedSchema,
    PromotedType,
};
use serde_json::{json, Map, Value};

const PAYLOAD_SIZES: [usize; 4] = [256, 512, 1024, 4096];

fn main() -> Result<(), Box<dyn Error>> {
    let mut n: usize = 100_000;
    let mut runs: usize = 5;
    let mut fixture: Option<String> = None;
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--n" => {
                n = args
                    .next()
                    .ok_or("missing value for --n")?
                    .parse::<usize>()?;
            }
            "--runs" => {
                runs = args
                    .next()
                    .ok_or("missing value for --runs")?
                    .parse::<usize>()?;
            }
            "--fixture" => {
                fixture = Some(args.next().ok_or("missing value for --fixture")?);
            }
            other => return Err(format!("unknown argument: {other}").into()),
        }
    }
    if n == 0 || runs == 0 {
        return Err("--n and --runs must be positive".into());
    }
    if let Some(path) = fixture {
        write_fixture(&path)?;
        return Ok(());
    }

    println!("n={n} runs={runs} method=open-engage-formats BlockCodecV1 (Rust arrow/parquet 60.3.0, Zstd level 3, default 65536-row groups, deterministic 24-word payload fill)");
    println!("encode includes validation, deterministic sort, Arrow batch build, Parquet/Zstd write and SHA-256; decode includes SHA-256 verify plus streaming decode to RecordBatch batches; input clone is outside timing");
    println!("payload_bytes\tcompressed_B_per_ev\tratio\tencode_us_per_ev\tdecode_us_per_ev\tblock_bytes\truns");
    for payload_size in PAYLOAD_SIZES {
        let events = build_events(payload_size, n)?;
        let expected_rows = events.len() as u64;
        let opts = BlockWriteOptions::default();
        let mut encode_times = Vec::with_capacity(runs);
        let mut decode_times = Vec::with_capacity(runs);
        let mut block_bytes = 0usize;
        for _ in 0..runs {
            let input = events.clone();
            let start = Instant::now();
            let result = BlockCodecV1.write(input.into_iter().map(Ok), &opts)?;
            encode_times.push(start.elapsed());
            if result.row_count != expected_rows {
                return Err("unexpected encoded row count".into());
            }
            let (verify_time, decode_time) =
                decode_block(&result.bytes, &result.checksum, expected_rows)?;
            decode_times.push(verify_time + decode_time);
            block_bytes = result.bytes.len();
        }
        let encode_median = median(&mut encode_times);
        let decode_median = median(&mut decode_times);
        let bytes_per_ev = block_bytes as f64 / n as f64;
        let ratio = payload_size as f64 / bytes_per_ev;
        let encode_us = duration_us_per_event(encode_median, n);
        let decode_us = duration_us_per_event(decode_median, n);
        println!(
            "{payload_size}\t{bytes_per_ev:.1}\t{ratio:.2}x\t{encode_us:.2}\t{decode_us:.2}\t{block_bytes}\t{runs}"
        );
    }
    Ok(())
}

fn decode_block(
    bytes: &[u8],
    checksum: &[u8; 32],
    expected_rows: u64,
) -> Result<(Duration, Duration), Box<dyn Error>> {
    let verify_start = Instant::now();
    BlockCodecV1.verify(bytes, checksum)?;
    let verify_time = verify_start.elapsed();
    let decode_start = Instant::now();
    let mut stream = BlockCodecV1.read(bytes, &ColumnProjection::All, None)?;
    let mut rows = 0u64;
    for batch in &mut stream {
        rows += batch?.num_rows() as u64;
    }
    let decode_time = decode_start.elapsed();
    if rows != expected_rows {
        return Err("unexpected decoded row count".into());
    }
    Ok((verify_time, decode_time))
}

fn write_fixture(path: &str) -> Result<(), Box<dyn Error>> {
    let events = build_events(512, 64)?;
    let opts = BlockWriteOptions {
        row_group_rows: 16,
        promoted: PromotedSchema {
            version: 1,
            columns: vec![PromotedColumn {
                name: "promoted_amount".to_string(),
                path: vec!["amount".to_string()],
                data_type: PromotedType::Int64,
            }],
        },
        ..BlockWriteOptions::default()
    };
    let result = BlockCodecV1.write(events.into_iter().map(Ok), &opts)?;
    BlockCodecV1.verify(&result.bytes, &result.checksum)?;
    std::fs::write(path, &result.bytes)?;
    println!(
        "fixture path={path} rows={} bytes={} checksum={}",
        result.row_count,
        result.bytes.len(),
        hex(&result.checksum)
    );
    Ok(())
}

fn hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        out.push_str(&format!("{byte:02x}"));
    }
    out
}

fn median(values: &mut [Duration]) -> Duration {
    values.sort();
    values.get(values.len() / 2).copied().unwrap_or_default()
}

fn duration_us_per_event(duration: Duration, n: usize) -> f64 {
    duration.as_secs_f64() * 1_000_000.0 / n as f64
}

fn build_events(payload_size: usize, count: usize) -> Result<Vec<EventEnvelope>, Box<dyn Error>> {
    let base = Utc
        .with_ymd_and_hms(2026, 12, 31, 0, 0, 0)
        .single()
        .ok_or("invalid base timestamp")?
        .timestamp_micros();
    let event_type = EventType::try_new("order_completed")?;
    let mut events = Vec::with_capacity(count);
    for index in 0..count {
        let offset_secs = ((index as i64).wrapping_mul(37)).rem_euclid(count as i64);
        let occurred = DateTime::<Utc>::from_timestamp_micros(base + offset_secs * 1_000_000)
            .ok_or("invalid occurred_at")?;
        let received =
            DateTime::<Utc>::from_timestamp_micros(base + offset_secs * 1_000_000 + 500_000)
                .ok_or("invalid received_at")?;
        let event_id = EventId::try_new(&format!("019b7f4e-2f3a-7c8b-9a10-{index:012x}"))?;
        events.push(EventEnvelope {
            event_id,
            occurred_at: occurred,
            received_at: received,
            event_type: event_type.clone(),
            subject: SubjectRef {
                customer_id: if index % 3 == 0 {
                    None
                } else {
                    Some(CustomerId::try_new(format!("cust-{index}"))?)
                },
                external_id: if index % 4 == 0 {
                    None
                } else {
                    Some(format!("ext-{index}"))
                },
                anonymous_id: if index % 5 == 0 {
                    None
                } else {
                    Some(format!("anon-{index}"))
                },
            },
            message_id: if index % 6 == 0 {
                None
            } else {
                Some(MessageId::try_new(format!("msg-{index}"))?)
            },
            schema_version: 1,
            format_version: 1,
            properties: make_properties(payload_size, index)?,
            source: source_for(index),
            ingest_seq: if index % 7 == 0 {
                None
            } else {
                Some(IngestSeq(index as i64))
            },
        });
    }
    Ok(events)
}

fn make_properties(target_bytes: usize, index: usize) -> Result<CanonicalJson, Box<dyn Error>> {
    let fixed = {
        let mut map = Map::new();
        map.insert("amount".to_string(), json!((index % 1_000) as i64));
        map.insert("payload".to_string(), json!(""));
        map.insert("seq".to_string(), json!(index));
        map.insert("unicode".to_string(), json!("İstanbul 🚀"));
        canonicalize(&Value::Object(map))?.as_bytes().len()
    };
    let pad_len = target_bytes.saturating_sub(fixed);
    let mut map = Map::new();
    map.insert("amount".to_string(), json!((index % 1_000) as i64));
    map.insert(
        "payload".to_string(),
        json!(word_fill(index as u64 + 1, pad_len)),
    );
    map.insert("seq".to_string(), json!(index));
    map.insert("unicode".to_string(), json!("İstanbul 🚀"));
    let canonical = canonicalize(&Value::Object(map))?;
    if canonical.as_bytes().len() != target_bytes {
        return Err(format!(
            "payload size mismatch: wanted {target_bytes}, got {}",
            canonical.as_bytes().len()
        )
        .into());
    }
    Ok(canonical)
}

fn word_fill(seed: u64, len: usize) -> String {
    const WORDS: [&str; 24] = [
        "amber", "birch", "coral", "delta", "ember", "frost", "glacier", "harbor", "indigo",
        "juniper", "kestrel", "lumen", "maple", "nimbus", "onyx", "pine", "quartz", "river",
        "summit", "timber", "umber", "velvet", "willow", "zenith",
    ];
    let mut state = seed;
    let mut out = String::with_capacity(len + 32);
    while out.len() < len {
        state = state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        if !out.is_empty() {
            out.push(' ');
        }
        out.push_str(WORDS[(state % WORDS.len() as u64) as usize]);
    }
    if out.is_char_boundary(len) {
        out.truncate(len);
    }
    out
}

fn source_for(index: usize) -> EventSource {
    match index % 5 {
        0 => EventSource::Http,
        1 => EventSource::Batch,
        2 => EventSource::Sdk,
        3 => EventSource::Import,
        _ => EventSource::Internal,
    }
}
