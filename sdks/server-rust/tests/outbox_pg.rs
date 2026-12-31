#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

//! PostgreSQL tests for the customer transactional outbox example.
//!
//! Uses a fresh disposable database via `psql`:
//!   OPENENGAGE_TEST_DATABASE_URL must point at a server where the user may
//!   CREATE DATABASE; the optional OPENENGAGE_PSQL selects the psql binary.
//! Plain local runs with neither env var set skip these tests (no host psql
//! required for the rest of the SDK suite). An explicit broken OPENENGAGE_PSQL
//! or a set OPENENGAGE_TEST_DATABASE_URL without a usable psql fails visibly.

use std::io::Write;
use std::process::{Command, Stdio};
use uuid::Uuid;

fn configured_database_url() -> Option<String> {
    std::env::var("OPENENGAGE_TEST_DATABASE_URL")
        .ok()
        .filter(|url| !url.trim().is_empty())
}

fn psql_bin() -> Option<String> {
    let explicit = std::env::var_os("OPENENGAGE_PSQL").map(|v| v.to_string_lossy().into_owned());
    let admin_url = configured_database_url();
    let bin = explicit.clone().unwrap_or_else(|| "psql".to_string());
    let usable = !bin.trim().is_empty()
        && Command::new(&bin)
            .arg("--version")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .is_ok_and(|s| s.success());
    if !usable {
        if explicit.is_some() {
            panic!("OPENENGAGE_PSQL is explicitly set to {bin:?} but psql could not be run");
        }
        if admin_url.is_some() {
            panic!(
                "OPENENGAGE_TEST_DATABASE_URL is set but `psql` was not found; \
                 install psql or set OPENENGAGE_PSQL"
            );
        }
        return None;
    }
    admin_url.as_ref()?;
    Some(bin)
}

fn run_sql(bin: &str, url: &str, sql: &str) -> Result<String, String> {
    let mut child = Command::new(bin)
        .args(["-X", "-q", "-v", "ON_ERROR_STOP=1", "-At", url, "-f", "-"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|e| format!("spawn psql: {e}"))?;
    {
        let mut stdin = child
            .stdin
            .take()
            .ok_or_else(|| "psql stdin unavailable".to_string())?;
        stdin
            .write_all(sql.as_bytes())
            .map_err(|e| format!("write sql: {e}"))?;
    }
    let out = child
        .wait_with_output()
        .map_err(|e| format!("wait psql: {e}"))?;
    if out.status.success() {
        Ok(String::from_utf8_lossy(&out.stdout).trim().to_string())
    } else {
        Err(String::from_utf8_lossy(&out.stderr).trim().to_string())
    }
}

fn url_with_db(url: &str, db: &str) -> String {
    let (before_query, query) = match url.split_once('?') {
        Some((b, q)) => (b, Some(q)),
        None => (url, None),
    };
    let base = before_query
        .rsplit_once('/')
        .map(|(prefix, _)| prefix)
        .unwrap_or(before_query);
    match query {
        Some(q) => format!("{base}/{db}?{q}"),
        None => format!("{base}/{db}"),
    }
}

struct FreshDb {
    psql: String,
    admin_url: String,
    name: String,
    url: String,
}

impl FreshDb {
    fn new() -> Option<Self> {
        let psql = psql_bin()?;
        let admin_url = configured_database_url()
            .expect("psql_bin only returns Some when OPENENGAGE_TEST_DATABASE_URL is set");
        let name = format!("oe_outbox_{}", Uuid::new_v4().simple());
        run_sql(&psql, &admin_url, &format!("CREATE DATABASE {name}"))
            .unwrap_or_else(|e| panic!("CREATE DATABASE failed: {e}"));
        let url = url_with_db(&admin_url, &name);
        let db = FreshDb {
            psql,
            admin_url,
            name,
            url,
        };
        db.q(include_str!("../examples/outbox.sql"));
        Some(db)
    }

    fn q(&self, sql: &str) -> String {
        run_sql(&self.psql, &self.url, sql)
            .unwrap_or_else(|e| panic!("SQL failed: {e}\n--- SQL ---\n{sql}"))
    }

    fn try_q(&self, sql: &str) -> Result<String, String> {
        run_sql(&self.psql, &self.url, sql)
    }
}

impl Drop for FreshDb {
    fn drop(&mut self) {
        let _ = run_sql(
            &self.psql,
            &self.admin_url,
            &format!("DROP DATABASE IF EXISTS {} WITH (FORCE)", self.name),
        );
    }
}

#[test]
fn atomic_order_transition_freeze_and_rollback() {
    let Some(db) = FreshDb::new() else {
        return;
    };
    let t1 = "11111111-1111-4111-8111-111111111111";
    let mid = db.q(&format!(
        "SELECT record_order_paid('o-1', '{t1}'::uuid, 'u-1', 2500, 'usd', \
         '2026-12-28T10:00:00Z'::timestamptz, '2026-12-28T10:00:00Z'::timestamptz)"
    ));
    assert_eq!(mid.len(), 36, "uuidv7 message_id returned");

    let row = db.q(&format!(
        "SELECT o.status || '|' || o.amount_minor || '|' || o.currency || '|' || \
                (ob.envelope->>'event') || '|' || (ob.envelope->>'messageId') || '|' || \
                (ob.envelope->>'timestamp') || '|' || (ob.envelope->'properties'->>'amount_minor') || '|' || \
                (ob.envelope->'properties'->>'currency') \
           FROM orders o JOIN source_outbox ob ON ob.envelope->'properties'->>'order_id' = o.order_id \
          WHERE o.order_id = 'o-1' AND ob.business_transition_id = '{t1}'::uuid"
    ));
    assert_eq!(
        row,
        format!("paid|2500|USD|order_completed|{mid}|2026-12-28T10:00:00Z|2500|USD")
    );
    assert_eq!(
        db.q("SELECT count(*) FROM orders WHERE order_id = 'o-1'"),
        "1"
    );
    assert_eq!(
        db.q("SELECT (envelope->'context'->>'source') || '|' || (envelope->'context'->'library'->>'name') || '@' || (envelope->'context'->'library'->>'version') FROM source_outbox"),
        "customer_outbox|openengage-server-rust@0.1.0",
        "stored envelope carries the exact library context the SDK sends"
    );

    // Replaying the same business transition returns the original ID and
    // never creates a second outbox row.
    let mid2 = db.q(&format!(
        "SELECT record_order_paid('o-1', '{t1}'::uuid, 'u-1', 2500, 'usd', \
         '2026-12-28T10:00:00Z'::timestamptz, '2026-12-28T10:00:00Z'::timestamptz)"
    ));
    assert_eq!(mid2, mid);
    assert_eq!(db.q("SELECT count(*) FROM source_outbox"), "1");

    let dup_err = db
        .try_q(&format!(
            "INSERT INTO source_outbox (business_transition_id, message_id, envelope) \
             VALUES ('{t1}'::uuid, gen_random_uuid(), '{{}}'::jsonb)"
        ))
        .unwrap_err();
    assert!(
        dup_err.contains("duplicate key")
            || dup_err.contains("source_outbox_business_transition_id_key"),
        "unique business_transition_id must reject duplicates: {dup_err}"
    );

    let id_err = db
        .try_q("UPDATE source_outbox SET message_id = gen_random_uuid()")
        .unwrap_err();
    assert!(id_err.contains("immutable"), "message_id frozen: {id_err}");
    let env_err = db
        .try_q("UPDATE source_outbox SET envelope = jsonb_set(envelope, '{event}', '\"changed\"')")
        .unwrap_err();
    assert!(env_err.contains("immutable"), "envelope frozen: {env_err}");
    assert_eq!(
        db.q("SELECT message_id::text || '|' || (envelope->>'event') FROM source_outbox"),
        format!("{mid}|order_completed")
    );

    // Rolling back the transaction rolls back both the order transition and
    // its outbox row: zero events.
    let rb = db.q(
        "BEGIN; \
         SELECT record_order_paid('o-rb', '22222222-2222-4222-8222-222222222222'::uuid, 'u-rb', 100, 'EUR', \
         '2026-12-28T10:05:00Z'::timestamptz, '2026-12-28T10:05:00Z'::timestamptz); \
         ROLLBACK; \
         SELECT (SELECT count(*) FROM orders WHERE order_id = 'o-rb') || ',' || \
                (SELECT count(*) FROM source_outbox WHERE business_transition_id = '22222222-2222-4222-8222-222222222222'::uuid);",
    );
    assert_eq!(
        rb.lines().last(),
        Some("0,0"),
        "rolled-back transition writes no order and no event"
    );
}

fn run_concurrent_pair(
    psql: &str,
    url: &str,
    first: &str,
    second: &str,
) -> (Result<String, String>, Result<String, String>) {
    let spawn_one = |sql: &str| {
        let (psql, url, sql) = (psql.to_string(), url.to_string(), sql.to_string());
        std::thread::spawn(move || run_sql(&psql, &url, &sql))
    };
    let h1 = spawn_one(first);
    let h2 = spawn_one(second);
    (h1.join().unwrap(), h2.join().unwrap())
}

fn overlapping(sql: &str) -> String {
    format!("BEGIN;\n{sql};\nSELECT pg_sleep(0.25);\nCOMMIT;")
}

#[test]
fn business_transition_binding_rejects_mismatch_and_preserves_orders() {
    let Some(db) = FreshDb::new() else {
        return;
    };
    let ts = "2026-12-28T10:00:00Z";
    let t1 = "12121212-1212-4121-8121-121212121212";
    let mid = db.q(&format!(
        "SELECT record_order_paid('o-seq', '{t1}'::uuid, 'u-1', 2500, 'usd', \
         '{ts}'::timestamptz, '{ts}'::timestamptz)"
    ));
    let order_snapshot = db.q(
        "SELECT status || '|' || user_id || '|' || amount_minor || '|' || currency || '|' || \
                to_char(updated_at AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"') \
           FROM orders WHERE order_id = 'o-seq'",
    );
    assert_eq!(order_snapshot, "paid|u-1|2500|USD|2026-12-28T10:00:00Z");

    // True replay returns the original ID and mutates neither the order nor
    // the outbox row.
    let replayed = db.q(&format!(
        "SELECT record_order_paid('o-seq', '{t1}'::uuid, 'u-1', 2500, 'USD', \
         '{ts}'::timestamptz, '{ts}'::timestamptz)"
    ));
    assert_eq!(replayed, mid);
    assert_eq!(
        db.q(
            "SELECT status || '|' || user_id || '|' || amount_minor || '|' || currency || '|' || \
                    to_char(updated_at AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"') \
               FROM orders WHERE order_id = 'o-seq'"
        ),
        order_snapshot,
        "replay does not mutate the paid order"
    );
    assert_eq!(db.q("SELECT count(*) FROM source_outbox"), "1");

    // Same transition with any changed immutable field is rejected atomically
    // and creates no order, no event, and no order mutation.
    let mismatches = [
        (
            "amount",
            format!(
                "SELECT record_order_paid('o-seq', '{t1}'::uuid, 'u-1', 2501, 'usd', \
                 '{ts}'::timestamptz, '{ts}'::timestamptz)"
            ),
        ),
        (
            "user",
            format!(
                "SELECT record_order_paid('o-seq', '{t1}'::uuid, 'u-2', 2500, 'usd', \
                 '{ts}'::timestamptz, '{ts}'::timestamptz)"
            ),
        ),
        (
            "order",
            format!(
                "SELECT record_order_paid('o-other', '{t1}'::uuid, 'u-1', 2500, 'usd', \
                 '{ts}'::timestamptz, '{ts}'::timestamptz)"
            ),
        ),
        (
            "currency",
            format!(
                "SELECT record_order_paid('o-seq', '{t1}'::uuid, 'u-1', 2500, 'eur', \
                 '{ts}'::timestamptz, '{ts}'::timestamptz)"
            ),
        ),
        (
            "occurred_at",
            format!(
                "SELECT record_order_paid('o-seq', '{t1}'::uuid, 'u-1', 2500, 'usd', \
                 '2026-12-28T10:00:01Z'::timestamptz, '{ts}'::timestamptz)"
            ),
        ),
    ];
    for (field, sql) in mismatches {
        let err = db.try_q(&sql).unwrap_err();
        assert!(
            err.contains("already bound to different immutable fields"),
            "{field} mismatch rejected: {err}"
        );
    }
    assert_eq!(
        db.q(
            "SELECT status || '|' || user_id || '|' || amount_minor || '|' || currency || '|' || \
                    to_char(updated_at AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"') \
               FROM orders WHERE order_id = 'o-seq'"
        ),
        order_snapshot,
        "mismatched replays never mutate the paid order"
    );
    assert_eq!(
        db.q("SELECT count(*) FROM orders WHERE order_id = 'o-other'"),
        "0"
    );
    assert_eq!(db.q("SELECT count(*) FROM source_outbox"), "1");
    assert_eq!(
        db.q("SELECT message_id::text || '|' || (envelope->'properties'->>'order_id') FROM source_outbox"),
        format!("{mid}|o-seq")
    );

    // A new transition cannot re-pay the paid order under the same or another
    // user, and leaves no speculative outbox row behind.
    let t_paid = "13131313-1313-4131-8131-131313131313";
    let err = db
        .try_q(&format!(
            "SELECT record_order_paid('o-seq', '{t_paid}'::uuid, 'u-1', 2500, 'USD', \
             '{ts}'::timestamptz, '{ts}'::timestamptz)"
        ))
        .unwrap_err();
    assert!(
        err.contains("order is already paid"),
        "re-pay rejected: {err}"
    );
    let t_other_user = "14141414-1414-4141-8141-141414141414";
    let err = db
        .try_q(&format!(
            "SELECT record_order_paid('o-seq', '{t_other_user}'::uuid, 'u-2', 2500, 'USD', \
             '{ts}'::timestamptz, '{ts}'::timestamptz)"
        ))
        .unwrap_err();
    assert!(
        err.contains("order belongs to another user"),
        "other user rejected: {err}"
    );

    // Same-user pending order transitions to paid once.
    db.q(&format!(
        "INSERT INTO orders (order_id, user_id, status, amount_minor, currency, updated_at) \
         VALUES ('o-pending', 'u-pending', 'pending', 100, 'USD', '{ts}'::timestamptz)"
    ));
    let t_pending = "15151515-1515-4151-8151-151515151515";
    let mid_pending = db.q(&format!(
        "SELECT record_order_paid('o-pending', '{t_pending}'::uuid, 'u-pending', 500, 'eur', \
         '{ts}'::timestamptz, '{ts}'::timestamptz)"
    ));
    assert_eq!(mid_pending.len(), 36);
    assert_eq!(
        db.q(
            "SELECT status || '|' || user_id || '|' || amount_minor || '|' || currency \
               FROM orders WHERE order_id = 'o-pending'"
        ),
        "paid|u-pending|500|EUR"
    );
    assert_eq!(
        db.q(&format!(
            "SELECT message_id::text FROM source_outbox WHERE business_transition_id = '{t_pending}'::uuid"
        )),
        mid_pending
    );

    // Another user's pending or cancelled order is never overwritten.
    db.q(&format!(
        "INSERT INTO orders (order_id, user_id, status, amount_minor, currency, updated_at) \
         VALUES ('o-owner', 'u-owner', 'pending', 100, 'USD', '{ts}'::timestamptz)"
    ));
    let t_intrude = "16161616-1616-4161-8161-161616161616";
    let err = db
        .try_q(&format!(
            "SELECT record_order_paid('o-owner', '{t_intrude}'::uuid, 'u-intruder', 999, 'USD', \
             '{ts}'::timestamptz, '{ts}'::timestamptz)"
        ))
        .unwrap_err();
    assert!(
        err.contains("order belongs to another user"),
        "intruder rejected: {err}"
    );
    assert_eq!(
        db.q(
            "SELECT status || '|' || user_id || '|' || amount_minor || '|' || currency \
               FROM orders WHERE order_id = 'o-owner'"
        ),
        "pending|u-owner|100|USD"
    );

    db.q(&format!(
        "INSERT INTO orders (order_id, user_id, status, amount_minor, currency, updated_at) \
         VALUES ('o-cancelled', 'u-cancelled', 'cancelled', 70, 'USD', '{ts}'::timestamptz)"
    ));
    let t_cancelled = "17171717-1717-4171-8171-171717171717";
    let err = db
        .try_q(&format!(
            "SELECT record_order_paid('o-cancelled', '{t_cancelled}'::uuid, 'u-cancelled', 70, 'USD', \
             '{ts}'::timestamptz, '{ts}'::timestamptz)"
        ))
        .unwrap_err();
    assert!(
        err.contains("order is cancelled"),
        "cancelled rejected: {err}"
    );
    assert_eq!(
        db.q("SELECT status || '|' || user_id || '|' || amount_minor FROM orders WHERE order_id = 'o-cancelled'"),
        "cancelled|u-cancelled|70"
    );

    // Only the two successful transitions have outbox rows; every failed one
    // rolled back completely.
    assert_eq!(db.q("SELECT count(*) FROM source_outbox"), "2");
    assert_eq!(
        db.q(&format!(
            "SELECT count(*) FROM source_outbox WHERE business_transition_id IN (\
             '{t_paid}'::uuid, '{t_other_user}'::uuid, '{t_intrude}'::uuid, '{t_cancelled}'::uuid)"
        )),
        "0",
        "failed transitions leave no unmatched side effects"
    );
    assert_eq!(
        db.q(&format!(
            "SELECT count(*) FROM source_outbox WHERE business_transition_id IN ('{t1}'::uuid, '{t_pending}'::uuid)"
        )),
        "2"
    );
}

#[test]
fn concurrent_replay_and_conflicting_order_transitions_are_atomic() {
    let Some(db) = FreshDb::new() else {
        return;
    };
    let ts = "2026-12-28T11:00:00Z";

    // Two concurrent replays of the same transition return one original ID
    // and create one outbox row and one order.
    let t_replay = "21212121-2121-4121-8121-212121212121";
    let replay_sql = overlapping(&format!(
        "SELECT record_order_paid('o-replay', '{t_replay}'::uuid, 'u-replay', 1000, 'USD', \
         '{ts}'::timestamptz, '{ts}'::timestamptz)"
    ));
    let (r1, r2) = run_concurrent_pair(&db.psql, &db.url, &replay_sql, &replay_sql);
    let m1 = r1.expect("first replay succeeds");
    let m2 = r2.expect("second replay succeeds");
    assert_eq!(m1, m2, "concurrent replay returns the same message_id");
    assert_eq!(m1.len(), 36);
    assert_eq!(
        db.q(&format!(
            "SELECT count(*) FROM source_outbox WHERE business_transition_id = '{t_replay}'::uuid"
        )),
        "1"
    );
    assert_eq!(
        db.q("SELECT count(*) FROM orders WHERE order_id = 'o-replay'"),
        "1"
    );
    assert_eq!(
        db.q("SELECT status || '|' || user_id || '|' || amount_minor FROM orders WHERE order_id = 'o-replay'"),
        "paid|u-replay|1000"
    );

    // The same transition raced with a changed payload binds exactly one
    // payload and rejects the other without touching the order.
    let t_mismatch = "22222222-2222-4222-8222-222222222222";
    let mismatch_a = overlapping(&format!(
        "SELECT record_order_paid('o-mismatch', '{t_mismatch}'::uuid, 'u-mismatch', 100, 'USD', \
         '{ts}'::timestamptz, '{ts}'::timestamptz)"
    ));
    let mismatch_b = overlapping(&format!(
        "SELECT record_order_paid('o-mismatch', '{t_mismatch}'::uuid, 'u-mismatch', 200, 'USD', \
         '{ts}'::timestamptz, '{ts}'::timestamptz)"
    ));
    let (ma, mb) = run_concurrent_pair(&db.psql, &db.url, &mismatch_a, &mismatch_b);
    assert!(
        ma.is_ok() ^ mb.is_ok(),
        "exactly one conflicting payload wins: {ma:?} vs {mb:?}"
    );
    let winning_amount = if ma.is_ok() { 100 } else { 200 };
    if let Err(err) = if ma.is_ok() { mb } else { ma } {
        assert!(
            err.contains("already bound to different immutable fields"),
            "conflicting payload rejected: {err}"
        );
    }
    assert_eq!(
        db.q("SELECT amount_minor FROM orders WHERE order_id = 'o-mismatch'"),
        winning_amount.to_string()
    );
    assert_eq!(
        db.q(&format!(
            "SELECT envelope->'properties'->>'amount_minor' FROM source_outbox \
              WHERE business_transition_id = '{t_mismatch}'::uuid"
        )),
        winning_amount.to_string()
    );
    assert_eq!(
        db.q(&format!(
            "SELECT count(*) FROM source_outbox WHERE business_transition_id = '{t_mismatch}'::uuid"
        )),
        "1"
    );

    // Two different transitions race to pay the same pending order. Only one
    // order transition and one outbox row survive; the loser rolls back.
    db.q(&format!(
        "INSERT INTO orders (order_id, user_id, status, amount_minor, currency, updated_at) \
         VALUES ('o-race', 'u-race-a', 'pending', 100, 'USD', '{ts}'::timestamptz)"
    ));
    let t_race_a = "23232323-2323-4323-8323-232323232323";
    let t_race_b = "24242424-2424-4424-8424-242424242424";
    let race_a = overlapping(&format!(
        "SELECT record_order_paid('o-race', '{t_race_a}'::uuid, 'u-race-a', 111, 'USD', \
         '{ts}'::timestamptz, '{ts}'::timestamptz)"
    ));
    let race_b = overlapping(&format!(
        "SELECT record_order_paid('o-race', '{t_race_b}'::uuid, 'u-race-b', 222, 'EUR', \
         '{ts}'::timestamptz, '{ts}'::timestamptz)"
    ));
    let (ra, rb) = run_concurrent_pair(&db.psql, &db.url, &race_a, &race_b);
    let first_won = ra.is_ok();
    assert!(
        first_won ^ rb.is_ok(),
        "exactly one order transition wins: {ra:?} vs {rb:?}"
    );
    if let Err(err) = if first_won { rb } else { ra } {
        assert!(
            err.contains("order belongs to another user"),
            "losing user rejected: {err}"
        );
    }
    let (winning_transition, winning_user, winning_amount, winning_currency) = if first_won {
        (t_race_a, "u-race-a", "111", "USD")
    } else {
        (t_race_b, "u-race-b", "222", "EUR")
    };
    assert_eq!(
        db.q(
            "SELECT status || '|' || user_id || '|' || amount_minor || '|' || currency \
               FROM orders WHERE order_id = 'o-race'"
        ),
        format!("paid|{winning_user}|{winning_amount}|{winning_currency}")
    );
    assert_eq!(
        db.q(&format!(
            "SELECT count(*) FROM source_outbox WHERE business_transition_id IN ('{t_race_a}'::uuid, '{t_race_b}'::uuid)"
        )),
        "1",
        "losing transition rolls back its speculative outbox row"
    );
    assert_eq!(
        db.q(&format!(
            "SELECT envelope->>'userId' || '|' || (envelope->'properties'->>'amount_minor') || '|' || \
                    (envelope->'properties'->>'currency') \
               FROM source_outbox WHERE business_transition_id = '{winning_transition}'::uuid"
        )),
        format!("{winning_user}|{winning_amount}|{winning_currency}")
    );
}

#[test]
fn lease_claim_crash_reclaim_and_sent_completion() {
    let Some(db) = FreshDb::new() else {
        return;
    };
    let t0 = "2026-12-28T10:00:00Z";
    let mid = db.q(&format!(
        "SELECT record_order_paid('o-lease', '33333333-3333-4333-8333-333333333333'::uuid, \
         'u-lease', 1200, 'USD', '{t0}'::timestamptz, '{t0}'::timestamptz)"
    ));
    let claimed = db.q(&format!(
        "SELECT outbox_id || '|' || message_id::text || '|' || attempt_count || '|' || lease_id::text || '|' || \
                to_char(lease_until AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"') \
           FROM claim_outbox(1, 30, '{t0}'::timestamptz)"
    ));
    let parts: Vec<&str> = claimed.split('|').collect();
    assert_eq!(parts.len(), 5, "claim row: {claimed}");
    assert_eq!(parts[1], mid);
    assert_eq!(parts[2], "1");
    assert_eq!(parts[4], "2026-12-28T10:00:30Z");
    let outbox_id = parts[0];
    let first_lease = parts[3];

    assert_eq!(
        db.q(&format!(
            "SELECT count(*) FROM claim_outbox(1, 30, '{t0}'::timestamptz)"
        )),
        "0",
        "an active lease is not claimed twice"
    );
    // A separate psql invocation sees the committed lease: HTTP happens
    // outside the transaction.
    assert_eq!(
        db.q("SELECT state || '|' || attempt_count || '|' || (first_attempt_at = '2026-12-28T10:00:00Z'::timestamptz) FROM source_outbox"),
        "leased|1|true"
    );

    let err = db
        .try_q(&format!(
            "SELECT outbox_mark_sent({outbox_id}, '00000000-0000-4000-8000-000000000000'::uuid, \
             'accepted', '{t0}'::timestamptz)"
        ))
        .unwrap_err();
    assert!(err.contains("lease lost"), "stale lease rejected: {err}");

    // Crash before completion: after the 30 s lease expires the same row and
    // message_id are reclaimed, with first_attempt_at unchanged.
    let reclaimed = db.q(&format!(
        "SELECT outbox_id || '|' || message_id::text || '|' || attempt_count || '|' || lease_id::text || '|' || \
                (first_attempt_at = '{t0}'::timestamptz) \
           FROM claim_outbox(1, 30, '2026-12-28T10:00:31Z'::timestamptz)"
    ));
    let rparts: Vec<&str> = reclaimed.split('|').collect();
    assert_eq!(rparts.len(), 5, "reclaimed row: {reclaimed}");
    assert_eq!(rparts[0], outbox_id);
    assert_eq!(rparts[1], mid, "message_id never changes on reclaim");
    assert_eq!(rparts[2], "2");
    assert_ne!(rparts[3], first_lease);
    assert_eq!(
        rparts[4], "true",
        "first_attempt_at is fixed by first claim"
    );

    db.q(&format!(
        "SELECT outbox_mark_sent({outbox_id}, '{}'::uuid, 'accepted', '2026-12-28T10:00:32Z'::timestamptz)",
        rparts[3]
    ));
    assert_eq!(
        db.q(&format!(
            "SELECT state || '|' || coalesce(lease_id::text, '-') || '|' || attempt_count || '|' || \
                    (settled_at IS NOT NULL) || '|' || (message_id = '{mid}'::uuid) \
               FROM source_outbox"
        )),
        "sent|-|2|true|true"
    );
    assert_eq!(
        db.q("SELECT count(*) FROM claim_outbox(1, 30, '2026-12-28T10:01:00Z'::timestamptz)"),
        "0",
        "sent rows are never claimed again"
    );

    // duplicate receipt also closes as sent.
    let mid2 = db.q(
        "SELECT record_order_paid('o-dup', '44444444-4444-4444-8444-444444444444'::uuid, \
         'u-dup', 500, 'USD', '2026-12-28T10:01:00Z'::timestamptz, '2026-12-28T10:01:00Z'::timestamptz)",
    );
    let claimed2 = db.q(
        "SELECT outbox_id || '|' || message_id::text || '|' || lease_id::text \
           FROM claim_outbox(1, 30, '2026-12-28T10:01:00Z'::timestamptz)",
    );
    let p2: Vec<&str> = claimed2.split('|').collect();
    assert_eq!(p2[1], mid2);
    db.q(&format!(
        "SELECT outbox_mark_sent({}, '{}'::uuid, 'duplicate', '2026-12-28T10:01:01Z'::timestamptz)",
        p2[0], p2[2]
    ));
    assert_eq!(
        db.q(&format!(
            "SELECT state FROM source_outbox WHERE outbox_id = {}",
            p2[0]
        )),
        "sent"
    );
}

#[test]
fn ambiguous_budget_id_conflict_terminal_and_unattempted_ttl() {
    let Some(db) = FreshDb::new() else {
        return;
    };
    let t0 = "2026-12-28T10:00:00Z";
    let mid = db.q(&format!(
        "SELECT record_order_paid('o-amb', '55555555-5555-4555-8555-555555555555'::uuid, \
         'u-amb', 900, 'USD', '{t0}'::timestamptz, '{t0}'::timestamptz)"
    ));
    let claimed = db.q(&format!(
        "SELECT outbox_id || '|' || lease_id::text || '|' || message_id::text \
           FROM claim_outbox(1, 30, '{t0}'::timestamptz)"
    ));
    let p: Vec<&str> = claimed.split('|').collect();
    db.q(&format!(
        "SELECT outbox_mark_ambiguous({}, '{}'::uuid, 'network_error', 0, \
         '2026-12-28T10:01:00Z'::timestamptz, '{t0}'::timestamptz)",
        p[0], p[1]
    ));
    assert_eq!(
        db.q(&format!(
            "SELECT state || '|' || (lease_id IS NULL) || '|' || attempt_count || '|' || \
                    (next_attempt_at = '2026-12-28T10:01:00Z'::timestamptz) || '|' || \
                    last_error_code || '|' || (message_id = '{mid}'::uuid) \
               FROM source_outbox WHERE outbox_id = {}",
            p[0]
        )),
        "pending|true|1|true|network_error|true"
    );
    assert_eq!(
        db.q(&format!(
            "SELECT count(*) FROM claim_outbox(1, 30, '{t0}'::timestamptz)"
        )),
        "0",
        "next_attempt_at delays the retry"
    );
    let reclaimed = db.q(
        "SELECT outbox_id || '|' || lease_id::text || '|' || message_id::text || '|' || attempt_count \
           FROM claim_outbox(1, 30, '2026-12-28T10:01:00Z'::timestamptz)",
    );
    let rp: Vec<&str> = reclaimed.split('|').collect();
    assert_eq!(rp[0], p[0], "same row");
    assert_eq!(rp[2], mid, "same message_id on ambiguous retry");
    assert_eq!(rp[3], "2");
    db.q(&format!(
        "SELECT outbox_mark_ambiguous({}, '{}'::uuid, 'timeout', 0, \
         '2026-12-28T10:02:00Z'::timestamptz, '2026-12-28T10:01:00Z'::timestamptz)",
        rp[0], rp[1]
    ));
    // first_attempt_at is 10:00; deadline is 10:00 + 23h55m = next day 09:55.
    assert_eq!(
        db.q("SELECT count(*) FROM claim_outbox(1, 30, '2026-12-29T09:55:01Z'::timestamptz)"),
        "0",
        "past ambiguous deadline is not claimed or renumbered"
    );
    assert_eq!(
        db.q(&format!(
            "SELECT state || '|' || (lease_id IS NULL) || '|' || (message_id = '{mid}'::uuid) \
               FROM source_outbox WHERE outbox_id = {}",
            p[0]
        )),
        "expired_ambiguous|true|true"
    );

    // Definite id_conflict rejection is terminal dead, never success/dup/retry.
    let mid2 = db.q(&format!(
        "SELECT record_order_paid('o-conflict', '66666666-6666-4666-8666-666666666666'::uuid, \
         'u-conflict', 300, 'USD', '{t0}'::timestamptz, '{t0}'::timestamptz)"
    ));
    let c2 = db.q(
        "SELECT outbox_id || '|' || lease_id::text || '|' || message_id::text \
           FROM claim_outbox(1, 30, '2026-12-29T09:55:01Z'::timestamptz)",
    );
    let cp: Vec<&str> = c2.split('|').collect();
    assert_eq!(cp[2], mid2);
    db.q(&format!(
        "SELECT outbox_mark_dead({}, '{}'::uuid, 'id_conflict', 202, \
         '2026-12-29T09:55:02Z'::timestamptz)",
        cp[0], cp[1]
    ));
    assert_eq!(
        db.q(&format!(
            "SELECT state || '|' || last_error_code || '|' || last_error_status || '|' || \
                    (settled_at IS NOT NULL) || '|' || attempt_count || '|' || (message_id = '{mid2}'::uuid) \
               FROM source_outbox WHERE outbox_id = {}",
            cp[0]
        )),
        "dead|id_conflict|202|true|1|true"
    );
    assert_eq!(
        db.q("SELECT count(*) FROM claim_outbox(1, 30, '2026-12-29T10:00:00Z'::timestamptz)"),
        "0",
        "id_conflict is terminal and never auto-retried"
    );
    assert_eq!(db.q("SELECT count(*) FROM source_outbox"), "2");

    // Unattempted rows use the distinct 30-day local TTL.
    db.q(
        "SELECT record_order_paid('o-ttl', '77777777-7777-4777-8777-777777777777'::uuid, \
         'u-ttl', 50, 'USD', '2026-01-01T00:00:00Z'::timestamptz, '2026-01-01T00:00:00Z'::timestamptz)",
    );
    assert_eq!(
        db.q("SELECT expire_outbox_rows('2026-01-30T23:59:59Z'::timestamptz)"),
        "0",
        "still inside 30d TTL"
    );
    assert_eq!(
        db.q("SELECT state FROM source_outbox WHERE business_transition_id = '77777777-7777-4777-8777-777777777777'::uuid"),
        "pending"
    );
    assert_eq!(
        db.q("SELECT expire_outbox_rows('2026-01-31T00:00:01Z'::timestamptz)"),
        "1",
        "past 30d TTL expires unattempted row"
    );
    assert_eq!(
        db.q("SELECT state FROM source_outbox WHERE business_transition_id = '77777777-7777-4777-8777-777777777777'::uuid"),
        "expired_unattempted"
    );
    assert_eq!(
        db.q("SELECT count(*) FROM claim_outbox(1, 30, '2026-01-31T00:00:01Z'::timestamptz)"),
        "0",
        "expired unattempted rows are not sent"
    );

    // A claimed row released because its later batch chunk was never
    // attempted restores the never-attempted TTL.
    db.q(
        "SELECT record_order_paid('o-unatt', '88888888-8888-4888-8888-888888888888'::uuid, \
         'u-unatt', 60, 'USD', '2026-02-01T00:00:00Z'::timestamptz, '2026-02-01T00:00:00Z'::timestamptz)",
    );
    let u = db.q("SELECT outbox_id || '|' || lease_id::text \
           FROM claim_outbox(1, 30, '2026-02-01T00:00:00Z'::timestamptz)");
    let up: Vec<&str> = u.split('|').collect();
    db.q(&format!(
        "SELECT outbox_mark_unattempted({}, '{}'::uuid, '2026-02-01T00:00:01Z'::timestamptz)",
        up[0], up[1]
    ));
    assert_eq!(
        db.q(&format!(
            "SELECT state || '|' || attempt_count || '|' || (first_attempt_at IS NULL) || '|' || (lease_id IS NULL) \
               FROM source_outbox WHERE outbox_id = {}",
            up[0]
        )),
        "pending|0|true|true"
    );
    assert_eq!(
        db.q("SELECT expire_outbox_rows('2026-03-03T00:00:01Z'::timestamptz)"),
        "1",
        "released unattempted row expires on its 30d TTL"
    );
    assert_eq!(
        db.q(&format!(
            "SELECT state FROM source_outbox WHERE outbox_id = {}",
            up[0]
        )),
        "expired_unattempted"
    );
}
