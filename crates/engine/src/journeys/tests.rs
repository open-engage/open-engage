use super::*;
use sha2::{Digest, Sha256};
use uuid::Uuid;

#[test]
fn ab_split_is_stable_and_message_ids_are_distinct_by_attempt() {
    let journey_id = Uuid::from_u128(0x1020_3040_5060_7080_90a0_b0c0_d0e0_f001);
    let run_id = Uuid::from_u128(0x1020_3040_5060_7080_90a0_b0c0_d0e0_f002);
    let variants = vec![("control".to_string(), 50), ("variant_a".to_string(), 50)];
    let selected = ab_variant(journey_id, run_id, "split_email", &variants);
    assert_eq!(
        selected,
        ab_variant(journey_id, run_id, "split_email", &variants)
    );

    let input = format!("{journey_id}:{run_id}:split_email");
    let digest = Sha256::digest(input.as_bytes());
    let mut first = [0u8; 8];
    first.copy_from_slice(&digest[..8]);
    let bucket = u64::from_be_bytes(first) % 100;
    let expected = if bucket < 50 { "control" } else { "variant_a" };
    assert_eq!(selected, expected);

    let message_id = journey_message_id(run_id, "send_1", 2);
    assert_eq!(message_id.len(), 64);
    assert_eq!(message_id, journey_message_id(run_id, "send_1", 2));
    assert_ne!(message_id, journey_message_id(run_id, "send_1", 3));
}
