//! SEG-003 experiment-gated Roaring-style bitmap segmentation strategy.
//!
//! Compact containerized bitmaps (high-16 bucket -> sorted u16 values) support
//! bounded construction, updates and intersections for planner bitmap steps.
//! Gated behind `OPENENGAGE_SEGMENT_BITMAP`; SQL/columnar stay the default per
//! EXP-006 provisional recommendation.

use std::collections::BTreeMap;

use serde_json::Value;

pub const MAX_BITMAP_IDS: usize = 2_000_000;

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RoaringBitmap {
    containers: BTreeMap<u16, Vec<u16>>,
    len: u64,
}

impl RoaringBitmap {
    pub fn new() -> Self {
        Self::default()
    }

    fn split(id: u64) -> Option<(u16, u16)> {
        if id > u32::MAX as u64 {
            return None;
        }
        Some(((id >> 16) as u16, id as u16))
    }

    pub fn insert(&mut self, id: u64) -> bool {
        let Some((high, low)) = Self::split(id) else {
            return false;
        };
        if self.len as usize >= MAX_BITMAP_IDS {
            return false;
        }
        let container = self.containers.entry(high).or_default();
        match container.binary_search(&low) {
            Ok(_) => false,
            Err(pos) => {
                container.insert(pos, low);
                self.len += 1;
                true
            }
        }
    }

    pub fn contains(&self, id: u64) -> bool {
        let Some((high, low)) = Self::split(id) else {
            return false;
        };
        self.containers
            .get(&high)
            .is_some_and(|container| container.binary_search(&low).is_ok())
    }

    pub fn len(&self) -> u64 {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub fn memory_bytes(&self) -> usize {
        self.containers
            .values()
            .map(|container| container.len() * 2 + 8)
            .sum()
    }

    pub fn intersection(&self, other: &Self) -> Self {
        let mut out = Self::new();
        for (high, left) in &self.containers {
            let Some(right) = other.containers.get(high) else {
                continue;
            };
            let mut i = 0;
            let mut j = 0;
            let mut result = Vec::new();
            while i < left.len() && j < right.len() {
                match left[i].cmp(&right[j]) {
                    std::cmp::Ordering::Equal => {
                        result.push(left[i]);
                        i += 1;
                        j += 1;
                    }
                    std::cmp::Ordering::Less => i += 1,
                    std::cmp::Ordering::Greater => j += 1,
                }
            }
            if !result.is_empty() {
                out.len += result.len() as u64;
                out.containers.insert(*high, result);
            }
        }
        out
    }

    pub fn union(&self, other: &Self) -> Self {
        let mut out = self.clone();
        for (high, right) in &other.containers {
            let container = out.containers.entry(*high).or_default();
            for low in right {
                if container.binary_search(low).is_err() && (out.len as usize) < MAX_BITMAP_IDS {
                    if let Ok(pos) = container.binary_search(low) {
                        let _ = pos;
                    } else {
                        container.push(*low);
                    }
                }
            }
            container.sort_unstable();
            container.dedup();
        }
        out.len = out
            .containers
            .values()
            .map(|container| container.len() as u64)
            .sum();
        out
    }

    pub fn ids(&self) -> Vec<u64> {
        let mut out = Vec::with_capacity(self.len as usize);
        for (high, lows) in &self.containers {
            for low in lows {
                out.push(((*high as u64) << 16) | (*low as u64));
            }
        }
        out
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BitmapOp {
    And,
    Or,
}

/// Evaluate one incoming rule predicate filter mask against candidate user ids.
pub fn evaluate_candidates(
    candidates: &[String],
    predicate_bitmap: &RoaringBitmap,
    index: &BTreeMap<String, u64>,
) -> Vec<String> {
    let mut matched: Vec<String> = candidates
        .iter()
        .filter(|candidate| {
            index
                .get(*candidate)
                .is_some_and(|id| predicate_bitmap.contains(*id))
        })
        .cloned()
        .collect();
    matched.sort();
    matched
}

/// Compile a simple equality predicate map (`field=value` -> ids) into a
/// bitmap for one field/value pair, preserving bounded memory.
pub fn bitmap_for_equals(
    index: &BTreeMap<String, u64>,
    rows: &[(String, Value)],
    field_value: &str,
) -> RoaringBitmap {
    let mut bitmap = RoaringBitmap::new();
    for (id, value) in rows {
        let matches = match value {
            Value::String(s) => s == field_value,
            other => other.to_string().trim_matches('"') == field_value,
        };
        if matches {
            if let Some(id) = index.get(id) {
                bitmap.insert(*id);
            }
        }
    }
    bitmap
}

pub fn combine(op: BitmapOp, left: &RoaringBitmap, right: &RoaringBitmap) -> RoaringBitmap {
    match op {
        BitmapOp::And => left.intersection(right),
        BitmapOp::Or => left.union(right),
    }
}

/// Strategy selector: bitmap strategy is opt-in behind the experiment flag.
pub fn bitmap_strategy_enabled_from(get: impl Fn(&str) -> Option<String>) -> bool {
    get("OPENENGAGE_SEGMENT_BITMAP").is_some_and(|value| {
        matches!(
            value.trim().to_ascii_lowercase().as_str(),
            "1" | "true" | "yes" | "on"
        )
    })
}

pub fn bitmap_strategy_enabled() -> bool {
    bitmap_strategy_enabled_from(|key| std::env::var(key).ok())
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    #[test]
    fn bitmap_set_operations_and_bounds() {
        let mut left = RoaringBitmap::new();
        let mut right = RoaringBitmap::new();
        for id in [1u64, 2, 3, 70_000, 70_002] {
            assert!(left.insert(id));
        }
        assert!(!left.insert(2));
        for id in [2u64, 4, 70_002, 200_000] {
            assert!(right.insert(id));
        }
        assert!(left.contains(70_002));
        assert!(!left.contains(4));
        assert_eq!(left.len(), 5);
        assert_eq!(left.intersection(&right).ids(), vec![2, 70_000 + 2]);
        assert_eq!(left.union(&right).len(), 7);
        assert!(left.memory_bytes() > 0);
        assert!(!left.insert(u32::MAX as u64 + 1));
        assert!(!bitmap_strategy_enabled_from(|_| None));
        assert!(bitmap_strategy_enabled_from(|key| {
            (key == "OPENENGAGE_SEGMENT_BITMAP").then(|| "true".to_string())
        }));
    }

    #[test]
    fn evaluates_candidates_without_sql() {
        let index = BTreeMap::from([
            ("usr_a".to_string(), 1u64),
            ("usr_b".to_string(), 2u64),
            ("usr_c".to_string(), 3u64),
        ]);
        let rows = vec![
            ("usr_a".to_string(), Value::String("pro".to_string())),
            ("usr_b".to_string(), Value::String("free".to_string())),
            ("usr_c".to_string(), Value::String("pro".to_string())),
        ];
        let bitmap = bitmap_for_equals(&index, &rows, "pro");
        let hits = evaluate_candidates(
            &["usr_a".into(), "usr_b".into(), "usr_c".into()],
            &bitmap,
            &index,
        );
        assert_eq!(hits, vec!["usr_a", "usr_c"]);
        let intersection = combine(
            BitmapOp::And,
            &bitmap,
            &bitmap_for_equals(&index, &rows, "free"),
        );
        assert!(intersection.is_empty());
    }
}
