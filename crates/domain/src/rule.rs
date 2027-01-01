//! Rule AST v1 contracts matching the existing segment rule JSON shapes.

use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value;

use crate::event::EventType;
use crate::validated_str::validated_string_newtype;

/// Consent channels reuse the canonical delivery channel taxonomy.
pub use crate::channel::ChannelKind as ConsentChannel;

const MAX_RULE_NODES: usize = 100;
const MAX_RULE_DEPTH: usize = 8;
const MAX_GROUP_CHILDREN: usize = 20;
const MAX_ATTRIBUTE_PREDICATES: usize = 50;
const MAX_EVENT_PREDICATES: usize = 20;
const MAX_EVENT_FILTERS: usize = 5;
const MAX_IN_VALUES: usize = 100;
const MAX_EVENT_COUNT: u64 = 1_000_000;
const MAX_STRING_LITERAL_BYTES: usize = 1_024;
const MAX_WINDOW_SECS: i64 = 90 * 86_400;

fn is_attribute_path(value: &str) -> bool {
    if value.is_empty() || value.len() > 128 {
        return false;
    }
    let parts: Vec<&str> = value.split('.').collect();
    parts.len() <= 4
        && parts.iter().all(|part| {
            !part.is_empty()
                && part.chars().enumerate().all(|(index, ch)| {
                    if index == 0 {
                        ch.is_ascii_alphabetic() || ch == '_'
                    } else {
                        ch.is_ascii_alphanumeric() || ch == '_'
                    }
                })
        })
}

fn is_consent_purpose(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 100
        && value.chars().enumerate().all(|(index, ch)| {
            ch == '_' || ch.is_ascii_lowercase() || (index > 0 && ch.is_ascii_digit())
        })
}

fn parse_duration_secs(value: &str) -> Option<i64> {
    fn seconds(digits: &str, unit: i64) -> Option<i64> {
        if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
            return None;
        }
        digits.parse::<i64>().ok()?.checked_mul(unit)
    }

    let rest = value.strip_prefix('P')?;
    let (days, time) = rest
        .split_once('T')
        .map_or((rest, None), |(days, time)| (days, Some(time)));
    let mut total = if days.is_empty() {
        0
    } else {
        seconds(days.strip_suffix('D')?, 86_400)?
    };
    if let Some(mut remaining) = time {
        if remaining.is_empty() {
            return None;
        }
        for (unit, scale) in [('H', 3_600), ('M', 60), ('S', 1)] {
            if let Some((digits, tail)) = remaining.split_once(unit) {
                total = total.checked_add(seconds(digits, scale)?)?;
                remaining = tail;
            }
        }
        if !remaining.is_empty() {
            return None;
        }
    }
    (total > 0).then_some(total)
}

fn is_rolling_window(value: &str) -> bool {
    parse_duration_secs(value).is_some_and(|secs| (1..=MAX_WINDOW_SECS).contains(&secs))
}

validated_string_newtype!(AttributePath, "attribute path", is_attribute_path);
validated_string_newtype!(RollingWindow, "rolling window", is_rolling_window);
validated_string_newtype!(ConsentPurpose, "consent purpose", is_consent_purpose);

impl RollingWindow {
    /// Duration in seconds of a validated rolling window.
    pub fn as_secs(&self) -> i64 {
        parse_duration_secs(self.as_str()).unwrap_or(0)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AttributeOp {
    Eq,
    Neq,
    In,
    Gt,
    Gte,
    Lt,
    Lte,
    Exists,
    Contains,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EventCountOp {
    Gte,
    Lte,
    Eq,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FilterOp {
    Eq,
    Neq,
    Gt,
    Gte,
    Lt,
    Lte,
    Exists,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConsentStatus {
    Granted,
    Denied,
    Revoked,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PropertyFilter {
    pub property: AttributePath,
    pub op: FilterOp,
    pub value: Value,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PropertyFilterWire {
    property: AttributePath,
    op: FilterOp,
    value: Value,
}

impl<'de> Deserialize<'de> for PropertyFilter {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let wire = PropertyFilterWire::deserialize(deserializer)?;
        validate_filter_value(wire.op, &wire.value).map_err(serde::de::Error::custom)?;
        Ok(PropertyFilter {
            property: wire.property,
            op: wire.op,
            value: wire.value,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum RuleAst {
    Attribute {
        attribute: AttributePath,
        op: AttributeOp,
        value: Value,
    },
    Event {
        event: EventType,
        window: RollingWindow,
        op: EventCountOp,
        count: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        filters: Option<Vec<PropertyFilter>>,
    },
    Consent {
        channel: ConsentChannel,
        purpose: ConsentPurpose,
        status: ConsentStatus,
    },
    And {
        children: Vec<RuleAst>,
    },
    Or {
        children: Vec<RuleAst>,
    },
    Not {
        child: Box<RuleAst>,
    },
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
enum RuleAstWire {
    Attribute {
        attribute: AttributePath,
        op: AttributeOp,
        #[serde(default)]
        value: Value,
    },
    Event {
        event: EventType,
        window: RollingWindow,
        op: EventCountOp,
        count: u64,
        #[serde(default, deserialize_with = "deserialize_filters")]
        filters: Option<Vec<PropertyFilter>>,
    },
    Consent {
        channel: ConsentChannel,
        purpose: ConsentPurpose,
        status: ConsentStatus,
    },
    And {
        children: Vec<RuleAstWire>,
    },
    Or {
        children: Vec<RuleAstWire>,
    },
    Not {
        child: Box<RuleAstWire>,
    },
}

impl<'de> Deserialize<'de> for RuleAst {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let wire = RuleAstWire::deserialize(deserializer)?;
        let mut stats = RuleStats::default();
        lower_rule(wire, 1, &mut stats).map_err(serde::de::Error::custom)
    }
}

#[derive(Default)]
struct RuleStats {
    nodes: usize,
    attribute_predicates: usize,
    event_predicates: usize,
}

fn deserialize_filters<'de, D>(deserializer: D) -> Result<Option<Vec<PropertyFilter>>, D::Error>
where
    D: Deserializer<'de>,
{
    struct FiltersVisitor;

    impl<'de> serde::de::Visitor<'de> for FiltersVisitor {
        type Value = Option<Vec<PropertyFilter>>;

        fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str("an array of 1 to 5 property predicates")
        }

        fn visit_some<D2>(self, deserializer: D2) -> Result<Self::Value, D2::Error>
        where
            D2: Deserializer<'de>,
        {
            Vec::<PropertyFilter>::deserialize(deserializer).map(Some)
        }

        fn visit_none<E>(self) -> Result<Self::Value, E>
        where
            E: serde::de::Error,
        {
            Err(E::custom(
                "filters must be an array of 1 to 5 property predicates",
            ))
        }

        fn visit_unit<E>(self) -> Result<Self::Value, E>
        where
            E: serde::de::Error,
        {
            self.visit_none()
        }
    }

    deserializer.deserialize_option(FiltersVisitor)
}

fn validate_filter_value(op: FilterOp, value: &Value) -> Result<(), String> {
    match op {
        FilterOp::Gt | FilterOp::Gte | FilterOp::Lt | FilterOp::Lte => {
            if value.is_number() {
                Ok(())
            } else {
                Err("comparison filter requires a numeric value".to_string())
            }
        }
        FilterOp::Exists => {
            if value.is_boolean() {
                Ok(())
            } else {
                Err("exists filter requires a boolean value".to_string())
            }
        }
        FilterOp::Eq | FilterOp::Neq => match value {
            Value::String(text) if text.len() <= MAX_STRING_LITERAL_BYTES => Ok(()),
            Value::String(_) => Err("string literal exceeds 1024 bytes".to_string()),
            Value::Number(_) | Value::Bool(_) => Ok(()),
            _ => Err("filter value must be a non-null scalar".to_string()),
        },
    }
}

fn validate_attribute_value(op: AttributeOp, value: &Value) -> Result<(), String> {
    match op {
        AttributeOp::In => {
            let Some(items) = value.as_array() else {
                return Err("in requires an array value".to_string());
            };
            if items.len() > MAX_IN_VALUES {
                return Err("in list exceeds the maximum of 100 values".to_string());
            }
            if items.is_empty()
                || items
                    .iter()
                    .any(|item| !(item.is_number() || item.is_string() || item.is_boolean()))
            {
                return Err("in requires an array of 1-100 scalars".to_string());
            }
            Ok(())
        }
        AttributeOp::Gt | AttributeOp::Gte | AttributeOp::Lt | AttributeOp::Lte => {
            if value.is_number() {
                Ok(())
            } else {
                Err("comparison requires a numeric value".to_string())
            }
        }
        AttributeOp::Exists => {
            if value.is_boolean() {
                Ok(())
            } else {
                Err("exists requires a boolean value".to_string())
            }
        }
        AttributeOp::Contains => {
            if value.is_string() || value.is_number() || value.is_boolean() {
                Ok(())
            } else {
                Err("contains requires a scalar value".to_string())
            }
        }
        AttributeOp::Eq | AttributeOp::Neq => {
            if value
                .as_str()
                .is_some_and(|text| text.len() > MAX_STRING_LITERAL_BYTES)
            {
                Err("string literal exceeds 1024 bytes".to_string())
            } else {
                Ok(())
            }
        }
    }
}

fn validate_children(children: &[RuleAstWire]) -> Result<(), String> {
    if children.is_empty() {
        return Err("group requires at least one child".to_string());
    }
    if children.len() > MAX_GROUP_CHILDREN {
        return Err("group exceeds the maximum of 20 children".to_string());
    }
    Ok(())
}

fn lower_rule(wire: RuleAstWire, depth: usize, stats: &mut RuleStats) -> Result<RuleAst, String> {
    stats.nodes += 1;
    if stats.nodes > MAX_RULE_NODES {
        return Err("rule exceeds the maximum of 100 nodes".to_string());
    }
    if depth > MAX_RULE_DEPTH {
        return Err(format!("rule depth {depth} exceeds the maximum depth of 8"));
    }
    match wire {
        RuleAstWire::Attribute {
            attribute,
            op,
            value,
        } => {
            stats.attribute_predicates += 1;
            if stats.attribute_predicates > MAX_ATTRIBUTE_PREDICATES {
                return Err("rule exceeds the maximum of 50 attribute predicates".to_string());
            }
            validate_attribute_value(op, &value)?;
            Ok(RuleAst::Attribute {
                attribute,
                op,
                value,
            })
        }
        RuleAstWire::Event {
            event,
            window,
            op,
            count,
            filters,
        } => {
            stats.event_predicates += 1;
            if stats.event_predicates > MAX_EVENT_PREDICATES {
                return Err("rule exceeds the maximum of 20 event predicates".to_string());
            }
            if count > MAX_EVENT_COUNT {
                return Err("count must be an integer between 0 and 1000000".to_string());
            }
            if let Some(items) = &filters {
                if items.is_empty() || items.len() > MAX_EVENT_FILTERS {
                    return Err(
                        "filters must be an array of 1 to 5 property predicates".to_string()
                    );
                }
            }
            Ok(RuleAst::Event {
                event,
                window,
                op,
                count,
                filters,
            })
        }
        RuleAstWire::Consent {
            channel,
            purpose,
            status,
        } => Ok(RuleAst::Consent {
            channel,
            purpose,
            status,
        }),
        RuleAstWire::And { children } => {
            validate_children(&children)?;
            let mut lowered = Vec::with_capacity(children.len());
            for child in children {
                lowered.push(lower_rule(child, depth + 1, stats)?);
            }
            Ok(RuleAst::And { children: lowered })
        }
        RuleAstWire::Or { children } => {
            validate_children(&children)?;
            let mut lowered = Vec::with_capacity(children.len());
            for child in children {
                lowered.push(lower_rule(child, depth + 1, stats)?);
            }
            Ok(RuleAst::Or { children: lowered })
        }
        RuleAstWire::Not { child } => Ok(RuleAst::Not {
            child: Box::new(lower_rule(*child, depth + 1, stats)?),
        }),
    }
}
