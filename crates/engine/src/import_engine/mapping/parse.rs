use super::*;
use crate::import_engine::FieldProblem;
use serde_json::Value;

// ---------------------------------------------------------------------------
// Mapping parse + validation (03 §5.11)
// ---------------------------------------------------------------------------

pub(crate) fn prob(field: &str, code: &str, message: &str) -> FieldProblem {
    FieldProblem {
        field: field.to_string(),
        code: code.to_string(),
        message: message.to_string(),
    }
}

/// Parse YAML/JSON mapping bytes and validate the DSL. Returns the JSON
/// transcoding of the mapping (stored in `app.import_jobs.mapping`).
pub fn parse_and_validate_mapping(bytes: &[u8]) -> Result<(Value, Mapping), Vec<FieldProblem>> {
    let text = std::str::from_utf8(bytes).map_err(|_| {
        vec![prob(
            "mapping",
            "import_dsl_invalid",
            "mapping is not valid UTF-8",
        )]
    })?;
    let yaml: serde_yaml::Value = serde_yaml::from_str(text).map_err(|e| {
        vec![prob(
            "mapping",
            "import_dsl_invalid",
            &format!("mapping parse failed: {e}"),
        )]
    })?;
    let json: Value = serde_json::to_value(&yaml).map_err(|_| {
        vec![prob(
            "mapping",
            "import_dsl_invalid",
            "mapping is not an object",
        )]
    })?;
    if !json.is_object() {
        return Err(vec![prob(
            "mapping",
            "import_dsl_invalid",
            "mapping root must be an object",
        )]);
    }
    let mapping = mapping_from_value(json.clone())?;
    validate_mapping(&mapping)?;
    Ok((json, mapping))
}

pub fn mapping_from_value(json: Value) -> Result<Mapping, Vec<FieldProblem>> {
    let dsl: Dsl = serde_json::from_value(json.clone()).map_err(|e| {
        let msg = e.to_string();
        if msg.contains("unknown field") {
            let field = extract_backtick(&msg).unwrap_or_else(|| "mapping".to_string());
            vec![prob(
                &field,
                "import_dsl_unknown_field",
                "unknown field in mapping",
            )]
        } else if msg.contains("missing field `source`") {
            vec![prob(
                "source",
                "import_dsl_missing_field",
                "source is required",
            )]
        } else {
            vec![prob("mapping", "import_dsl_invalid", &msg)]
        }
    })?;
    Ok(Mapping { raw: json, dsl })
}

fn extract_backtick(msg: &str) -> Option<String> {
    let start = msg.find('`')? + 1;
    let end = msg[start..].find('`')? + start;
    Some(msg[start..end].to_string())
}
