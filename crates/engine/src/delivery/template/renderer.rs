use serde_json::{json, Value};

use super::*;

use super::filters::{apply_filter, compare_values};
use super::parser::parse_template;
use super::{Node, RenderOutput};
struct Renderer {
    root: Value,
    scopes: Vec<Value>,
    missing: Vec<String>,
    iterations: usize,
    started: std::time::Instant,
    escape_output: bool,
    output_len: usize,
}

impl Renderer {
    fn check_limits(&self) -> std::result::Result<(), String> {
        if self.iterations > 10_000 {
            return Err("loop iteration limit exceeded".into());
        }
        if self.started.elapsed() > std::time::Duration::from_millis(500) {
            return Err("render time limit exceeded".into());
        }
        if self.output_len > 1_048_576 {
            return Err("render output limit exceeded".into());
        }
        Ok(())
    }

    fn lookup(&mut self, path: &str) -> Value {
        let segments: Vec<&str> = path.split('.').collect();
        let first = match segments.first() {
            Some(f) => *f,
            None => return Value::Null,
        };
        let mut current: Option<Value> = None;
        for scope in self.scopes.iter().rev() {
            if let Some(v) = scope.get(first) {
                current = Some(v.clone());
                break;
            }
        }
        if current.is_none() {
            current = self.root.get(first).cloned();
        }
        let Some(mut value) = current else {
            self.record_missing(path);
            return Value::Null;
        };
        for seg in &segments[1..] {
            let next = match &value {
                Value::Object(_) => value.get(*seg).cloned(),
                Value::Array(arr) => seg.parse::<usize>().ok().and_then(|i| arr.get(i)).cloned(),
                _ => None,
            };
            match next {
                Some(v) => value = v,
                None => {
                    self.record_missing(path);
                    return Value::Null;
                }
            }
        }
        value
    }

    fn record_missing(&mut self, path: &str) {
        if !self.missing.iter().any(|m| m == path) {
            self.missing.push(path.to_string());
        }
    }

    fn eval_base(&mut self, base: &Base) -> Value {
        match base {
            Base::Literal(v) => v.clone(),
            Base::Path(p) => self.lookup(p),
        }
    }

    fn eval_expr(&mut self, expr: &Expr) -> Value {
        let mut value = self.eval_base(&expr.base);
        for (name, args) in &expr.filters {
            let mut arg_vals: Vec<Value> = Vec::new();
            for a in args {
                arg_vals.push(self.eval_base(a));
            }
            value = apply_filter(name, value, &arg_vals);
        }
        value
    }

    fn eval_cond(&mut self, cond: &Cond) -> bool {
        match cond {
            Cond::Truthy(e) => {
                let v = self.eval_expr(e);
                !(v.is_null() || v == Value::Bool(false))
            }
            Cond::And(a, b) => {
                let av = self.eval_cond(a);
                let bv = self.eval_cond(b);
                av && bv
            }
            Cond::Or(a, b) => {
                let av = self.eval_cond(a);
                let bv = self.eval_cond(b);
                av || bv
            }
            Cond::Compare { left, op, right } => {
                let l = self.eval_expr(left);
                let r = self.eval_expr(right);
                compare_values(&l, op, &r)
            }
        }
    }

    fn render_nodes(
        &mut self,
        nodes: &[Node],
        out: &mut String,
    ) -> std::result::Result<(), String> {
        for node in nodes {
            self.render_node(node, out)?;
        }
        Ok(())
    }

    fn render_node(&mut self, node: &Node, out: &mut String) -> std::result::Result<(), String> {
        match node {
            Node::Text(t) => {
                out.push_str(t);
                self.output_len += t.len();
                self.check_limits()
            }
            Node::Output(expr) => {
                let value = self.eval_expr(expr);
                let has_escape = expr.filters.iter().any(|(n, _)| n == "escape");
                let mut text = value_to_string(&value);
                if self.escape_output && !has_escape {
                    text = html_escape(&text);
                }
                out.push_str(&text);
                self.output_len += text.len();
                self.check_limits()
            }
            Node::If {
                branches,
                else_body,
            } => {
                for (cond, body) in branches {
                    if self.eval_cond(cond) {
                        return self.render_nodes(body, out);
                    }
                }
                self.render_nodes(else_body, out)
            }
            Node::For {
                var,
                iter,
                body,
                else_body,
            } => {
                let items = self.eval_expr(iter);
                let arr: Vec<Value> = match items {
                    Value::Array(a) => a,
                    Value::Null => Vec::new(),
                    other => vec![other],
                };
                if arr.is_empty() {
                    return self.render_nodes(else_body, out);
                }
                let len = arr.len();
                for (i, item) in arr.into_iter().enumerate() {
                    self.iterations += 1;
                    self.check_limits()?;
                    let mut scope = serde_json::Map::new();
                    scope.insert(var.clone(), item);
                    scope.insert(
                        "forloop".into(),
                        json!({
                            "first": i == 0,
                            "last": i + 1 == len,
                            "index": i + 1,
                            "index0": i,
                            "length": len,
                        }),
                    );
                    self.scopes.push(Value::Object(scope));
                    let r = self.render_nodes(body, out);
                    self.scopes.pop();
                    r?;
                }
                Ok(())
            }
            Node::Assign { name, expr } => {
                let v = self.eval_expr(expr);
                if let Some(first) = self.scopes.first_mut() {
                    if let Some(obj) = first.as_object_mut() {
                        obj.insert(name.clone(), v);
                    }
                }
                Ok(())
            }
            Node::Capture { name, body } => {
                let mut inner = String::new();
                self.render_nodes(body, &mut inner)?;
                if let Some(first) = self.scopes.first_mut() {
                    if let Some(obj) = first.as_object_mut() {
                        obj.insert(name.clone(), Value::String(inner));
                    }
                }
                Ok(())
            }
        }
    }
}

pub(super) fn value_to_string(v: &Value) -> String {
    match v {
        Value::Null => String::new(),
        Value::Bool(b) => b.to_string(),
        Value::Number(n) => format_number(n),
        Value::String(s) => s.clone(),
        other => serde_json::to_string(other).unwrap_or_default(),
    }
}

pub(super) fn format_number(n: &serde_json::Number) -> String {
    if let Some(i) = n.as_i64() {
        return i.to_string();
    }
    if let Some(u) = n.as_u64() {
        return u.to_string();
    }
    if let Some(f) = n.as_f64() {
        if f.fract() == 0.0 && f.abs() < 9.0e15 {
            return format!("{}", f as i64);
        }
        return format!("{f}");
    }
    n.to_string()
}

pub(super) fn num_value(v: &Value) -> f64 {
    match v {
        Value::Number(n) => n.as_f64().unwrap_or(0.0),
        Value::String(s) => s.trim().parse::<f64>().unwrap_or(0.0),
        Value::Bool(true) => 1.0,
        Value::Bool(false) => 0.0,
        _ => 0.0,
    }
}

pub(super) fn num_result(f: f64) -> Value {
    if f.fract() == 0.0 && f.abs() < 9.0e15 {
        json!(f as i64)
    } else {
        json!(f)
    }
}

pub fn html_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&#39;"),
            _ => out.push(c),
        }
    }
    out
}

pub(super) fn html_escape_once(s: &str) -> String {
    // Escape &, <, >, ", ' but leave existing entities intact.
    let entities = ["&amp;", "&lt;", "&gt;", "&quot;", "&apos;", "&#39;"];
    let mut out = String::with_capacity(s.len());
    let mut rest = s;
    while !rest.is_empty() {
        if let Some(first) = rest.chars().next() {
            if first == '&' {
                if let Some(ent) = entities.iter().find(|e| rest.starts_with(**e)) {
                    out.push_str(ent);
                    rest = &rest[ent.len()..];
                    continue;
                }
                out.push_str("&amp;");
                rest = &rest[1..];
                continue;
            }
            if first == '<' {
                out.push_str("&lt;");
            } else if first == '>' {
                out.push_str("&gt;");
            } else if first == '"' {
                out.push_str("&quot;");
            } else if first == '\'' {
                out.push_str("&#39;");
            } else {
                out.push(first);
            }
            rest = &rest[first.len_utf8()..];
        } else {
            break;
        }
    }
    out
}

/// Render a template. `escape_html` is true for email bodies (01 §9.2).
pub fn render_template(
    template: &str,
    context: &Value,
    escape_html: bool,
) -> std::result::Result<RenderOutput, String> {
    let nodes = parse_template(template)?;
    let mut renderer = Renderer {
        root: context.clone(),
        scopes: vec![json!({})],
        missing: Vec::new(),
        iterations: 0,
        started: std::time::Instant::now(),
        escape_output: escape_html,
        output_len: 0,
    };
    let mut out = String::new();
    renderer.render_nodes(&nodes, &mut out)?;
    if out.len() > 1_048_576 {
        return Err("render output limit exceeded".into());
    }
    Ok(RenderOutput {
        text: out,
        missing_variables: renderer.missing,
    })
}
