use serde_json::{json, Value};

use super::*;

use super::{Node, Token, TokenKind, KNOWN_FILTERS};
fn tokenize(template: &str) -> std::result::Result<Vec<Token>, String> {
    let mut tokens = Vec::new();
    let mut rest = template;
    loop {
        let next_out = rest.find("{{");
        let next_tag = rest.find("{%");
        let (idx, is_output) = match (next_out, next_tag) {
            (Some(a), Some(b)) => {
                if a < b {
                    (a, true)
                } else {
                    (b, false)
                }
            }
            (Some(a), None) => (a, true),
            (None, Some(b)) => (b, false),
            (None, None) => break,
        };
        if idx > 0 {
            tokens.push(Token {
                kind: TokenKind::Text(rest[..idx].to_string()),
            });
        }
        let after = &rest[idx + 2..];
        let (end_marker, content_kind) = if is_output {
            ("}}", TokenKind::Output(String::new()))
        } else {
            ("%}", TokenKind::Tag(String::new()))
        };
        let end = after
            .find(end_marker)
            .ok_or_else(|| "unclosed tag".to_string())?;
        let inner = after[..end].trim().to_string();
        let kind = match content_kind {
            TokenKind::Output(_) => TokenKind::Output(inner),
            _ => TokenKind::Tag(inner),
        };
        tokens.push(Token { kind });
        rest = &after[end + 2..];
    }
    if !rest.is_empty() {
        tokens.push(Token {
            kind: TokenKind::Text(rest.to_string()),
        });
    }
    Ok(tokens)
}

fn split_top_level(s: &str, sep: char) -> Vec<String> {
    let mut parts = Vec::new();
    let mut cur = String::new();
    let mut quote: Option<char> = None;
    for c in s.chars() {
        match quote {
            Some(q) => {
                cur.push(c);
                if c == q {
                    quote = None;
                }
            }
            None => {
                if (c == '\'' || c == '"') && cur.trim().is_empty() || c == '\'' || c == '"' {
                    if c == '\'' || c == '"' {
                        quote = Some(c);
                    }
                    cur.push(c);
                } else if c == sep {
                    parts.push(cur.trim().to_string());
                    cur = String::new();
                } else {
                    cur.push(c);
                }
            }
        }
    }
    parts.push(cur.trim().to_string());
    parts
}

fn parse_base(s: &str) -> std::result::Result<Base, String> {
    let t = s.trim();
    if t.is_empty() {
        return Err("empty expression".into());
    }
    if (t.starts_with('\'') && t.ends_with('\'') && t.len() >= 2)
        || (t.starts_with('"') && t.ends_with('"') && t.len() >= 2)
    {
        return Ok(Base::Literal(Value::String(t[1..t.len() - 1].to_string())));
    }
    match t {
        "true" => return Ok(Base::Literal(Value::Bool(true))),
        "false" => return Ok(Base::Literal(Value::Bool(false))),
        "nil" | "null" => return Ok(Base::Literal(Value::Null)),
        _ => {}
    }
    if let Ok(n) = t.parse::<i64>() {
        if t.chars()
            .all(|c| c.is_ascii_digit() || c == '-' || c == '+')
        {
            return Ok(Base::Literal(json!(n)));
        }
    }
    if let Ok(n) = t.parse::<f64>() {
        if t.chars().next().is_some_and(|c| c.is_ascii_digit())
            || t.starts_with('.')
            || t.starts_with('-')
        {
            return Ok(Base::Literal(json!(n)));
        }
    }
    // path: identifier (.segment)*
    if t.chars()
        .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '.' || c == '-')
    {
        return Ok(Base::Path(t.to_string()));
    }
    Err(format!("invalid expression: {t}"))
}

fn parse_expr(s: &str) -> std::result::Result<Expr, String> {
    let parts = split_top_level(s, '|');
    let (head, filter_parts) = parts
        .split_first()
        .ok_or_else(|| "empty expression".to_string())?;
    let base = parse_base(head)?;
    let mut filters = Vec::new();
    for fp in filter_parts.iter() {
        let (name, arg_str): (String, Option<String>) = match fp.split_once(':') {
            Some((n, a)) => (n.trim().to_string(), Some(a.trim().to_string())),
            None => (fp.trim().to_string(), None),
        };
        if !KNOWN_FILTERS.contains(&name.as_str()) {
            return Err(format!("unknown filter: {name}"));
        }
        let mut args = Vec::new();
        if let Some(a) = arg_str {
            for piece in split_top_level(&a, ',') {
                args.push(parse_base(&piece)?);
            }
        }
        filters.push((name, args));
    }
    Ok(Expr { base, filters })
}

fn find_operator(s: &str, ops: &[&str]) -> Option<(usize, String)> {
    // Search outside quotes for the earliest operator occurrence.
    let mut quote: Option<char> = None;
    let bytes: Vec<char> = s.chars().collect();
    let mut i = 0;
    while i < bytes.len() {
        let c = bytes[i];
        match quote {
            Some(q) => {
                if c == q {
                    quote = None;
                }
            }
            None => {
                if c == '\'' || c == '"' {
                    quote = Some(c);
                } else {
                    for op in ops {
                        let oplen = op.chars().count();
                        let window: String = bytes.iter().skip(i).take(oplen).collect();
                        if window == *op {
                            // char index -> byte index
                            let byte_idx: usize = bytes[..i].iter().map(|ch| ch.len_utf8()).sum();
                            return Some((byte_idx, op.to_string()));
                        }
                    }
                }
            }
        }
        i += 1;
    }
    None
}

fn split_word(s: &str, word: &str) -> Vec<String> {
    // Split on ` word ` outside quotes.
    let needle = format!(" {word} ");
    let mut parts = Vec::new();
    let mut rest = s;
    let mut quote: Option<char> = None;
    loop {
        let mut found: Option<usize> = None;
        let mut idx = 0;
        let chars: Vec<(usize, char)> = rest.char_indices().collect();
        while idx < chars.len() {
            let (byte_idx, c) = chars[idx];
            match quote {
                Some(q) => {
                    if c == q {
                        quote = None;
                    }
                }
                None => {
                    if c == '\'' || c == '"' {
                        quote = Some(c);
                    } else if rest[byte_idx..].starts_with(&needle) {
                        found = Some(byte_idx);
                        break;
                    }
                }
            }
            idx += 1;
        }
        match found {
            Some(pos) => {
                parts.push(rest[..pos].trim().to_string());
                rest = rest[pos + needle.len()..].trim_start();
                // loop continues on the remainder (quote state reset)
                quote = None;
            }
            None => {
                parts.push(rest.trim().to_string());
                break;
            }
        }
    }
    parts
}

fn parse_cond(s: &str) -> std::result::Result<Cond, String> {
    let or_parts = split_word(s, "or");
    if or_parts.len() > 1 {
        let mut acc = parse_cond(&or_parts[0])?;
        for p in &or_parts[1..] {
            acc = Cond::Or(Box::new(acc), Box::new(parse_cond(p)?));
        }
        return Ok(acc);
    }
    let and_parts = split_word(s, "and");
    if and_parts.len() > 1 {
        let mut acc = parse_cond(&and_parts[0])?;
        for p in &and_parts[1..] {
            acc = Cond::And(Box::new(acc), Box::new(parse_cond(p)?));
        }
        return Ok(acc);
    }
    let contains_parts = split_word(s, "contains");
    if contains_parts.len() == 2 {
        return Ok(Cond::Compare {
            left: parse_expr(&contains_parts[0])?,
            op: "contains".into(),
            right: parse_expr(&contains_parts[1])?,
        });
    }
    if let Some((pos, op)) = find_operator(s, &["==", "!=", ">=", "<=", ">", "<"]) {
        let left = parse_expr(&s[..pos])?;
        let right = parse_expr(&s[pos + op.len()..])?;
        return Ok(Cond::Compare { left, op, right });
    }
    Ok(Cond::Truthy(parse_expr(s)?))
}

struct Parser {
    tokens: Vec<Token>,
    pos: usize,
}

impl Parser {
    fn parse_nodes(
        &mut self,
        stop_tags: &[&str],
        depth: usize,
    ) -> std::result::Result<Vec<Node>, String> {
        if depth > 10 {
            return Err("template nesting depth exceeds 10".into());
        }
        let mut nodes = Vec::new();
        while self.pos < self.tokens.len() {
            let token = &self.tokens[self.pos];
            match &token.kind {
                TokenKind::Text(t) => {
                    nodes.push(Node::Text(t.clone()));
                    self.pos += 1;
                }
                TokenKind::Output(inner) => {
                    nodes.push(Node::Output(parse_expr(inner)?));
                    self.pos += 1;
                }
                TokenKind::Tag(inner) => {
                    let tag_word = inner.split_whitespace().next().unwrap_or("");
                    if stop_tags.contains(&tag_word) {
                        break;
                    }
                    match tag_word {
                        "if" => {
                            nodes.push(self.parse_if(depth + 1)?);
                        }
                        "for" => {
                            nodes.push(self.parse_for(depth + 1)?);
                        }
                        "assign" => {
                            let rest = inner["assign".len()..].trim();
                            let (name, expr) = rest
                                .split_once('=')
                                .ok_or_else(|| "assign needs name = expr".to_string())?;
                            let name = name.trim().to_string();
                            if name.is_empty() {
                                return Err("assign needs a name".into());
                            }
                            nodes.push(Node::Assign {
                                name,
                                expr: parse_expr(expr.trim())?,
                            });
                            self.pos += 1;
                        }
                        "capture" => {
                            let name = inner["capture".len()..].trim().to_string();
                            if name.is_empty() {
                                return Err("capture needs a name".into());
                            }
                            self.pos += 1;
                            let body = self.parse_nodes(&["endcapture"], depth + 1)?;
                            self.expect_tag("endcapture")?;
                            nodes.push(Node::Capture { name, body });
                        }
                        "elsif" | "else" | "endif" | "endfor" | "endcapture" => {
                            return Err(format!("unexpected tag: {tag_word}"));
                        }
                        other => {
                            return Err(format!("unknown tag: {other}"));
                        }
                    }
                }
            }
        }
        Ok(nodes)
    }

    fn current_tag(&self) -> String {
        match self.tokens.get(self.pos) {
            Some(Token {
                kind: TokenKind::Tag(t),
            }) => t.clone(),
            _ => String::new(),
        }
    }

    fn expect_tag(&mut self, expected: &str) -> std::result::Result<(), String> {
        let cur = self.current_tag();
        let word = cur.split_whitespace().next().unwrap_or("");
        if word != expected {
            return Err(format!("expected {expected}, found {word}"));
        }
        self.pos += 1;
        Ok(())
    }

    fn parse_if(&mut self, depth: usize) -> std::result::Result<Node, String> {
        let first = self.current_tag();
        let cond_str = first["if".len()..].trim().to_string();
        if cond_str.is_empty() {
            return Err("if needs a condition".into());
        }
        let mut branches = Vec::new();
        let mut else_body = Vec::new();
        self.pos += 1;
        let mut current_cond = parse_cond(&cond_str)?;
        loop {
            let body = self.parse_nodes(&["elsif", "else", "endif"], depth)?;
            branches.push((current_cond, body));
            let tag = self.current_tag();
            let word = tag.split_whitespace().next().unwrap_or("").to_string();
            match word.as_str() {
                "elsif" => {
                    let cs = tag["elsif".len()..].trim().to_string();
                    if cs.is_empty() {
                        return Err("elsif needs a condition".into());
                    }
                    current_cond = parse_cond(&cs)?;
                    self.pos += 1;
                }
                "else" => {
                    self.pos += 1;
                    else_body = self.parse_nodes(&["endif"], depth)?;
                    self.expect_tag("endif")?;
                    break;
                }
                "endif" => {
                    self.pos += 1;
                    break;
                }
                other => return Err(format!("unclosed if (found {other})")),
            }
        }
        Ok(Node::If {
            branches,
            else_body,
        })
    }

    fn parse_for(&mut self, depth: usize) -> std::result::Result<Node, String> {
        let tag = self.current_tag();
        let rest = tag["for".len()..].trim().to_string();
        let (var, iter_str) = rest
            .split_once(" in ")
            .ok_or_else(|| "for needs `item in list`".to_string())?;
        let var = var.trim().to_string();
        if var.is_empty() {
            return Err("for needs a variable".into());
        }
        let iter = parse_expr(iter_str.trim())?;
        self.pos += 1;
        let body = self.parse_nodes(&["else", "endfor"], depth)?;
        let mut else_body = Vec::new();
        let cur_word = self
            .current_tag()
            .split_whitespace()
            .next()
            .unwrap_or("")
            .to_string();
        if cur_word == "else" {
            self.pos += 1;
            else_body = self.parse_nodes(&["endfor"], depth)?;
        }
        self.expect_tag("endfor")?;
        Ok(Node::For {
            var,
            iter,
            body,
            else_body,
        })
    }
}

pub(super) fn parse_template(template: &str) -> std::result::Result<Vec<Node>, String> {
    let tokens = tokenize(template)?;
    let mut parser = Parser { tokens, pos: 0 };
    let nodes = parser.parse_nodes(&[], 0)?;
    if parser.pos != parser.tokens.len() {
        return Err("unexpected trailing tag".into());
    }
    Ok(nodes)
}

/// Validate template syntax (unknown tag/filter, unclosed blocks, depth)
/// without rendering. `body` > 512_000 bytes is rejected by the caller.
pub fn validate_template(template: &str) -> std::result::Result<(), String> {
    if template.len() > 512_000 {
        return Err("template body exceeds 512000 bytes".into());
    }
    parse_template(template).map(|_| ())
}
