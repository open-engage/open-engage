use laravel::db::Transaction;

/// Domain schema (docs/specs/02-database-schema.sql) applied statement by
/// statement on the migration transaction. The DDL is executed verbatim via
/// framework raw queries (partitioned events, partial indexes and CHECK
/// vocabularies exceed the schema builder — see docs/specs/08 D3), keeping
/// the migration future free of sqlx types (the migrations macro requires
/// executor-generic futures).
pub async fn migrate(tx: &mut Transaction<'_>) -> laravel::Result<()> {
    // Leak once per migrate run: Query borrows the SQL text for its lifetime.
    let statements: &'static [String] =
        Box::leak(split_statements(open_engage_migrators::DDL).into_boxed_slice());
    for statement in statements {
        tx.query(statement.as_str()).statement().await?;
    }
    Ok(())
}

/// Split a SQL script on top-level semicolons, respecting single-quoted
/// strings (with '' escapes), `--` line comments, and dollar-quoted
/// strings ($$...$$ / $tag$...$tag$).
fn split_statements(sql: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut cur = String::new();
    let mut chars = sql.chars().peekable();
    let mut in_str = false;
    let mut in_comment = false;
    let mut dollar_tag: Option<String> = None;
    while let Some(c) = chars.next() {
        if let Some(tag) = &dollar_tag {
            cur.push(c);
            if c == '$' {
                // Check whether the upcoming chars complete the closing tag.
                let mut probe = String::from("$");
                let mut it = chars.clone();
                let mut closed = false;
                for expected in tag.chars() {
                    match it.next() {
                        Some(ch) if ch == expected => probe.push(ch),
                        _ => break,
                    }
                    if probe.len() == tag.len() + 1 {
                        closed = true;
                    }
                }
                // Simpler robust check: consume tag chars eagerly below.
                let _ = closed;
                let _ = probe;
                // Fall through to manual tag matching:
                let mut matched = true;
                let mut look = chars.clone();
                for expected in tag.chars() {
                    if look.next() != Some(expected) {
                        matched = false;
                        break;
                    }
                }
                if matched {
                    for _ in 0..tag.len() {
                        cur.push(chars.next().unwrap_or_default());
                    }
                    dollar_tag = None;
                }
            }
            continue;
        }
        if in_comment {
            cur.push(c);
            if c == '\n' {
                in_comment = false;
            }
            continue;
        }
        if in_str {
            cur.push(c);
            if c == '\'' {
                if chars.peek() == Some(&'\'') {
                    cur.push(chars.next().unwrap_or_default());
                } else {
                    in_str = false;
                }
            }
            continue;
        }
        match c {
            '-' if chars.peek() == Some(&'-') => {
                in_comment = true;
                cur.push(c);
            }
            '\'' => {
                in_str = true;
                cur.push(c);
            }
            '$' => {
                // Try to parse a dollar-quote opening tag: $<tag>$
                let mut tag = String::from("$");
                let mut look = chars.clone();
                let mut valid = true;
                loop {
                    match look.next() {
                        Some('$') => {
                            tag.push('$');
                            break;
                        }
                        Some(ch)
                            if tag.len() == 1 && (ch.is_ascii_alphabetic() || ch == '_')
                                || (tag.len() > 1
                                    && (ch.is_ascii_alphanumeric() || ch == '_')) =>
                        {
                            tag.push(ch);
                        }
                        _ => {
                            valid = false;
                            break;
                        }
                    }
                }
                if valid && tag.len() >= 2 {
                    cur.push_str(&tag);
                    for _ in 1..tag.len() {
                        chars.next();
                    }
                    dollar_tag = Some(tag[1..tag.len() - 1].to_string());
                } else {
                    cur.push(c);
                }
            }
            ';' => {
                let stmt = cur.trim().to_string();
                let meaningful = stmt
                    .lines()
                    .filter(|l| !l.trim().starts_with("--"))
                    .any(|l| !l.trim().is_empty());
                if meaningful {
                    out.push(stmt);
                }
                cur = String::new();
            }
            _ => cur.push(c),
        }
    }
    let tail = cur.trim().to_string();
    let meaningful = tail
        .lines()
        .filter(|l| !l.trim().starts_with("--"))
        .any(|l| !l.trim().is_empty());
    if meaningful {
        out.push(tail);
    }
    out
}
