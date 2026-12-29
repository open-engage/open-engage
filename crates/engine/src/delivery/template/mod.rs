use serde_json::Value;

use super::*;

// ---------------------------------------------------------------------------
// Minimal Liquid subset renderer (01 §9.2)
// ---------------------------------------------------------------------------

pub const KNOWN_FILTERS: &[&str] = &[
    "default",
    "upcase",
    "downcase",
    "capitalize",
    "strip",
    "escape",
    "size",
    "first",
    "last",
    "join",
    "split",
    "slice",
    "replace",
    "truncate",
    "truncatewords",
    "plus",
    "minus",
    "times",
    "divided_by",
    "date",
    "json",
];

#[derive(Debug, Clone)]
enum Base {
    Literal(Value),
    Path(String),
}

#[derive(Debug, Clone)]
struct Expr {
    base: Base,
    filters: Vec<(String, Vec<Base>)>,
}

#[derive(Debug, Clone)]
enum Node {
    Text(String),
    Output(Expr),
    If {
        branches: Vec<(Cond, Vec<Node>)>,
        else_body: Vec<Node>,
    },
    For {
        var: String,
        iter: Expr,
        body: Vec<Node>,
        else_body: Vec<Node>,
    },
    Assign {
        name: String,
        expr: Expr,
    },
    Capture {
        name: String,
        body: Vec<Node>,
    },
}

#[derive(Debug, Clone)]
enum Cond {
    Truthy(Expr),
    Compare { left: Expr, op: String, right: Expr },
    And(Box<Cond>, Box<Cond>),
    Or(Box<Cond>, Box<Cond>),
}

pub struct RenderOutput {
    pub text: String,
    pub missing_variables: Vec<String>,
}

struct Token {
    kind: TokenKind,
}

#[derive(Debug, Clone, PartialEq)]
enum TokenKind {
    Text(String),
    Output(String),
    Tag(String),
}

mod filters;
mod parser;
mod renderer;

pub use parser::validate_template;
pub use renderer::render_template;
