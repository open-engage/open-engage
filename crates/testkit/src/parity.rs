//! Differential parity oracle harness (BASE-002, ADR-022).
//!
//! The frozen corpus lives under `crates/testkit/fixtures/parity/corpus.json`
//! and is embedded at compile time. `DifferentialOracle` runs a legacy and a
//! candidate evaluator against every case and fails loudly when they diverge
//! or stop matching the frozen golden. Evaluators are synchronous closures;
//! DB-backed suites pre-compute read-only projections on disposable
//! `TestDb` databases and feed them through the oracle.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Frozen corpus bytes. Immutable once frozen; see the fixture README.
pub const FROZEN_CORPUS_JSON: &str = include_str!("../fixtures/parity/corpus.json");

/// One differential case: opaque input plus the frozen golden output.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct ParityCase {
    pub id: String,
    pub input: Value,
    pub expected: Value,
}

/// Corpus envelope with an explicit coverage report per behaviour area.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct ParityCorpus {
    pub corpus_version: u32,
    pub frozen_at: String,
    pub cases: Vec<ParityCase>,
    pub coverage: BTreeMap<String, Vec<String>>,
}

#[derive(Debug, thiserror::Error)]
pub enum ParityCorpusError {
    #[error("corpus JSON: {0}")]
    Json(#[from] serde_json::Error),
    #[error("duplicate case id: {0}")]
    DuplicateId(String),
    #[error("empty case id")]
    EmptyId,
    #[error("coverage category name is empty")]
    EmptyCategory,
    #[error("coverage category '{category}' references missing case '{id}'")]
    MissingCase { category: String, id: String },
    #[error("case '{id}' is not referenced by any coverage category")]
    UncoveredCase { id: String },
}

impl ParityCorpus {
    /// Parse and structurally validate a corpus document.
    pub fn from_json_str(raw: &str) -> Result<Self, ParityCorpusError> {
        let corpus: Self = serde_json::from_str(raw)?;
        corpus.validate()?;
        Ok(corpus)
    }

    /// Unique non-empty case ids, every coverage ref resolves and every case
    /// is mapped to at least one coverage category.
    pub fn validate(&self) -> Result<(), ParityCorpusError> {
        let mut ids: BTreeSet<&str> = BTreeSet::new();
        for case in &self.cases {
            if case.id.trim().is_empty() {
                return Err(ParityCorpusError::EmptyId);
            }
            if !ids.insert(case.id.as_str()) {
                return Err(ParityCorpusError::DuplicateId(case.id.clone()));
            }
        }
        let mut covered: BTreeSet<&str> = BTreeSet::new();
        for (category, refs) in &self.coverage {
            if category.trim().is_empty() {
                return Err(ParityCorpusError::EmptyCategory);
            }
            for id in refs {
                if !ids.contains(id.as_str()) {
                    return Err(ParityCorpusError::MissingCase {
                        category: category.clone(),
                        id: id.clone(),
                    });
                }
                covered.insert(id.as_str());
            }
        }
        for id in ids {
            if !covered.contains(id) {
                return Err(ParityCorpusError::UncoveredCase { id: id.to_string() });
            }
        }
        Ok(())
    }
}

/// The frozen corpus, structurally validated.
///
/// Panics only if the embedded fixture is malformed; parity tests pin its
/// validity and SHA-256.
#[allow(clippy::expect_used)]
pub fn frozen_corpus() -> ParityCorpus {
    let corpus: ParityCorpus =
        serde_json::from_str(FROZEN_CORPUS_JSON).expect("frozen parity corpus must parse");
    corpus
        .validate()
        .expect("frozen parity corpus must validate");
    corpus
}

/// One implementation under comparison.
pub trait ParityEvaluator {
    fn evaluate(&self, case: &ParityCase) -> Result<Value, String>;
}

impl<F> ParityEvaluator for F
where
    F: Fn(&ParityCase) -> Result<Value, String>,
{
    fn evaluate(&self, case: &ParityCase) -> Result<Value, String> {
        self(case)
    }
}

/// A divergence, golden mismatch, or evaluator failure.
#[derive(Debug, Clone, PartialEq)]
pub enum ParityFailure {
    Divergence {
        id: String,
        legacy: Result<Value, String>,
        candidate: Result<Value, String>,
    },
    GoldenMismatch {
        id: String,
        actual: Value,
        expected: Value,
    },
    EvaluationError {
        id: String,
        implementation: &'static str,
        error: String,
    },
}

impl fmt::Display for ParityFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ParityFailure::Divergence {
                id,
                legacy,
                candidate,
            } => write!(
                f,
                "case {id}: legacy/candidate divergence: legacy={legacy:?} candidate={candidate:?}"
            ),
            ParityFailure::GoldenMismatch {
                id,
                actual,
                expected,
            } => write!(
                f,
                "case {id}: golden mismatch: actual={actual} expected={expected}"
            ),
            ParityFailure::EvaluationError {
                id,
                implementation,
                error,
            } => write!(f, "case {id}: {implementation} evaluation error: {error}"),
        }
    }
}

/// Outcome of comparing both implementations over a corpus slice.
#[derive(Debug, Clone, PartialEq)]
pub struct ParityReport {
    pub compared: usize,
    pub passed: usize,
    pub failures: Vec<ParityFailure>,
}

impl ParityReport {
    pub fn is_ok(&self) -> bool {
        self.failures.is_empty()
    }

    /// Panic with every failure. Divergence must fail the parity gate loudly.
    #[allow(clippy::panic)]
    pub fn assert_ok(&self) {
        if !self.is_ok() {
            panic!("parity report failed: {self}");
        }
    }
}

impl fmt::Display for ParityReport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{} of {} parity cases passed ({} failures)",
            self.passed,
            self.compared,
            self.failures.len()
        )?;
        for failure in &self.failures {
            write!(f, "\n  - {failure}")?;
        }
        Ok(())
    }
}

/// Runs legacy and candidate evaluators over the same frozen cases.
pub struct DifferentialOracle<'a> {
    cases: &'a [ParityCase],
}

impl<'a> DifferentialOracle<'a> {
    pub fn new(cases: &'a [ParityCase]) -> Self {
        Self { cases }
    }

    /// Compare both implementations case-by-case, read-only.
    pub fn compare<L, C>(&self, legacy: L, candidate: C) -> ParityReport
    where
        L: ParityEvaluator,
        C: ParityEvaluator,
    {
        let mut failures = Vec::new();
        let mut passed = 0usize;
        for case in self.cases {
            let legacy_result = legacy.evaluate(case);
            let candidate_result = candidate.evaluate(case);
            let before = failures.len();

            if let Err(error) = &legacy_result {
                failures.push(ParityFailure::EvaluationError {
                    id: case.id.clone(),
                    implementation: "legacy",
                    error: error.clone(),
                });
            }
            if let Err(error) = &candidate_result {
                failures.push(ParityFailure::EvaluationError {
                    id: case.id.clone(),
                    implementation: "candidate",
                    error: error.clone(),
                });
            }

            let diverged = legacy_result != candidate_result;
            if diverged {
                failures.push(ParityFailure::Divergence {
                    id: case.id.clone(),
                    legacy: legacy_result.clone(),
                    candidate: candidate_result.clone(),
                });
            }
            if !diverged {
                match (&legacy_result, &candidate_result) {
                    (Ok(actual), Ok(_)) if actual != &case.expected => {
                        failures.push(ParityFailure::GoldenMismatch {
                            id: case.id.clone(),
                            actual: actual.clone(),
                            expected: case.expected.clone(),
                        });
                    }
                    _ => {}
                }
            }
            if failures.len() == before {
                passed += 1;
            }
        }
        ParityReport {
            compared: self.cases.len(),
            passed,
            failures,
        }
    }
}
