//! Diagnostics returned by schema decoding and planning.

use std::fmt;

/// The kind of problem a [`Diagnostic`] reports. Codes are stable.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[non_exhaustive]
pub enum DiagnosticKind {
    /// `version` is an integer other than the supported schema version.
    UnsupportedVersion,
    /// A required key is absent.
    MissingField,
    /// A key is not part of the schema.
    UnknownField,
    /// A value has the wrong type.
    InvalidType,
    /// A value has the right type but breaks a rule.
    InvalidValue,
    /// A mapping key appears more than once.
    DuplicateKey,
    /// A task ID appears more than once.
    DuplicateTaskId,
    /// `depends_on` names a task that does not exist.
    DanglingDependency,
    /// `depends_on` lists the same task more than once.
    DuplicateDependency,
    /// A task depends on itself.
    SelfDependency,
    /// The dependency graph has a cycle.
    Cycle,
    /// The document text is not valid or not supported YAML.
    Syntax,
}

impl DiagnosticKind {
    /// Stable machine-readable code.
    pub fn code(self) -> &'static str {
        match self {
            DiagnosticKind::UnsupportedVersion => "unsupported-version",
            DiagnosticKind::MissingField => "missing-field",
            DiagnosticKind::UnknownField => "unknown-field",
            DiagnosticKind::InvalidType => "invalid-type",
            DiagnosticKind::InvalidValue => "invalid-value",
            DiagnosticKind::DuplicateKey => "duplicate-key",
            DiagnosticKind::DuplicateTaskId => "duplicate-task-id",
            DiagnosticKind::DanglingDependency => "dangling-dependency",
            DiagnosticKind::DuplicateDependency => "duplicate-dependency",
            DiagnosticKind::SelfDependency => "self-dependency",
            DiagnosticKind::Cycle => "cycle",
            DiagnosticKind::Syntax => "syntax",
        }
    }
}

impl fmt::Display for DiagnosticKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.code())
    }
}

/// One problem found in a pipeline document.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Diagnostic {
    /// What kind of problem this is.
    pub kind: DiagnosticKind,
    /// Location in the document, such as `tasks.load.depends_on[0]`.
    /// Empty for the document root.
    pub path: String,
    /// Human-readable explanation.
    pub message: String,
}

impl Diagnostic {
    pub(crate) fn new(kind: DiagnosticKind, path: impl Into<String>, message: String) -> Self {
        Self {
            kind,
            path: path.into(),
            message,
        }
    }
}

impl fmt::Display for Diagnostic {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let path = if self.path.is_empty() {
            "<root>"
        } else {
            &self.path
        };
        write!(f, "{path}: {} [{}]", self.message, self.kind)
    }
}

/// A non-empty list of diagnostics, in a deterministic order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Diagnostics(Vec<Diagnostic>);

impl Diagnostics {
    pub(crate) fn from_vec(items: Vec<Diagnostic>) -> Self {
        debug_assert!(!items.is_empty());
        Self(items)
    }

    /// Iterate over the diagnostics.
    pub fn iter(&self) -> std::slice::Iter<'_, Diagnostic> {
        self.0.iter()
    }

    /// Number of diagnostics.
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// Always false; kept for API symmetry with `len`.
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Consume into the underlying list.
    pub fn into_vec(self) -> Vec<Diagnostic> {
        self.0
    }
}

impl<'a> IntoIterator for &'a Diagnostics {
    type Item = &'a Diagnostic;
    type IntoIter = std::slice::Iter<'a, Diagnostic>;
    fn into_iter(self) -> Self::IntoIter {
        self.0.iter()
    }
}

impl fmt::Display for Diagnostics {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (i, d) in self.0.iter().enumerate() {
            if i > 0 {
                writeln!(f)?;
            }
            write!(f, "{d}")?;
        }
        Ok(())
    }
}

impl std::error::Error for Diagnostics {}
