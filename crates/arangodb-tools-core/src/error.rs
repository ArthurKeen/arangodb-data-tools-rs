//! Error taxonomy shared across the workspace.
//!
//! Errors carry optional [`ErrorContext`] so failures can report the
//! collection, object path, byte range, batch number, and server response
//! that produced them.

/// Convenience alias defaulting the error type to [`Error`].
pub type Result<T, E = Error> = std::result::Result<T, E>;

/// Optional context attached to an error to aid diagnosis.
///
/// All fields are optional; populate whichever are known at the failure site.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct ErrorContext {
    /// The collection involved, if any.
    pub collection: Option<String>,
    /// The storage object path involved, if any.
    pub object_path: Option<String>,
    /// The byte range (inclusive start, exclusive end) involved, if any.
    pub byte_range: Option<(u64, u64)>,
    /// The batch number involved, if any.
    pub batch: Option<u64>,
    /// The raw server response body, if any.
    pub server_response: Option<String>,
}

impl ErrorContext {
    /// Creates an empty context.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the collection name.
    #[must_use]
    pub fn collection(mut self, collection: impl Into<String>) -> Self {
        self.collection = Some(collection.into());
        self
    }

    /// Sets the object path.
    #[must_use]
    pub fn object_path(mut self, path: impl Into<String>) -> Self {
        self.object_path = Some(path.into());
        self
    }

    /// Sets the byte range.
    #[must_use]
    pub fn byte_range(mut self, start: u64, end: u64) -> Self {
        self.byte_range = Some((start, end));
        self
    }

    /// Sets the batch number.
    #[must_use]
    pub fn batch(mut self, batch: u64) -> Self {
        self.batch = Some(batch);
        self
    }

    /// Sets the server response body.
    #[must_use]
    pub fn server_response(mut self, response: impl Into<String>) -> Self {
        self.server_response = Some(response.into());
        self
    }
}

impl std::fmt::Display for ErrorContext {
    /// Renders the populated fields as ` [key=value, ...]`, or nothing at all
    /// when empty, so it can be appended to any message unconditionally.
    ///
    /// Every `Error::Http` carries a context and most are empty; a bare
    /// `HTTP 404:` reads better than `HTTP 404: []`.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut parts: Vec<String> = Vec::new();
        if let Some(collection) = &self.collection {
            parts.push(format!("collection={collection}"));
        }
        if let Some(path) = &self.object_path {
            parts.push(format!("path={path}"));
        }
        if let Some((start, end)) = self.byte_range {
            parts.push(format!("bytes={start}-{end}"));
        }
        if let Some(batch) = self.batch {
            parts.push(format!("batch={batch}"));
        }
        if let Some(response) = &self.server_response {
            parts.push(format!("response={response}"));
        }
        if parts.is_empty() {
            return Ok(());
        }
        write!(f, " [{}]", parts.join(", "))
    }
}

impl ErrorContext {
    /// Whether no field is populated.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.collection.is_none()
            && self.object_path.is_none()
            && self.byte_range.is_none()
            && self.batch.is_none()
            && self.server_response.is_none()
    }

    /// Sets the server response, trimmed and truncated.
    ///
    /// A server body can be large, and an error message is read by a human in
    /// a terminal, so this keeps a usable prefix rather than the whole thing.
    #[must_use]
    pub fn server_response_truncated(self, response: impl AsRef<str>) -> Self {
        const LIMIT: usize = 300;
        let text = response.as_ref().trim();
        if text.is_empty() {
            return self;
        }
        // Truncate on a char boundary; a server body may be UTF-8.
        let clipped: String = if text.chars().count() > LIMIT {
            text.chars().take(LIMIT).chain("…".chars()).collect()
        } else {
            text.to_string()
        };
        self.server_response(clipped)
    }
}

/// The unified error type for the ArangoDB data tools.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// Invalid or inconsistent configuration.
    #[error("configuration error: {0}")]
    Config(String),

    /// A transport-level connection failure.
    #[error("connection error: {0}")]
    Connection(String),

    /// A non-success HTTP response from ArangoDB.
    #[error("HTTP {status}: {message}{context}")]
    Http {
        /// HTTP status code.
        status: u16,
        /// Human-readable message.
        message: String,
        /// Additional context (boxed to keep the error type small).
        context: Box<ErrorContext>,
    },

    /// An underlying I/O error.
    #[error(transparent)]
    Io(#[from] std::io::Error),

    /// A storage-backend error.
    #[error("storage error: {0}")]
    Storage(String),

    /// A conditional write failed because the object already exists.
    #[error("object already exists: {0}")]
    AlreadyExists(String),

    /// A parse error in input data.
    ///
    /// The position is rendered into the message, because an error that says
    /// only *what* is wrong is close to useless on an input with millions of
    /// rows: the first thing the operator needs is where to look.
    #[error("parse error{}: {message}", render_position(.line, .column))]
    Parse {
        /// Human-readable message.
        message: String,
        /// 1-based **physical line** in the input, if known.
        ///
        /// A line, not a record ordinal. Where an input has no lines to point
        /// at — an element of a single-line JSON array, an edge document that
        /// reached us already parsed — this stays `None` and the ordinal goes
        /// in `message`, so "line" never names something that is not one.
        line: Option<u64>,
        /// 1-based column number, if known.
        column: Option<u64>,
    },

    /// A (de)serialization error.
    #[error("serialization error: {0}")]
    Serialization(String),

    /// A checkpoint/resume error.
    #[error("checkpoint error: {0}")]
    Checkpoint(String),

    /// The operation was cancelled.
    #[error("operation cancelled")]
    Cancelled,
}

/// Renders the position of a [`Error::Parse`] for its `Display`.
///
/// Returns a leading-space fragment (`" at line 5, column 3"`) or an empty
/// string, so a parse error with no known position reads exactly as it did
/// before positions were shown.
fn render_position(line: &Option<u64>, column: &Option<u64>) -> String {
    match (line, column) {
        (Some(line), Some(column)) => format!(" at line {line}, column {column}"),
        (Some(line), None) => format!(" at line {line}"),
        // A column without a line has nothing to anchor it to.
        (None, _) => String::new(),
    }
}

impl Error {
    /// Builds a [`Error::Config`].
    pub fn config(message: impl Into<String>) -> Self {
        Error::Config(message.into())
    }

    /// Builds a [`Error::Connection`].
    pub fn connection(message: impl Into<String>) -> Self {
        Error::Connection(message.into())
    }

    /// Builds a [`Error::Storage`].
    pub fn storage(message: impl Into<String>) -> Self {
        Error::Storage(message.into())
    }

    /// Builds a [`Error::AlreadyExists`].
    pub fn already_exists(message: impl Into<String>) -> Self {
        Error::AlreadyExists(message.into())
    }

    /// Builds a [`Error::Checkpoint`].
    pub fn checkpoint(message: impl Into<String>) -> Self {
        Error::Checkpoint(message.into())
    }

    /// Builds a [`Error::Http`] with the given context.
    pub fn http(status: u16, message: impl Into<String>, context: ErrorContext) -> Self {
        Error::Http {
            status,
            message: message.into(),
            context: Box::new(context),
        }
    }

    /// Builds a [`Error::Parse`] without position information.
    pub fn parse(message: impl Into<String>) -> Self {
        Error::Parse {
            message: message.into(),
            line: None,
            column: None,
        }
    }
}

impl From<serde_json::Error> for Error {
    fn from(err: serde_json::Error) -> Self {
        Error::Serialization(err.to_string())
    }
}

#[cfg(test)]
mod tests {
    /// An empty context must render as nothing, so `HTTP 404:` does not become
    /// `HTTP 404: []`.
    #[test]
    fn an_empty_context_renders_as_nothing() {
        assert_eq!(format!("{}", ErrorContext::new()), "");
        assert!(ErrorContext::new().is_empty());
    }

    /// A populated context is appended to the message. Before this, the
    /// context was stored and never shown, so setting it changed nothing a
    /// user could see.
    #[test]
    fn a_populated_context_is_rendered_in_the_error_message() {
        let error = Error::http(
            500,
            "500 Internal Server Error",
            ErrorContext::new()
                .collection("users")
                .object_path("dump/users.data.jsonl")
                .byte_range(0, 1024)
                .batch(7)
                .server_response("<html>gateway error</html>"),
        );
        let rendered = error.to_string();
        assert!(rendered.contains("collection=users"), "{rendered}");
        assert!(
            rendered.contains("path=dump/users.data.jsonl"),
            "{rendered}"
        );
        assert!(rendered.contains("bytes=0-1024"), "{rendered}");
        assert!(rendered.contains("batch=7"), "{rendered}");
        assert!(rendered.contains("gateway error"), "{rendered}");
    }

    /// A long server body is clipped rather than flooding a terminal.
    #[test]
    fn a_long_server_response_is_truncated() {
        let body = "x".repeat(5000);
        let context = ErrorContext::new().server_response_truncated(&body);
        let stored = context.server_response.expect("set");
        assert!(
            stored.chars().count() <= 301,
            "clipped to the limit plus ellipsis"
        );
        assert!(stored.ends_with('…'), "truncation is visible");
    }

    /// Truncation must not split a multi-byte character.
    #[test]
    fn truncation_respects_char_boundaries() {
        let body = "é".repeat(5000);
        let context = ErrorContext::new().server_response_truncated(&body);
        let stored = context.server_response.expect("set");
        assert!(stored.starts_with('é'), "still valid UTF-8: {stored}");
    }

    /// An empty or whitespace-only body adds nothing.
    #[test]
    fn a_blank_server_response_is_ignored() {
        assert!(ErrorContext::new()
            .server_response_truncated("   \n ")
            .is_empty());
    }

    use super::*;

    #[test]
    fn context_builder_sets_fields() {
        let ctx = ErrorContext::new()
            .collection("users")
            .object_path("dump/users.data.jsonl")
            .byte_range(0, 1024)
            .batch(3)
            .server_response("{\"error\":true}");
        assert_eq!(ctx.collection.as_deref(), Some("users"));
        assert_eq!(ctx.byte_range, Some((0, 1024)));
        assert_eq!(ctx.batch, Some(3));
    }

    #[test]
    fn error_type_stays_small() {
        // Guards against accidentally bloating the error type. clippy's
        // `result_large_err` lint fires above 128 bytes; stay well under it.
        assert!(std::mem::size_of::<Error>() <= 128);
    }

    #[test]
    fn http_error_displays_status() {
        let err = Error::http(503, "service unavailable", ErrorContext::new());
        assert_eq!(err.to_string(), "HTTP 503: service unavailable");
    }
}
