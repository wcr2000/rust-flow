//! Versioned HTTP API and authentication for RustFlow (RF-007).
//!
//! A small HTTP/1.1 server of its own (ADR-006): one request per connection,
//! JSON responses, a bearer token on every endpoint except the health
//! checks, and loopback-only binding unless remote access is asked for.
//! See `specs/RF-007-cli-and-api.md`. RF-008 adds the graph endpoints and
//! the dashboard (`specs/RF-008-logs-and-dashboard.md`).

mod handlers;
mod http;
mod json;
mod metrics;
mod server;
mod token;
mod ui;

pub use handlers::{ApiState, handle, run_export_json};
pub use http::{MAX_BODY_BYTES, MAX_HEAD_BYTES, ParseError, Request, Response, parse_request};
pub use server::{BindError, MAX_CONNECTIONS, READ_TIMEOUT, Server, check_bind};
pub use token::{MIN_TOKEN_LEN, Token, TokenError, constant_time_eq};
