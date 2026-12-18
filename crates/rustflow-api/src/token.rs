//! The API bearer token.

use std::fmt;
use std::io::{self, Read};

/// Shortest accepted token, in characters.
pub const MIN_TOKEN_LEN: usize = 32;

/// A bearer token. Its value is shown only through [`Token::expose`]; the
/// `Debug` form hides it.
#[derive(Clone)]
pub struct Token(String);

/// Why a token was refused. The messages never contain the token.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TokenError {
    /// Fewer than [`MIN_TOKEN_LEN`] characters.
    TooShort {
        /// Characters found.
        len: usize,
    },
    /// A character outside printable ASCII (`!` to `~`), such as a space.
    BadCharacter,
}

impl fmt::Display for TokenError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::TooShort { len } => write!(
                f,
                "the API token has {len} characters; at least {MIN_TOKEN_LEN} are required"
            ),
            Self::BadCharacter => write!(
                f,
                "the API token contains a character outside printable ASCII (spaces are not allowed)"
            ),
        }
    }
}

impl std::error::Error for TokenError {}

impl Token {
    /// Accept a token of at least [`MIN_TOKEN_LEN`] printable ASCII characters.
    pub fn new(value: &str) -> Result<Self, TokenError> {
        if !value.bytes().all(|b| (0x21..=0x7e).contains(&b)) {
            return Err(TokenError::BadCharacter);
        }
        if value.len() < MIN_TOKEN_LEN {
            return Err(TokenError::TooShort { len: value.len() });
        }
        Ok(Self(value.to_owned()))
    }

    /// A new token: 32 bytes from `/dev/urandom`, hex encoded (64 characters).
    pub fn generate() -> io::Result<Self> {
        let mut bytes = [0u8; 32];
        std::fs::File::open("/dev/urandom")?.read_exact(&mut bytes)?;
        let mut s = String::with_capacity(64);
        for b in bytes {
            s.push(char::from(HEX[usize::from(b >> 4)]));
            s.push(char::from(HEX[usize::from(b & 0x0f)]));
        }
        Ok(Self(s))
    }

    /// The token's value, for writing it to its file or comparing it.
    pub fn expose(&self) -> &str {
        &self.0
    }

    /// Whether `candidate` is this token, in time that depends only on the
    /// lengths.
    pub fn matches(&self, candidate: &str) -> bool {
        constant_time_eq(self.0.as_bytes(), candidate.as_bytes())
    }
}

const HEX: &[u8; 16] = b"0123456789abcdef";

impl fmt::Debug for Token {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Token(<hidden>)")
    }
}

/// Compare two byte strings. When the lengths are equal, every byte is
/// examined whatever the contents, so the time does not reveal where they
/// differ.
pub fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b) {
        diff |= x ^ y;
    }
    std::hint::black_box(diff) == 0
}
