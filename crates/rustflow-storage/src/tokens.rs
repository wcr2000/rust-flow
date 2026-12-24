//! Named API tokens, their roles, expiry, revocation, rotation and change
//! history (RF-105 parts 1-5). See `specs/RF-105-auth-and-roles.md`.
//!
//! The bootstrap token (`serve --token-file` / `RUSTFLOW_API_TOKEN`) keeps
//! working and acts as `admin`. Additional tokens live in the `api_token`
//! table: only the SHA-256 hash of a token value is stored, each token has a
//! role, and revoking it takes effect on the next request without a restart.
//! Rotating a token replaces its value and expiry under the same name and
//! changing its role replaces the role under the same name.
//! Every creation, rotation, role change and first revocation is recorded in
//! `token_audit` with its actor (ADR-015, ADR-026, ADR-029); the value and
//! its hash never are.

use rustflow_core::UnixMillis;

use crate::db::{DbError, OptionalExtension, Row, TransactionBehavior, params};
use crate::{Result, Store, StoreError};

/// Most characters of a token name: `A-Z`, `a-z`, `0-9`, `_` or `-`.
pub const MAX_TOKEN_NAME_LEN: usize = 64;
/// Fewest characters of a token value (32 printable ASCII characters).
pub const MIN_TOKEN_VALUE_LEN: usize = 32;

/// What a token may do.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Role {
    /// Everything, including managing tokens.
    Admin,
    /// Read, and change runs, schedules, variables and datasets.
    Operator,
    /// Read only.
    Viewer,
}

impl Role {
    /// Stable name as stored and written in requests.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Admin => "admin",
            Self::Operator => "operator",
            Self::Viewer => "viewer",
        }
    }

    /// Parse a stored or requested role name.
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "admin" => Some(Self::Admin),
            "operator" => Some(Self::Operator),
            "viewer" => Some(Self::Viewer),
            _ => None,
        }
    }

    /// Whether this role may do what `required` describes: admin does
    /// everything, operator everything except token management, viewer only
    /// reads.
    pub fn allows(self, required: Self) -> bool {
        fn rank(role: Role) -> u8 {
            match role {
                Role::Admin => 2,
                Role::Operator => 1,
                Role::Viewer => 0,
            }
        }
        rank(self) >= rank(required)
    }
}

/// One fixed API group a named token's scopes may allow (RF-105 part 7,
/// ADR-034). A scope only narrows the token's role; it never adds access
/// the role lacks.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Scope {
    /// `/api/v1/datasets...`.
    Datasets,
    /// `GET /metrics`.
    Metrics,
    /// `/api/v1/runs...` and `GET /api/v1/attempts/<id>/logs`.
    Runs,
    /// `/api/v1/tokens...` and `GET /api/v1/audit/tokens`.
    Tokens,
    /// `/api/v1/variables...`.
    Variables,
    /// `/api/v1/workers...`.
    Workers,
    /// `/api/v1/workflows...`.
    Workflows,
}

impl Scope {
    /// Every scope, in the sorted order names are stored and returned in.
    pub const ALL: [Scope; 7] = [
        Self::Datasets,
        Self::Metrics,
        Self::Runs,
        Self::Tokens,
        Self::Variables,
        Self::Workers,
        Self::Workflows,
    ];

    /// Stable name as stored and written in requests and responses.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Datasets => "datasets",
            Self::Metrics => "metrics",
            Self::Runs => "runs",
            Self::Tokens => "tokens",
            Self::Variables => "variables",
            Self::Workers => "workers",
            Self::Workflows => "workflows",
        }
    }

    /// Parse a stored or requested scope name.
    pub fn parse(s: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|scope| scope.as_str() == s)
    }
}

/// Optional limits on a new named token (RF-105 part 8, ADR-035): the API
/// groups its scopes allow (ADR-034) and the projects its allowlist
/// reaches. Absent fields keep the role's full access and every project.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TokenLimits<'a> {
    /// Allowed API groups; `None` keeps the role's full access.
    pub scopes: Option<&'a [Scope]>,
    /// Allowed projects; `None` reaches every project.
    pub projects: Option<&'a [String]>,
}

/// A stored API token, without its value or hash.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TokenRecord {
    /// Name given when it was created.
    pub name: String,
    /// What it may do.
    pub role: Role,
    /// When it was created.
    pub created_at: UnixMillis,
    /// When it stops authenticating; `None` means it does not expire.
    pub expires_at: Option<UnixMillis>,
    /// When it was revoked; `None` while it still works.
    pub revoked_at: Option<UnixMillis>,
    /// The API groups it may call, sorted by name; `None` means it keeps
    /// its role's full access (RF-105 part 7, ADR-034).
    pub scopes: Option<Vec<Scope>>,
    /// The projects it may reach, sorted by name; `None` means every
    /// project (RF-105 part 8, ADR-035).
    pub projects: Option<Vec<String>>,
}

/// What a token audit row records (RF-105 part 3, ADR-015; part 4, ADR-026;
/// part 5, ADR-029).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TokenAuditAction {
    /// A named token was created.
    Created,
    /// A named token was revoked for the first time.
    Revoked,
    /// A named token's value and expiry were replaced under the same name.
    Rotated,
    /// A named token's role was replaced under the same name.
    RoleChanged,
    /// A named token was renamed under a new name.
    Renamed,
}

impl TokenAuditAction {
    /// Stable name as stored and written in API responses.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Created => "created",
            Self::Revoked => "revoked",
            Self::Rotated => "rotated",
            Self::RoleChanged => "role_changed",
            Self::Renamed => "renamed",
        }
    }

    /// Parse a stored action name.
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "created" => Some(Self::Created),
            "revoked" => Some(Self::Revoked),
            "rotated" => Some(Self::Rotated),
            "role_changed" => Some(Self::RoleChanged),
            "renamed" => Some(Self::Renamed),
            _ => None,
        }
    }
}

/// One recorded token-management event: a creation, a rotation or the
/// first revocation of a named token, who did it and the role and expiry it
/// had then. The token value and its hash are never part of it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TokenAuditRecord {
    /// Row ID, ascending in event order.
    pub id: i64,
    /// Name of the token.
    pub name: String,
    /// What happened.
    pub action: TokenAuditAction,
    /// When it happened.
    pub at: UnixMillis,
    /// Who made the change (`api`, `cli`, ...).
    pub actor: String,
    /// The token's role at that moment: for a `role_changed` row, the role
    /// the token has from then on.
    pub role: Role,
    /// The token's expiry at that moment; `None` when it did not expire.
    pub expires_at: Option<UnixMillis>,
}

/// Whether `name` is a valid token name: 1-64 characters of `A-Z`, `a-z`,
/// `0-9`, `_` or `-`.
pub fn is_token_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= MAX_TOKEN_NAME_LEN
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

/// Whether `value` can be a token value: at least 32 printable ASCII
/// characters without spaces.
pub fn is_token_value(value: &str) -> bool {
    value.len() >= MIN_TOKEN_VALUE_LEN && value.bytes().all(|b| (0x21..=0x7e).contains(&b))
}

/// The lowercase hex SHA-256 of a token value (64 characters).
pub fn hash_token(value: &str) -> String {
    rustflow_pg::crypto::hex(&rustflow_pg::crypto::sha256(value.as_bytes()))
}

fn check_name(name: &str) -> Result<()> {
    if is_token_name(name) {
        Ok(())
    } else {
        Err(StoreError::Invalid(format!(
            "token name must be 1-{MAX_TOKEN_NAME_LEN} characters of [A-Za-z0-9_-]"
        )))
    }
}

fn check_value(value: &str) -> Result<()> {
    if is_token_value(value) {
        Ok(())
    } else {
        Err(StoreError::Invalid(format!(
            "token value must be at least {MIN_TOKEN_VALUE_LEN} printable ASCII characters without spaces"
        )))
    }
}

fn token_from_row(r: &Row<'_>) -> crate::db::Result<TokenRecord> {
    let name: String = r.get(0)?;
    let role_text: String = r.get(1)?;
    let role = Role::parse(&role_text)
        .ok_or_else(|| DbError::Conversion(format!("unknown token role `{role_text}`")))?;
    let created_at: i64 = r.get(2)?;
    let expires_at: Option<i64> = r.get(3)?;
    let revoked_at: Option<i64> = r.get(4)?;
    let scopes_text: Option<String> = r.get(5)?;
    let projects_text: Option<String> = r.get(6)?;
    Ok(TokenRecord {
        name,
        role,
        created_at: UnixMillis(created_at),
        expires_at: expires_at.map(UnixMillis),
        revoked_at: revoked_at.map(UnixMillis),
        scopes: scopes_from_column(scopes_text)?,
        projects: projects_from_column(projects_text),
    })
}

/// Read a stored projects column: `None` when the token reaches every
/// project, otherwise the comma separated names sorted.
fn projects_from_column(text: Option<String>) -> Option<Vec<String>> {
    text.map(|text| {
        let mut names: Vec<String> = text.split(',').map(str::to_owned).collect();
        names.sort_unstable();
        names
    })
}

/// The value stored in the `projects` column: `None` when unrestricted,
/// otherwise the project names sorted and joined with commas.
fn projects_column(projects: Option<&[String]>) -> Option<String> {
    projects.map(|projects| {
        let mut names: Vec<&str> = projects.iter().map(String::as_str).collect();
        names.sort_unstable();
        names.join(",")
    })
}

/// Whether `projects` may be used as a token's allowlist: absent is fine,
/// a present one must name at least one project, must not repeat one and
/// every name must be a valid project name.
fn check_projects(projects: Option<&[String]>) -> Result<()> {
    let Some(projects) = projects else {
        return Ok(());
    };
    if projects.is_empty() {
        return Err(StoreError::Invalid(
            "token projects must name at least one project".to_owned(),
        ));
    }
    let mut sorted: Vec<&str> = projects.iter().map(String::as_str).collect();
    sorted.sort_unstable();
    if sorted.windows(2).any(|pair| pair[0] == pair[1]) {
        return Err(StoreError::Invalid(
            "token projects must not repeat a project".to_owned(),
        ));
    }
    for name in sorted {
        if !rustflow_core::is_project_name(name) {
            return Err(StoreError::Invalid(format!(
                "token projects entry `{name}` is not a valid project name (expected 1-{} characters of [A-Za-z0-9_-])",
                rustflow_core::MAX_PROJECT_NAME_LEN
            )));
        }
    }
    Ok(())
}

/// Read a stored scopes column: `None` when unscoped, otherwise the comma
/// separated names turned back into sorted scopes.
fn scopes_from_column(text: Option<String>) -> crate::db::Result<Option<Vec<Scope>>> {
    let Some(text) = text else {
        return Ok(None);
    };
    let mut scopes = Vec::new();
    for name in text.split(',') {
        let scope = Scope::parse(name)
            .ok_or_else(|| DbError::Conversion(format!("unknown token scope `{name}`")))?;
        scopes.push(scope);
    }
    scopes.sort();
    Ok(Some(scopes))
}

/// The value stored in the `scopes` column: `None` when unscoped, otherwise
/// the distinct scope names sorted and joined with commas.
fn scopes_column(scopes: Option<&[Scope]>) -> Option<String> {
    scopes.map(|scopes| {
        let mut names: Vec<&str> = scopes.iter().map(|scope| scope.as_str()).collect();
        names.sort_unstable();
        names.join(",")
    })
}

/// Whether `scopes` may be used as a token's allowlist: absent is fine, a
/// present one must name at least one scope and must not repeat one.
fn check_scopes(scopes: Option<&[Scope]>) -> Result<()> {
    let Some(scopes) = scopes else {
        return Ok(());
    };
    if scopes.is_empty() {
        return Err(StoreError::Invalid(
            "token scopes must name at least one scope".to_owned(),
        ));
    }
    let mut sorted = scopes.to_vec();
    sorted.sort();
    if sorted.windows(2).any(|pair| pair[0] == pair[1]) {
        return Err(StoreError::Invalid(
            "token scopes must not repeat a scope".to_owned(),
        ));
    }
    Ok(())
}

const TOKEN_SELECT: &str =
    "SELECT name, role, created_at, expires_at, revoked_at, scopes, projects FROM api_token";

fn audit_from_row(r: &Row<'_>) -> crate::db::Result<TokenAuditRecord> {
    let id: i64 = r.get(0)?;
    let name: String = r.get(1)?;
    let action_text: String = r.get(2)?;
    let action = TokenAuditAction::parse(&action_text).ok_or_else(|| {
        DbError::Conversion(format!("unknown token audit action `{action_text}`"))
    })?;
    let at: i64 = r.get(3)?;
    let actor: String = r.get(4)?;
    let role_text: String = r.get(5)?;
    let role = Role::parse(&role_text)
        .ok_or_else(|| DbError::Conversion(format!("unknown token role `{role_text}`")))?;
    let expires_at: Option<i64> = r.get(6)?;
    Ok(TokenAuditRecord {
        id,
        name,
        action,
        at: UnixMillis(at),
        actor,
        role,
        expires_at: expires_at.map(UnixMillis),
    })
}

impl Store {
    /// Store a new named token for `role` with no expiry. Only the SHA-256
    /// hash of `value` is kept; the value itself must be shown to the
    /// caller once and then forgotten. Fails with `Conflict` when the name
    /// or the value is already in use (a revoked token keeps its name and
    /// value).
    pub fn create_token(
        &mut self,
        name: &str,
        role: Role,
        value: &str,
        now: UnixMillis,
    ) -> Result<TokenRecord> {
        self.create_token_with_expiry(name, role, value, None, now)
    }

    /// Store a new named token for `role` with an optional expiry and no
    /// scopes. The other rules are those of [`Store::create_token`] and
    /// [`Store::create_token_with_scopes`].
    pub fn create_token_with_expiry(
        &mut self,
        name: &str,
        role: Role,
        value: &str,
        expires_at: Option<UnixMillis>,
        now: UnixMillis,
    ) -> Result<TokenRecord> {
        self.create_token_with_scopes(name, role, value, expires_at, None, now)
    }

    /// Store a new named token for `role` with an optional expiry and no
    /// `projects` allowlist (RF-105 part 8, ADR-035). The other rules are
    /// those of [`Store::create_token_with_limits`].
    pub fn create_token_with_scopes(
        &mut self,
        name: &str,
        role: Role,
        value: &str,
        expires_at: Option<UnixMillis>,
        scopes: Option<&[Scope]>,
        now: UnixMillis,
    ) -> Result<TokenRecord> {
        self.create_token_with_limits(
            name,
            role,
            value,
            expires_at,
            TokenLimits {
                scopes,
                projects: None,
            },
            now,
        )
    }

    /// Store a new named token for `role` with an optional expiry and the
    /// optional `limits` (RF-105 parts 7 and 8, ADR-034, ADR-035): a present
    /// scopes list must name at least one scope and must not repeat one, a
    /// present projects list must name at least one project, must not repeat
    /// one and every name must be a valid project name; both are stored and
    /// returned sorted. Absent lists let the token keep its role's full
    /// access and reach every project. Nothing is stored or audited on a
    /// refusal. The other rules are those of [`Store::create_token`].
    pub fn create_token_with_limits(
        &mut self,
        name: &str,
        role: Role,
        value: &str,
        expires_at: Option<UnixMillis>,
        limits: TokenLimits<'_>,
        now: UnixMillis,
    ) -> Result<TokenRecord> {
        let TokenLimits { scopes, projects } = limits;
        check_name(name)?;
        check_value(value)?;
        check_scopes(scopes)?;
        check_projects(projects)?;
        if let Some(at) = expires_at
            && at.0 <= now.0
        {
            return Err(StoreError::Invalid(
                "token expiry must be in the future".to_owned(),
            ));
        }
        let hash = hash_token(value);
        let scopes_text = scopes_column(scopes);
        let projects_text = projects_column(projects);
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let name_taken: Option<i64> = tx
            .query_row(
                "SELECT 1 FROM api_token WHERE name = ?1",
                params![name],
                |r| r.get(0),
            )
            .optional()?;
        if name_taken.is_some() {
            return Err(StoreError::Conflict(format!(
                "token `{name}` already exists"
            )));
        }
        let value_taken: Option<i64> = tx
            .query_row(
                "SELECT 1 FROM api_token WHERE token_hash = ?1",
                params![hash],
                |r| r.get(0),
            )
            .optional()?;
        if value_taken.is_some() {
            return Err(StoreError::Conflict(
                "this token value is already registered".to_owned(),
            ));
        }
        tx.execute(
            "INSERT INTO api_token (name, role, token_hash, created_at, expires_at, revoked_at, scopes, projects)
             VALUES (?1, ?2, ?3, ?4, ?5, NULL, ?6, ?7)",
            params![
                name,
                role.as_str(),
                hash,
                now.0,
                expires_at.map(|at| at.0),
                scopes_text,
                projects_text
            ],
        )?;
        tx.execute(
            "INSERT INTO token_audit (name, action, at, actor, role, expires_at)
             VALUES (?1, 'created', ?2, ?3, ?4, ?5)",
            params![
                name,
                now.0,
                self.actor.as_str(),
                role.as_str(),
                expires_at.map(|at| at.0)
            ],
        )?;
        tx.commit()?;
        let mut stored: Vec<Scope> = scopes.map(<[Scope]>::to_vec).unwrap_or_default();
        stored.sort();
        let mut stored_projects: Vec<String> = projects.map(<[String]>::to_vec).unwrap_or_default();
        stored_projects.sort();
        Ok(TokenRecord {
            name: name.to_owned(),
            role,
            created_at: now,
            expires_at,
            revoked_at: None,
            scopes: scopes.map(|_| stored),
            projects: projects.map(|_| stored_projects),
        })
    }

    /// Every stored token, ordered by name. Values and hashes are never
    /// returned.
    pub fn tokens(&self) -> Result<Vec<TokenRecord>> {
        let mut stmt = self
            .conn
            .prepare(&format!("{TOKEN_SELECT} ORDER BY name"))?;
        let rows = stmt.query_map((), token_from_row)?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        Ok(out)
    }

    /// One stored token by name, revoked or not.
    pub fn token(&self, name: &str) -> Result<Option<TokenRecord>> {
        check_name(name)?;
        Ok(self
            .conn
            .query_row(
                &format!("{TOKEN_SELECT} WHERE name = ?1"),
                params![name],
                token_from_row,
            )
            .optional()?)
    }

    /// The token a bearer value belongs to, if it exists, is not revoked
    /// and has not expired at `now` (a token is valid while
    /// `now < expires_at`; one without an expiry never expires).
    pub fn token_for_bearer(&self, value: &str, now: UnixMillis) -> Result<Option<TokenRecord>> {
        let hash = hash_token(value);
        Ok(self
            .conn
            .query_row(
                &format!(
                    "{TOKEN_SELECT} WHERE token_hash = ?1 AND revoked_at IS NULL \
                     AND (expires_at IS NULL OR expires_at > ?2)"
                ),
                params![hash, now.0],
                token_from_row,
            )
            .optional()?)
    }

    /// Revoke a token: it stops working on the next request and the first
    /// revocation time is kept. Returns the record, or `None` when no token
    /// has that name. Revoking an already revoked token changes nothing.
    pub fn revoke_token(&mut self, name: &str, now: UnixMillis) -> Result<Option<TokenRecord>> {
        check_name(name)?;
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let existing: Option<TokenRecord> = tx
            .query_row(
                &format!("{TOKEN_SELECT} WHERE name = ?1"),
                params![name],
                token_from_row,
            )
            .optional()?;
        let Some(mut record) = existing else {
            return Ok(None);
        };
        if record.revoked_at.is_none() {
            tx.execute(
                "UPDATE api_token SET revoked_at = ?1 WHERE name = ?2",
                params![now.0, name],
            )?;
            tx.execute(
                "INSERT INTO token_audit (name, action, at, actor, role, expires_at)
                 VALUES (?1, 'revoked', ?2, ?3, ?4, ?5)",
                params![
                    name,
                    now.0,
                    self.actor.as_str(),
                    record.role.as_str(),
                    record.expires_at.map(|at| at.0)
                ],
            )?;
            record.revoked_at = Some(now);
        }
        tx.commit()?;
        Ok(Some(record))
    }

    /// Rotate a token (RF-105 part 4, ADR-026): replace its value with the
    /// hash of `value` and its expiry with `expires_at` under the same name.
    /// The role and creation time do not change. Returns the record, or
    /// `None` when no token has that name. A revoked token cannot be
    /// rotated (`Conflict`); an expired one can. An expiry at or before
    /// `now` is refused as invalid; `None` means the rotated token does not
    /// expire. The old value stops working on the next bearer lookup.
    pub fn rotate_token(
        &mut self,
        name: &str,
        value: &str,
        expires_at: Option<UnixMillis>,
        now: UnixMillis,
    ) -> Result<Option<TokenRecord>> {
        check_name(name)?;
        check_value(value)?;
        if let Some(at) = expires_at
            && at.0 <= now.0
        {
            return Err(StoreError::Invalid(
                "token expiry must be in the future".to_owned(),
            ));
        }
        let hash = hash_token(value);
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let existing: Option<TokenRecord> = tx
            .query_row(
                &format!("{TOKEN_SELECT} WHERE name = ?1"),
                params![name],
                token_from_row,
            )
            .optional()?;
        let Some(mut record) = existing else {
            return Ok(None);
        };
        if record.revoked_at.is_some() {
            return Err(StoreError::Conflict(format!(
                "token `{name}` is revoked and cannot be rotated"
            )));
        }
        let value_taken: Option<i64> = tx
            .query_row(
                "SELECT 1 FROM api_token WHERE token_hash = ?1 AND name <> ?2",
                params![hash, name],
                |r| r.get(0),
            )
            .optional()?;
        if value_taken.is_some() {
            return Err(StoreError::Conflict(
                "this token value is already registered".to_owned(),
            ));
        }
        tx.execute(
            "UPDATE api_token SET token_hash = ?1, expires_at = ?2 WHERE name = ?3",
            params![hash, expires_at.map(|at| at.0), name],
        )?;
        tx.execute(
            "INSERT INTO token_audit (name, action, at, actor, role, expires_at)
             VALUES (?1, 'rotated', ?2, ?3, ?4, ?5)",
            params![
                name,
                now.0,
                self.actor.as_str(),
                record.role.as_str(),
                expires_at.map(|at| at.0)
            ],
        )?;
        tx.commit()?;
        record.expires_at = expires_at;
        Ok(Some(record))
    }

    /// Replace the role of a named token in place, under the same name and
    /// with the same value, expiry and `created_at` (RF-105 part 5, ADR-029).
    /// A revoked token is refused; setting the role the token already has is
    /// a no-op that writes nothing and records no audit row. A change inserts
    /// one `role_changed` audit row in the same transaction, carrying the new
    /// role and the token's unchanged expiry — never the value or its hash.
    pub fn set_token_role(
        &mut self,
        name: &str,
        role: Role,
        now: UnixMillis,
    ) -> Result<Option<TokenRecord>> {
        check_name(name)?;
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let existing: Option<TokenRecord> = tx
            .query_row(
                &format!("{TOKEN_SELECT} WHERE name = ?1"),
                params![name],
                token_from_row,
            )
            .optional()?;
        let Some(mut record) = existing else {
            return Ok(None);
        };
        if record.revoked_at.is_some() {
            return Err(StoreError::Conflict(format!(
                "token `{name}` is revoked and its role cannot be changed"
            )));
        }
        if record.role == role {
            return Ok(Some(record));
        }
        tx.execute(
            "UPDATE api_token SET role = ?1 WHERE name = ?2",
            params![role.as_str(), name],
        )?;
        tx.execute(
            "INSERT INTO token_audit (name, action, at, actor, role, expires_at)
             VALUES (?1, 'role_changed', ?2, ?3, ?4, ?5)",
            params![
                name,
                now.0,
                self.actor.as_str(),
                role.as_str(),
                record.expires_at.map(|at| at.0)
            ],
        )?;
        tx.commit()?;
        record.role = role;
        Ok(Some(record))
    }

    /// Rename a token in place, keeping its value, hash, role, expiry and
    /// creation time (RF-105 part 6, ADR-031). Returns the record under the
    /// new name, or `None` when no token has the old name. Renaming to the
    /// name it already has changes nothing and records no audit row; a
    /// revoked token or a name already in use is refused with conflict. The
    /// old name is freed by the rename.
    pub fn rename_token(
        &mut self,
        name: &str,
        new_name: &str,
        now: UnixMillis,
    ) -> Result<Option<TokenRecord>> {
        check_name(name)?;
        check_name(new_name)?;
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let existing: Option<TokenRecord> = tx
            .query_row(
                &format!("{TOKEN_SELECT} WHERE name = ?1"),
                params![name],
                token_from_row,
            )
            .optional()?;
        let Some(mut record) = existing else {
            return Ok(None);
        };
        if record.revoked_at.is_some() {
            return Err(StoreError::Conflict(format!(
                "token `{name}` is revoked and cannot be renamed"
            )));
        }
        if name == new_name {
            return Ok(Some(record));
        }
        let taken: Option<i64> = tx
            .query_row(
                "SELECT 1 FROM api_token WHERE name = ?1",
                params![new_name],
                |r| r.get(0),
            )
            .optional()?;
        if taken.is_some() {
            return Err(StoreError::Conflict(format!(
                "token `{new_name}` already exists"
            )));
        }
        tx.execute(
            "UPDATE api_token SET name = ?1 WHERE name = ?2",
            params![new_name, name],
        )?;
        tx.execute(
            "INSERT INTO token_audit (name, action, at, actor, role, expires_at)
             VALUES (?1, 'renamed', ?2, ?3, ?4, ?5)",
            params![
                new_name,
                now.0,
                self.actor.as_str(),
                record.role.as_str(),
                record.expires_at.map(|at| at.0)
            ],
        )?;
        tx.commit()?;
        record.name = new_name.to_owned();
        Ok(Some(record))
    }

    /// Token-management events recorded for `name`,
    /// `name` is `None`, oldest first, at most `limit` rows (RF-105 part 3,
    /// ADR-015). Never carries a token value or hash.
    pub fn token_audit(&self, name: Option<&str>, limit: u32) -> Result<Vec<TokenAuditRecord>> {
        const SELECT: &str =
            "SELECT id, name, action, at, actor, role, expires_at FROM token_audit";
        if let Some(name) = name {
            check_name(name)?;
        }
        let rows = match name {
            Some(name) => {
                let mut stmt = self
                    .conn
                    .prepare(&format!("{SELECT} WHERE name = ?1 ORDER BY id LIMIT ?2"))?;
                let rows = stmt.query_map(params![name, limit], audit_from_row)?;
                rows.collect::<crate::db::Result<Vec<_>>>()?
            }
            None => {
                let mut stmt = self
                    .conn
                    .prepare(&format!("{SELECT} ORDER BY id LIMIT ?1"))?;
                let rows = stmt.query_map(params![limit], audit_from_row)?;
                rows.collect::<crate::db::Result<Vec<_>>>()?
            }
        };
        Ok(rows)
    }
}
