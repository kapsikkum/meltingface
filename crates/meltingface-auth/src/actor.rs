//! Actors, the actions they may take, and how far a credential reaches.

/// An action a caller wants to perform, ordered by privilege.
///
/// The same type doubles as the *granted* permission computed from the database,
/// so `granted >= required` is the whole permission check.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Action {
    /// Read metadata, files, git objects, LFS blobs.
    Read,
    /// Push commits, change settings that do not affect access.
    Write,
    /// Change visibility, delete, manage collaborators and mirrors.
    Admin,
}

impl Action {
    /// Lower-case name used in audit logs and errors.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Read => "read",
            Self::Write => "write",
            Self::Admin => "admin",
        }
    }

    /// Map a role string (`read`, `write`, `admin`) onto an action.
    pub fn from_role(role: &str) -> Option<Self> {
        match role {
            "read" => Some(Self::Read),
            "write" => Some(Self::Write),
            "admin" => Some(Self::Admin),
            _ => None,
        }
    }
}

/// How far a credential reaches.
///
/// Fine-grained scopes come later; for now a token is either read-only,
/// read-write, or a full session (no cap).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Scope {
    /// Read-only token: every action is capped at [`Action::Read`].
    Read,
    /// Read-write token: capped at [`Action::Write`].
    Write,
    /// A browser session or password login: no cap.
    Full,
}

impl Scope {
    /// The highest action this scope allows, `None` for [`Scope::Full`].
    pub fn cap(self) -> Option<Action> {
        match self {
            Self::Read => Some(Action::Read),
            Self::Write => Some(Action::Write),
            Self::Full => None,
        }
    }

    /// Cap `granted` by this scope.
    pub fn apply(self, granted: Action) -> Action {
        match self.cap() {
            Some(cap) => granted.min(cap),
            None => granted,
        }
    }

    /// Parse a stored token scope; unknown values fall back to [`Scope::Read`]
    /// so a bad row can never grant more than read.
    pub fn from_token_scope(scope: &str) -> Self {
        match scope {
            "write" => Self::Write,
            _ => Self::Read,
        }
    }
}

/// Who is making a request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Actor {
    /// No credentials presented.
    Anonymous,
    /// A user authenticated by a token or session.
    User {
        /// `users.id`.
        id: i64,
        /// `users.username`.
        name: String,
        /// Site administrator.
        is_admin: bool,
        /// Reach of the credential that authenticated them.
        scope: Scope,
    },
}

impl Actor {
    /// The anonymous actor.
    pub fn anonymous() -> Self {
        Self::Anonymous
    }

    /// A user actor.
    pub fn user(id: i64, name: impl Into<String>, is_admin: bool, scope: Scope) -> Self {
        Self::User {
            id,
            name: name.into(),
            is_admin,
            scope,
        }
    }

    /// `true` for [`Actor::Anonymous`].
    pub fn is_anonymous(&self) -> bool {
        matches!(self, Self::Anonymous)
    }

    /// User id, if any.
    pub fn id(&self) -> Option<i64> {
        match self {
            Self::Anonymous => None,
            Self::User { id, .. } => Some(*id),
        }
    }

    /// Username, if any.
    pub fn name(&self) -> Option<&str> {
        match self {
            Self::Anonymous => None,
            Self::User { name, .. } => Some(name),
        }
    }

    /// Site administrator flag.
    pub fn is_admin(&self) -> bool {
        matches!(self, Self::User { is_admin: true, .. })
    }

    /// Reach of the present credential.
    pub fn scope(&self) -> Scope {
        match self {
            Self::Anonymous => Scope::Read,
            Self::User { scope, .. } => *scope,
        }
    }

    /// Stable label for audit logs (`anonymous`, `user:alice`).
    pub fn label(&self) -> String {
        match self {
            Self::Anonymous => "anonymous".to_owned(),
            Self::User { name, .. } => format!("user:{name}"),
        }
    }
}

impl Default for Actor {
    fn default() -> Self {
        Self::Anonymous
    }
}

impl std::fmt::Display for Actor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.label())
    }
}
