//! The permission gate: plan section 6 in one function.
//!
//! ```text
//! public  ::= Read (everyone), unless gated -> needs a grant
//! private ::= owner | org member (role) | collaborator (role) | site admin
//! ```
//!
//! Leakage rule: a caller who cannot read a private repo is told the repo does
//! not exist, with `anonymous` deciding 401 vs 404 downstream.

use meltingface_core::HfError;
use meltingface_db::{Db, DbError, Namespace, OrgRole, Repo};

use crate::actor::{Action, Actor};
use crate::denied::{AuthDenied, AuthResult};

/// Decide whether `actor` may perform `action` on `repo`.
///
/// Token scopes cap the result for everyone, site admins included: a `read`
/// token can never write, even for the repo owner or an admin. Disabled repos
/// are only usable by site admins, but a private repo stays invisible to
/// strangers even when disabled.
pub async fn authorize(db: &Db, actor: &Actor, repo: &Repo, action: Action) -> AuthResult {
    let anonymous = actor.is_anonymous();

    let explicit = explicit_permission(db, actor, repo).await?;

    if repo.private && explicit.is_none() {
        // Indistinguishable from a missing repo.
        return Err(AuthDenied::not_found(anonymous));
    }

    if repo.disabled && !actor.is_admin() {
        return Err(AuthDenied::Disabled);
    }

    if repo.gated && explicit.is_none() {
        return Err(AuthDenied::Gated);
    }

    // Anyone who got past the checks above may read; explicit relationships
    // (and site admin) can grant more.
    let granted = explicit.unwrap_or(Action::Read);

    if actor.scope().apply(granted) < action {
        return Err(if anonymous {
            AuthDenied::Unauthorized
        } else {
            AuthDenied::Forbidden
        });
    }

    Ok(())
}

/// [`authorize`] mapped onto the shared API error type.
pub async fn authorize_or_hf(
    db: &Db,
    actor: &Actor,
    repo: &Repo,
    action: Action,
) -> Result<(), HfError> {
    authorize(db, actor, repo, action)
        .await
        .map_err(AuthDenied::into_hf_error)
}

/// Permission granted purely by an explicit relationship to the repo, ignoring
/// public read access and token scopes.
async fn explicit_permission(
    db: &Db,
    actor: &Actor,
    repo: &Repo,
) -> Result<Option<Action>, AuthDenied> {
    let Some(user_id) = actor.id() else {
        return Ok(None);
    };
    if actor.is_admin() {
        return Ok(Some(Action::Admin));
    }

    let mut best: Option<Action> = None;

    // Namespace ownership: a personal namespace is the user's own, an org
    // namespace follows the membership role.
    if let Some(name) = repo.namespace.as_deref() {
        let namespace = db
            .resolve_namespace(name)
            .await
            .map_err(|err| internal(err, "namespace"))?;
        if let Some(namespace) = namespace {
            if namespace.is_user() {
                if namespace.owner_id == user_id {
                    best = strongest(best, Some(Action::Admin));
                }
            } else if namespace.is_org() {
                let role = db
                    .org_member_role(namespace.owner_id, user_id)
                    .await
                    .map_err(|err| internal(err, "org membership"))?;
                best = strongest(best, role.and_then(|role| Action::from_role(&role)));
            }
        }
    }

    // Direct collaborator grant, including `read` grants on gated repos.
    let role = db
        .collaborator_role(&repo.id, user_id)
        .await
        .map_err(|err| internal(err, "collaborator"))?;
    best = strongest(best, role.and_then(|role| Action::from_role(&role)));

    Ok(best)
}

/// Whether `actor` may create repos inside `namespace`.
///
/// Mirrors the write rule: own user namespace, organization membership of
/// `write` or better, or site admin. Read-only tokens cannot create.
pub async fn can_create_in(db: &Db, actor: &Actor, namespace: &Namespace) -> AuthResult {
    let Some(user_id) = actor.id() else {
        return Err(AuthDenied::Unauthorized);
    };

    if actor.is_admin() {
        return if actor.scope().apply(Action::Write) >= Action::Write {
            Ok(())
        } else {
            Err(AuthDenied::Forbidden)
        };
    }

    if namespace.is_user() {
        if namespace.owner_id != user_id {
            return Err(AuthDenied::Forbidden);
        }
        if actor.scope().apply(Action::Write) < Action::Write {
            return Err(AuthDenied::Forbidden);
        }
        return Ok(());
    }

    if namespace.is_org() {
        let role = db
            .org_member_role(namespace.owner_id, user_id)
            .await
            .map_err(|err| internal(err, "org membership"))?;
        let Some(role) = role.and_then(|role| OrgRole::parse(&role)) else {
            return Err(AuthDenied::Forbidden);
        };
        if role < OrgRole::Write {
            return Err(AuthDenied::Forbidden);
        }
        if actor.scope().apply(Action::Write) < Action::Write {
            return Err(AuthDenied::Forbidden);
        }
        return Ok(());
    }

    // Unknown kind: fail closed.
    Err(AuthDenied::Forbidden)
}

fn strongest(left: Option<Action>, right: Option<Action>) -> Option<Action> {
    match (left, right) {
        (Some(left), Some(right)) => Some(left.max(right)),
        (Some(left), None) => Some(left),
        (None, right) => right,
    }
}

fn internal(err: DbError, what: &'static str) -> AuthDenied {
    tracing::error!(error = %err, lookup = what, "authorization backend lookup failed");
    AuthDenied::Internal
}
