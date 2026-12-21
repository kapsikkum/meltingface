//! Internal reference helpers shared by the read and write paths.

use gix::hash::ObjectId;
use gix::refs::transaction::{PreviousValue, RefEdit};
use gix::refs::{FullName, Target};
use meltingface_core::HfError;

use crate::commit::Signature;
use crate::error::gix_error;

/// Constraint applied when moving a reference.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Expect {
    /// The reference must not exist yet.
    Create,
    /// The reference must exist and point to this object.
    Match(ObjectId),
}

/// Every reference in the repository with its raw object target.
///
/// Symbolic references have `None` as target.
pub(crate) fn all_ref_targets(
    repo: &gix::Repository,
) -> Result<Vec<(String, Option<ObjectId>)>, HfError> {
    let platform = repo.references().map_err(gix_error)?;
    let iter = platform.all().map_err(gix_error)?;
    let mut out = Vec::new();
    for item in iter {
        let reference = item.map_err(gix_error)?;
        out.push((
            reference.name().to_string(),
            reference.target().try_id().map(|oid| oid.to_owned()),
        ));
    }
    Ok(out)
}

/// Look up exactly the reference called `full_name`.
///
/// gix resolves partial names, so the result is checked against the requested
/// name to make sure no other reference was picked.
fn find_exact<'repo>(
    repo: &'repo gix::Repository,
    full_name: &str,
) -> Result<Option<gix::Reference<'repo>>, HfError> {
    let found = repo.try_find_reference(full_name).map_err(gix_error)?;
    Ok(found.filter(|reference| reference.name().as_bstr() == full_name))
}

/// Raw object target of a single reference, if it exists and is not symbolic.
pub(crate) fn ref_target(
    repo: &gix::Repository,
    full_name: &str,
) -> Result<Option<ObjectId>, HfError> {
    Ok(find_exact(repo, full_name)?
        .and_then(|reference| reference.target().try_id().map(|id| id.to_owned())))
}

/// Resolve a reference to a commit, peeling annotated tags and symrefs.
///
/// Returns `None` when the reference does not exist or does not peel to a
/// commit.
pub(crate) fn ref_commit(
    repo: &gix::Repository,
    full_name: &str,
) -> Result<Option<ObjectId>, HfError> {
    let Some(mut reference) = find_exact(repo, full_name)? else {
        return Ok(None);
    };
    let peeled = match reference.peel_to_id() {
        Ok(id) => id.detach(),
        Err(_) => return Ok(None),
    };
    Ok(is_commit(repo, peeled)?.then_some(peeled))
}

/// Whether the object exists and is a commit.
pub(crate) fn is_commit(repo: &gix::Repository, id: ObjectId) -> Result<bool, HfError> {
    match repo.try_find_header(id).map_err(gix_error)? {
        Some(header) => Ok(header.kind() == gix::objs::Kind::Commit),
        None => Ok(false),
    }
}

fn full_name(name: &str) -> Result<FullName, HfError> {
    FullName::try_from(name.to_owned())
        .map_err(|err| HfError::BadRequest(format!("invalid git reference name {name:?}: {err}")))
}

/// Move (or create) a reference with a compare-and-swap constraint.
///
/// The constraint is verified by git while it holds the reference lock, so of
/// several concurrent writers with the same expectation exactly one succeeds
/// and the others get [`HfError::PreconditionFailed`].
pub(crate) fn update_ref(
    repo: &gix::Repository,
    full: &str,
    new: ObjectId,
    expect: Expect,
    signature: &Signature,
    message: &str,
) -> Result<(), HfError> {
    let name = full_name(full)?;
    let expected = match expect {
        Expect::Create => PreviousValue::MustNotExist,
        Expect::Match(old) => PreviousValue::MustExistAndMatch(Target::Object(old)),
    };
    let edit = RefEdit::update(name, new, expected, message.to_owned());
    let Err(err) = with_signature(repo, [edit], signature) else {
        return Ok(());
    };

    // The edit failed. Re-read the reference to tell a lost race apart from an
    // unrelated failure; the lock guarantees the first case never half-applied.
    let current = ref_target(repo, full)?;
    match expect {
        Expect::Create if current.is_some() => Err(HfError::PreconditionFailed(format!(
            "reference {full} already exists"
        ))),
        Expect::Match(old) if current != Some(old) => {
            Err(HfError::PreconditionFailed(if current.is_some() {
                format!("reference {full} no longer points at {old}")
            } else {
                format!("reference {full} does not exist")
            }))
        }
        _ => Err(HfError::Conflict(format!(
            "cannot update reference {full}: {err}"
        ))),
    }
}

/// Delete a reference that must currently exist.
pub(crate) fn delete_ref(
    repo: &gix::Repository,
    full: &str,
    signature: &Signature,
) -> Result<(), HfError> {
    let name = full_name(full)?;
    let edit = RefEdit::delete(name, PreviousValue::MustExist);
    let Err(err) = with_signature(repo, [edit], signature) else {
        return Ok(());
    };
    if ref_target(repo, full)?.is_none() {
        return Err(HfError::EntryNotFound);
    }
    Err(HfError::Conflict(format!(
        "cannot delete reference {full}: {err}"
    )))
}

pub(crate) fn with_signature(
    repo: &gix::Repository,
    edits: impl IntoIterator<Item = RefEdit>,
    signature: &Signature,
) -> Result<(), HfError> {
    use gix::bstr::ByteSlice;
    let time = signature.raw_time();
    let sig = gix::actor::SignatureRef {
        name: signature.name.as_bytes().as_bstr(),
        email: signature.email.as_bytes().as_bstr(),
        time: &time,
    };
    repo.edit_references_as(edits, Some(sig))
        .map_err(gix_error)?;
    Ok(())
}
