//! Internal reference helpers shared by the read and write paths.

use gix::bstr::ByteSlice;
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

/// Raw object target of a single reference, if it exists and is not symbolic.
pub(crate) fn ref_target(
    repo: &gix::Repository,
    full_name: &str,
) -> Result<Option<ObjectId>, HfError> {
    Ok(all_ref_targets(repo)?
        .into_iter()
        .find(|(name, _)| name == full_name)
        .and_then(|(_, target)| target))
}

/// Resolve a reference to a commit, peeling annotated tags and symrefs.
///
/// Returns `None` when the reference does not exist or does not peel to a
/// commit.
pub(crate) fn ref_commit(
    repo: &gix::Repository,
    full_name: &str,
) -> Result<Option<ObjectId>, HfError> {
    let platform = repo.references().map_err(gix_error)?;
    let iter = platform.all().map_err(gix_error)?;
    for item in iter {
        let mut reference = item.map_err(gix_error)?;
        if reference.name().to_string() != full_name {
            continue;
        }
        let peeled = match reference.peel_to_id() {
            Ok(id) => id.detach(),
            Err(_) => match reference.target().try_id() {
                Some(oid) => oid.to_owned(),
                None => return Ok(None),
            },
        };
        return Ok(is_commit(repo, peeled)?.then_some(peeled));
    }
    Ok(None)
}

/// Whether the object exists and is a commit.
pub(crate) fn is_commit(repo: &gix::Repository, id: ObjectId) -> Result<bool, HfError> {
    match repo.try_find_object(id).map_err(gix_error)? {
        Some(object) => Ok(object.kind == gix::objs::Kind::Commit),
        None => Ok(false),
    }
}

/// Move (or create) a reference with a compare-and-swap constraint.
pub(crate) fn update_ref(
    repo: &gix::Repository,
    full_name: &str,
    new: ObjectId,
    expect: Expect,
    signature: &Signature,
    message: &str,
) -> Result<(), HfError> {
    let name = FullName::try_from(full_name.to_owned()).map_err(|err| {
        HfError::BadRequest(format!("invalid git reference name {full_name:?}: {err}"))
    })?;
    let expected = match expect {
        Expect::Create => PreviousValue::MustNotExist,
        Expect::Match(old) => PreviousValue::MustExistAndMatch(Target::Object(old)),
    };
    let edit = RefEdit::update(name, new, expected, message.to_owned());
    with_signature(repo, [edit], signature).map(|_| ())
}

/// Delete a reference that must currently exist.
pub(crate) fn delete_ref(
    repo: &gix::Repository,
    full_name: &str,
    signature: &Signature,
) -> Result<(), HfError> {
    let name = FullName::try_from(full_name.to_owned()).map_err(|err| {
        HfError::BadRequest(format!("invalid git reference name {full_name:?}: {err}"))
    })?;
    let edit = RefEdit::delete(name, PreviousValue::MustExist);
    with_signature(repo, [edit], signature).map(|_| ())
}

fn with_signature(
    repo: &gix::Repository,
    edits: impl IntoIterator<Item = RefEdit>,
    signature: &Signature,
) -> Result<(), HfError> {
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
