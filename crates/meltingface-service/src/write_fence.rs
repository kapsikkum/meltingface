//! Live authorization for request-backed Git ref publication.

use meltingface_auth::{authorize_or_hf, Action, Actor, LiveCredential};
use meltingface_core::HfError;
use meltingface_db::{Db, Repo};

use crate::{db_error, ensure_writable};

#[derive(Clone)]
pub struct WriteFence {
    db: Db,
    credential: LiveCredential,
    repo: Repo,
}

impl WriteFence {
    pub fn new(db: &Db, repo: &Repo, credential: Option<&LiveCredential>) -> Result<Self, HfError> {
        Ok(Self {
            db: db.clone(),
            credential: credential.ok_or(HfError::Unauthorized)?.clone(),
            repo: repo.clone(),
        })
    }

    pub(crate) fn repo(&self) -> &Repo {
        &self.repo
    }

    /// Check the original credential, current account/scope, target and grants.
    pub async fn check(&self) -> Result<(Repo, Actor), HfError> {
        let actor = self
            .credential
            .revalidate(&self.db)
            .await
            .map_err(|err| err.into_hf_error())?;
        let current = self
            .db
            .repo_by_id(&self.repo.id)
            .await
            .map_err(db_error)?
            .ok_or(HfError::RepoNotFound)?;
        if current.namespace != self.repo.namespace
            || current.name != self.repo.name
            || current.repo_type != self.repo.repo_type
        {
            return Err(HfError::Conflict("Repository changed; retry".into()));
        }
        authorize_or_hf(&self.db, &actor, &current, Action::Write).await?;
        ensure_writable(&current)?;
        Ok((current, actor))
    }

    /// Only call from a blocking Git worker, after object preparation. Uses
    /// only the read pool, including when a quota publication owns the writer.
    pub fn before_ref_update(&self) -> impl Fn() -> Result<(), HfError> + Send + 'static {
        let fence = self.clone();
        let runtime = tokio::runtime::Handle::current();
        move || runtime.block_on(async { fence.check().await.map(|_| ()) })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use meltingface_auth::{authenticate_with_credential, AuthConfig};
    use meltingface_core::{Config, RepoId, RepoType};
    use meltingface_db::OrgRole;
    use meltingface_git::{RefExpect, Signature};

    use crate::{users, Hub};

    #[tokio::test]
    async fn publication_checks_live_scope_account_and_grants() {
        let dir = tempfile::tempdir().unwrap();
        let hub = Hub::open(&Config {
            data_dir: dir.path().to_owned(),
            ..Config::default()
        })
        .await
        .unwrap();
        let actor = hub
            .db
            .create_user("writer", None, None, false)
            .await
            .unwrap();
        let repo = hub
            .create_repo(
                None,
                RepoType::Model,
                &RepoId::parse("writable").unwrap(),
                false,
                "main",
            )
            .await
            .unwrap();
        hub.db
            .upsert_collaborator(&repo.id, actor.id, OrgRole::Write)
            .await
            .unwrap();
        let token = users::create_token(&hub, "writer", "submit", "write")
            .await
            .unwrap();
        let (_, proof) = authenticate_with_credential(
            &hub.db,
            Some(&format!("Bearer {token}")),
            &AuthConfig::default(),
        )
        .await
        .unwrap()
        .unwrap();
        let fence = WriteFence::new(&hub.db, &repo, Some(&proof)).unwrap();
        assert!(fence.check().await.is_ok());
        sqlx::query("UPDATE tokens SET scope = 'read' WHERE user_id = ?")
            .bind(actor.id)
            .execute(hub.db.write_pool())
            .await
            .unwrap();
        assert!(matches!(fence.check().await, Err(HfError::Forbidden)));
        sqlx::query("UPDATE tokens SET scope = 'write' WHERE user_id = ?")
            .bind(actor.id)
            .execute(hub.db.write_pool())
            .await
            .unwrap();
        hub.db.set_user_disabled(actor.id, true).await.unwrap();
        assert!(matches!(fence.check().await, Err(HfError::Unauthorized)));
        hub.db.set_user_disabled(actor.id, false).await.unwrap();
        assert!(fence.check().await.is_ok());

        // After successful admission, simulate losing the grant before the
        // Git worker finishes preparing its objects. The ref must stay absent.
        hub.db
            .remove_collaborator(&repo.id, actor.id)
            .await
            .unwrap();
        let git = hub.open_git(&repo).unwrap();
        let sig = Signature::now("test", "test@example.com");
        let mut commit = git.commit_builder(None);
        commit.put_file("file.txt", b"test".to_vec()).unwrap();
        assert!(matches!(
            commit
                .commit_checked(
                    sig.clone(),
                    sig,
                    "test",
                    "refs/pr/1",
                    RefExpect::MustNotExist,
                    fence.before_ref_update()
                )
                .await,
            Err(HfError::Forbidden)
        ));
        assert!(matches!(
            git.resolve_rev("refs/pr/1").await,
            Err(HfError::RevisionNotFound)
        ));
    }
}
