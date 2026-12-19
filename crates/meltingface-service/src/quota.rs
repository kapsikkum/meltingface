//! Request/job-scoped quota reservations, independent of the blob backend.

use std::collections::BTreeMap;
use std::future::Future;
use std::time::Duration;

use meltingface_core::HfError;
use meltingface_db::{Db, DbError, QuotaObject, Repo, ReservationFinish};
use meltingface_git::scan::{introduced_pointers, Baseline, ObjectEnvironment};
use meltingface_git::GitRepo;
use meltingface_store::Oid;

use crate::{error::db_error, Hub};

pub const RESERVATION_TTL: Duration = Duration::from_secs(24 * 60 * 60);

pub fn quota_objects<'a>(
    objects: impl IntoIterator<Item = (&'a Oid, u64)>,
) -> Result<Vec<QuotaObject>, HfError> {
    objects
        .into_iter()
        .map(|(oid, size)| {
            i64::try_from(size)
                .map(|size| (oid.to_string(), size))
                .map_err(|_| HfError::BadRequest("LFS object is too large to account for".into()))
        })
        .collect()
}

pub(crate) fn quota_error(err: DbError) -> HfError {
    match err {
        DbError::Invalid(message) => HfError::BadRequest(message),
        other => db_error(other),
    }
}

pub struct LfsReservation {
    db: Db,
    id: String,
    repo: String,
    objects: Vec<QuotaObject>,
    finished: bool,
}

impl Hub {
    pub async fn reserve_lfs(
        &self,
        repo: &str,
        objects: Vec<QuotaObject>,
        require_claim: bool,
    ) -> Result<LfsReservation, HfError> {
        let reservation = LfsReservation {
            db: self.db.clone(),
            id: uuid::Uuid::new_v4().to_string(),
            repo: repo.to_owned(),
            objects,
            finished: false,
        };
        self.db
            .reserve_lfs(
                &reservation.id,
                repo,
                &reservation.objects,
                meltingface_db::now() + RESERVATION_TTL.as_secs() as i64,
                require_claim,
            )
            .await
            .map_err(quota_error)?;
        Ok(reservation)
    }

    /// Branch and tag creation can name a detached commit by SHA. Check newly
    /// reachable pointers too, not just writes that build new objects.
    /// The caller owns the repo's ref lock.
    pub async fn publish_existing_tip<T>(
        &self,
        repo: &Repo,
        git: &GitRepo,
        tip: &str,
        publish: impl Future<Output = Result<T, HfError>>,
    ) -> Result<T, HfError> {
        let before = git.snapshot_refs().await?;
        let tips = [tip.to_owned()];
        let pointers = tokio::time::timeout(
            crate::push_check::SCAN_TIMEOUT,
            introduced_pointers(
                git.path(),
                &tips,
                Baseline::Snapshot(&before),
                &ObjectEnvironment::default(),
            ),
        )
        .await
        .map_err(|_| HfError::BadRequest("LFS ref scan timed out".into()))??;
        for pointer in &pointers {
            if !crate::push_check::valid_pointer(
                &self.db,
                self.store.as_ref(),
                &repo.id,
                pointer,
                meltingface_db::now(),
            )
            .await?
            {
                return Err(HfError::BadRequest(
                    "Revision contains an unavailable LFS object".into(),
                ));
            }
        }
        let objects = quota_objects(
            pointers
                .iter()
                .map(|pointer| (pointer.oid(), pointer.size())),
        )?;
        self.reserve_lfs(&repo.id, objects, true)
            .await?
            .publish(self, "commit", &before, publish)
            .await
    }
}

impl LfsReservation {
    pub async fn release(mut self) {
        if let Err(err) = self.db.release_lfs_reservation(&self.id).await {
            tracing::warn!(reservation = %self.id, error = %err, "could not release LFS reservation; it will expire");
        }
        self.finished = true;
    }

    pub async fn finish_upload(mut self) -> Result<(), HfError> {
        if let Err(err) = self
            .db
            .finish_lfs_reservation(
                &self.id,
                &self.repo,
                &self.objects,
                ReservationFinish::UploadGrant {
                    expires_at: meltingface_db::now() + Hub::UPLOAD_GRANT_TTL_SECS,
                },
            )
            .await
        {
            self.release().await;
            return Err(quota_error(err));
        }
        self.finished = true;
        Ok(())
    }

    /// Hold the DB writer only across the short Git publication, not the ingest.
    pub(crate) async fn publish<T>(
        &mut self,
        hub: &Hub,
        kind: &str,
        before: &BTreeMap<String, String>,
        publish: impl Future<Output = Result<T, HfError>>,
    ) -> Result<T, HfError> {
        if self.objects.is_empty() {
            return publish.await;
        }
        self.db
            .begin_quota_publication(&self.id, &self.repo, kind, before)
            .await
            .map_err(quota_error)?;
        let tx = self
            .db
            .stage_lfs_publication(&self.id, &self.repo, &self.objects)
            .await;
        let tx = match tx {
            Ok(tx) => tx,
            Err(err) => {
                self.db
                    .finish_lfs_reservation(&self.id, &self.repo, &[], ReservationFinish::Reference)
                    .await
                    .map_err(db_error)?;
                self.finished = true;
                return Err(quota_error(err));
            }
        };
        match publish.await {
            Ok(result) => {
                tx.commit().await.map_err(DbError::from).map_err(db_error)?;
                self.finished = true;
                Ok(result)
            }
            Err(error) => {
                tx.rollback()
                    .await
                    .map_err(DbError::from)
                    .map_err(db_error)?;
                // An I/O failure alone does not prove no ref was moved. Use
                // the same reconciliation as a process restart.
                if let Err(err) = hub.recover_quota_publications(Some(&self.repo)).await {
                    tracing::warn!(reservation = %self.id, error = %err, "publication remains reserved for recovery");
                } else {
                    self.finished = true;
                }
                Err(error)
            }
        }
    }
}

impl Drop for LfsReservation {
    fn drop(&mut self) {
        if self.finished || self.objects.is_empty() {
            return;
        }
        // A canceled request must not consume capacity until the TTL unless
        // the process stopped. TTL is the fallback if this task cannot run.
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            let db = self.db.clone();
            let id = self.id.clone();
            runtime.spawn(async move {
                if let Err(err) = db.release_lfs_reservation(&id).await {
                    tracing::warn!(reservation = %id, error = %err, "could not release canceled LFS reservation");
                }
            });
        }
    }
}
