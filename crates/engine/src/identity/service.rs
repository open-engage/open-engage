use open_engage_storage::identity as idb;
use open_engage_storage::identity_projection::{self, CustomerFeatures};
use open_engage_storage::BoxFuture;
use sqlx::postgres::PgConnection;
use sqlx::PgPool;
use uuid::Uuid;

use super::model::*;
use super::{merge_in_tx, resolve, unmerge_in_tx};

/// Object-safe identity service facade over the existing identity operations.
/// Every mutating method runs in the caller's transaction.
pub trait IdentityService: Send + Sync {
    fn resolve<'a>(
        &'a self,
        conn: &'a mut PgConnection,
        keys: &'a IdentityKeys,
        input: ResolveInput,
    ) -> BoxFuture<'a, Result<Resolution>>;

    fn merge<'a>(
        &'a self,
        conn: &'a mut PgConnection,
        req: MergeRequest,
        actor: Option<&'a str>,
    ) -> BoxFuture<'a, Result<MergeOutcome>>;

    fn unmerge<'a>(
        &'a self,
        conn: &'a mut PgConnection,
        merge_id: Uuid,
        actor: Option<&'a str>,
        reason: Option<&'a str>,
    ) -> BoxFuture<'a, Result<UnmergeOutcome>>;

    fn effective_consent<'a>(
        &'a self,
        conn: &'a mut PgConnection,
        customer: &'a CustomerId,
        channel: &'a str,
        purpose: &'a str,
    ) -> BoxFuture<'a, Result<Option<ConsentStatus>>>;

    fn merge_group<'a>(
        &'a self,
        conn: &'a mut PgConnection,
        customer: &'a CustomerId,
    ) -> BoxFuture<'a, Result<Vec<CustomerId>>>;
}

#[derive(Debug, Clone, Copy, Default)]
pub struct DefaultIdentityService;

impl DefaultIdentityService {
    pub fn new() -> Self {
        Self
    }
}

impl IdentityService for DefaultIdentityService {
    fn resolve<'a>(
        &'a self,
        conn: &'a mut PgConnection,
        keys: &'a IdentityKeys,
        input: ResolveInput,
    ) -> BoxFuture<'a, Result<Resolution>> {
        Box::pin(async move {
            resolve(
                conn,
                keys,
                &input.identifiers,
                input.attributes.as_ref(),
                &input.vault_fields,
                &input.trigger,
            )
            .await
        })
    }

    fn merge<'a>(
        &'a self,
        conn: &'a mut PgConnection,
        req: MergeRequest,
        actor: Option<&'a str>,
    ) -> BoxFuture<'a, Result<MergeOutcome>> {
        Box::pin(async move {
            let trigger = match req.trigger.is_empty() {
                true => "merge_api",
                false => req.trigger.as_str(),
            };
            merge_in_tx(
                conn,
                &req.source_user_id,
                &req.target_user_id,
                req.dry_run,
                actor,
                req.reason.as_deref(),
                trigger,
            )
            .await
        })
    }

    fn unmerge<'a>(
        &'a self,
        conn: &'a mut PgConnection,
        merge_id: Uuid,
        actor: Option<&'a str>,
        reason: Option<&'a str>,
    ) -> BoxFuture<'a, Result<UnmergeOutcome>> {
        Box::pin(async move { unmerge_in_tx(conn, merge_id, actor, reason).await })
    }

    fn effective_consent<'a>(
        &'a self,
        conn: &'a mut PgConnection,
        customer: &'a CustomerId,
        channel: &'a str,
        purpose: &'a str,
    ) -> BoxFuture<'a, Result<Option<ConsentStatus>>> {
        Box::pin(async move {
            let Some(user_id) =
                idb::user_id_for_customer_id(&mut *conn, customer.as_uuid()).await?
            else {
                return Ok(None);
            };
            let row = idb::effective_consent_row(conn, &user_id, channel, purpose).await?;
            Ok(row.map(|r| ConsentStatus {
                user_id: r.user_id,
                channel: r.channel,
                purpose: r.purpose,
                status: r.status,
                occurred_at: r.occurred_at,
                recorded_at: r.recorded_at,
            }))
        })
    }

    fn merge_group<'a>(
        &'a self,
        conn: &'a mut PgConnection,
        customer: &'a CustomerId,
    ) -> BoxFuture<'a, Result<Vec<CustomerId>>> {
        Box::pin(async move {
            let Some(user_id) =
                idb::user_id_for_customer_id(&mut *conn, customer.as_uuid()).await?
            else {
                return Err(IdentityError::ProfileNotFound);
            };
            let group = idb::merge_group_canonical(conn, &user_id).await?;
            let mut out = Vec::with_capacity(group.len());
            for member in group {
                let uuid = idb::ensure_customer_id(&mut *conn, &member).await?;
                out.push(CustomerId::from_uuid(uuid));
            }
            out.sort();
            out.dedup();
            Ok(out)
        })
    }
}

/// Block/log aware rebuild boundary for derived customer projections.
pub trait CustomerProjectionRebuilder: Send + Sync {
    fn rebuild_customer<'a>(
        &'a self,
        pool: &'a PgPool,
        customer_id: &'a str,
    ) -> BoxFuture<'a, Result<CustomerFeatures>>;

    fn rebuild_customers<'a>(
        &'a self,
        pool: &'a PgPool,
        customer_ids: &'a [String],
    ) -> BoxFuture<'a, Result<usize>>;

    fn rebuild_all<'a>(&'a self, pool: &'a PgPool) -> BoxFuture<'a, Result<usize>>;
}

#[derive(Debug, Clone, Copy, Default)]
pub struct DefaultCustomerProjectionRebuilder;

impl DefaultCustomerProjectionRebuilder {
    pub fn new() -> Self {
        Self
    }
}

impl CustomerProjectionRebuilder for DefaultCustomerProjectionRebuilder {
    fn rebuild_customer<'a>(
        &'a self,
        pool: &'a PgPool,
        customer_id: &'a str,
    ) -> BoxFuture<'a, Result<CustomerFeatures>> {
        Box::pin(async move {
            identity_projection::rebuild_customer_features(pool, customer_id)
                .await
                .map_err(IdentityError::from)
        })
    }

    fn rebuild_customers<'a>(
        &'a self,
        pool: &'a PgPool,
        customer_ids: &'a [String],
    ) -> BoxFuture<'a, Result<usize>> {
        Box::pin(async move {
            let mut rebuilt = 0usize;
            for customer_id in customer_ids {
                identity_projection::rebuild_customer_features(pool, customer_id)
                    .await
                    .map_err(IdentityError::from)?;
                rebuilt += 1;
            }
            Ok(rebuilt)
        })
    }

    fn rebuild_all<'a>(&'a self, pool: &'a PgPool) -> BoxFuture<'a, Result<usize>> {
        Box::pin(async move {
            identity_projection::rebuild_all_customer_features(pool)
                .await
                .map_err(IdentityError::from)
        })
    }
}
