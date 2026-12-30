//! The connection each of a program's access nodes uses on this install
//! (`weft_core::picks`), and the one its whole project uses for a service:
//! picked here, never written in the source.

use serde::{Deserialize, Serialize};

use weft_task_store::db::Client;

use crate::flows::connection_handle;
use crate::AccessError;

/// One pick to keep: the author's connection `grant_id` for `field` of the
/// node at `node` (its place, spelled), a field connecting to `service`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PickWrite {
    pub node: String,
    pub field: String,
    pub grant_id: uuid::Uuid,
    pub service: String,
}

/// One connection for a whole project to keep: the author's connection
/// `grant_id` for every node of it that needs `service` and has no pick of
/// its own.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServicePickWrite {
    pub service: String,
    pub grant_id: uuid::Uuid,
}

/// The service of `tenant`'s connection `grant_id`, or the refusal when it
/// is not one of the author's own.
async fn own_grant_service(db: &impl Client, tenant: &str, grant_id: uuid::Uuid) -> anyhow::Result<String> {
    let owned: Option<String> = db
        .scalar_opt("SELECT service FROM access_grant WHERE id = $1 AND tenant_id = $2 AND instance_id IS NULL", &[&grant_id, &tenant])
        .await?;
    owned.ok_or_else(|| {
        AccessError::Invalid(format!(
            "connection {grant_id} is not one of your connections on this install (`weft connect --list` shows them)"
        ))
        .into()
    })
}

/// Keep `writes` and forget the project's connection to each of `clears`
/// (services) for `project_id`, all or none, on `db` (the caller's
/// transaction), held to the same rules as a node's pick
/// ([`change_install_picks`]).
pub async fn change_service_picks(
    db: &impl Client,
    tenant: &str,
    project_id: uuid::Uuid,
    writes: &[ServicePickWrite],
    clears: &[String],
) -> anyhow::Result<()> {
    for write in writes {
        let service = own_grant_service(db, tenant, write.grant_id).await?;
        if service != write.service {
            return Err(AccessError::Invalid(format!(
                "connection {} is a '{service}' one, so it cannot be the project's connection to '{}'",
                write.grant_id, write.service
            ))
            .into());
        }
    }
    for write in writes {
        db.execute(
            "INSERT INTO install_service_pick (tenant_id, project_id, service, grant_id)
             VALUES ($1, $2, $3, $4)
             ON CONFLICT (project_id, service) DO UPDATE
               SET grant_id = EXCLUDED.grant_id, tenant_id = EXCLUDED.tenant_id, set_at = now()",
            &[&tenant, &project_id, &write.service, &write.grant_id],
        )
        .await?;
    }
    if !clears.is_empty() {
        db.execute(
            "DELETE FROM install_service_pick WHERE tenant_id = $1 AND project_id = $2 AND service = ANY($3)",
            &[&tenant, &project_id, &clears],
        )
        .await?;
    }
    Ok(())
}

/// Keep `writes` and forget `clears` (node, field) for `project_id`, all
/// or none, on `db` (the caller's transaction). A pick must name one of
/// the author's own connections (never an instance's: that would spend its
/// account on everybody's runs) to the field's service, or the whole
/// change is refused.
pub async fn change_install_picks(
    db: &impl Client,
    tenant: &str,
    project_id: uuid::Uuid,
    writes: &[PickWrite],
    clears: &[(String, String)],
) -> anyhow::Result<()> {
    for write in writes {
        let service = own_grant_service(db, tenant, write.grant_id).await?;
        if service != write.service {
            return Err(AccessError::Invalid(format!(
                "'{}.{}' connects to '{}', and connection {} is a '{service}' one",
                write.node, write.field, write.service, write.grant_id
            ))
            .into());
        }
    }
    for write in writes {
        db.execute(
            "INSERT INTO install_pick (tenant_id, project_id, node, field, grant_id)
             VALUES ($1, $2, $3, $4, $5)
             ON CONFLICT (project_id, node, field) DO UPDATE
               SET grant_id = EXCLUDED.grant_id, tenant_id = EXCLUDED.tenant_id, set_at = now()",
            &[&tenant, &project_id, &write.node, &write.field, &write.grant_id],
        )
        .await?;
    }
    for (node, field) in clears {
        db.execute(
            "DELETE FROM install_pick WHERE tenant_id = $1 AND project_id = $2 AND node = $3 AND field = $4",
            &[&tenant, &project_id, node, field],
        )
        .await?;
    }
    Ok(())
}

/// Every pick this install keeps for `project_id`: each node's, by node
/// and field, and the project's per service, each as the handle a
/// connection field holds (`{id, identity}`), its identity read from the
/// connection now. One query, since a run's birth waits on it.
pub async fn install_picks(db: &impl Client, tenant: &str, project_id: uuid::Uuid) -> anyhow::Result<weft_core::picks::InstallPicks> {
    // The project's connection to a service comes back with no node.
    let rows: Vec<(Option<String>, String, uuid::Uuid, Option<String>)> = db
        .all(
            "SELECT p.node, p.field, p.grant_id, g.identity FROM install_pick p
             JOIN access_grant g ON g.id = p.grant_id
             WHERE p.tenant_id = $1 AND p.project_id = $2
             UNION ALL
             SELECT NULL::TEXT, s.service, s.grant_id, g.identity FROM install_service_pick s
             JOIN access_grant g ON g.id = s.grant_id
             WHERE s.tenant_id = $1 AND s.project_id = $2",
            &[&tenant, &project_id],
        )
        .await?;
    let mut picks = weft_core::picks::InstallPicks::default();
    for (node, name, grant_id, identity) in rows {
        let handle = connection_handle(grant_id, identity.as_deref());
        match node {
            Some(node) => picks.nodes.entry(node).or_default().insert(name, handle),
            None => picks.services.insert(name, handle),
        };
    }
    Ok(picks)
}

/// Everything the install keeps at a place of `project_id`, one row per
/// field: the picks (no instance) and every instance's values, each
/// connection with its service. What an activation holds against the
/// program (`weft_core::picks::activation_picks`) and a move against the
/// place it leaves (`weft_core::picks::check_move`).
pub async fn stored_fields(
    db: &impl Client,
    tenant: &str,
    project_id: uuid::Uuid,
) -> anyhow::Result<Vec<weft_core::picks::StoredField>> {
    #[allow(clippy::type_complexity)]
    let rows: Vec<(String, String, Option<String>, Option<String>)> = db
        .all(
            "SELECT p.node, p.field, g.service, NULL::TEXT FROM install_pick p
             JOIN access_grant g ON g.id = p.grant_id
             WHERE p.tenant_id = $1 AND p.project_id = $2
             UNION ALL
             SELECT v.node, v.field, g.service, v.instance_id FROM instance_value v
             LEFT JOIN access_grant g ON g.id = v.grant_id
             WHERE v.tenant_id = $1 AND v.project_id = $2",
            &[&tenant, &project_id],
        )
        .await?;
    rows.into_iter()
        .map(|(node, field, service, instance)| {
            let instance = instance
                .map(weft_core::instance::InstanceId::new)
                .transpose()
                .map_err(|e| anyhow::anyhow!("a stored instance id is invalid: {e}"))?;
            Ok(weft_core::picks::StoredField { node, field, service, instance })
        })
        .collect()
}

/// Carry every pick and every instance's value kept at the place `from`
/// of `project_id` to the place `to`, on `db` (the caller's
/// transaction, which checked the move first with
/// `weft_core::picks::check_move`). Answers how many picks and how many
/// instance values moved.
pub async fn move_stored(
    db: &impl Client,
    tenant: &str,
    project_id: uuid::Uuid,
    from: &str,
    to: &str,
) -> anyhow::Result<(u64, u64)> {
    let picks = db
        .execute(
            "UPDATE install_pick SET node = $4, set_at = now() WHERE tenant_id = $1 AND project_id = $2 AND node = $3",
            &[&tenant, &project_id, &from, &to],
        )
        .await?;
    let values = db
        .execute(
            "UPDATE instance_value SET node = $4, set_at = now() WHERE tenant_id = $1 AND project_id = $2 AND node = $3",
            &[&tenant, &project_id, &from, &to],
        )
        .await?;
    Ok((picks, values))
}

/// The connections picked at `fields` (node, field) of `project_id`, on
/// `db` (the caller's transaction, before it changes them): what a change
/// that forgets the connections it leaves unused
/// ([`forget_if_unused`]) asks first.
pub async fn picked_grants(
    db: &impl Client,
    tenant: &str,
    project_id: uuid::Uuid,
    fields: &[(String, String)],
) -> anyhow::Result<Vec<uuid::Uuid>> {
    let nodes: Vec<&str> = fields.iter().map(|(node, _)| node.as_str()).collect();
    let names: Vec<&str> = fields.iter().map(|(_, field)| field.as_str()).collect();
    let rows: Vec<(uuid::Uuid,)> = db
        .all(
            "SELECT DISTINCT p.grant_id FROM install_pick p
             JOIN unnest($3::text[], $4::text[]) AS f(node, field) ON f.node = p.node AND f.field = p.field
             WHERE p.tenant_id = $1 AND p.project_id = $2",
            &[&tenant, &project_id, &nodes, &names],
        )
        .await?;
    Ok(rows.into_iter().map(|(id,)| id).collect())
}

/// Forget the author's connection `grant_id` of `tenant` when nothing this
/// store keeps uses it any more: no pick of any of the tenant's projects
/// (a node's, or the whole project's for a service) names it, and no provider subscription acts as it (an instance's value
/// only ever names that instance's own connection,
/// `change_instance_values`). A signal set up on it is the dispatcher's
/// to ask before calling this. Answers whether it was forgotten (a
/// connection already gone is not). On `db`, the caller's transaction:
/// the row is locked first, so a pick of it landing at the same moment
/// either is seen here (and keeps it) or waits and then finds it gone
/// (and is refused), never left pointing at nothing.
pub async fn forget_if_unused(db: &impl Client, tenant: &str, grant_id: uuid::Uuid) -> anyhow::Result<bool> {
    let held: Option<uuid::Uuid> = db
        .scalar_opt(
            "SELECT id FROM access_grant WHERE tenant_id = $1 AND id = $2 AND instance_id IS NULL FOR UPDATE",
            &[&tenant, &grant_id],
        )
        .await?;
    if held.is_none() {
        return Ok(false);
    }
    let forgotten = db
        .execute(
            "DELETE FROM access_grant WHERE id = $1 \
             AND NOT EXISTS (SELECT 1 FROM install_pick WHERE grant_id = $1) \
             AND NOT EXISTS (SELECT 1 FROM install_service_pick WHERE grant_id = $1) \
             AND NOT EXISTS (SELECT 1 FROM signal_subscription WHERE access_id = $1)",
            &[&grant_id],
        )
        .await?;
    Ok(forgotten > 0)
}
