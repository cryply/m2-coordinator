//! What callers can do. Each function checks, then writes, with no await in between,
//! so the Durable Object commits it as one step.

pub mod agent;
pub mod operator;

use crate::db::Db;
use crate::{campaign, lease, progress};
use serde::Deserialize;
use serde_json::{json, Value};
use worker::Result;

/// A tool result: JSON on success, an error code otherwise.
pub type Outcome = std::result::Result<Value, &'static str>;

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum Caller {
    Operator,
    Participant(i64),
    /// One token used by many independent runs of a shared notebook.
    Shared(i64),
}

impl Caller {
    /// The participant id and whether its token is shared; `None` for the operator.
    fn worker(self) -> Option<(i64, bool)> {
        match self {
            Caller::Operator => None,
            Caller::Participant(id) => Some((id, false)),
            Caller::Shared(id) => Some((id, true)),
        }
    }
}

/// Runs a tool the caller is allowed to use; `None` if there is no such tool for them.
/// This is the only gate between a token and the operator tools.
pub fn call(
    db: &impl Db,
    caller: Caller,
    name: &str,
    arguments: Value,
    now: i64,
) -> Result<Option<Outcome>> {
    Ok(Some(match (caller.worker(), name) {
        (_, "status") => status(db, caller, arguments, now)?,
        (Some((id, shared)), "get_task") => agent::get_task(db, id, shared, arguments, now)?,
        (Some((id, _)), "heartbeat") => agent::heartbeat(db, id, arguments, now)?,
        (Some((id, _)), "release") => agent::release(db, id, arguments, now)?,
        (Some((id, _)), "get_checkpoint") => agent::get_checkpoint(db, id, arguments, now)?,
        (Some((id, shared)), "submit_result") => {
            agent::submit_result(db, id, shared, arguments, now)?
        }
        (None, "add_participant") => operator::add_participant(db, arguments, now)?,
        (None, "revoke_participant") => operator::revoke_participant(db, arguments)?,
        (None, "delete_participant") => operator::delete_participant(db, arguments)?,
        (None, "create_campaign") => operator::create_campaign(db, arguments, now)?,
        (None, "set_campaign_state") => operator::set_campaign_state(db, arguments)?,
        (None, "delete_campaign") => operator::delete_campaign(db, arguments)?,
        (None, "list_results") => operator::list_results(db, arguments)?,
        (None, "get_result") => operator::get_result(db, arguments)?,
        (None, "set_verdict") => operator::set_verdict(db, arguments)?,
        _ => return Ok(None),
    }))
}

/// Shard counts by state and active participants; a participant also sees its own
/// leases, the operator sees leases counted per runner label.
pub fn status(db: &impl Db, caller: Caller, arguments: Value, now: i64) -> Result<Outcome> {
    #[derive(Deserialize)]
    struct Args {
        campaign: String,
    }
    let Ok(args) = serde_json::from_value::<Args>(arguments) else {
        return Ok(Err("invalid_arguments"));
    };
    let Some(found) = campaign::find(db, &args.campaign)? else {
        return Ok(Err("unknown_campaign"));
    };
    let campaign_id = found.id;
    lease::sweep(db, now)?;
    let mine = match caller.worker() {
        Some((id, _)) => lease::mine(db, campaign_id, id)?,
        None => Vec::new(),
    };
    let mut out = json!({
        "campaign": args.campaign,
        "audit_required": found.audit_required == 1,
        "shards": progress::Shards::load(db, campaign_id)?.counts(),
        "active_participants": lease::active_participants(db, campaign_id)?,
        "my_leases": mine,
    });
    if caller == Caller::Operator {
        out["runners"] = json!(lease::runners(db, campaign_id)?);
    }
    Ok(Ok(out))
}

/// Public progress: numbers per open campaign, no nicknames.
pub fn public_status(db: &impl Db) -> Result<Value> {
    let mut campaigns = Vec::new();
    for found in campaign::open(db)? {
        campaigns.push(json!({
            "campaign": found.name,
            "state": found.state,
            "shards": progress::Shards::load(db, found.id)?.counts(),
            "active_participants": lease::active_participants(db, found.id)?,
        }));
    }
    Ok(json!({"campaigns": campaigns}))
}

#[cfg(test)]
mod tests;
