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
}

/// Shard counts by state, active participants, and the caller's own leases.
pub fn status(db: &impl Db, caller: Caller, arguments: Value, now: i64) -> Result<Outcome> {
    #[derive(Deserialize)]
    struct Args {
        campaign: String,
    }
    let Ok(args) = serde_json::from_value::<Args>(arguments) else {
        return Ok(Err("invalid_arguments"));
    };
    let Some(campaign_id) = campaign::id(db, &args.campaign)? else {
        return Ok(Err("unknown_campaign"));
    };
    lease::sweep(db, now)?;
    let mine = match caller {
        Caller::Participant(id) => lease::mine(db, campaign_id, id)?,
        Caller::Operator => Vec::new(),
    };
    Ok(Ok(json!({
        "campaign": args.campaign,
        "shards": progress::Shards::load(db, campaign_id)?.counts(),
        "active_participants": lease::active_participants(db, campaign_id)?,
        "my_leases": mine,
    })))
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
