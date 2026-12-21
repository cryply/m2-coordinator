//! Participant tools: take a shard, keep it alive, give it back.

use super::Outcome;
use crate::db::Db;
use crate::lease;
use crate::task::Task;
use serde::Deserialize;
use serde_json::{json, Value};
use worker::Result;

/// Kaggle allows five CPU sessions per account.
const MAX_HELD: u32 = 5;

#[derive(Deserialize)]
struct LeaseArgs {
    lease_id: i64,
}

pub fn get_task(db: &impl Db, participant_id: i64, arguments: Value, now: i64) -> Result<Outcome> {
    #[derive(Default, Deserialize)]
    struct Args {
        campaign: Option<String>,
    }
    let args = if arguments.is_null() {
        Args::default()
    } else if let Ok(args) = serde_json::from_value(arguments) {
        args
    } else {
        return Ok(Err("invalid_arguments"));
    };
    lease::sweep(db, now)?;
    if lease::held_count(db, participant_id)? >= MAX_HELD {
        return Ok(Err("too_many_active"));
    }
    let Some(task) = Task::next(db, args.campaign.as_deref(), participant_id)? else {
        return Ok(Err("nothing_to_do"));
    };
    let expires_at = now + task.lease_seconds;
    let lease_id = lease::insert(
        db,
        task.campaign_id,
        task.shard,
        participant_id,
        now,
        expires_at,
    )?;
    Ok(Ok(json!({
        "lease_id": lease_id, "campaign": task.campaign, "size": task.size,
        "classes": task.classes, "budget": task.budget, "shards": task.shards,
        "shard": task.shard, "plan_sha256": task.plan_sha256, "notebook": task.notebook,
        "notebook_version": task.notebook_version, "expires_at": expires_at,
    })))
}

/// The caller's lease if it is still held, after expiring overdue ones.
fn held(
    db: &impl Db,
    participant_id: i64,
    arguments: Value,
    now: i64,
) -> Result<std::result::Result<(i64, lease::Lease), &'static str>> {
    let Ok(args) = serde_json::from_value::<LeaseArgs>(arguments) else {
        return Ok(Err("invalid_arguments"));
    };
    lease::sweep(db, now)?;
    Ok(match lease::find(db, args.lease_id, participant_id)? {
        None => Err("not_your_lease"),
        Some(found) if found.state != "held" => Err("lease_not_held"),
        Some(found) => Ok((args.lease_id, found)),
    })
}

pub fn heartbeat(db: &impl Db, participant_id: i64, arguments: Value, now: i64) -> Result<Outcome> {
    let (id, found) = match held(db, participant_id, arguments, now)? {
        Ok(pair) => pair,
        Err(code) => return Ok(Err(code)),
    };
    let expires_at = lease::extended(found.taken_at, found.lease_seconds, now);
    lease::set_expiry(db, id, expires_at)?;
    Ok(Ok(json!({"lease_id": id, "expires_at": expires_at})))
}

pub fn release(db: &impl Db, participant_id: i64, arguments: Value, now: i64) -> Result<Outcome> {
    let id = match held(db, participant_id, arguments, now)? {
        Ok((id, _)) => id,
        Err(code) => return Ok(Err(code)),
    };
    lease::set_state(db, id, "released")?;
    Ok(Ok(json!({"lease_id": id, "released": true})))
}
