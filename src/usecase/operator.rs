//! Operator tools.

use super::Outcome;
use crate::db::Db;
use crate::{campaign, checkpoint, lease, participant, result, shard, token};
use serde::Deserialize;
use serde_json::{json, Value};
use worker::{Error, Result};

/// Registers a participant and returns the token, which is never shown again.
pub fn add_participant(db: &impl Db, arguments: Value, now: i64) -> Result<Outcome> {
    let Ok(new) = serde_json::from_value::<participant::New>(arguments) else {
        return Ok(Err("invalid_arguments"));
    };
    if !new.is_valid() {
        return Ok(Err("invalid_nickname"));
    }
    if participant::exists(db, &new.nickname)? {
        return Ok(Err("nickname_taken"));
    }
    let token = token::Token::random().map_err(|e| Error::RustError(e.to_string()))?;
    participant::insert(db, &new, &token.sha256(), now)?;
    Ok(Ok(json!({
        "nickname": new.nickname, "shared": new.shared, "token": token.as_str()
    })))
}

/// Creates a campaign with its shard rows; some shards are wanted twice, and those
/// listed as closed are complete from the start.
pub fn create_campaign(db: &impl Db, arguments: Value, now: i64) -> Result<Outcome> {
    let Ok(new) = serde_json::from_value::<campaign::New>(arguments) else {
        return Ok(Err("invalid_arguments"));
    };
    if let Some(code) = new.invalid() {
        return Ok(Err(code));
    }
    if campaign::id(db, &new.name)?.is_some() {
        return Ok(Err("campaign_exists"));
    }
    let mut failed = None;
    let mut twice = shard::duplicates(new.shards, new.duplicate_every, || {
        let mut bytes = [0u8; 4];
        if let Err(e) = getrandom::getrandom(&mut bytes) {
            failed = Some(e);
        }
        u32::from_le_bytes(bytes)
    });
    if let Some(e) = failed {
        return Err(Error::RustError(e.to_string()));
    }
    twice.retain(|shard| !new.closed.contains(shard));
    let id = campaign::insert(db, &new, now)?;
    shard::create(db, id, new.shards, &twice, &new.closed)?;
    Ok(Ok(json!({
        "campaign": new.name, "shards": new.shards, "wanted_twice": twice.len(),
        "closed": new.closed.len(),
    })))
}

/// Revokes a participant's token and gives back what they hold.
pub fn revoke_participant(db: &impl Db, arguments: Value) -> Result<Outcome> {
    let Ok(args) = serde_json::from_value::<participant::New>(arguments) else {
        return Ok(Err("invalid_arguments"));
    };
    let Some(id) = participant::revoke(db, &args.nickname)? else {
        return Ok(Err("unknown_participant"));
    };
    lease::release_all(db, id)?;
    Ok(Ok(json!({"nickname": args.nickname, "revoked": true})))
}

pub fn set_campaign_state(db: &impl Db, arguments: Value) -> Result<Outcome> {
    #[derive(Deserialize)]
    struct Args {
        campaign: String,
        state: String,
    }
    let Ok(args) = serde_json::from_value::<Args>(arguments) else {
        return Ok(Err("invalid_arguments"));
    };
    if !["active", "paused", "closed"].contains(&args.state.as_str()) {
        return Ok(Err("invalid_state"));
    }
    if !campaign::set_state(db, &args.campaign, &args.state)? {
        return Ok(Err("unknown_campaign"));
    }
    Ok(Ok(json!({"campaign": args.campaign, "state": args.state})))
}

pub fn list_results(db: &impl Db, arguments: Value) -> Result<Outcome> {
    #[derive(Deserialize)]
    struct Args {
        campaign: String,
        verdict: Option<String>,
    }
    let Ok(args) = serde_json::from_value::<Args>(arguments) else {
        return Ok(Err("invalid_arguments"));
    };
    let Some(campaign_id) = campaign::id(db, &args.campaign)? else {
        return Ok(Err("unknown_campaign"));
    };
    let results = result::list(db, campaign_id, args.verdict.as_deref())?;
    Ok(Ok(json!({"campaign": args.campaign, "results": results})))
}

#[derive(Deserialize)]
struct ResultArgs {
    result_id: i64,
}

/// The stored journal, for verification outside the coordinator.
pub fn get_result(db: &impl Db, arguments: Value) -> Result<Outcome> {
    let Ok(args) = serde_json::from_value::<ResultArgs>(arguments) else {
        return Ok(Err("invalid_arguments"));
    };
    let Some(found) = result::find(db, args.result_id)? else {
        return Ok(Err("unknown_result"));
    };
    Ok(Ok(json!({
        "result_id": args.result_id, "shard": found.shard, "bytes": found.bytes,
        "sha256": found.sha256, "digest": found.digest, "complete": found.complete == 1,
        "verdict": found.verdict,
        "journal_gz_base64": result::load(db, args.result_id)?,
    })))
}

/// Settles a pending result: accepted counts toward the shard, rejected frees it.
/// In a campaign that requires the audit, accepting needs the audited journal's hash.
pub fn set_verdict(db: &impl Db, arguments: Value) -> Result<Outcome> {
    #[derive(Deserialize)]
    struct Args {
        result_id: i64,
        verdict: String,
        /// The file hash of the journal that passed the audit.
        audited_sha256: Option<String>,
    }
    let Ok(args) = serde_json::from_value::<Args>(arguments) else {
        return Ok(Err("invalid_arguments"));
    };
    if args.verdict != "accepted" && args.verdict != "rejected" {
        return Ok(Err("invalid_verdict"));
    }
    let Some(found) = result::find(db, args.result_id)? else {
        return Ok(Err("unknown_result"));
    };
    if found.verdict != "pending" {
        return Ok(Err("verdict_already_set"));
    }
    if args.verdict == "accepted" {
        if found.complete != 1 {
            return Ok(Err("result_incomplete"));
        }
        // The audit is done outside; naming the audited journal ties the verdict to it.
        match args.audited_sha256.as_deref() {
            None if found.audit_required == 1 => return Ok(Err("audit_required")),
            Some(audited) if audited != found.sha256 => return Ok(Err("audit_mismatch")),
            _ => {}
        }
        shard::accept(db, found.campaign_id, found.shard, 1)?;
    }
    result::set_verdict(db, args.result_id, &args.verdict)?;
    Ok(Ok(
        json!({"result_id": args.result_id, "verdict": args.verdict}),
    ))
}

/// Deletes a closed campaign with its shards, leases, results, checkpoints and journals.
pub fn delete_campaign(db: &impl Db, arguments: Value) -> Result<Outcome> {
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
    if found.state != "closed" {
        return Ok(Err("campaign_not_closed"));
    }
    result::delete_all(db, found.id)?;
    checkpoint::delete_all(db, found.id)?;
    lease::delete_all(db, found.id)?;
    shard::delete_all(db, found.id)?;
    campaign::delete(db, found.id)?;
    Ok(Ok(json!({"campaign": args.campaign, "deleted": true})))
}

/// Deletes a revoked participant that no remaining campaign refers to.
pub fn delete_participant(db: &impl Db, arguments: Value) -> Result<Outcome> {
    let Ok(args) = serde_json::from_value::<participant::New>(arguments) else {
        return Ok(Err("invalid_arguments"));
    };
    let Some(found) = participant::find(db, &args.nickname)? else {
        return Ok(Err("unknown_participant"));
    };
    if found.revoked != 1 {
        return Ok(Err("participant_not_revoked"));
    }
    if lease::count_of(db, found.id)? > 0 {
        return Ok(Err("participant_has_leases"));
    }
    participant::delete(db, found.id)?;
    Ok(Ok(json!({"nickname": args.nickname, "deleted": true})))
}
