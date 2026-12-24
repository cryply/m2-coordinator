//! Participant tools: take a shard, keep it alive, give it back, hand in its journal.

use super::Outcome;
use crate::db::Db;
use crate::task::Task;
use crate::{checkpoint, lease, result, shard, token};
use base64::engine::general_purpose::STANDARD;
use base64::Engine;
use serde::Deserialize;
use serde_json::{json, Value};
use worker::Result;

/// Kaggle allows five CPU sessions per account.
const MAX_HELD: u32 = 5;

/// Longest runner label.
const MAX_RUNNER: usize = 64;

#[derive(Deserialize)]
struct LeaseArgs {
    lease_id: i64,
}

/// Hands out a shard. A shared participant stands for many independent runs: it has
/// no five-lease cap and may hold one shard twice when the shard is wanted twice.
/// If the shard was started before, the answer describes the checkpoint to resume from.
pub fn get_task(
    db: &impl Db,
    participant_id: i64,
    shared: bool,
    arguments: Value,
    now: i64,
) -> Result<Outcome> {
    #[derive(Default, Deserialize)]
    struct Args {
        campaign: Option<String>,
        /// Free-form label of the run; the only way to tell runs behind one token apart.
        #[serde(default)]
        runner: String,
    }
    let args = if arguments.is_null() {
        Args::default()
    } else if let Ok(args) = serde_json::from_value(arguments) {
        args
    } else {
        return Ok(Err("invalid_arguments"));
    };
    if args.runner.chars().count() > MAX_RUNNER || args.runner.chars().any(char::is_control) {
        return Ok(Err("invalid_runner"));
    }
    lease::sweep(db, now)?;
    if !shared && lease::held_count(db, participant_id)? >= MAX_HELD {
        return Ok(Err("too_many_active"));
    }
    let not_for = (!shared).then_some(participant_id);
    let Some(task) = Task::next(db, args.campaign.as_deref(), not_for)? else {
        return Ok(Err("nothing_to_do"));
    };
    // The pool rule already keeps live leases at two per shard; this is the stated cap.
    if shared && lease::held_in(db, participant_id, task.campaign_id)? >= 2 * task.shards {
        return Ok(Err("too_many_active"));
    }
    let expires_at = now + task.lease_seconds;
    let lease_id = lease::insert(
        db,
        task.campaign_id,
        task.shard,
        participant_id,
        &args.runner,
        now,
        expires_at,
    )?;
    Ok(Ok(json!({
        "lease_id": lease_id, "campaign": task.campaign, "size": task.size,
        "classes": task.classes, "budget": task.budget, "shards": task.shards,
        "shard": task.shard, "plan": task.plan, "notebook": task.notebook,
        "notebook_version": task.notebook_version, "expires_at": expires_at,
        "checkpoint": checkpoint::latest(db, task.campaign_id, task.shard)?,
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

/// The partial journal a held lease resumes from, with its file hash.
pub fn get_checkpoint(
    db: &impl Db,
    participant_id: i64,
    arguments: Value,
    now: i64,
) -> Result<Outcome> {
    let (id, found) = match held(db, participant_id, arguments, now)? {
        Ok(pair) => pair,
        Err(code) => return Ok(Err(code)),
    };
    let Some(stored) = checkpoint::latest(db, found.campaign_id, found.shard)? else {
        return Ok(Err("no_checkpoint"));
    };
    Ok(Ok(json!({
        "lease_id": id, "shard": found.shard, "bytes": stored.bytes,
        "sha256": stored.sha256, "assigned": stored.assigned,
        "received_at": stored.received_at,
        "journal_gz_base64": checkpoint::load(db, stored.id)?,
    })))
}

/// Stores a journal for a held or expired lease. A partial one becomes the shard's
/// checkpoint and leaves the lease as it is; only a complete one is a result. Equal digests for the same shard from
/// two participants, or from two leases of a shared participant, are accepted at once;
/// the journal bytes may differ.
pub fn submit_result(
    db: &impl Db,
    participant_id: i64,
    shared: bool,
    arguments: Value,
    now: i64,
) -> Result<Outcome> {
    #[derive(Deserialize)]
    struct Args {
        lease_id: i64,
        #[serde(alias = "plan_sha256")]
        plan: String,
        complete: bool,
        assigned: String,
        digest: Option<String>,
        journal_gz_base64: String,
    }
    let Ok(args) = serde_json::from_value::<Args>(arguments) else {
        return Ok(Err("invalid_arguments"));
    };
    lease::sweep(db, now)?;
    let Some(found) = lease::find(db, args.lease_id, participant_id)? else {
        return Ok(Err("not_your_lease"));
    };
    if found.state != "held" && found.state != "expired" {
        return Ok(Err("lease_closed"));
    }
    if args.plan != found.plan {
        return Ok(Err("plan_mismatch"));
    }
    let digits = args.assigned.chars().all(|c| c.is_ascii_digit());
    if !digits || !(1..=40).contains(&args.assigned.len()) {
        return Ok(Err("invalid_assigned"));
    }
    // The digest is the participant's claim about the journal's sums; the operator
    // recomputes it from the journal. A complete result must carry one.
    let digest = args.digest.unwrap_or_default();
    let hex = digest.len() == 64 && digest.chars().all(|c| matches!(c, '0'..='9' | 'a'..='f'));
    if !hex && (args.complete || !digest.is_empty()) {
        return Ok(Err("invalid_digest"));
    }
    // Cheap refusal before decoding; the exact size is checked after.
    if args.journal_gz_base64.len() > result::MAX_BYTES.div_ceil(3) * 4 {
        return Ok(Err("too_large"));
    }
    let Ok(journal) = STANDARD.decode(&args.journal_gz_base64) else {
        return Ok(Err("invalid_base64"));
    };
    if journal.len() > result::MAX_BYTES {
        return Ok(Err("too_large"));
    }
    if !journal.starts_with(&[0x1f, 0x8b]) {
        return Ok(Err("not_gzip"));
    }
    let sha256 = token::sha256_hex(&journal);
    if !args.complete {
        // A checkpoint may only move the shard forward, whoever sends it.
        let stored = checkpoint::latest(db, found.campaign_id, found.shard)?;
        if stored.is_some_and(|stored| checkpoint::behind(&args.assigned, &stored.assigned)) {
            return Ok(Err("checkpoint_behind"));
        }
        checkpoint::store(
            db,
            &checkpoint::New {
                campaign_id: found.campaign_id,
                shard: found.shard,
                lease_id: args.lease_id,
                received_at: now,
                bytes: journal.len(),
                sha256: &sha256,
                assigned: &args.assigned,
            },
            &args.journal_gz_base64,
        )?;
        return Ok(Ok(json!({
            "checkpoint": true, "sha256": sha256, "bytes": journal.len(),
            "assigned": args.assigned,
        })));
    }
    let result_id = result::insert(
        db,
        &result::New {
            lease_id: args.lease_id,
            received_at: now,
            bytes: journal.len(),
            sha256: &sha256,
            digest: &digest,
            complete: args.complete,
            assigned: &args.assigned,
        },
    )?;
    result::store(db, result_id, &args.journal_gz_base64)?;
    lease::set_state(db, args.lease_id, "submitted")?;
    // Whoever computes this shard again, after a rejection or as the second copy,
    // starts from nothing and not from this journal's past.
    checkpoint::delete(db, found.campaign_id, found.shard)?;

    // Where the audit is required, equal digests prove too little to accept anything.
    let twins = if args.complete && found.audit_required == 0 {
        result::twins(
            db,
            result_id,
            found.campaign_id,
            found.shard,
            &digest,
            participant_id,
            shared,
        )?
    } else {
        Vec::new()
    };
    let verdict = if twins.is_empty() {
        "pending"
    } else {
        result::set_verdict(db, result_id, "accepted")?;
        let mut newly_accepted = 1;
        for twin in twins.iter().filter(|twin| twin.verdict == "pending") {
            result::set_verdict(db, twin.id, "accepted")?;
            newly_accepted += 1;
        }
        shard::accept(db, found.campaign_id, found.shard, newly_accepted)?;
        "accepted"
    };
    Ok(Ok(
        json!({"result_id": result_id, "sha256": sha256, "digest": digest, "verdict": verdict}),
    ))
}
