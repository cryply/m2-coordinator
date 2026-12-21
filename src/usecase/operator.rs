//! Operator tools.

use super::Outcome;
use crate::db::Db;
use crate::{campaign, participant, shard, token};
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
    participant::insert(db, &new.nickname, &token.sha256(), now)?;
    Ok(Ok(
        json!({"nickname": new.nickname, "token": token.as_str()}),
    ))
}

/// Creates a campaign with its shard rows; some shards are wanted twice.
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
    let twice = shard::duplicates(new.shards, new.duplicate_every, || {
        let mut bytes = [0u8; 4];
        if let Err(e) = getrandom::getrandom(&mut bytes) {
            failed = Some(e);
        }
        u32::from_le_bytes(bytes)
    });
    if let Some(e) = failed {
        return Err(Error::RustError(e.to_string()));
    }
    let id = campaign::insert(db, &new, now)?;
    shard::create(db, id, new.shards, &twice)?;
    Ok(Ok(json!({
        "campaign": new.name, "shards": new.shards, "wanted_twice": twice.len()
    })))
}
