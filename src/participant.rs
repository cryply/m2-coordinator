//! Participant: a nickname and the hash of its bearer token.

use crate::db::Db;
use serde::Deserialize;
use worker::Result;

#[derive(Deserialize)]
pub struct New {
    pub nickname: String,
}

impl New {
    /// 1 to 32 characters of [A-Za-z0-9_-].
    pub fn is_valid(&self) -> bool {
        let n = &self.nickname;
        (1..=32).contains(&n.len())
            && n.chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
    }
}

#[derive(Deserialize)]
struct Id {
    id: i64,
}

pub fn exists(db: &impl Db, nickname: &str) -> Result<bool> {
    let found: Option<Id> = db.first(
        "SELECT id FROM participant WHERE nickname = ?",
        vec![nickname.into()],
    )?;
    Ok(found.is_some())
}

pub fn insert(db: &impl Db, nickname: &str, token_sha256: &str, now: i64) -> Result<()> {
    db.run(
        "INSERT INTO participant (nickname, token_sha256, created_at) VALUES (?, ?, ?)",
        vec![nickname.into(), token_sha256.into(), now.into()],
    )
}

/// Revokes a participant's token and returns the participant id, if the nickname exists.
pub fn revoke(db: &impl Db, nickname: &str) -> Result<Option<i64>> {
    let found: Option<Id> = db.first(
        "UPDATE participant SET revoked = 1 WHERE nickname = ? RETURNING id",
        vec![nickname.into()],
    )?;
    Ok(found.map(|row| row.id))
}

#[derive(Deserialize)]
pub struct Found {
    pub id: i64,
    pub revoked: u8,
}

pub fn find(db: &impl Db, nickname: &str) -> Result<Option<Found>> {
    db.first(
        "SELECT id, revoked FROM participant WHERE nickname = ?",
        vec![nickname.into()],
    )
}

pub fn delete(db: &impl Db, id: i64) -> Result<()> {
    db.run("DELETE FROM participant WHERE id = ?", vec![id.into()])
}

/// The participant that owns this token hash, unless revoked.
pub fn id_by_token(db: &impl Db, token_sha256: &str) -> Result<Option<i64>> {
    let found: Option<Id> = db.first(
        "SELECT id FROM participant WHERE token_sha256 = ? AND revoked = 0",
        vec![token_sha256.into()],
    )?;
    Ok(found.map(|row| row.id))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn valid(nickname: &str) -> bool {
        New {
            nickname: nickname.into(),
        }
        .is_valid()
    }

    #[test]
    fn nickname_rules() {
        assert!(valid("agent_7-b"));
        assert!(!valid(""));
        assert!(!valid("has space"));
        assert!(!valid(&"x".repeat(33)));
    }
}
