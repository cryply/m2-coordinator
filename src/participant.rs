//! Participant: a nickname and the hash of its bearer token.

use crate::db::Db;
use serde::Deserialize;
use worker::Result;

#[derive(Deserialize)]
pub struct New {
    pub nickname: String,
    /// One token for many independent runs, as in a notebook shared with a group.
    #[serde(default)]
    pub shared: bool,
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

pub fn insert(db: &impl Db, new: &New, token_sha256: &str, now: i64) -> Result<()> {
    db.run(
        "INSERT INTO participant (nickname, token_sha256, shared, created_at)
         VALUES (?, ?, ?, ?)",
        vec![
            new.nickname.as_str().into(),
            token_sha256.into(),
            i64::from(new.shared).into(),
            now.into(),
        ],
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

/// The id and the shared flag of the participant that owns this token hash,
/// unless revoked.
pub fn by_token(db: &impl Db, token_sha256: &str) -> Result<Option<(i64, bool)>> {
    #[derive(Deserialize)]
    struct Row {
        id: i64,
        shared: u8,
    }
    let found: Option<Row> = db.first(
        "SELECT id, shared FROM participant WHERE token_sha256 = ? AND revoked = 0",
        vec![token_sha256.into()],
    )?;
    Ok(found.map(|row| (row.id, row.shared == 1)))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn valid(nickname: &str) -> bool {
        New {
            nickname: nickname.into(),
            shared: false,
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
