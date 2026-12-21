//! Participant: a nickname and the hash of its bearer token.

use serde::Deserialize;
use worker::{Result, SqlStorage};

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

pub fn exists(sql: &SqlStorage, nickname: &str) -> Result<bool> {
    #[derive(Deserialize)]
    struct Row {
        n: u32,
    }
    let row: Row = sql
        .exec(
            "SELECT count(*) AS n FROM participant WHERE nickname = ?",
            vec![nickname.into()],
        )?
        .one()?;
    Ok(row.n > 0)
}

pub fn insert(sql: &SqlStorage, nickname: &str, token_sha256: &str, now: i64) -> Result<()> {
    sql.exec(
        "INSERT INTO participant (nickname, token_sha256, created_at) VALUES (?, ?, ?)",
        vec![nickname.into(), token_sha256.into(), now.into()],
    )?;
    Ok(())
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
