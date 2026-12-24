//! Campaign: one cell of the table, split into shards.

use crate::db::Db;
use serde::Deserialize;
use worker::Result;

fn default_lease_seconds() -> u32 {
    50400
}

fn default_duplicate_every() -> u32 {
    10
}

#[derive(Deserialize)]
pub struct New {
    pub name: String,
    pub size: u32,
    #[serde(default)]
    pub classes: String,
    pub budget: u32,
    pub shards: u32,
    /// The plan id printed by the campaign code's audit.
    #[serde(alias = "plan_sha256")]
    pub plan: String,
    pub notebook: String,
    pub notebook_version: u32,
    #[serde(default = "default_lease_seconds")]
    pub lease_seconds: u32,
    #[serde(default = "default_duplicate_every")]
    pub duplicate_every: u32,
    /// Accept results only after the campaign code's audit, never by equal digests alone.
    #[serde(default)]
    pub audit_required: bool,
    /// Shards that are complete from the start and are never handed out.
    #[serde(default)]
    pub closed: Vec<u32>,
}

impl New {
    /// The error code for the first field that breaks a rule, if any.
    pub fn invalid(&self) -> Option<&'static str> {
        let name_ok = (1..=64).contains(&self.name.len())
            && self
                .name
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-');
        let classes_ok = self.classes.is_empty()
            || self
                .classes
                .split(',')
                .all(|c| !c.is_empty() && c.len() <= 3 && c.chars().all(|d| d.is_ascii_digit()));
        let plan_ok = self.plan.len() == 64
            && self
                .plan
                .chars()
                .all(|c| matches!(c, '0'..='9' | 'a'..='f'));
        let mut closed = self.closed.clone();
        closed.sort_unstable();
        closed.dedup();
        let closed_ok = closed.len() == self.closed.len()
            && closed.last().is_none_or(|last| *last < self.shards);
        let checks = [
            ("invalid_name", name_ok),
            ("invalid_size", [7, 9, 11, 13, 15, 17].contains(&self.size)),
            ("invalid_classes", classes_ok),
            ("invalid_shards", (1..=256).contains(&self.shards)),
            ("invalid_plan", plan_ok),
            (
                "notebook",
                (3..=200).contains(&self.notebook.len()) && self.notebook.contains('/'),
            ),
            (
                "invalid_lease_seconds",
                (60..=86400).contains(&self.lease_seconds),
            ),
            ("invalid_closed", closed_ok),
        ];
        checks.iter().find(|(_, ok)| !ok).map(|(field, _)| *field)
    }
}

#[derive(Deserialize)]
struct Id {
    id: i64,
}

pub fn id(db: &impl Db, name: &str) -> Result<Option<i64>> {
    let found: Option<Id> =
        db.first("SELECT id FROM campaign WHERE name = ?", vec![name.into()])?;
    Ok(found.map(|row| row.id))
}

#[derive(Deserialize)]
pub struct Listed {
    pub id: i64,
    pub name: String,
    pub state: String,
    pub audit_required: u8,
}

pub fn find(db: &impl Db, name: &str) -> Result<Option<Listed>> {
    db.first(
        "SELECT id, name, state, audit_required FROM campaign WHERE name = ?",
        vec![name.into()],
    )
}

pub fn delete(db: &impl Db, id: i64) -> Result<()> {
    db.run("DELETE FROM campaign WHERE id = ?", vec![id.into()])
}

/// Campaigns that are not closed, oldest first.
pub fn open(db: &impl Db) -> Result<Vec<Listed>> {
    db.rows(
        "SELECT id, name, state, audit_required FROM campaign
         WHERE state != 'closed' ORDER BY id",
        vec![],
    )
}

/// Sets the state of a campaign; false if there is no such campaign.
pub fn set_state(db: &impl Db, name: &str, state: &str) -> Result<bool> {
    let found: Option<Id> = db.first(
        "UPDATE campaign SET state = ? WHERE name = ? RETURNING id",
        vec![state.into(), name.into()],
    )?;
    Ok(found.is_some())
}

/// Inserts the campaign row and returns its id.
pub fn insert(db: &impl Db, new: &New, now: i64) -> Result<i64> {
    let row: Option<Id> = db.first(
        "INSERT INTO campaign (name, size, classes, budget, shards, plan, notebook,
            notebook_version, lease_seconds, duplicate_every, audit_required, created_at)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) RETURNING id",
        vec![
            new.name.as_str().into(),
            i64::from(new.size).into(),
            new.classes.as_str().into(),
            i64::from(new.budget).into(),
            i64::from(new.shards).into(),
            new.plan.as_str().into(),
            new.notebook.as_str().into(),
            i64::from(new.notebook_version).into(),
            i64::from(new.lease_seconds).into(),
            i64::from(new.duplicate_every).into(),
            i64::from(new.audit_required).into(),
            now.into(),
        ],
    )?;
    row.map(|row| row.id)
        .ok_or_else(|| "insert returned no id".into())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> New {
        serde_json::from_value(serde_json::json!({
            "name": "n17-r1-b151", "size": 17, "budget": 151, "shards": 256,
            "plan_sha256": "a".repeat(64),
            "notebook": "owner/rapaport-coset-worker", "notebook_version": 3
        }))
        .unwrap()
    }

    #[test]
    fn sample_is_valid_with_defaults() {
        let c = sample();
        assert_eq!(c.invalid(), None);
        assert_eq!((c.lease_seconds, c.duplicate_every), (50400, 10));
        assert_eq!(c.classes, "");
    }

    #[test]
    fn reports_first_bad_field() {
        let mut c = sample();
        c.shards = 257;
        assert_eq!(c.invalid(), Some("invalid_shards"));
        c = sample();
        c.size = 16;
        assert_eq!(c.invalid(), Some("invalid_size"));
        c = sample();
        c.classes = "13,14,,16".into();
        assert_eq!(c.invalid(), Some("invalid_classes"));
        c.classes = "13,14,15,16".into();
        assert_eq!(c.invalid(), None);
        c.plan = "A".repeat(64);
        assert_eq!(c.invalid(), Some("invalid_plan"));
        c = sample();
        c.closed = vec![1, 5, 255];
        assert_eq!(c.invalid(), None);
        c.closed = vec![1, 256];
        assert_eq!(c.invalid(), Some("invalid_closed"));
        c.closed = vec![5, 1, 5];
        assert_eq!(c.invalid(), Some("invalid_closed"));
    }
}
