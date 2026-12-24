//! Shards of a campaign, numbered from 0.

use crate::db::Db;
use worker::Result;

/// Picks `shards / every` distinct shard numbers at random; `every == 0` picks none.
pub fn duplicates(shards: u32, every: u32, mut random: impl FnMut() -> u32) -> Vec<u32> {
    if every == 0 {
        return Vec::new();
    }
    let mut all: Vec<u32> = (0..shards).collect();
    let count = (shards / every) as usize;
    for i in 0..count {
        let j = i + (random() as usize) % (all.len() - i);
        all.swap(i, j);
    }
    all.truncate(count);
    all.sort_unstable();
    all
}

/// Creates the shard rows of a campaign; `twice` lists the shards wanted two times,
/// `closed` those that are complete from the start.
pub fn create(
    db: &impl Db,
    campaign_id: i64,
    shards: u32,
    twice: &[u32],
    closed: &[u32],
) -> Result<()> {
    db.run(
        "INSERT INTO shard (campaign_id, shard)
         WITH RECURSIVE n(i) AS (SELECT 0 UNION ALL SELECT i + 1 FROM n WHERE i + 1 < ?)
         SELECT ?, i FROM n",
        vec![i64::from(shards).into(), campaign_id.into()],
    )?;
    mark(db, campaign_id, "wanted = 2", twice)?;
    mark(db, campaign_id, "closed = 1", closed)
}

/// Applies `change` to the listed shards of a campaign.
fn mark(db: &impl Db, campaign_id: i64, change: &str, shards: &[u32]) -> Result<()> {
    if shards.is_empty() {
        return Ok(());
    }
    // Plain numbers; inlined because a query takes at most 100 bindings.
    let list: Vec<String> = shards.iter().map(u32::to_string).collect();
    db.run(
        &format!(
            "UPDATE shard SET {change} WHERE campaign_id = ? AND shard IN ({})",
            list.join(",")
        ),
        vec![campaign_id.into()],
    )
}

pub fn delete_all(db: &impl Db, campaign_id: i64) -> Result<()> {
    db.run(
        "DELETE FROM shard WHERE campaign_id = ?",
        vec![campaign_id.into()],
    )
}

/// Counts `by` more accepted results for a shard.
pub fn accept(db: &impl Db, campaign_id: i64, shard: u32, by: u32) -> Result<()> {
    db.run(
        "UPDATE shard SET accepted = accepted + ? WHERE campaign_id = ? AND shard = ?",
        vec![
            i64::from(by).into(),
            campaign_id.into(),
            i64::from(shard).into(),
        ],
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn picks_distinct_in_range() {
        let mut seed = 12345u32;
        let picked = duplicates(256, 10, || {
            seed = seed.wrapping_mul(1664525).wrapping_add(1013904223);
            seed >> 8
        });
        assert_eq!(picked.len(), 25);
        assert!(picked.windows(2).all(|w| w[0] < w[1]));
        assert!(picked.iter().all(|s| *s < 256));
    }

    #[test]
    fn edge_cases() {
        assert!(duplicates(256, 0, || 0).is_empty());
        assert!(duplicates(5, 10, || 0).is_empty());
        assert_eq!(duplicates(4, 1, || 0), vec![0, 1, 2, 3]);
    }
}
