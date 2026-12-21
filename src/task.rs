//! View: the next shard a participant may take, with what is needed to run it.

use crate::db::{Arg, Db};
use serde::Deserialize;
use worker::Result;

#[derive(Deserialize)]
pub struct Task {
    pub campaign_id: i64,
    pub campaign: String,
    pub size: u32,
    pub classes: String,
    pub budget: u32,
    pub shards: u32,
    pub shard: u32,
    pub plan_sha256: String,
    pub notebook: String,
    pub notebook_version: u32,
    pub lease_seconds: i64,
}

/// A shard still short of results (accepted, being computed, or awaiting a verdict),
/// that the participant neither holds nor has submitted; fewest live leases first,
/// ties at random.
const NEXT: &str = "
SELECT c.id AS campaign_id, c.name AS campaign, c.size AS size, c.classes AS classes,
       c.budget AS budget, c.shards AS shards, s.shard AS shard,
       c.plan_sha256 AS plan_sha256, c.notebook AS notebook,
       c.notebook_version AS notebook_version, c.lease_seconds AS lease_seconds
FROM shard s JOIN campaign c ON c.id = s.campaign_id
WHERE c.state = 'active' AND (? IS NULL OR c.name = ?)
  AND s.accepted
      + (SELECT count(*) FROM lease l
         WHERE l.campaign_id = s.campaign_id AND l.shard = s.shard AND l.state = 'held')
      + (SELECT count(*) FROM lease l JOIN result r ON r.lease_id = l.id
         WHERE l.campaign_id = s.campaign_id AND l.shard = s.shard
           AND r.complete = 1 AND r.verdict = 'pending')
      < s.wanted
  AND NOT EXISTS (SELECT 1 FROM lease m
                  WHERE m.campaign_id = s.campaign_id AND m.shard = s.shard
                    AND m.participant_id = ? AND m.state IN ('held', 'submitted'))
ORDER BY (SELECT count(*) FROM lease l
          WHERE l.campaign_id = s.campaign_id AND l.shard = s.shard AND l.state = 'held'),
         random()
LIMIT 1";

impl Task {
    pub fn next(db: &impl Db, campaign: Option<&str>, participant_id: i64) -> Result<Option<Self>> {
        let name: Arg = campaign.into();
        db.first(NEXT, vec![name.clone(), name, participant_id.into()])
    }
}
