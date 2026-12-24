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
    pub plan: String,
    pub notebook: String,
    pub notebook_version: u32,
    pub lease_seconds: i64,
}

/// A shard still short of results (accepted, being computed, or awaiting a verdict);
/// fewest live leases first, then shards with a checkpoint, so that started work is
/// finished before new work is begun; remaining ties at random.
const SHORT: &str = "
SELECT c.id AS campaign_id, c.name AS campaign, c.size AS size, c.classes AS classes,
       c.budget AS budget, c.shards AS shards, s.shard AS shard,
       c.plan AS plan, c.notebook AS notebook,
       c.notebook_version AS notebook_version, c.lease_seconds AS lease_seconds
FROM shard s JOIN campaign c ON c.id = s.campaign_id
WHERE c.state = 'active' AND (? IS NULL OR c.name = ?) AND s.closed = 0
  AND s.accepted
      + (SELECT count(*) FROM lease l
         WHERE l.campaign_id = s.campaign_id AND l.shard = s.shard AND l.state = 'held')
      + (SELECT count(*) FROM lease l JOIN result r ON r.lease_id = l.id
         WHERE l.campaign_id = s.campaign_id AND l.shard = s.shard
           AND r.complete = 1 AND r.verdict = 'pending')
      < s.wanted";

/// And one this participant neither holds nor has submitted.
const NOT_OWN: &str = "
  AND NOT EXISTS (SELECT 1 FROM lease m
                  WHERE m.campaign_id = s.campaign_id AND m.shard = s.shard
                    AND m.participant_id = ? AND m.state IN ('held', 'submitted'))";

const ORDER: &str = "
ORDER BY (SELECT count(*) FROM lease l
          WHERE l.campaign_id = s.campaign_id AND l.shard = s.shard AND l.state = 'held'),
         NOT EXISTS (SELECT 1 FROM checkpoint k
                     WHERE k.campaign_id = s.campaign_id AND k.shard = s.shard AND k.ready = 1),
         random()
LIMIT 1";

impl Task {
    /// `not_for` names a participant whose own shards are left out. A shared
    /// participant passes `None`: its runs are independent, so one of them may
    /// take a shard another already holds, as long as the shard is short.
    pub fn next(
        db: &impl Db,
        campaign: Option<&str>,
        not_for: Option<i64>,
    ) -> Result<Option<Self>> {
        let name: Arg = campaign.into();
        let mut args = vec![name.clone(), name];
        let own = match not_for {
            Some(participant_id) => {
                args.push(participant_id.into());
                NOT_OWN
            }
            None => "",
        };
        db.first(&format!("{SHORT}{own}{ORDER}"), args)
    }
}
