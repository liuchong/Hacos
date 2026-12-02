use std::sync::Arc;

use serde::{Deserialize, Serialize};
use sqlx::{AnyPool, Row};
use thiserror::Error;

use crate::{PeerIdentity, PeerKeyring};

#[derive(Debug, Error)]
pub enum DecisionError {
    #[error("peer is outside the authorized public decision scope")]
    Denied,
    #[error("invalid federation proposal")]
    Invalid,
    #[error("the recorded proposal or vote differs from the submitted one")]
    Conflict,
    #[error("could not read or update the federation decision store")]
    Storage(#[from] sqlx::Error),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Verdict {
    Pending,
    Approve,
    Reject,
}

impl Verdict {
    fn ballot(self) -> Result<&'static str, DecisionError> {
        match self {
            Self::Approve => Ok("approve"),
            Self::Reject => Ok("reject"),
            Self::Pending => Err(DecisionError::Invalid),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DecisionVote {
    pub proposal_id: String,
    pub public_chat: String,
    pub subject: String,
    pub verdict: Verdict,
    pub rationale: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Decision {
    pub proposal_id: String,
    pub public_chat: String,
    pub subject: String,
    pub approvals: usize,
    pub rejections: usize,
    pub verdict: Verdict,
}

pub struct DecisionAggregator {
    pool: AnyPool,
    quorum: usize,
    registry: Arc<PeerKeyring>,
}

impl DecisionAggregator {
    pub async fn new(
        pool: AnyPool,
        registry: Arc<PeerKeyring>,
        quorum: usize,
    ) -> Result<Self, DecisionError> {
        let voters = registry.voting_peer_count();
        if voters == 0 || voters > 128 || quorum <= voters / 2 || quorum > voters {
            return Err(DecisionError::Invalid);
        }
        let mut tx = pool.begin().await?;
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS federation_proposal (
            id TEXT PRIMARY KEY, public_chat TEXT NOT NULL, subject TEXT NOT NULL
        )",
        )
        .execute(&mut *tx)
        .await?;
        sqlx::query("CREATE TABLE IF NOT EXISTS federation_vote (
            proposal_id TEXT NOT NULL REFERENCES federation_proposal(id),
            peer_id TEXT NOT NULL, verdict TEXT NOT NULL, rationale TEXT NOT NULL, PRIMARY KEY (proposal_id, peer_id)
        )").execute(&mut *tx).await?;
        tx.commit().await?;
        Ok(Self {
            pool,
            quorum,
            registry,
        })
    }

    pub async fn record(
        &self,
        peer: &PeerIdentity,
        vote: DecisionVote,
    ) -> Result<Decision, DecisionError> {
        if !self.registry.allows_chat(peer, &vote.public_chat, true) {
            return Err(DecisionError::Denied);
        }
        if !valid_id(&vote.proposal_id)
            || vote.subject.trim().is_empty()
            || vote.subject.len() > 1024
            || vote.rationale.len() > 4096
        {
            return Err(DecisionError::Invalid);
        }
        let ballot = vote.verdict.ballot()?;
        let mut tx = self.pool.begin().await?;
        sqlx::query("INSERT INTO federation_proposal(id, public_chat, subject) VALUES($1,$2,$3) ON CONFLICT(id) DO NOTHING")
            .bind(&vote.proposal_id).bind(&vote.public_chat).bind(&vote.subject).execute(&mut *tx).await?;
        let prior: (String, String) =
            sqlx::query_as("SELECT public_chat, subject FROM federation_proposal WHERE id=$1")
                .bind(&vote.proposal_id)
                .fetch_one(&mut *tx)
                .await?;
        if prior != (vote.public_chat, vote.subject) {
            return Err(DecisionError::Conflict);
        }
        let inserted = sqlx::query(
            "INSERT INTO federation_vote(proposal_id, peer_id, verdict, rationale)
            VALUES($1,$2,$3,$4) ON CONFLICT(proposal_id, peer_id) DO NOTHING",
        )
        .bind(&vote.proposal_id)
        .bind(&peer.id)
        .bind(ballot)
        .bind(&vote.rationale)
        .execute(&mut *tx)
        .await?;
        if inserted.rows_affected() == 0 {
            let existing: (String, String) = sqlx::query_as("SELECT verdict, rationale FROM federation_vote WHERE proposal_id=$1 AND peer_id=$2")
                .bind(&vote.proposal_id).bind(&peer.id).fetch_one(&mut *tx).await?;
            if existing.0 != ballot || existing.1 != vote.rationale {
                return Err(DecisionError::Conflict);
            }
        }
        tx.commit().await?;
        self.get(peer, &vote.proposal_id)
            .await?
            .ok_or(DecisionError::Conflict)
    }

    pub async fn get(
        &self,
        peer: &PeerIdentity,
        id: &str,
    ) -> Result<Option<Decision>, DecisionError> {
        if !valid_id(id) {
            return Err(DecisionError::Invalid);
        }
        let row = sqlx::query("SELECT public_chat, subject FROM federation_proposal WHERE id=$1")
            .bind(id)
            .fetch_optional(&self.pool)
            .await?;
        let Some(row) = row else {
            return Ok(None);
        };
        let public_chat: String = row.try_get("public_chat")?;
        if !self.registry.allows_chat(peer, &public_chat, false) {
            return Err(DecisionError::Denied);
        }
        let subject = row.try_get("subject")?;
        let ballots: Vec<String> = sqlx::query_scalar(
            "SELECT verdict FROM federation_vote WHERE proposal_id=$1 ORDER BY peer_id",
        )
        .bind(id)
        .fetch_all(&self.pool)
        .await?;
        let approvals = ballots.iter().filter(|ballot| *ballot == "approve").count();
        let rejections = ballots.iter().filter(|ballot| *ballot == "reject").count();
        let verdict = if rejections >= self.quorum {
            Verdict::Reject
        } else if approvals >= self.quorum {
            Verdict::Approve
        } else {
            Verdict::Pending
        };
        Ok(Some(Decision {
            proposal_id: id.to_owned(),
            public_chat,
            subject,
            approvals,
            rejections,
            verdict,
        }))
    }
}

fn valid_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 128
        && id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
}
