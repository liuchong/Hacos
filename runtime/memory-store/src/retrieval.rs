use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use sqlx::Row;

use crate::{ChatScope, Dialect, MemoryError, MemoryStore, scope_storage_key};

const RRF_CONSTANT: f64 = 60.0;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Hit {
    pub id: String,
    pub key: String,
    pub body: String,
    pub score: f64,
}

pub struct HybridSearch<'a>(pub &'a MemoryStore);

pub(crate) fn valid_vector(vector: &[f32]) -> bool {
    !vector.is_empty()
        && vector.len() <= 8192
        && vector.iter().all(|value| value.is_finite())
        && vector.iter().any(|value| *value != 0.0)
}

fn cosine(left: &[f32], right: &[f32]) -> Option<f64> {
    if left.len() != right.len() || !valid_vector(left) {
        return None;
    }
    let (xy, xx, yy) =
        left.iter()
            .zip(right)
            .fold((0.0f64, 0.0f64, 0.0f64), |(xy, xx, yy), (&x, &y)| {
                let x = f64::from(x);
                let y = f64::from(y);
                (xy + x * y, xx + x * x, yy + y * y)
            });
    Some(xy / (xx * yy).sqrt())
}

impl HybridSearch<'_> {
    pub async fn search(
        &self,
        scope: &ChatScope,
        keyword: &str,
        embedding: &[f32],
        limit: usize,
    ) -> Result<Vec<Hit>, MemoryError> {
        if !(1..=100).contains(&limit) || !valid_vector(embedding) || keyword.len() > 4096 {
            return Err(MemoryError::Invalid);
        }
        let scoped = scope_storage_key(scope)?;
        let candidate_limit = (limit * 4) as i64;
        let keywords = self.lexical(&scoped, keyword, candidate_limit).await?;
        let neighbors = self.vector(&scoped, embedding, candidate_limit).await?;
        let mut scores = BTreeMap::new();
        for ranking in [keywords, neighbors] {
            for (rank, id) in ranking.into_iter().enumerate() {
                *scores.entry(id).or_insert(0.0) += 1.0 / (RRF_CONSTANT + rank as f64 + 1.0);
            }
        }
        let mut scores: Vec<_> = scores.into_iter().collect();
        scores.sort_by(|(a, x), (b, y)| f64::total_cmp(y, x).then_with(|| a.cmp(b)));
        let mut hits = Vec::with_capacity(limit);
        for (id, score) in scores.into_iter().take(limit) {
            let row = sqlx::query(
                "SELECT obs_key, body FROM memory_observation WHERE scope=$1 AND id=$2",
            )
            .bind(&scoped)
            .bind(&id)
            .fetch_one(&self.0.pool)
            .await?;
            hits.push(Hit {
                id,
                key: row.try_get("obs_key")?,
                body: row.try_get("body")?,
                score,
            });
        }
        Ok(hits)
    }

    async fn lexical(
        &self,
        scoped: &str,
        keyword: &str,
        limit: i64,
    ) -> Result<Vec<String>, MemoryError> {
        let terms: Vec<_> = keyword
            .split(|ch: char| !ch.is_alphanumeric())
            .filter(|term| !term.is_empty())
            .take(32)
            .collect();
        if terms.is_empty() {
            return Ok(Vec::new());
        }
        if matches!(self.0.dialect, Dialect::Postgres) {
            return Ok(sqlx::query_scalar(
                "SELECT id FROM memory_observation WHERE scope=$1 AND to_tsvector('simple', body) @@ to_tsquery('simple', $2)
                 ORDER BY ts_rank(to_tsvector('simple', body), to_tsquery('simple', $2)) DESC, id LIMIT $3"
            ).bind(scoped).bind(terms.join(" | ")).bind(limit).fetch_all(&self.0.pool).await?);
        }

        // BM25 corpus statistics must never depend on documents from another chat.
        let mut tx = self.0.pool.begin().await?;
        sqlx::query("CREATE VIRTUAL TABLE IF NOT EXISTS temp.memory_fts_scope USING fts5(id UNINDEXED, body)")
            .execute(&mut *tx).await?;
        sqlx::query("INSERT INTO temp.memory_fts_scope(id,body)
             SELECT id,body FROM memory_observation WHERE scope=$1 ORDER BY observed_at DESC,id LIMIT 20000")
            .bind(scoped).execute(&mut *tx).await?;
        let match_query = terms
            .iter()
            .map(|term| format!("\"{term}\""))
            .collect::<Vec<_>>()
            .join(" OR ");
        let ranked = sqlx::query_scalar(
            "SELECT id FROM temp.memory_fts_scope WHERE memory_fts_scope MATCH $1
             ORDER BY bm25(memory_fts_scope), id LIMIT $2",
        )
        .bind(match_query)
        .bind(limit)
        .fetch_all(&mut *tx)
        .await?;
        sqlx::query("DELETE FROM temp.memory_fts_scope")
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(ranked)
    }

    async fn vector(
        &self,
        scoped: &str,
        embedding: &[f32],
        limit: i64,
    ) -> Result<Vec<String>, MemoryError> {
        let json_vector = serde_json::to_string(embedding)?;
        if let Some(sqlite) = &self.0.vector_sqlite {
            return Ok(sqlx::query_scalar("SELECT id FROM memory_observation WHERE scope=$1 AND json_array_length(embedding)=$2
                ORDER BY vec_distance_cosine(embedding, $3), id LIMIT $4")
                .bind(scoped).bind(embedding.len() as i64).bind(json_vector).bind(limit).fetch_all(sqlite).await?);
        }
        if matches!(self.0.dialect, Dialect::Postgres) {
            return Ok(sqlx::query_scalar(
                "SELECT id FROM memory_observation WHERE scope=$1 AND vector_dims(embedding)=$2
                ORDER BY embedding <=> CAST($3 AS vector), id LIMIT $4",
            )
            .bind(scoped)
            .bind(embedding.len() as i32)
            .bind(json_vector)
            .bind(limit)
            .fetch_all(&self.0.pool)
            .await?);
        }
        use futures_util::TryStreamExt as _;
        let mut rows = sqlx::query("SELECT id, embedding FROM memory_observation
            WHERE scope=$1 AND json_array_length(embedding)=$2 ORDER BY observed_at DESC, id LIMIT 20000")
            .bind(scoped).bind(embedding.len() as i64).fetch(&self.0.pool);
        let mut neighbors = Vec::new();
        while let Some(row) = rows.try_next().await? {
            let vector = serde_json::from_str::<Vec<f32>>(row.try_get("embedding")?)?;
            if let Some(score) = cosine(&vector, embedding) {
                neighbors.push((row.try_get::<String, _>("id")?, score));
            }
        }
        neighbors.sort_by(|(a, x), (b, y)| f64::total_cmp(y, x).then_with(|| a.cmp(b)));
        Ok(neighbors
            .into_iter()
            .take(limit as usize)
            .map(|(id, _)| id)
            .collect())
    }
}
