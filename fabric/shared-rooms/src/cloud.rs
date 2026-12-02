//! Durable room coordination shared by authenticated gateway handlers.

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sqlx::{AnyPool, Row};
use thiserror::Error;
use uuid::Uuid;

#[derive(Debug, Error)]
pub enum CloudRoomError {
    #[error("invalid room request")]
    Invalid,
    #[error("room is outside the authenticated membership")]
    Denied,
    #[error("room changed since the requested sequence")]
    Conflict,
    #[error("room state operation failed")]
    Storage(#[from] sqlx::Error),
    #[error("room event payload could not be encoded")]
    Encoding(#[from] serde_json::Error),
}

#[derive(Debug, Clone, Serialize)]
pub struct RoomProjection {
    pub id: String,
    pub owner: String,
    pub title: String,
    pub sequence: i64,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RoomPatch {
    pub expected_sequence: i64,
    pub title: Option<String>,
    #[serde(default)]
    pub events: Vec<RoomChange>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RoomChange {
    pub kind: String,
    pub payload: Value,
}

#[derive(Debug, Clone, Serialize)]
pub struct RoomEvent {
    pub sequence: i64,
    pub principal: String,
    pub kind: String,
    pub payload: Value,
}

#[derive(Clone)]
pub struct CloudRooms {
    pool: AnyPool,
}

impl CloudRooms {
    pub fn new(pool: AnyPool) -> Self {
        Self { pool }
    }

    pub async fn create(
        &self,
        owner: &str,
        title: &str,
        now: i64,
    ) -> Result<RoomProjection, CloudRoomError> {
        if !valid(owner, 256) || !valid(title, 512) {
            return Err(CloudRoomError::Invalid);
        }
        let id = Uuid::new_v4().simple().to_string();
        let mut tx = self.pool.begin().await?;
        sqlx::query(
            "INSERT INTO room_projection(id,owner,title,created_at,updated_at)
            VALUES($1,$2,$3,$4,$4)",
        )
        .bind(&id)
        .bind(owner)
        .bind(title)
        .bind(now)
        .execute(&mut *tx)
        .await?;
        sqlx::query(
            "INSERT INTO room_member(room_id,principal,role,joined_at) VALUES($1,$2,'owner',$3)",
        )
        .bind(&id)
        .bind(owner)
        .bind(now)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(RoomProjection {
            id,
            owner: owner.to_owned(),
            title: title.to_owned(),
            sequence: 0,
        })
    }

    pub async fn read(&self, principal: &str, id: &str) -> Result<RoomProjection, CloudRoomError> {
        let row = sqlx::query(
            "SELECT r.id,r.owner,r.title,r.last_seq FROM room_projection r
            JOIN room_member m ON m.room_id=r.id WHERE r.id=$1 AND m.principal=$2",
        )
        .bind(id)
        .bind(principal)
        .fetch_optional(&self.pool)
        .await?
        .ok_or(CloudRoomError::Denied)?;
        Ok(RoomProjection {
            id: row.try_get("id")?,
            owner: row.try_get("owner")?,
            title: row.try_get("title")?,
            sequence: row.try_get("last_seq")?,
        })
    }

    pub async fn set_member(
        &self,
        owner: &str,
        id: &str,
        principal: &str,
        role: &str,
        now: i64,
    ) -> Result<(), CloudRoomError> {
        if !valid(principal, 256) || owner == principal || !matches!(role, "editor" | "viewer") {
            return Err(CloudRoomError::Invalid);
        }
        let result = sqlx::query(
            "INSERT INTO room_member(room_id,principal,role,joined_at)
            SELECT id,$1,$2,$3 FROM room_projection WHERE id=$4 AND owner=$5
            ON CONFLICT(room_id,principal) DO UPDATE SET role=excluded.role",
        )
        .bind(principal)
        .bind(role)
        .bind(now)
        .bind(id)
        .bind(owner)
        .execute(&self.pool)
        .await?;
        if result.rows_affected() != 1 {
            return Err(CloudRoomError::Denied);
        }
        Ok(())
    }

    pub async fn patch(
        &self,
        principal: &str,
        id: &str,
        request: RoomPatch,
        now: i64,
    ) -> Result<RoomProjection, CloudRoomError> {
        if request.expected_sequence < 0
            || request.events.len() > 32
            || request
                .title
                .as_ref()
                .is_some_and(|title| !valid(title, 512))
            || request.events.iter().any(|item| !valid(&item.kind, 64))
        {
            return Err(CloudRoomError::Invalid);
        }
        let mut changes = Vec::new();
        if let Some(title) = &request.title {
            changes.push((
                "title_changed".to_owned(),
                json!({"title":title}).to_string(),
            ));
        }
        for item in request.events {
            let payload = serde_json::to_string(&item.payload)?;
            if payload.len() > 16 * 1024 {
                return Err(CloudRoomError::Invalid);
            }
            changes.push((item.kind, payload));
        }
        if changes.is_empty() {
            return Err(CloudRoomError::Invalid);
        }
        let end = request
            .expected_sequence
            .checked_add(changes.len() as i64)
            .ok_or(CloudRoomError::Invalid)?;
        let mut tx = self.pool.begin().await?;
        let result = sqlx::query("UPDATE room_projection SET title=COALESCE($1,title),last_seq=$2,updated_at=$3
            WHERE id=$4 AND last_seq=$5 AND EXISTS (
               SELECT 1 FROM room_member m WHERE m.room_id=$4 AND m.principal=$6 AND m.role IN ('owner','editor')
            )")
            .bind(request.title).bind(end).bind(now).bind(id).bind(request.expected_sequence).bind(principal)
            .execute(&mut *tx).await?;
        if result.rows_affected() == 0 {
            let authorized: Option<i64> = sqlx::query_scalar(
                "SELECT 1 FROM room_member WHERE room_id=$1 AND principal=$2 AND role IN ('owner','editor')"
            ).bind(id).bind(principal).fetch_optional(&mut *tx).await?;
            return Err(if authorized.is_some() {
                CloudRoomError::Conflict
            } else {
                CloudRoomError::Denied
            });
        }
        for (offset, (kind, payload)) in changes.into_iter().enumerate() {
            sqlx::query(
                "INSERT INTO room_event(room_id,sequence,principal,kind,payload,created_at)
                 VALUES($1,$2,$3,$4,$5,$6)",
            )
            .bind(id)
            .bind(request.expected_sequence + offset as i64 + 1)
            .bind(principal)
            .bind(kind)
            .bind(payload)
            .bind(now)
            .execute(&mut *tx)
            .await?;
        }
        let row = sqlx::query("SELECT owner,title FROM room_projection WHERE id=$1")
            .bind(id)
            .fetch_one(&mut *tx)
            .await?;
        let projection = RoomProjection {
            id: id.to_owned(),
            owner: row.try_get("owner")?,
            title: row.try_get("title")?,
            sequence: end,
        };
        tx.commit().await?;
        Ok(projection)
    }

    pub async fn events(
        &self,
        principal: &str,
        id: &str,
        after: i64,
    ) -> Result<Vec<RoomEvent>, CloudRoomError> {
        self.read(principal, id).await?;
        let rows = sqlx::query(
            "SELECT e.sequence,e.principal,e.kind,e.payload FROM room_event e
            JOIN room_member m ON m.room_id=e.room_id
            WHERE e.room_id=$1 AND m.principal=$2 AND e.sequence>$3 ORDER BY e.sequence LIMIT 128",
        )
        .bind(id)
        .bind(principal)
        .bind(after)
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter()
            .map(|row| {
                Ok(RoomEvent {
                    sequence: row.try_get("sequence")?,
                    principal: row.try_get("principal")?,
                    kind: row.try_get("kind")?,
                    payload: serde_json::from_str(row.try_get::<&str, _>("payload")?)?,
                })
            })
            .collect()
    }
}

fn valid(value: &str, max: usize) -> bool {
    !value.trim().is_empty() && value.len() <= max && !value.contains('\0')
}
