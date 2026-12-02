//! Static and chat-scoped learned skills used during prompt assembly.

use std::{
    collections::{BTreeMap, BTreeSet},
    io::Read,
    path::Path,
    sync::LazyLock,
};

use memory_store::{ChatScope, scope_storage_key};
use regex::Regex;
use serde::{Deserialize, Serialize};
use sqlx::{AnyPool, Row};
use thiserror::Error;

mod tools;

const MAX_LEARNED: usize = 8 * 1024;
const MAX_STATIC: usize = 128 * 1024;
static MENTION: LazyLock<Result<Regex, regex::Error>> =
    LazyLock::new(|| Regex::new(r"\$([a-z][a-z0-9-]{0,63})\b"));

#[derive(Debug, Error)]
pub enum SkillError {
    #[error("invalid skill name or body")]
    Invalid,
    #[error("skill scope is read-only")]
    ReadOnly,
    #[error("learned skill exceeds 8 KiB")]
    TooLarge,
    #[error("skill is absent or superseded")]
    Missing,
    #[error("could not read static skill directory")]
    Io(#[from] std::io::Error),
    #[error("could not parse skill frontmatter")]
    Frontmatter(#[from] serde_yaml::Error),
    #[error("skill storage failed")]
    Storage(#[from] sqlx::Error),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Skill {
    pub name: String,
    pub description: String,
    pub body: String,
}

#[derive(Deserialize)]
struct Frontmatter {
    name: String,
    description: String,
}

pub struct SkillEngine {
    static_skills: BTreeMap<String, Skill>,
    pool: AnyPool,
}

fn valid_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 64
        && name.as_bytes()[0].is_ascii_lowercase()
        && name
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
        && !name.ends_with('-')
}

fn check(name: &str, description: &str, body: &str, max: usize) -> Result<(), SkillError> {
    if !valid_name(name)
        || description.trim().is_empty()
        || description.len() > 1024
        || body.trim().is_empty()
    {
        return Err(SkillError::Invalid);
    }
    if description.len().saturating_add(body.len()) > max {
        return Err(SkillError::TooLarge);
    }
    Ok(())
}

fn scope_key(scope: &ChatScope, write: bool) -> Result<String, SkillError> {
    if write && matches!(scope, ChatScope::FederatedPublic { .. }) {
        return Err(SkillError::ReadOnly);
    }
    scope_storage_key(scope).map_err(|_| SkillError::Invalid)
}

pub fn read_static(root: &Path) -> Result<BTreeMap<String, Skill>, SkillError> {
    let mut result = BTreeMap::new();
    for entry in root.read_dir()? {
        let entry = entry?;
        if !entry.file_type()?.is_dir() {
            continue;
        }
        let path = entry.path().join("SKILL.md");
        let meta = match path.symlink_metadata() {
            Ok(meta) => meta,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error.into()),
        };
        if !meta.is_file() || meta.is_symlink() {
            continue;
        }
        let mut content = String::new();
        std::fs::File::open(path)?
            .take(MAX_STATIC as u64 + 1)
            .read_to_string(&mut content)?;
        if content.len() > MAX_STATIC {
            return Err(SkillError::TooLarge);
        }
        let mut lines = content.lines();
        if lines.next() != Some("---") {
            return Err(SkillError::Invalid);
        }
        let header: Vec<_> = lines.by_ref().take_while(|line| *line != "---").collect();
        let frontmatter: Frontmatter = serde_yaml::from_str(&header.join("\n"))?;
        let body = lines.collect::<Vec<_>>().join("\n");
        check(
            &frontmatter.name,
            &frontmatter.description,
            &body,
            MAX_STATIC,
        )?;
        if entry.file_name().to_str() != Some(frontmatter.name.as_str()) {
            return Err(SkillError::Invalid);
        }
        let skill = Skill {
            name: frontmatter.name,
            description: frontmatter.description,
            body,
        };
        if result.insert(skill.name.clone(), skill).is_some() {
            return Err(SkillError::Invalid);
        }
    }
    Ok(result)
}

impl SkillEngine {
    pub async fn new(pool: AnyPool, static_root: &Path) -> Result<Self, SkillError> {
        let static_skills = read_static(static_root)?;
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS learned_skill (
            scope TEXT NOT NULL, name TEXT NOT NULL, description TEXT NOT NULL, body TEXT NOT NULL,
            superseded_by TEXT, modified_at BIGINT NOT NULL, PRIMARY KEY (scope, name)
        )",
        )
        .execute(&pool)
        .await?;
        Ok(Self {
            static_skills,
            pool,
        })
    }

    pub async fn save_skill(
        &self,
        scope: &ChatScope,
        skill: Skill,
        now: i64,
    ) -> Result<(), SkillError> {
        let scope = scope_key(scope, true)?;
        check(&skill.name, &skill.description, &skill.body, MAX_LEARNED)?;
        if self.static_skills.contains_key(&skill.name) {
            return Err(SkillError::Invalid);
        }
        let result = sqlx::query(
            "INSERT INTO learned_skill(scope,name,description,body,modified_at) VALUES($1,$2,$3,$4,$5)
             ON CONFLICT(scope,name) DO UPDATE SET description=excluded.description,body=excluded.body,modified_at=excluded.modified_at
             WHERE learned_skill.superseded_by IS NULL"
        ).bind(scope).bind(skill.name).bind(skill.description).bind(skill.body).bind(now).execute(&self.pool).await?;
        if result.rows_affected() == 0 {
            return Err(SkillError::Missing);
        }
        Ok(())
    }

    pub async fn list_skills(&self, scope: &ChatScope) -> Result<Vec<Skill>, SkillError> {
        let scope = scope_key(scope, false)?;
        let rows = sqlx::query("SELECT name, description, body FROM learned_skill WHERE scope=$1 AND superseded_by IS NULL ORDER BY name LIMIT 128")
            .bind(scope).fetch_all(&self.pool).await?;
        let mut skills: BTreeMap<_, _> = self.static_skills.clone();
        for row in rows {
            let skill = Skill {
                name: row.try_get("name")?,
                description: row.try_get("description")?,
                body: row.try_get("body")?,
            };
            skills.entry(skill.name.clone()).or_insert(skill);
        }
        Ok(skills.into_values().collect())
    }

    pub async fn delete_skill(&self, scope: &ChatScope, name: &str) -> Result<bool, SkillError> {
        let scope = scope_key(scope, true)?;
        if !valid_name(name) {
            return Err(SkillError::Invalid);
        }
        let result = sqlx::query(
            "DELETE FROM learned_skill WHERE scope=$1 AND name=$2 AND superseded_by IS NULL",
        )
        .bind(scope)
        .bind(name)
        .execute(&self.pool)
        .await?;
        Ok(result.rows_affected() == 1)
    }

    pub async fn supersede(
        &self,
        scope: &ChatScope,
        old: &str,
        replacement: Skill,
        now: i64,
    ) -> Result<(), SkillError> {
        let scope = scope_key(scope, true)?;
        check(
            &replacement.name,
            &replacement.description,
            &replacement.body,
            MAX_LEARNED,
        )?;
        if !valid_name(old)
            || old == replacement.name
            || self.static_skills.contains_key(&replacement.name)
        {
            return Err(SkillError::Invalid);
        }
        let mut tx = self.pool.begin().await?;
        let result = sqlx::query("UPDATE learned_skill SET superseded_by=$1, modified_at=$2 WHERE scope=$3 AND name=$4 AND superseded_by IS NULL")
            .bind(&replacement.name).bind(now).bind(&scope).bind(old).execute(&mut *tx).await?;
        if result.rows_affected() != 1 {
            return Err(SkillError::Missing);
        }
        let result = sqlx::query("INSERT INTO learned_skill(scope,name,description,body,modified_at) VALUES($1,$2,$3,$4,$5)
            ON CONFLICT(scope,name) DO NOTHING")
            .bind(scope).bind(replacement.name).bind(replacement.description).bind(replacement.body).bind(now)
            .execute(&mut *tx).await?;
        if result.rows_affected() != 1 {
            return Err(SkillError::Invalid);
        }
        tx.commit().await?;
        Ok(())
    }

    pub async fn select_mentions(
        &self,
        scope: &ChatScope,
        input: &str,
    ) -> Result<Vec<Skill>, SkillError> {
        let pattern = MENTION.as_ref().map_err(|_| SkillError::Invalid)?;
        let mentions: BTreeSet<_> = pattern
            .captures_iter(input)
            .filter_map(|found| found.get(1).map(|name| name.as_str()))
            .take(16)
            .collect();
        if mentions.is_empty() {
            return Ok(Vec::new());
        }
        Ok(self
            .list_skills(scope)
            .await?
            .into_iter()
            .filter(|skill| mentions.contains(skill.name.as_str()))
            .collect())
    }
}
