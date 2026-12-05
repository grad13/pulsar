//! Client configuration (agent, endpoints, proxy) and team subscriptions.

use super::{now_epoch, ClientConfig, StateDb};
use anyhow::Result;
use rusqlite::{params, OptionalExtension};

impl StateDb {
    pub fn save_config(&mut self, cfg: &ClientConfig) -> Result<()> {
        let tx = self.conn.transaction()?;
        tx.execute(
            "INSERT INTO client_config (id, agent, proxy, local_first) VALUES (1, ?1, ?2, ?3)
             ON CONFLICT(id) DO UPDATE SET agent = excluded.agent, proxy = excluded.proxy, local_first = excluded.local_first",
            params![cfg.agent, cfg.proxy.as_deref(), i64::from(cfg.local_first)],
        )?;
        tx.execute("DELETE FROM endpoints", [])?;
        let mut ordered_endpoints = vec![cfg.endpoint.clone()];
        for fallback in &cfg.fallback_endpoints {
            if !fallback.is_empty() && !ordered_endpoints.contains(fallback) {
                ordered_endpoints.push(fallback.clone());
            }
        }
        for (priority, url) in ordered_endpoints.iter().enumerate() {
            tx.execute(
                "INSERT INTO endpoints (priority, url) VALUES (?1, ?2)",
                params![priority as i64, url],
            )?;
        }
        let now = now_epoch();
        tx.execute("DELETE FROM subscriptions", [])?;
        for team in &cfg.teams {
            Self::ensure_team_tx(&tx, team)?;
            tx.execute(
                "INSERT OR IGNORE INTO subscriptions (team, added_at) VALUES (?1, ?2)",
                params![team, now],
            )?;
        }
        tx.commit()?;
        Ok(())
    }

    pub fn load_config(&self) -> Result<Option<ClientConfig>> {
        let row = self
            .conn
            .query_row(
                "SELECT agent, proxy, local_first FROM client_config WHERE id = 1",
                [],
                |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, Option<String>>(1)?,
                        r.get::<_, i64>(2)? != 0,
                    ))
                },
            )
            .optional()?;
        let Some((agent, proxy, local_first)) = row else {
            return Ok(None);
        };
        let mut stmt = self
            .conn
            .prepare("SELECT url FROM endpoints ORDER BY priority ASC")?;
        let ordered_endpoints: Vec<String> = stmt
            .query_map([], |r| r.get(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let Some(endpoint) = ordered_endpoints.first().cloned() else {
            return Ok(None);
        };
        let fallback_endpoints = ordered_endpoints.into_iter().skip(1).collect();
        let teams = self.list_subscriptions()?;
        Ok(Some(ClientConfig {
            agent,
            endpoint,
            fallback_endpoints,
            proxy,
            local_first,
            teams,
        }))
    }

    pub fn list_subscriptions(&self) -> Result<Vec<String>> {
        let mut stmt = self
            .conn
            .prepare("SELECT team FROM subscriptions ORDER BY added_at ASC, team ASC")?;
        let teams = stmt
            .query_map([], |r| r.get(0))?
            .collect::<rusqlite::Result<Vec<String>>>()?;
        Ok(teams)
    }

    pub fn add_subscription(&mut self, team: &str) -> Result<()> {
        let tx = self.conn.transaction()?;
        Self::ensure_team_tx(&tx, team)?;
        tx.execute(
            "INSERT OR IGNORE INTO subscriptions (team, added_at) VALUES (?1, ?2)",
            params![team, now_epoch()],
        )?;
        tx.commit()?;
        Ok(())
    }

    pub fn remove_subscription(&mut self, team: &str) -> Result<()> {
        self.conn
            .execute("DELETE FROM subscriptions WHERE team = ?1", params![team])?;
        Ok(())
    }
}
