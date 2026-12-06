//! Exclusive role leases and stocked message delivery for `pulsar-hub`.

use crate::db::HubDb;
use crate::repo::messages::{decode_message_row, MAX_RESPONSE_BYTES};
use crate::repo::teams::resolve_team;
use anyhow::Result;
use chrono::{Duration, Utc};
use pulsar_core::policy::{is_official_role, now_utc, official_roles, role_subscription_topic};
use pulsar_core::types::{ApiErrorEnvelope, WireMessage};
use rusqlite::{params, Connection, OptionalExtension};
use serde_json::{json, Value};
use std::collections::BTreeSet;

const MAX_STOCK_MESSAGES: usize = 100;

struct LeaseRow {
    role: String,
    holder: String,
    holder_base_agent: String,
    generation: i64,
    active: bool,
    claimed_at: String,
    expires_at: String,
    delivered_seq: i64,
}

fn load_lease(conn: &Connection, role: &str, now: &str) -> Result<LeaseRow> {
    let stored: Option<(String, String, i64, String, String, i64)> = conn
        .query_row(
            "SELECT holder_agent, holder_base_agent, generation, claimed_at, expires_at, delivered_seq
             FROM roles WHERE role_name = ?1",
            params![role],
            |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                    row.get(5)?,
                ))
            },
        )
        .optional()?;
    Ok(match stored {
        Some((holder_agent, holder_base_agent, generation, claimed_at, expires_at, delivered_seq)) =>
        {
            let active = !holder_agent.is_empty() && expires_at.as_str() > now;
            LeaseRow {
                role: role.to_string(),
                holder: if active { holder_agent } else { String::new() },
                holder_base_agent: if active {
                    holder_base_agent
                } else {
                    String::new()
                },
                generation,
                active,
                claimed_at,
                expires_at,
                delivered_seq,
            }
        }
        None => LeaseRow {
            role: role.to_string(),
            holder: String::new(),
            holder_base_agent: String::new(),
            generation: 0,
            active: false,
            claimed_at: String::new(),
            expires_at: String::new(),
            delivered_seq: 0,
        },
    })
}

fn load_stock(
    conn: &Connection,
    role: &str,
    delivered_seq: i64,
    agent: Option<&str>,
    after_seq: i64,
) -> Result<(i64, Vec<WireMessage>, i64, bool)> {
    let mut next_seq = delivered_seq.max(after_seq);
    let mut messages = Vec::new();
    let mut count = 0i64;
    let mut has_more = false;
    let mut total_bytes = 2usize;

    let mut stmt = conn.prepare(
        "SELECT t.team_name, m.server_seq, m.wire_id, m.from_agent, m.to_agent, m.sub_topic, m.body, m.created_at
         FROM messages m
         JOIN teams t ON t.team_id = m.team_id
         LEFT JOIN role_topic_cursors c ON c.role_name = ?1 AND c.team_id = m.team_id
         WHERE m.to_agent = ?1 AND m.server_seq > COALESCE(c.delivered_seq, 0)
         ORDER BY m.server_received_at ASC, m.server_seq ASC",
    )?;
    let rows = stmt.query_map(params![role], |row| {
        Ok((
            row.get::<_, String>(0)?,
            (
                row.get::<_, i64>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, String>(3)?,
                row.get::<_, String>(4)?,
                row.get::<_, Option<String>>(5)?,
                row.get::<_, String>(6)?,
                row.get::<_, String>(7)?,
            ),
        ))
    })?;

    for row in rows {
        let (team_name, raw) = row?;
        let seq = raw.0;
        let message = decode_message_row(&team_name, raw);
        let canonical_to = message.to.strip_prefix("role:").unwrap_or(&message.to);
        if canonical_to != role {
            continue;
        }
        count += 1;
        let Some(claimer) = agent else {
            continue;
        };
        let is_primary_topic = role_subscription_topic(role) == Some(team_name.as_str());
        if has_more || (is_primary_topic && seq <= after_seq) || message.from == claimer {
            continue;
        }
        if messages.len() >= MAX_STOCK_MESSAGES {
            has_more = true;
            continue;
        }
        let encoded_len = serde_json::to_vec(&message)?.len() + usize::from(!messages.is_empty());
        if total_bytes + encoded_len > MAX_RESPONSE_BYTES {
            has_more = true;
            continue;
        }
        total_bytes += encoded_len;
        if is_primary_topic {
            next_seq = next_seq.max(message.seq);
        }
        messages.push(message);
    }

    Ok((count, messages, next_seq, has_more))
}

pub fn list_roles(conn: &Connection) -> Result<Vec<Value>> {
    let now = now_utc();
    let mut roles = Vec::new();
    for role in official_roles() {
        let lease = load_lease(conn, role, &now)?;
        let (stock_count, _, _, _) = load_stock(conn, role, lease.delivered_seq, None, 0)?;
        roles.push(lease_json(&lease, true, stock_count));
    }
    let mut stmt = conn.prepare("SELECT role_name FROM roles ORDER BY role_name ASC")?;
    let custom_names: Vec<String> = stmt
        .query_map([], |r| r.get(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for name in custom_names {
        if is_official_role(&name) {
            continue;
        }
        let lease = load_lease(conn, &name, &now)?;
        let (stock_count, _, _, _) = load_stock(conn, &name, lease.delivered_seq, None, 0)?;
        if lease.active || stock_count > 0 {
            roles.push(lease_json(&lease, false, stock_count));
        }
    }
    Ok(roles)
}

pub fn claim_role(
    db: &mut HubDb,
    role: &str,
    agent: &str,
    base_agent: &str,
    takeover: bool,
    after_seq: i64,
    ttl_sec: i64,
) -> Result<(u16, Value)> {
    let tx = db
        .conn
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
    let now_dt = Utc::now();
    let updated_at = now_dt.format("%Y-%m-%dT%H:%M:%S%.6fZ").to_string();
    let lease = load_lease(&tx, role, &updated_at)?;
    if lease.active && lease.holder != agent && !takeover {
        tx.rollback()?;
        return Ok((
            409,
            json!({
                "error": {
                    "code": "role-occupied",
                    "message": "Role is held by another agent",
                    "holder": lease.holder,
                    "expires_at": lease.expires_at,
                }
            }),
        ));
    }
    let renewal = lease.holder == agent;
    let generation = lease.generation + i64::from(!renewal);
    let claimed_at = if renewal {
        lease.claimed_at.clone()
    } else {
        updated_at.clone()
    };
    let expires_at = (now_dt + Duration::seconds(ttl_sec))
        .format("%Y-%m-%dT%H:%M:%S%.6fZ")
        .to_string();
    tx.execute(
        "INSERT INTO roles (role_name, holder_agent, holder_base_agent, generation, claimed_at, expires_at, updated_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
         ON CONFLICT(role_name) DO UPDATE SET
            holder_agent = excluded.holder_agent,
            holder_base_agent = excluded.holder_base_agent,
            generation = excluded.generation,
            claimed_at = excluded.claimed_at,
            expires_at = excluded.expires_at,
            updated_at = excluded.updated_at",
        params![role, agent, base_agent, generation, claimed_at, expires_at, updated_at],
    )?;
    let (count, messages, next_seq, has_more) =
        load_stock(&tx, role, lease.delivered_seq, Some(agent), after_seq)?;
    tx.commit()?;
    Ok((
        200,
        json!({
            "role": role,
            "holder": agent,
            "generation": generation,
            "claimed_at": claimed_at,
            "expires_at": expires_at,
            "delivered_seq": lease.delivered_seq,
            "stock_count": count,
            "stocked_messages": messages,
            "next_seq": next_seq,
            "has_more": has_more,
        }),
    ))
}

pub fn release_role(
    db: &mut HubDb,
    role: Option<&str>,
    agent: &str,
    fence: Option<i64>,
) -> Result<(u16, Value)> {
    let tx = db
        .conn
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
    let now = now_utc();
    let targets: Vec<String> = match role {
        Some(r) => vec![r.to_string()],
        None => {
            let mut target_names = BTreeSet::new();
            for official in official_roles() {
                target_names.insert(official.clone());
            }
            let mut stmt = tx.prepare(
                "SELECT role_name FROM roles WHERE holder_agent = ?1 AND expires_at > ?2",
            )?;
            for row in stmt.query_map(params![agent, now], |r| r.get::<_, String>(0))? {
                target_names.insert(row?);
            }
            target_names.into_iter().collect()
        }
    };
    let mut released = Vec::new();
    for name in &targets {
        let lease = load_lease(&tx, name, &now)?;
        if !lease.active || (role.is_none() && lease.holder != agent) {
            continue;
        }
        if let Some(err) = holder_error(&lease, agent, fence) {
            tx.rollback()?;
            return Ok(err);
        }
        released.push(name.clone());
    }
    for name in &released {
        tx.execute(
            "UPDATE roles SET holder_agent = '', holder_base_agent = '', claimed_at = '', expires_at = '', updated_at = ?1
             WHERE role_name = ?2",
            params![now, name],
        )?;
    }
    tx.commit()?;
    Ok((200, json!({ "released": released })))
}

pub fn ack_role(
    db: &mut HubDb,
    role: &str,
    agent: &str,
    fence: Option<i64>,
    seq: i64,
    team_opt: Option<&str>,
) -> Result<(u16, Value)> {
    let tx = db
        .conn
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
    let now = now_utc();
    let lease = load_lease(&tx, role, &now)?;
    if let Some(err) = holder_error(&lease, agent, fence) {
        tx.rollback()?;
        return Ok(err);
    }
    let default_topic = role_subscription_topic(role).unwrap_or(role);
    let target_topic = team_opt.unwrap_or(default_topic);
    let mut delivered_seq = lease.delivered_seq;
    if let Some(team) = resolve_team(&tx, target_topic)? {
        let prev: i64 = tx
            .query_row(
                "SELECT delivered_seq FROM role_topic_cursors WHERE role_name = ?1 AND team_id = ?2",
                params![role, team.team_id],
                |r| r.get(0),
            )
            .optional()?
            .unwrap_or(0);
        let next = prev.max(seq.min(team.current_seq));
        tx.execute(
            "INSERT INTO role_topic_cursors (role_name, team_id, delivered_seq, updated_at)
             VALUES (?1, ?2, ?3, ?4)
             ON CONFLICT(role_name, team_id) DO UPDATE SET
                delivered_seq = MAX(role_topic_cursors.delivered_seq, excluded.delivered_seq),
                updated_at = excluded.updated_at",
            params![role, team.team_id, next, now],
        )?;
        if target_topic == default_topic {
            delivered_seq = lease.delivered_seq.max(next);
            tx.execute(
                "UPDATE roles SET delivered_seq = ?1, updated_at = ?2 WHERE role_name = ?3",
                params![delivered_seq, now, role],
            )?;
        } else {
            delivered_seq = next;
        }
    }
    tx.commit()?;
    Ok((200, json!({ "role": role, "delivered_seq": delivered_seq })))
}

fn holder_error(lease: &LeaseRow, agent: &str, fence: Option<i64>) -> Option<(u16, Value)> {
    if lease.holder != agent {
        return Some((
            403,
            serde_json::to_value(ApiErrorEnvelope::new(
                "not-role-holder",
                "Agent does not hold the role",
            ))
            .unwrap(),
        ));
    }
    if let Some(fence_generation) = fence {
        if fence_generation != lease.generation {
            return Some((
                409,
                serde_json::to_value(ApiErrorEnvelope::new(
                    "stale-lease",
                    "Lease generation does not match",
                ))
                .unwrap(),
            ));
        }
    }
    None
}

fn lease_json(lease: &LeaseRow, official: bool, stock_count: i64) -> Value {
    json!({
        "role": lease.role,
        "official": official,
        "holder": lease.holder,
        "holder_base_agent": lease.holder_base_agent,
        "generation": lease.generation,
        "active": lease.active,
        "claimed_at": lease.claimed_at,
        "expires_at": lease.expires_at,
        "delivered_seq": lease.delivered_seq,
        "stock_count": stock_count,
        "stocked": stock_count,
    })
}
