//! Owner-fenced publication of remote agent status snapshots.

use std::time::Duration;

use anyhow::{Context, Result};
use fred::prelude::*;
use uuid::Uuid;

use crate::ValkeyClient;

pub const AGENT_STATUS_TTL: Duration = Duration::from_secs(20);

const UPSERT_LUA: &str = r#"
local owner = redis.call('GET', KEYS[2])
if owner and owner > ARGV[1] then return 0 end
redis.call('SET', KEYS[2], ARGV[1], 'PX', ARGV[3])
redis.call('SET', KEYS[1], ARGV[2], 'PX', ARGV[3])
return 1
"#;

const REMOVE_LUA: &str = r#"
if redis.call('GET', KEYS[2]) ~= ARGV[1] then return 0 end
redis.call('DEL', KEYS[1])
redis.call('DEL', KEYS[2])
return 1
"#;

fn encode_remote_status_tag(instance_id: &str) -> String {
    // `/` is our key separator and `{`/`}` delimit Valkey Cluster hash tags;
    // percent-encode them before wrapping in `{...}` so both status and owner
    // keys land in the exact same hash slot without letting an operator-supplied
    // id forge another key or break the hash tag.
    let mut encoded = String::with_capacity(instance_id.len() + 2);
    encoded.push('{');
    for ch in instance_id.chars() {
        match ch {
            '%' => encoded.push_str("%25"),
            '/' => encoded.push_str("%2F"),
            '{' => encoded.push_str("%7B"),
            '}' => encoded.push_str("%7D"),
            other => encoded.push(other),
        }
    }
    encoded.push('}');
    encoded
}

fn keys(client: &ValkeyClient, instance_id: &str) -> (String, String) {
    let tag = encode_remote_status_tag(instance_id);
    let ks = client.keys();
    (ks.status(&tag), ks.status_owner(&tag))
}

pub async fn upsert_remote_status(
    client: &ValkeyClient,
    instance_id: &str,
    owner: Uuid,
    snapshot_json: &str,
) -> Result<bool> {
    let (status_key, owner_key) = keys(client, instance_id);
    let ttl_ms = AGENT_STATUS_TTL.as_millis() as i64;
    let result: i64 = client
        .inner()
        .eval(
            UPSERT_LUA,
            vec![status_key, owner_key],
            vec![
                owner.to_string(),
                snapshot_json.to_string(),
                ttl_ms.to_string(),
            ],
        )
        .await
        .context("upserting owner-fenced remote status")?;
    Ok(result == 1)
}

pub async fn remove_remote_status(
    client: &ValkeyClient,
    instance_id: &str,
    owner: Uuid,
) -> Result<bool> {
    let (status_key, owner_key) = keys(client, instance_id);
    let result: i64 = client
        .inner()
        .eval(
            REMOVE_LUA,
            vec![status_key, owner_key],
            vec![owner.to_string()],
        )
        .await
        .context("removing owner-fenced remote status")?;
    Ok(result == 1)
}

#[cfg(test)]
mod tests {
    use super::encode_remote_status_tag;
    use crate::Keyspace;

    fn hash_tag(key: &str) -> Option<&str> {
        let start = key.find('{')?;
        let rest = &key[start + 1..];
        let end = rest.find('}')?;
        (end > 0).then_some(&rest[..end])
    }

    #[test]
    fn remote_status_keys_share_valkey_cluster_hash_tag() {
        let ks = Keyspace::new("scry").unwrap();
        for id in ["agent-1", "ns/pod-{a}/100%", "node:01"] {
            let tag = encode_remote_status_tag(id);
            let status_key = ks.status(&tag);
            let owner_key = ks.status_owner(&tag);
            assert!(status_key.starts_with("scry/status/"));
            assert!(owner_key.starts_with("scry/status-owner/"));
            assert_eq!(hash_tag(&status_key), hash_tag(&owner_key));
            assert!(hash_tag(&status_key).is_some());
        }
    }
}
