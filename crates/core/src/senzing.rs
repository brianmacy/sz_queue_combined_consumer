//! Senzing v5 bring-up: one environment per process (the runtime tier) and one
//! session on the repository this driver loads (the session tier).
//!
//! The driver takes a single engine configuration
//! (`SENZING_ENGINE_CONFIGURATION_JSON`). Senzing v5 takes it in two parts: the
//! RUNTIME groups (`PIPELINE`, `FEATURES`, `DATA`, ...) initialize the process's
//! environment once, and the SESSION groups (`SQL`, `HYBRID`, `DATA_ENCRYPTION`,
//! `ER`, `LDR`, `STORE`, plus any cluster groups a `HYBRID` setting names) open
//! the repository. Which group goes where is data: `data/settings_tiers.json`
//! (the same split as sz-tools `sz_common::settings::split_engine_config`).
//!
//! A session is `Send + Sync` and costs datastore connections and a config load
//! to open, so the process opens ONE and every worker thread derives its own
//! engine handle from it (`session.get_engine()`), as the SDK documents. The
//! session also carries the active config id and the config reload
//! (`reinitialize`), which v4 had on the environment.

use std::collections::HashSet;
use std::ops::Deref;
use std::sync::{Arc, LazyLock};

use anyhow::{Context, Result, anyhow};
use serde_json::{Map, Value};
use sz_rust_sdk::prelude::*;

const SETTINGS_TIERS_JSON: &str = include_str!("../data/settings_tiers.json");

/// The parsed `data/settings_tiers.json`.
struct SettingsTiers {
    /// Upper-cased closed session allow-list.
    session_groups: Vec<String>,
    /// Group whose string values name cluster (session) groups.
    cluster_map_group: String,
    /// `(group, key)` settings whose string value names a cluster (session) group.
    cluster_name_keys: Vec<(String, String)>,
}

static TIERS: LazyLock<SettingsTiers> = LazyLock::new(|| {
    parse_tiers(SETTINGS_TIERS_JSON).expect("embedded data/settings_tiers.json must be valid")
});

fn parse_tiers(json: &str) -> Result<SettingsTiers> {
    let doc: Value = serde_json::from_str(json)?;
    let strings = |v: &Value| -> Result<Vec<String>> {
        v.as_array()
            .ok_or_else(|| anyhow!("expected an array"))?
            .iter()
            .map(|s| {
                s.as_str()
                    .map(str::to_uppercase)
                    .ok_or_else(|| anyhow!("expected a string"))
            })
            .collect()
    };
    let field = |name: &str| doc.get(name).ok_or_else(|| anyhow!("missing {name}"));
    let session_groups = strings(field("session_groups")?).context("session_groups")?;
    let cluster_map_group = field("cluster_map_group")?
        .as_str()
        .ok_or_else(|| anyhow!("cluster_map_group must be a string"))?
        .to_string();
    let cluster_name_keys = field("cluster_name_keys")?
        .as_array()
        .ok_or_else(|| anyhow!("cluster_name_keys must be an array"))?
        .iter()
        .map(|entry| {
            let part = |k: &str| {
                entry
                    .get(k)
                    .and_then(Value::as_str)
                    .map(str::to_string)
                    .ok_or_else(|| anyhow!("cluster_name_keys entry needs a string {k}"))
            };
            Ok((part("group")?, part("key")?))
        })
        .collect::<Result<_>>()?;
    Ok(SettingsTiers {
        session_groups,
        cluster_map_group,
        cluster_name_keys,
    })
}

/// One engine configuration, split into the two documents v5 takes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EngineSettings {
    /// The runtime groups, for the process's environment.
    pub runtime: String,
    /// The session groups, for the repository's session.
    pub session: String,
}

/// Splits an engine-config JSON object into its runtime and session documents.
///
/// A group goes to the session when the allow-list names it, or when a cluster
/// setting (the cluster map group's values, `SQL.DEFAULT_HYBRID_CLUSTER`) names
/// it; every other group is runtime. Groups compare case-insensitively and keep
/// their spelling and contents.
pub fn split_engine_config(config_json: &str) -> Result<EngineSettings> {
    let config: Value = serde_json::from_str(config_json)
        .map_err(|e| anyhow!("Invalid engine configuration JSON: {e}"))?;
    let groups = config
        .as_object()
        .ok_or_else(|| anyhow!("The engine configuration must be a JSON object"))?;
    let session_groups = session_group_names(groups);
    let (mut runtime, mut session) = (Map::new(), Map::new());
    for (group, value) in groups {
        let tier = if session_groups.contains(&group.to_uppercase()) {
            &mut session
        } else {
            &mut runtime
        };
        tier.insert(group.clone(), value.clone());
    }
    Ok(EngineSettings {
        runtime: Value::Object(runtime).to_string(),
        session: Value::Object(session).to_string(),
    })
}

/// The upper-cased names of the session groups in `groups`: the allow-list plus
/// every cluster group a setting names.
fn session_group_names(groups: &Map<String, Value>) -> HashSet<String> {
    let tiers = &*TIERS;
    let mut names: HashSet<String> = tiers.session_groups.iter().cloned().collect();
    if let Some(Value::Object(map)) = group(groups, &tiers.cluster_map_group) {
        names.extend(
            map.values()
                .filter_map(Value::as_str)
                .map(str::to_uppercase),
        );
    }
    for (name_group, name_key) in &tiers.cluster_name_keys {
        if let Some(Value::Object(keys)) = group(groups, name_group)
            && let Some(cluster) = keys
                .iter()
                .find(|(k, _)| k.eq_ignore_ascii_case(name_key))
                .and_then(|(_, v)| v.as_str())
        {
            names.insert(cluster.to_uppercase());
        }
    }
    names
}

/// The group named `name`, compared case-insensitively.
fn group<'a>(groups: &'a Map<String, Value>, name: &str) -> Option<&'a Value> {
    groups
        .iter()
        .find(|(g, _)| g.eq_ignore_ascii_case(name))
        .map(|(_, v)| v)
}

/// The driver's Senzing handle: the process's environment and the one session
/// on the repository it loads. Derefs to the session, so engines and config
/// managers come from `env.get_engine()` / `env.get_config_manager()`; the
/// process-level product comes from [`environment`](Self::environment).
///
/// Share it as `Arc<SzEnv>`; each worker thread takes its own engine handle.
/// Teardown is `SzEnvironmentCore::destroy` (see `runtime::teardown_and_exit`),
/// which closes this session whoever still holds the `Arc`.
pub struct SzEnv {
    session: SzSessionCore,
    env: Arc<SzEnvironmentCore>,
}

impl SzEnv {
    /// Starts Senzing from one engine configuration: initializes the process's
    /// environment from its runtime groups, then opens a session named
    /// `instance_name` on the repository its session groups describe, running
    /// the repository's registered default config.
    ///
    /// `debug_trace` sets the native default log level to TRACE, else ERROR,
    /// through SzLogging: the v5 environment init takes no verbose flag. Native
    /// keeps a level set this way across a destroy, so it is set both ways.
    pub fn open(instance_name: &str, engine_config: &str, debug_trace: bool) -> SzResult<Self> {
        let tiers = split_engine_config(engine_config)
            .map_err(|e| SzError::configuration(e.to_string()))?;
        let env = SzEnvironmentCore::get_instance(instance_name, &tiers.runtime)?;
        // SZ_CONSUMER_LOG_LEVEL=warn|info lowers the non-trace level for a diagnostic run (engine WARN/INFO
        // lines); unset or any other value keeps ERROR.
        let quiet_level = match std::env::var("SZ_CONSUMER_LOG_LEVEL").as_deref() {
            Ok("warn") => SzLogLevel::Warn,
            Ok("info") => SzLogLevel::Info,
            _ => SzLogLevel::Error,
        };
        env.get_logging()?.set_default_log_level(if debug_trace {
            SzLogLevel::Trace
        } else {
            quiet_level
        })?;
        let session = env
            .session_builder()
            .name(instance_name)
            .settings(&tiers.session)
            .open()?;
        Ok(Self { session, env })
    }

    /// The process's environment (product, logging).
    pub fn environment(&self) -> &SzEnvironmentCore {
        &self.env
    }

    /// The repository's session (also reached through `Deref`).
    pub fn session(&self) -> &SzSessionCore {
        &self.session
    }
}

impl Deref for SzEnv {
    type Target = SzSessionCore;

    fn deref(&self) -> &SzSessionCore {
        &self.session
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn split(json: &str) -> (Value, Value) {
        let s = split_engine_config(json).expect("split");
        (
            serde_json::from_str(&s.runtime).unwrap(),
            serde_json::from_str(&s.session).unwrap(),
        )
    }

    fn keys(v: &Value) -> Vec<String> {
        let mut k: Vec<String> = v.as_object().unwrap().keys().cloned().collect();
        k.sort();
        k
    }

    #[test]
    fn every_allow_listed_group_goes_to_the_session_and_the_rest_to_the_runtime() {
        let (runtime, session) = split(
            r#"{"PIPELINE":{"CONFIGPATH":"/c"},"SQL":{"CONNECTION":"sqlite3://na:na@/g.db"},
                "HYBRID":{},"DATA_ENCRYPTION":{"X":"1"},"ER":{"A":"1"},"LDR":{"B":"2"},
                "STORE":{"POOL_SIZE":"4"},"FEATURES":{"F":"1"},"DATA":{"D":"1"}}"#,
        );
        assert_eq!(keys(&runtime), ["DATA", "FEATURES", "PIPELINE"]);
        assert_eq!(
            keys(&session),
            ["DATA_ENCRYPTION", "ER", "HYBRID", "LDR", "SQL", "STORE"]
        );
        assert_eq!(session["SQL"]["CONNECTION"], "sqlite3://na:na@/g.db");
        assert_eq!(runtime["PIPELINE"]["CONFIGPATH"], "/c");
    }

    #[test]
    fn cluster_groups_named_by_settings_go_to_the_session_case_insensitively() {
        let (runtime, session) = split(
            r#"{"pipeline":{},"sql":{"default_hybrid_cluster":"c_default"},
                "Hybrid":{"RES_FEAT":"C_FEAT"},"C_DEFAULT":{"DB_1":"x"},
                "c_feat":{"DB_1":"y"},"OTHER":{}}"#,
        );
        assert_eq!(keys(&runtime), ["OTHER", "pipeline"]);
        assert_eq!(keys(&session), ["C_DEFAULT", "Hybrid", "c_feat", "sql"]);
    }

    #[test]
    fn a_non_object_configuration_is_refused() {
        assert!(split_engine_config("[]").is_err());
        assert!(split_engine_config("not json").is_err());
    }

    #[test]
    fn the_embedded_tiers_data_parses() {
        let tiers = &*TIERS;
        assert!(tiers.session_groups.contains(&"SQL".to_string()));
        assert_eq!(tiers.cluster_map_group, "HYBRID");
        assert!(!tiers.cluster_name_keys.is_empty());
    }
}
