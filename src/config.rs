use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::docker::{OFFER_LABEL, PROVIDER_LABEL, WORKBENCH_LABEL};

#[derive(Debug, Clone, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub matara_url: String,
    pub token_file: PathBuf,
    pub offers: Vec<Offer>,
    #[serde(default)]
    pub harnesses: Harnesses,
    #[serde(default)]
    pub workbenches: Workbenches,
    #[serde(default = "default_kept_messages")]
    pub kept_messages: usize,
    #[serde(default = "default_kept_mebibytes")]
    pub kept_mebibytes: usize,
    #[serde(default = "default_ack_interval_milliseconds")]
    pub ack_interval_milliseconds: u64,
}

fn default_ack_interval_milliseconds() -> u64 {
    1000
}

fn default_kept_messages() -> usize {
    50_000
}

fn default_kept_mebibytes() -> usize {
    128
}

#[derive(Debug, Clone, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Offer {
    pub name: String,
    #[serde(default)]
    pub labels: BTreeMap<String, String>,
    pub capacity: u32,
    pub image: String,
}

#[derive(Debug, Clone, Default, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Workbenches {
    #[serde(default)]
    pub network: Option<String>,
    #[serde(default)]
    pub labels: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Default, Deserialize, PartialEq)]
pub struct Harnesses {
    #[serde(default)]
    pub ducktory: Option<Ducktory>,
    #[serde(flatten)]
    pub commands: BTreeMap<String, Harness>,
}

#[derive(Debug, Clone, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Ducktory {
    #[serde(default)]
    pub env_file: Option<PathBuf>,
    #[serde(default)]
    pub base_url: Option<String>,
    #[serde(default)]
    pub api: Api,
    #[serde(default)]
    pub models: Vec<Model>,
    #[serde(default = "default_max_model_calls")]
    pub max_model_calls: u32,
    #[serde(default = "default_turn_timeout_seconds")]
    pub turn_timeout_seconds: u64,
    #[serde(default = "default_data_dir")]
    pub data_dir: PathBuf,
}

fn default_data_dir() -> PathBuf {
    PathBuf::from("ducktory-data")
}

#[derive(Debug, Clone, Copy, Default, Deserialize, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum Api {
    #[default]
    Responses,
    Chat,
}

impl Api {
    pub fn name(self) -> &'static str {
        match self {
            Api::Responses => "responses",
            Api::Chat => "chat",
        }
    }
}

fn default_max_model_calls() -> u32 {
    200
}

fn default_turn_timeout_seconds() -> u64 {
    7200
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq)]
#[serde(from = "ModelEntry")]
pub struct Model {
    pub id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub output: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cached_read: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cached_write: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub context_window: Option<u64>,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum ModelEntry {
    Id(String),
    Priced {
        id: String,
        input: Option<f64>,
        output: Option<f64>,
        cached_read: Option<f64>,
        cached_write: Option<f64>,
        context_window: Option<u64>,
    },
}

impl From<ModelEntry> for Model {
    fn from(entry: ModelEntry) -> Model {
        match entry {
            ModelEntry::Id(id) => Model {
                id,
                input: None,
                output: None,
                cached_read: None,
                cached_write: None,
                context_window: None,
            },
            ModelEntry::Priced {
                id,
                input,
                output,
                cached_read,
                cached_write,
                context_window,
            } => Model {
                id,
                input,
                output,
                cached_read,
                cached_write,
                context_window,
            },
        }
    }
}

#[derive(Debug, Clone, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Harness {
    pub command: Vec<String>,
    #[serde(default)]
    pub env_file: Option<PathBuf>,
}

impl Config {
    pub fn load(path: &Path) -> Result<Config, String> {
        let text = std::fs::read_to_string(path)
            .map_err(|e| format!("cannot read {}: {e}", path.display()))?;
        Config::parse(&text).map_err(|e| format!("{}: {e}", path.display()))
    }

    pub fn parse(text: &str) -> Result<Config, String> {
        let config: Config = serde_yaml_ng::from_str(text).map_err(|e| e.to_string())?;
        config.validate()?;
        Ok(config)
    }

    fn validate(&self) -> Result<(), String> {
        if !(self.matara_url.starts_with("ws://") || self.matara_url.starts_with("wss://")) {
            return Err("matara_url must start with ws:// or wss://".into());
        }
        if self.kept_messages == 0
            || self.kept_mebibytes == 0
            || self.ack_interval_milliseconds == 0
        {
            return Err(
                "kept_messages, kept_mebibytes and ack_interval_milliseconds must be at least 1"
                    .into(),
            );
        }
        if self.workbenches.network.as_deref() == Some("") {
            return Err("workbenches: network is empty".into());
        }
        if let Some(label) = [PROVIDER_LABEL, WORKBENCH_LABEL, OFFER_LABEL]
            .into_iter()
            .find(|label| self.workbenches.labels.contains_key(*label))
        {
            return Err(format!(
                "workbenches: label {label} is set by the provider itself"
            ));
        }
        let mut names = BTreeSet::new();
        for offer in &self.offers {
            if offer.name.is_empty() {
                return Err("an offer has an empty name".into());
            }
            if !names.insert(&offer.name) {
                return Err(format!("offer {} is listed twice", offer.name));
            }
            if offer.capacity == 0 {
                return Err(format!("offer {} has capacity 0", offer.name));
            }
            if offer.image.is_empty() {
                return Err(format!("offer {} has no image", offer.name));
            }
        }
        for (name, harness) in &self.harnesses.commands {
            if harness.command.is_empty() {
                return Err(format!("harness {name} has an empty command"));
            }
        }
        if let Some(ducktory) = &self.harnesses.ducktory {
            ducktory.validate()?;
        }
        Ok(())
    }
}

impl Ducktory {
    fn validate(&self) -> Result<(), String> {
        if self.env_file.is_some() != self.base_url.is_some() {
            return Err("harness ducktory: env_file and base_url go together".into());
        }
        if let Some(base_url) = &self.base_url {
            if !(base_url.starts_with("http://") || base_url.starts_with("https://")) {
                return Err(
                    "harness ducktory: base_url must start with http:// or https://".into(),
                );
            }
            if self.models.is_empty() {
                return Err("harness ducktory: models is empty".into());
            }
        }
        let mut ids = BTreeSet::new();
        for model in &self.models {
            if model.id.is_empty() {
                return Err("harness ducktory: a model has an empty id".into());
            }
            if !ids.insert(&model.id) {
                return Err(format!(
                    "harness ducktory: model {} is listed twice",
                    model.id
                ));
            }
            let prices = [
                model.input,
                model.output,
                model.cached_read,
                model.cached_write,
            ];
            if prices
                .into_iter()
                .flatten()
                .any(|p| !p.is_finite() || p < 0.0)
            {
                return Err(format!(
                    "harness ducktory: model {} has a price that is not a number of at least 0",
                    model.id
                ));
            }
        }
        if let Some(model) = self.models.iter().find(|m| m.context_window == Some(0)) {
            return Err(format!(
                "harness ducktory: model {} has context_window 0",
                model.id
            ));
        }
        if self.max_model_calls == 0 {
            return Err("harness ducktory: max_model_calls is 0".into());
        }
        if self.turn_timeout_seconds == 0 {
            return Err("harness ducktory: turn_timeout_seconds is 0".into());
        }
        Ok(())
    }
}

pub fn read_env_file(path: &Path) -> Result<Vec<String>, String> {
    let text = std::fs::read_to_string(path)
        .map_err(|e| format!("cannot read the env file {}: {e}", path.display()))?;
    Ok(parse_env(&text))
}

pub fn parse_env(text: &str) -> Vec<String> {
    text.lines()
        .filter_map(|line| {
            let line = line.trim();
            let line = line.strip_prefix("export ").map_or(line, str::trim_start);
            if line.is_empty() || line.starts_with('#') {
                return None;
            }
            let (name, value) = line.split_once('=')?;
            let name = name.trim();
            if name.is_empty() {
                return None;
            }
            let value = value.trim();
            let unquoted = ['"', '\'']
                .iter()
                .find_map(|q| value.strip_prefix(*q)?.strip_suffix(*q))
                .unwrap_or(value);
            Some(format!("{name}={unquoted}"))
        })
        .collect()
}

pub fn read_token(path: &Path) -> Result<String, String> {
    let text = std::fs::read_to_string(path)
        .map_err(|e| format!("cannot read the token file {}: {e}", path.display()))?;
    let token = text.trim();
    if token.is_empty() {
        return Err(format!("the token file {} is empty", path.display()));
    }
    Ok(token.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    const FULL: &str = r#"
matara_url: wss://matara.example.com/workbench-provider/v1/socket
token_file: /etc/matara/provider-token
offers:
  - name: general
    labels: { os: linux }
    capacity: 4
    image: ghcr.io/arig-si/matara-workbench:latest
harnesses:
  claude-code:
    command: [/opt/matara/bin/claude-agent-acp]
    env_file: /etc/matara/claude.env
"#;

    #[test]
    fn the_documented_file_parses() {
        let c = Config::parse(FULL).unwrap();
        assert_eq!(c.offers[0].capacity, 4);
        assert_eq!(c.offers[0].labels["os"], "linux");
        assert_eq!(
            c.harnesses.commands["claude-code"].env_file,
            Some(PathBuf::from("/etc/matara/claude.env"))
        );
    }

    #[test]
    fn workbenches_take_a_network_and_labels_of_their_own() {
        let with =
            |workbenches: &str| Config::parse(&format!("{FULL}workbenches: {workbenches}\n"));
        let set = with("{ network: n, labels: { a: b } }")
            .unwrap()
            .workbenches;
        assert_eq!(set.network.as_deref(), Some("n"));
        assert_eq!(set.labels["a"], "b");
        assert_eq!(
            Config::parse(FULL).unwrap().workbenches,
            Workbenches::default()
        );
        assert!(with("{ network: '' }").unwrap_err().contains("network"));
        assert!(with("{ netwrok: n }").unwrap_err().contains("netwrok"));
        for label in [PROVIDER_LABEL, WORKBENCH_LABEL, OFFER_LABEL] {
            let error = with(&format!("{{ labels: {{ {label}: x }} }}")).unwrap_err();
            assert!(error.contains(label), "{error}");
        }
    }

    #[test]
    fn harnesses_and_labels_are_optional() {
        let c = Config::parse(
            "matara_url: ws://localhost:4000/s\ntoken_file: t\noffers:\n  - {name: a, capacity: 1, image: x}\n",
        )
        .unwrap();
        assert!(c.harnesses == Harnesses::default() && c.offers[0].labels.is_empty());
    }

    #[test]
    fn an_env_file_has_one_variable_per_line() {
        let text =
            "# model\nANTHROPIC_API_KEY=sk-1\n\nexport A=\"x y\"\nB='z'\nC=a=b\n=nothing\njunk\n";
        assert_eq!(
            parse_env(text),
            ["ANTHROPIC_API_KEY=sk-1", "A=x y", "B=z", "C=a=b"]
        );
    }

    #[test]
    fn mistakes_are_named() {
        let bad = |from: &str, to: &str| Config::parse(&FULL.replace(from, to)).unwrap_err();
        assert!(bad("wss://", "https://").contains("matara_url"));
        assert!(bad("capacity: 4", "capacity: 0").contains("capacity 0"));
        assert!(bad("capacity: 4", "capcity: 4").contains("capcity"));
        assert!(bad("[/opt/matara/bin/claude-agent-acp]", "[]").contains("empty command"));
    }

    const DUCKTORY: &str = r#"
matara_url: wss://matara.example.com/workbench-provider/v1/socket
token_file: /etc/matara/provider-token
offers:
  - { name: general, capacity: 1, image: "alpine:3" }
harnesses:
  claude-code:
    command: [/opt/matara/bin/claude-agent-acp]
  ducktory:
    env_file: /etc/matara/ducktory.env
    base_url: https://api.openai.com/v1
    models:
      - gpt-5
      - { id: gpt-5-mini, input: 0.25, output: 2.0, cached_read: 0.025 }
"#;

    #[test]
    fn ducktory_has_its_own_settings_with_generous_limits() {
        let c = Config::parse(DUCKTORY).unwrap();
        let d = c.harnesses.ducktory.unwrap();
        assert_eq!(d.env_file, Some(PathBuf::from("/etc/matara/ducktory.env")));
        assert_eq!(d.models[0].id, "gpt-5");
        assert_eq!(d.models[0].input, None);
        assert_eq!(d.models[1].output, Some(2.0));
        assert_eq!(d.api, Api::Responses);
        assert_eq!(d.max_model_calls, 200);
        assert_eq!(d.turn_timeout_seconds, 7200);
        assert_eq!(d.data_dir, PathBuf::from("ducktory-data"));
        assert_eq!(d.models[0].context_window, None);
        assert!(c.harnesses.commands.contains_key("claude-code"));
        assert!(!c.harnesses.commands.contains_key("ducktory"));
    }

    #[test]
    fn ducktory_settings_are_checked() {
        let with = |old: &str, new: &str| Config::parse(&DUCKTORY.replace(old, new)).unwrap_err();
        assert!(with("https://api", "ftp://api").contains("base_url"));
        let no_models = DUCKTORY.replace(
            "    models:\n      - gpt-5\n      - { id: gpt-5-mini, input: 0.25, output: 2.0, cached_read: 0.025 }\n",
            "    models: []\n",
        );
        assert!(Config::parse(&no_models).unwrap_err().contains("models"));
        assert!(with("gpt-5-mini, input: 0.25", "gpt-5-mini, input: -1").contains("price"));
        assert!(with("{ id: gpt-5-mini", "{ id: gpt-5").contains("twice"));
        assert!(
            with("    base_url", "    max_model_calls: 0\n    base_url")
                .contains("max_model_calls")
        );
        assert!(
            with("gpt-5-mini, input", "gpt-5-mini, context_window: 0, input")
                .contains("context_window")
        );
        assert!(with("    base_url", "    api: completions\n    base_url").contains("completions"));
        assert!(with("    base_url", "    extra: 1\n    base_url").contains("extra"));
    }
}

#[cfg(test)]
mod kept_tests {
    use super::*;

    const BASE: &str =
        "matara_url: ws://x\ntoken_file: /t\noffers:\n  - {name: a, capacity: 1, image: i}\n";

    #[test]
    fn the_kept_messages_default_to_fifty_thousand_messages_or_128_mebibytes() {
        let config = Config::parse(BASE).unwrap();
        assert_eq!((config.kept_messages, config.kept_mebibytes), (50_000, 128));
        let config =
            Config::parse(&format!("{BASE}kept_messages: 50\nkept_mebibytes: 2\n")).unwrap();
        assert_eq!((config.kept_messages, config.kept_mebibytes), (50, 2));
        assert_eq!(config.ack_interval_milliseconds, 1000);
        assert!(Config::parse(&format!("{BASE}kept_messages: 0\n")).is_err());
        assert!(Config::parse(&format!("{BASE}ack_interval_milliseconds: 0\n")).is_err());
    }
}
