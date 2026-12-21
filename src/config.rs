use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use serde::Deserialize;

#[derive(Debug, Clone, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub matara_url: String,
    pub token_file: PathBuf,
    pub offers: Vec<Offer>,
    #[serde(default)]
    pub harnesses: BTreeMap<String, Harness>,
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
        for (name, harness) in &self.harnesses {
            if harness.command.is_empty() {
                return Err(format!("harness {name} has an empty command"));
            }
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
            c.harnesses["claude-code"].env_file,
            Some(PathBuf::from("/etc/matara/claude.env"))
        );
    }

    #[test]
    fn harnesses_and_labels_are_optional() {
        let c = Config::parse(
            "matara_url: ws://localhost:4000/s\ntoken_file: t\noffers:\n  - {name: a, capacity: 1, image: x}\n",
        )
        .unwrap();
        assert!(c.harnesses.is_empty() && c.offers[0].labels.is_empty());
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
}
