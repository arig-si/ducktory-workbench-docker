use std::{path::PathBuf, time::Duration};

use serde::Deserialize;

#[derive(Debug, Clone, Deserialize, PartialEq)]
pub struct Model {
    pub id: String,
    pub input: Option<f64>,
    pub output: Option<f64>,
    pub cached_read: Option<f64>,
    pub cached_write: Option<f64>,
    pub context_window: Option<u64>,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Api {
    Chat,
    Responses,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Settings {
    pub container: String,
    pub api_key: String,
    pub base_url: String,
    pub api: Api,
    pub models: Vec<Model>,
    pub max_model_calls: u32,
    pub turn_timeout: Duration,
    pub sessions_dir: PathBuf,
}

impl Settings {
    pub fn from_env() -> Result<Settings, String> {
        Settings::from_lookup(|name| std::env::var(name).ok())
    }

    pub fn from_lookup(get: impl Fn(&str) -> Option<String>) -> Result<Settings, String> {
        let need = |name: &str| {
            get(name)
                .filter(|value| !value.trim().is_empty())
                .ok_or_else(|| format!("{name} is not set"))
        };
        let number = |name: &str| {
            need(name)?
                .trim()
                .parse::<u64>()
                .map_err(|_| format!("{name} is not a number"))
        };
        let models: Vec<Model> = serde_json::from_str(&need("DUCKTORY_MODELS")?)
            .map_err(|e| format!("DUCKTORY_MODELS: {e}"))?;
        if models.is_empty() {
            return Err("DUCKTORY_MODELS is empty".into());
        }
        let api = match get("DUCKTORY_API").as_deref() {
            None | Some("responses") => Api::Responses,
            Some("chat") => Api::Chat,
            Some(other) => return Err(format!("DUCKTORY_API is {other}, not chat or responses")),
        };
        Ok(Settings {
            container: need("DUCKTORY_CONTAINER")?,
            api_key: need("DUCKTORY_API_KEY")?.trim().to_string(),
            base_url: need("DUCKTORY_BASE_URL")?,
            api,
            models,
            max_model_calls: u32::try_from(number("DUCKTORY_MAX_MODEL_CALLS")?)
                .map_err(|_| "DUCKTORY_MAX_MODEL_CALLS is too large".to_string())?,
            turn_timeout: Duration::from_secs(number("DUCKTORY_TURN_TIMEOUT_SECONDS")?),
            sessions_dir: PathBuf::from(need("DUCKTORY_SESSIONS_DIR")?),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn lookup<'a>(pairs: &'a [(&'a str, &'a str)]) -> impl Fn(&str) -> Option<String> + 'a {
        move |name| {
            pairs
                .iter()
                .find(|(n, _)| *n == name)
                .map(|(_, v)| v.to_string())
        }
    }

    const FULL: [(&str, &str); 7] = [
        ("DUCKTORY_CONTAINER", "abc123"),
        ("DUCKTORY_API_KEY", "sk-1\n"),
        ("DUCKTORY_BASE_URL", "https://x/v1"),
        (
            "DUCKTORY_MODELS",
            r#"[{"id":"a"},{"id":"b","input":1.5,"context_window":128000}]"#,
        ),
        ("DUCKTORY_MAX_MODEL_CALLS", "200"),
        ("DUCKTORY_TURN_TIMEOUT_SECONDS", "7200"),
        ("DUCKTORY_SESSIONS_DIR", "/s/wb"),
    ];

    #[test]
    fn settings_come_from_the_environment() {
        let settings = Settings::from_lookup(lookup(&FULL)).unwrap();
        assert_eq!(settings.container, "abc123");
        assert_eq!(settings.api_key, "sk-1");
        assert_eq!(settings.api, Api::Responses);
        assert_eq!(settings.models[1].input, Some(1.5));
        assert_eq!(settings.models[0].output, None);
        assert_eq!(settings.models[1].context_window, Some(128000));
        assert_eq!(settings.sessions_dir, PathBuf::from("/s/wb"));
        assert_eq!(settings.max_model_calls, 200);
        assert_eq!(settings.turn_timeout, Duration::from_secs(7200));
    }

    #[test]
    fn a_missing_or_wrong_setting_is_named() {
        for (index, (name, _)) in FULL.iter().enumerate() {
            let mut rest = FULL.to_vec();
            rest.remove(index);
            let error = Settings::from_lookup(lookup(&rest)).unwrap_err();
            assert!(error.contains(name), "{error}");
        }
        let mut wrong = FULL.to_vec();
        wrong.push(("DUCKTORY_API", "completions"));
        assert!(
            Settings::from_lookup(lookup(&wrong))
                .unwrap_err()
                .contains("DUCKTORY_API")
        );
        let mut chat = FULL.to_vec();
        chat.push(("DUCKTORY_API", "chat"));
        assert_eq!(Settings::from_lookup(lookup(&chat)).unwrap().api, Api::Chat);
    }
}
