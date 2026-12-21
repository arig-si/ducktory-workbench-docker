use std::sync::Arc;

use serde_json::{Value, json};

use crate::config::Config;
use crate::rpc::{METHOD_NOT_FOUND, Request, RpcError};

pub struct Provider {
    offers: Value,
}

impl Provider {
    pub fn new(config: &Config) -> Arc<Provider> {
        let offers = config
            .offers
            .iter()
            .map(|o| json!({"name": o.name, "labels": o.labels, "capacity": o.capacity}))
            .collect::<Vec<_>>();
        Arc::new(Provider {
            offers: json!({ "offers": offers }),
        })
    }

    pub async fn handle(&self, request: &Request) -> Result<Value, RpcError> {
        match request.method.as_str() {
            "offers/list" => Ok(self.offers.clone()),
            _ => Err(RpcError::new(METHOD_NOT_FOUND)),
        }
    }
}
