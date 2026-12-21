use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use futures_util::{SinkExt, StreamExt};
use tokio::net::TcpStream;
use tokio::time::{Instant, MissedTickBehavior, interval};
use tokio_tungstenite::tungstenite::Error as WsError;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::HeaderValue;
use tokio_tungstenite::tungstenite::http::header::AUTHORIZATION;
use tokio_tungstenite::tungstenite::protocol::Message;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async};

use crate::config::read_token;
use crate::provider::Provider;
use crate::rpc::{self, Incoming};

const INITIALIZE_ID: i64 = 1;

#[derive(Debug, Clone)]
pub struct Timing {
    pub backoff_base: Duration,
    pub backoff_max: Duration,
    pub ping_every: Duration,
    pub initialize_within: Duration,
    pub replaced_wait: Duration,
}

impl Default for Timing {
    fn default() -> Self {
        Timing {
            backoff_base: Duration::from_secs(1),
            backoff_max: Duration::from_secs(60),
            ping_every: Duration::from_secs(30),
            initialize_within: Duration::from_secs(10),
            replaced_wait: Duration::from_secs(300),
        }
    }
}

#[derive(Debug, PartialEq)]
pub enum Ended {
    Closed {
        code: Option<u16>,
        initialized: bool,
    },
    Rejected(u16),
    Failed(String),
}

#[derive(Debug, PartialEq)]
pub enum Next {
    Immediately,
    Backoff,
    After(Duration),
    Stop(String),
}

pub fn next_step(ended: &Ended, timing: &Timing) -> Next {
    match ended {
        Ended::Closed {
            code: Some(4000), ..
        } => Next::Immediately,
        Ended::Closed {
            code: Some(4002), ..
        } => Next::After(timing.replaced_wait),
        Ended::Closed {
            code: Some(code @ (1003 | 1007 | 1009 | 4001)),
            ..
        } => Next::Stop(format!(
            "the server closed the connection with {code}: the provider is at fault"
        )),
        Ended::Rejected(400) => {
            Next::Stop("the server answered 400: the provider's upgrade request is at fault".into())
        }
        _ => Next::Backoff,
    }
}

pub struct Backoff {
    next: Duration,
    base: Duration,
    max: Duration,
}

impl Backoff {
    pub fn new(timing: &Timing) -> Self {
        Backoff {
            next: timing.backoff_base,
            base: timing.backoff_base,
            max: timing.backoff_max,
        }
    }

    pub fn reset(&mut self) {
        self.next = self.base;
    }

    pub fn wait(&mut self) -> Duration {
        let wait = self.next;
        self.next = (self.next * 2).min(self.max);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.subsec_nanos());
        wait + wait.mul_f64(f64::from(nanos % 1000) / 4000.0)
    }
}

pub async fn run(
    provider: Arc<Provider>,
    url: String,
    token_file: PathBuf,
    timing: Timing,
) -> Result<(), String> {
    let mut backoff = Backoff::new(&timing);
    loop {
        let ended = match read_token(&token_file) {
            Ok(token) => session(&provider, &url, &token, &timing).await,
            Err(e) => Ended::Failed(e),
        };
        if matches!(
            ended,
            Ended::Closed {
                initialized: true,
                ..
            }
        ) {
            backoff.reset();
        }
        match ended {
            Ended::Rejected(401)
            | Ended::Closed {
                code: Some(4003), ..
            } => {
                tracing::error!("the token was refused; waiting for a new one in the token file")
            }
            ref other => tracing::warn!(?other, "the connection ended"),
        }
        let wait = match next_step(&ended, &timing) {
            Next::Stop(reason) => return Err(reason),
            Next::Immediately => {
                backoff.reset();
                Duration::ZERO
            }
            Next::Backoff => backoff.wait(),
            Next::After(wait) => wait,
        };
        tokio::time::sleep(wait).await;
    }
}

async fn session(provider: &Arc<Provider>, url: &str, token: &str, timing: &Timing) -> Ended {
    let mut request = match url.into_client_request() {
        Ok(r) => r,
        Err(e) => return Ended::Failed(format!("bad matara_url: {e}")),
    };
    match HeaderValue::from_str(&format!("Bearer {token}")) {
        Ok(mut value) => {
            value.set_sensitive(true);
            request.headers_mut().insert(AUTHORIZATION, value);
        }
        Err(_) => return Ended::Failed("the token is not a valid header value".into()),
    }
    let mut ws = match connect_async(request).await {
        Ok((ws, _)) => ws,
        Err(WsError::Http(response)) => return Ended::Rejected(response.status().as_u16()),
        Err(e) => return Ended::Failed(e.to_string()),
    };
    let init = rpc::request(
        INITIALIZE_ID,
        "initialize",
        serde_json::json!({"protocolVersion": 1}),
    );
    if let Err(e) = ws.send(Message::text(init)).await {
        return Ended::Failed(e.to_string());
    }

    let ended = talk(&mut ws, provider, timing).await;
    provider.disconnected();
    ended
}

async fn talk(
    ws: &mut WebSocketStream<MaybeTlsStream<TcpStream>>,
    provider: &Arc<Provider>,
    timing: &Timing,
) -> Ended {
    let deadline = Instant::now() + timing.initialize_within;
    let mut initialized = false;
    let (out, mut outgoing) = tokio::sync::mpsc::unbounded_channel::<String>();
    let mut ping = interval(timing.ping_every);
    ping.set_missed_tick_behavior(MissedTickBehavior::Delay);
    ping.tick().await;

    loop {
        let message = tokio::select! {
            _ = tokio::time::sleep_until(deadline), if !initialized => {
                tracing::warn!("the server did not answer initialize in time");
                return Ended::Closed { code: None, initialized };
            }
            Some(text) = outgoing.recv() => {
                if let Err(e) = ws.send(Message::text(text)).await {
                    tracing::warn!(error = %e, "sending failed");
                    return Ended::Closed { code: None, initialized };
                }
                continue;
            }
            _ = ping.tick() => {
                if let Err(e) = ws.send(Message::Ping(Default::default())).await {
                    tracing::warn!(error = %e, "sending a ping failed");
                    return Ended::Closed { code: None, initialized };
                }
                continue;
            }
            message = ws.next() => message,
        };
        let text = match message {
            Some(Ok(Message::Text(text))) => text,
            Some(Ok(Message::Close(frame))) => {
                return Ended::Closed {
                    code: frame.map(|f| u16::from(f.code)),
                    initialized,
                };
            }
            Some(Ok(_)) => continue,
            Some(Err(WsError::ConnectionClosed | WsError::AlreadyClosed)) | None => {
                return Ended::Closed {
                    code: None,
                    initialized,
                };
            }
            Some(Err(e)) => {
                tracing::warn!(error = %e, "the connection failed");
                return Ended::Closed {
                    code: None,
                    initialized,
                };
            }
        };
        match rpc::parse(&text) {
            Incoming::Request(request) if initialized => {
                let provider = Arc::clone(provider);
                let out = out.clone();
                tokio::spawn(async move {
                    let reply = provider.handle(&request, &out).await;
                    let _ = out.send(match reply.result {
                        Ok(result) => rpc::result(&request.id, result),
                        Err(e) => rpc::error(&request.id, &e),
                    });
                    if let Some(after) = reply.after {
                        tokio::spawn(after);
                    }
                });
            }
            Incoming::Notification { method, params } if initialized => {
                provider.notification(&method, &params);
            }
            Incoming::Invalid { id, error } => {
                let _ = out.send(rpc::error(&id, &error));
            }
            Incoming::Reply { id, result } if id == INITIALIZE_ID && !initialized => match result {
                Ok(result) => {
                    let Some(id) = result["workbenchProvider"]["id"].as_str() else {
                        tracing::error!("the initialize result has no workbenchProvider.id");
                        return Ended::Closed {
                            code: None,
                            initialized,
                        };
                    };
                    provider.connected(id, out.clone()).await;
                    initialized = true;
                }
                Err(error) => tracing::error!(%error, "the server refused initialize"),
            },
            _ => {}
        }
    }
}
