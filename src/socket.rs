use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use futures_util::{SinkExt, StreamExt};
use tokio::time::{Instant, MissedTickBehavior, interval, sleep_until, timeout};
use tokio_tungstenite::tungstenite::Error as WsError;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::HeaderValue;
use tokio_tungstenite::tungstenite::http::header::AUTHORIZATION;
use tokio_tungstenite::tungstenite::protocol::Message;
use tokio_tungstenite::{Connector, connect_async_tls_with_config};

use crate::config::read_token;
use crate::provider::Provider;
use crate::rpc::{self, INVALID_REQUEST, Incoming, RpcError};

const INITIALIZE_ID: i64 = 1;

#[derive(Debug, Clone)]
pub struct Timing {
    pub backoff_base: Duration,
    pub backoff_max: Duration,
    pub stable_after: Duration,
    pub connect_within: Duration,
    pub ping_every: Duration,
    pub silence_limit: Duration,
    pub initialize_within: Duration,
    pub refusal_grace: Duration,
    pub replaced_wait: Duration,
}

impl Default for Timing {
    fn default() -> Self {
        Timing {
            backoff_base: Duration::from_secs(1),
            backoff_max: Duration::from_secs(60),
            stable_after: Duration::from_secs(60),
            connect_within: Duration::from_secs(15),
            ping_every: Duration::from_secs(30),
            silence_limit: Duration::from_secs(90),
            initialize_within: Duration::from_secs(10),
            refusal_grace: Duration::from_secs(2),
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
    Backoff,
    After(Duration),
    Stop(String),
}

pub fn next_step(ended: &Ended, timing: &Timing) -> Next {
    match ended {
        Ended::Closed {
            code: Some(4000), ..
        } => Next::After(timing.backoff_base),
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

pub struct Settings {
    pub url: String,
    pub token_file: PathBuf,
    pub timing: Timing,
    pub tls: Option<Arc<rustls::ClientConfig>>,
}

pub async fn run(provider: Arc<Provider>, settings: Settings) -> Result<(), String> {
    #[allow(deprecated)]
    let _ = rustls::crypto::ring::default_provider().install_default();
    let timing = &settings.timing;
    let mut backoff = Backoff::new(timing);
    loop {
        let started = Instant::now();
        let ended = match read_token(&settings.token_file) {
            Ok(token) => session(&provider, &settings, &token).await,
            Err(e) => Ended::Failed(e),
        };
        if matches!(
            ended,
            Ended::Closed {
                initialized: true,
                ..
            }
        ) && started.elapsed() >= timing.stable_after
        {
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
        let wait = match next_step(&ended, timing) {
            Next::Stop(reason) => return Err(reason),
            Next::Backoff => backoff.wait(),
            Next::After(wait) => wait,
        };
        tokio::time::sleep(wait).await;
    }
}

async fn session(provider: &Arc<Provider>, settings: &Settings, token: &str) -> Ended {
    let mut request = match settings.url.as_str().into_client_request() {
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
    let connector = settings.tls.clone().map(Connector::Rustls);
    let connecting = connect_async_tls_with_config(request, None, false, connector);
    let ws = match timeout(settings.timing.connect_within, connecting).await {
        Err(_) => return Ended::Failed("connecting took too long".into()),
        Ok(Ok((ws, _))) => ws,
        Ok(Err(WsError::Http(response))) => return Ended::Rejected(response.status().as_u16()),
        Ok(Err(e)) => return Ended::Failed(e.to_string()),
    };
    let ended = talk(ws, provider, &settings.timing).await;
    provider.disconnected();
    ended
}

fn closed(initialized: bool) -> Ended {
    Ended::Closed {
        code: None,
        initialized,
    }
}

async fn talk<S>(
    ws: tokio_tungstenite::WebSocketStream<S>,
    provider: &Arc<Provider>,
    timing: &Timing,
) -> Ended
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    let (mut sink, mut stream) = ws.split();
    let (out, mut outgoing) = tokio::sync::mpsc::unbounded_channel::<String>();
    let (control, mut controls) = tokio::sync::mpsc::unbounded_channel::<Message>();
    let init = rpc::request(
        INITIALIZE_ID,
        "initialize",
        serde_json::json!({"protocolVersion": 1}),
    );
    let _ = control.send(Message::text(init));

    let ping_every = timing.ping_every;
    let send_within = timing.silence_limit;
    let mut writer = tokio::spawn(async move {
        let mut ping = interval(ping_every);
        ping.set_missed_tick_behavior(MissedTickBehavior::Delay);
        ping.tick().await;
        loop {
            let message = tokio::select! {
                Some(message) = controls.recv() => message,
                Some(text) = outgoing.recv() => Message::text(text),
                _ = ping.tick() => Message::Ping(Default::default()),
                else => return,
            };
            match timeout(send_within, sink.send(message)).await {
                Ok(Ok(())) => {}
                _ => return,
            }
        }
    });

    let mut initialized = false;
    let mut refused = false;
    let mut deadline = Instant::now() + timing.initialize_within;
    let mut last_inbound = Instant::now();
    let ended = loop {
        let message = tokio::select! {
            _ = sleep_until(deadline), if !initialized => {
                tracing::warn!("the server did not complete initialize in time");
                break closed(initialized);
            }
            _ = sleep_until(last_inbound + timing.silence_limit) => {
                tracing::warn!("nothing came from the server for too long");
                break closed(initialized);
            }
            _ = &mut writer => {
                tracing::warn!("sending to the server failed");
                break closed(initialized);
            }
            message = stream.next() => message,
        };
        last_inbound = Instant::now();
        let text = match message {
            Some(Ok(Message::Text(text))) => text,
            Some(Ok(Message::Close(frame))) => {
                break Ended::Closed {
                    code: frame.map(|f| u16::from(f.code)),
                    initialized,
                };
            }
            Some(Ok(Message::Ping(payload))) => {
                let _ = control.send(Message::Pong(payload));
                continue;
            }
            Some(Ok(_)) => continue,
            Some(Err(e)) => {
                if !matches!(e, WsError::ConnectionClosed | WsError::AlreadyClosed) {
                    tracing::warn!(error = %e, "the connection failed");
                }
                break closed(initialized);
            }
            None => break closed(initialized),
        };
        match rpc::parse(&text) {
            Incoming::Request(request) if initialized => {
                let provider = Arc::clone(provider);
                let out = out.clone();
                tokio::spawn(async move {
                    let reply = provider.handle(&request, &out).await;
                    if !reply.sent {
                        let _ = out.send(match reply.result {
                            Ok(result) => rpc::result(&request.id, result),
                            Err(e) => rpc::error(&request.id, &e),
                        });
                    }
                    if let Some(after) = reply.after {
                        tokio::spawn(after);
                    }
                });
            }
            Incoming::Request(request) => {
                let error = RpcError::new(INVALID_REQUEST).with_data("not initialized");
                let _ = out.send(rpc::error(&request.id, &error));
            }
            Incoming::Notification { method, params } if initialized => {
                if !provider.notification(&method, &params) {
                    tracing::warn!("closing the connection so that the next attach starts over");
                    break closed(initialized);
                }
            }
            Incoming::Invalid { id, error } => {
                let _ = out.send(rpc::error(&id, &error));
            }
            Incoming::Reply { id, result } if id == INITIALIZE_ID && !initialized && !refused => {
                match initialized_as(&result) {
                    Ok(provider_id) => {
                        provider.connected(&provider_id, out.clone()).await;
                        initialized = true;
                    }
                    Err(reason) => {
                        tracing::error!(%reason, "the server refused initialize");
                        refused = true;
                        deadline = Instant::now() + timing.refusal_grace;
                    }
                }
            }
            _ => {}
        }
    };
    writer.abort();
    ended
}

fn initialized_as(result: &Result<serde_json::Value, serde_json::Value>) -> Result<String, String> {
    let result = result.as_ref().map_err(|error| error.to_string())?;
    if result["protocolVersion"] != 1 {
        return Err(format!(
            "the server speaks protocol {}",
            result["protocolVersion"]
        ));
    }
    result["workbenchProvider"]["id"]
        .as_str()
        .map(str::to_string)
        .ok_or_else(|| "the result has no workbenchProvider.id".into())
}
