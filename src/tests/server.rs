use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::handshake::server::{ErrorResponse, Request, Response};
use tokio_tungstenite::tungstenite::http::StatusCode;
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use tokio_tungstenite::tungstenite::protocol::{CloseFrame, Message};
use tokio_tungstenite::{WebSocketStream, accept_hdr_async};

pub const WAIT: Duration = Duration::from_secs(10);

pub struct Server {
    listener: TcpListener,
    pub url: String,
    reject: Arc<Mutex<Option<StatusCode>>>,
}

impl Server {
    pub async fn start() -> Server {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!(
            "ws://{}/workbench-provider/v1/socket",
            listener.local_addr().unwrap()
        );
        Server {
            listener,
            url,
            reject: Arc::default(),
        }
    }

    pub fn reject_with(&self, status: Option<StatusCode>) {
        *self.reject.lock().unwrap() = status;
    }

    pub async fn accept(&self) -> Conn {
        let (tcp, _) = timeout(WAIT, self.listener.accept())
            .await
            .expect("the provider did not connect")
            .unwrap();
        self.upgrade(tcp).await.expect("upgrade")
    }

    pub async fn accept_rejected(&self) {
        let (tcp, _) = timeout(WAIT, self.listener.accept())
            .await
            .expect("the provider did not connect")
            .unwrap();
        assert!(self.upgrade(tcp).await.is_err());
    }

    async fn upgrade(&self, tcp: TcpStream) -> Result<Conn, ()> {
        let reject = *self.reject.lock().unwrap();
        let token = Arc::new(Mutex::new(String::new()));
        let seen = Arc::clone(&token);
        let callback =
            move |request: &Request, response: Response| -> Result<Response, ErrorResponse> {
                let header = request
                    .headers()
                    .get("authorization")
                    .and_then(|v| v.to_str().ok());
                *seen.lock().unwrap() = header.unwrap_or_default().to_string();
                match reject {
                    Some(status) => {
                        let mut response = ErrorResponse::new(None);
                        *response.status_mut() = status;
                        Err(response)
                    }
                    None => Ok(response),
                }
            };
        let ws = accept_hdr_async(tcp, callback).await.map_err(|_| ())?;
        let authorization = token.lock().unwrap().clone();
        Ok(Conn {
            ws,
            authorization,
            next_id: 100,
        })
    }
}

pub struct Conn {
    ws: WebSocketStream<TcpStream>,
    pub authorization: String,
    next_id: i64,
}

impl Conn {
    pub async fn recv(&mut self) -> Message {
        timeout(WAIT, self.ws.next())
            .await
            .expect("nothing arrived")
            .expect("the connection ended")
            .expect("websocket error")
    }

    pub async fn recv_json(&mut self) -> Value {
        loop {
            match self.recv().await {
                Message::Text(text) => return serde_json::from_str(&text).unwrap(),
                Message::Ping(_) | Message::Pong(_) => continue,
                other => panic!("unexpected {other:?}"),
            }
        }
    }

    pub async fn send_json(&mut self, value: Value) {
        self.ws
            .send(Message::text(value.to_string()))
            .await
            .unwrap();
    }

    pub async fn initialize(&mut self) -> Value {
        self.initialize_as("wprv_01h455vb4pex5vsknk084sn02q").await
    }

    pub async fn initialize_as(&mut self, provider_id: &str) -> Value {
        let request = self.recv_json().await;
        assert_eq!(request["method"], "initialize");
        assert_eq!(request["params"], json!({"protocolVersion": 1}));
        self.send_json(json!({"jsonrpc": "2.0", "id": request["id"], "result": {
            "protocolVersion": 1,
            "workbenchProvider": {"id": provider_id, "name": "home"}
        }}))
        .await;
        request
    }

    pub async fn call(&mut self, method: &str, params: Value) -> Value {
        self.next_id += 1;
        let id = self.next_id;
        self.send_json(json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params}))
            .await;
        loop {
            let message = self.recv_json().await;
            if message["id"] == json!(id) {
                return message;
            }
        }
    }

    pub async fn notify(&mut self, method: &str, params: Value) {
        self.send_json(json!({"jsonrpc": "2.0", "method": method, "params": params}))
            .await;
    }

    pub async fn close(mut self, code: u16) {
        let frame = CloseFrame {
            code: CloseCode::from(code),
            reason: "".into(),
        };
        let _ = self.ws.send(Message::Close(Some(frame))).await;
        let _ = timeout(Duration::from_secs(2), self.ws.next()).await;
    }

    pub async fn drop_hard(self) {
        drop(self.ws);
    }

    pub async fn next_ping(&mut self) {
        loop {
            if let Message::Ping(_) = self.recv().await {
                return;
            }
        }
    }
}
