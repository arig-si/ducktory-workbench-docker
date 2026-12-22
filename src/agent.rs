use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use futures_util::StreamExt;
use serde_json::{Value, json};
use tokio::io::AsyncWriteExt;
use tokio::sync::mpsc::{UnboundedSender, unbounded_channel};

use crate::docker::{Exit, Process};
use crate::provider::Out;
use crate::rpc::{self, INVALID_PARAMS, MESSAGES_GONE, RpcError, UNKNOWN_AGENT};

pub const MAX_FRAME: usize = 8_000_000;

pub type Lost = Arc<dyn Fn() + Send + Sync>;

#[derive(Debug, Clone, Copy)]
pub struct Limits {
    pub messages: usize,
    pub bytes: usize,
    pub ack_interval: Duration,
}

impl Default for Limits {
    fn default() -> Self {
        Limits {
            messages: 50_000,
            bytes: 128 << 20,
            ack_interval: Duration::from_secs(1),
        }
    }
}

#[derive(Default)]
pub struct LineSplitter {
    buffer: Vec<u8>,
    skipping: bool,
}

impl LineSplitter {
    pub fn push(&mut self, bytes: &[u8]) -> Vec<String> {
        let mut lines = Vec::new();
        for part in bytes.split_inclusive(|b| *b == b'\n') {
            let complete = part.ends_with(b"\n");
            if !self.skipping {
                self.buffer
                    .extend_from_slice(part.strip_suffix(b"\n").unwrap_or(part));
                if self.buffer.len() > MAX_FRAME {
                    tracing::error!("dropping an agent line that is too long");
                    self.buffer.clear();
                    self.skipping = true;
                }
            }
            if complete {
                if !self.skipping {
                    lines.extend(self.take());
                }
                self.skipping = false;
            }
        }
        lines
    }

    pub fn finish(&mut self) -> Option<String> {
        if self.skipping {
            return None;
        }
        self.take()
    }

    fn take(&mut self) -> Option<String> {
        let bytes = std::mem::take(&mut self.buffer);
        let text = String::from_utf8_lossy(&bytes);
        let line = text.trim_end_matches('\r');
        (!line.trim().is_empty()).then(|| line.to_string())
    }
}

pub enum Delivery {
    Delivered,
    Ignored,
    OutOfOrder,
}

struct State {
    sent: u64,
    kept: VecDeque<(u64, String)>,
    kept_bytes: usize,
    received: u64,
    ack_scheduled: bool,
    attached: Option<Out>,
    exit: Option<Option<i64>>,
    closed: bool,
}

pub struct Agent {
    workbench_id: String,
    limits: Limits,
    state: Mutex<State>,
    stdin: UnboundedSender<String>,
    lost: Lost,
    lost_once: AtomicBool,
    stop: Mutex<Option<tokio::sync::oneshot::Sender<tokio::sync::oneshot::Sender<()>>>>,
}

fn client_message(workbench_id: &str, seq: u64, message: &str) -> String {
    rpc::notification(
        "client/message",
        json!({"workbenchId": workbench_id, "seq": seq, "message": message}),
    )
}

impl State {
    fn drop_through(&mut self, last_received: u64) {
        while let Some((seq, _)) = self.kept.front() {
            if *seq > last_received {
                break;
            }
            if let Some((_, line)) = self.kept.pop_front() {
                self.kept_bytes -= line.len();
            }
        }
    }
}

impl Agent {
    pub fn start(
        workbench_id: String,
        mut process: Process,
        limits: Limits,
        lost: Lost,
    ) -> Arc<Agent> {
        let (stdin, mut lines) = unbounded_channel::<String>();
        let stop = Mutex::new(process.stop.take());
        let agent = Arc::new(Agent {
            workbench_id,
            limits,
            state: Mutex::new(State {
                sent: 0,
                kept: VecDeque::new(),
                kept_bytes: 0,
                received: 0,
                ack_scheduled: false,
                attached: None,
                exit: None,
                closed: false,
            }),
            stdin,
            lost,
            lost_once: AtomicBool::new(false),
            stop,
        });

        let Process {
            stdin: mut writer,
            stdout,
            exit,
            ..
        } = process;
        let weak: Weak<Agent> = Arc::downgrade(&agent);
        tokio::spawn(async move {
            while let Some(line) = lines.recv().await {
                let mut bytes = line.into_bytes();
                bytes.push(b'\n');
                if writer.write_all(&bytes).await.is_err() || writer.flush().await.is_err() {
                    tracing::warn!("writing to the agent failed");
                    if let Some(agent) = weak.upgrade() {
                        agent.lose();
                    }
                    break;
                }
            }
        });
        let reader = Arc::clone(&agent);
        tokio::spawn(async move {
            let mut stdout = stdout;
            let mut splitter = LineSplitter::default();
            let mut broken = false;
            while let Some(chunk) = stdout.next().await {
                match chunk {
                    Ok(chunk) => {
                        for line in splitter.push(&chunk) {
                            reader.push(line);
                        }
                    }
                    Err(e) => {
                        tracing::warn!(error = %e, "reading from the agent failed");
                        broken = true;
                        break;
                    }
                }
            }
            if !broken {
                if let Some(line) = splitter.finish() {
                    reader.push(line);
                }
                match exit.await {
                    Exit::Gone(code) => reader.finish(code),
                    Exit::Running => broken = true,
                }
            }
            if broken {
                reader.lose();
            }
        });
        agent
    }

    fn push(&self, line: String) {
        let mut state = self.state.lock().unwrap();
        if state.closed {
            return;
        }
        let seq = state.sent + 1;
        let frame = client_message(&self.workbench_id, seq, &line);
        if frame.len() > MAX_FRAME {
            tracing::error!(workbench = %self.workbench_id, bytes = frame.len(), "dropping an agent message that does not fit in one frame");
            return;
        }
        state.sent = seq;
        state.kept_bytes += line.len();
        if let Some(out) = &state.attached
            && out.send(frame).is_err()
        {
            state.attached = None;
        }
        state.kept.push_back((seq, line));
        while state.kept.len() > self.limits.messages || state.kept_bytes > self.limits.bytes {
            let Some((_, dropped)) = state.kept.pop_front() else {
                break;
            };
            state.kept_bytes -= dropped.len();
        }
    }

    fn finish(&self, code: Option<i64>) {
        let mut state = self.state.lock().unwrap();
        if state.closed {
            return;
        }
        state.exit = Some(code);
        if let Some(out) = &state.attached {
            let _ = out.send(self.exited(code));
        }
    }

    fn lose(&self) {
        if self.state.lock().unwrap().closed || self.lost_once.swap(true, Ordering::SeqCst) {
            return;
        }
        (self.lost)();
    }

    fn stop_process(&self) -> Option<tokio::sync::oneshot::Receiver<()>> {
        let stop = self.stop.lock().unwrap().take()?;
        let (done, ended) = tokio::sync::oneshot::channel();
        stop.send(done).ok()?;
        Some(ended)
    }

    pub async fn close_and_wait(&self) {
        let ended = self.stop_process();
        self.mark_closed();
        if let Some(ended) = ended {
            let _ = ended.await;
        }
    }

    pub fn has_exited(&self) -> bool {
        let state = self.state.lock().unwrap();
        state.closed || state.exit.is_some()
    }

    pub fn gone(&self) {
        self.stop_process();
        let mut state = self.state.lock().unwrap();
        if state.closed {
            return;
        }
        if let Some(out) = &state.attached {
            let _ = out.send(self.exited(None));
        }
        state.closed = true;
        state.attached = None;
    }

    fn exited(&self, code: Option<i64>) -> String {
        let mut params = json!({"workbenchId": self.workbench_id});
        if let Some(code) = code {
            params["exitCode"] = json!(code);
        }
        rpc::notification("agent/exited", params)
    }

    pub fn attach(
        &self,
        request_id: &Value,
        out: &Out,
        last_received: u64,
    ) -> Result<(), RpcError> {
        let mut state = self.state.lock().unwrap();
        if state.closed {
            return Err(RpcError::new(UNKNOWN_AGENT));
        }
        if last_received > state.sent {
            return Err(RpcError::new(INVALID_PARAMS));
        }
        let first_kept = state.sent + 1 - state.kept.len() as u64;
        if first_kept > last_received + 1 {
            return Err(RpcError::new(MESSAGES_GONE));
        }
        state.drop_through(last_received);
        if out.is_closed() {
            return Ok(());
        }
        let _ = out.send(rpc::result(
            request_id,
            json!({"lastReceived": state.received}),
        ));
        for (seq, line) in &state.kept {
            let _ = out.send(client_message(&self.workbench_id, *seq, line));
        }
        if let Some(code) = state.exit {
            let _ = out.send(self.exited(code));
        }
        state.attached = Some(out.clone());
        Ok(())
    }

    pub fn detach(&self) {
        self.state.lock().unwrap().attached = None;
    }

    pub fn deliver(self: &Arc<Self>, params: &Value) -> Delivery {
        let (Some(seq), Some(message)) = (
            params.get("seq").and_then(Value::as_u64),
            params.get("message").and_then(Value::as_str),
        ) else {
            return Delivery::Ignored;
        };
        let mut state = self.state.lock().unwrap();
        if state.closed || state.attached.is_none() || state.exit.is_some() {
            return Delivery::Ignored;
        }
        if seq != state.received + 1 {
            tracing::warn!(workbench = %self.workbench_id, seq, expected = state.received + 1, "an agent message is out of order");
            return Delivery::OutOfOrder;
        }
        state.received = seq;
        let line = message.replace(['\r', '\n'], " ");
        let _ = self.stdin.send(line);
        if !state.ack_scheduled {
            state.ack_scheduled = true;
            let agent = Arc::downgrade(self);
            let interval = self.limits.ack_interval;
            tokio::spawn(async move {
                tokio::time::sleep(interval).await;
                if let Some(agent) = agent.upgrade() {
                    agent.ack();
                }
            });
        }
        Delivery::Delivered
    }

    fn ack(&self) {
        let mut state = self.state.lock().unwrap();
        state.ack_scheduled = false;
        if let Some(out) = &state.attached {
            let _ = out.send(rpc::notification(
                "messages/ack",
                json!({"workbenchId": self.workbench_id, "lastReceived": state.received}),
            ));
        }
    }

    pub fn confirm(&self, last_received: u64) {
        let mut state = self.state.lock().unwrap();
        if last_received <= state.sent {
            state.drop_through(last_received);
        }
    }

    pub fn close(&self) {
        self.stop_process();
        self.mark_closed();
    }

    fn mark_closed(&self) {
        let mut state = self.state.lock().unwrap();
        state.closed = true;
        state.attached = None;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn output_is_split_into_lines_across_chunks() {
        let mut s = LineSplitter::default();
        assert_eq!(s.push(b"{\"a\":1}\n{\"b\""), ["{\"a\":1}"]);
        assert_eq!(s.push(b":2}\r\n\n  \nlast"), ["{\"b\":2}"]);
        assert_eq!(s.finish().as_deref(), Some("last"));
        assert_eq!(s.finish(), None);
    }

    #[test]
    fn a_line_that_is_too_long_is_dropped_whole() {
        let mut s = LineSplitter::default();
        let big = vec![b'x'; MAX_FRAME + 1];
        assert!(s.push(&big).is_empty());
        assert!(s.push(b"more\nnext\n").len() == 1);
    }
}
