use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use futures_util::StreamExt;
use serde_json::{Value, json};
use tokio::io::AsyncWriteExt;
use tokio::sync::mpsc::{UnboundedSender, unbounded_channel};

use crate::docker::Process;
use crate::provider::Out;
use crate::rpc::{self, INVALID_PARAMS, MESSAGES_GONE, RpcError};

const MAX_LINE: usize = 7_000_000;

#[derive(Debug, Clone, Copy)]
pub struct Limits {
    pub messages: usize,
    pub bytes: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Limits {
            messages: 1000,
            bytes: 16 << 20,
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
                if self.buffer.len() > MAX_LINE {
                    tracing::warn!("dropping an agent line that is too long");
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

struct State {
    sent: u64,
    kept: VecDeque<(u64, String)>,
    kept_bytes: usize,
    received: u64,
    attached: Option<Out>,
    exit: Option<Option<i64>>,
    closed: bool,
}

pub struct Agent {
    workbench_id: String,
    limits: Limits,
    state: Mutex<State>,
    stdin: UnboundedSender<String>,
}

impl Agent {
    pub fn start(workbench_id: String, process: Process, limits: Limits) -> Arc<Agent> {
        let (stdin, mut lines) = unbounded_channel::<String>();
        let agent = Arc::new(Agent {
            workbench_id,
            limits,
            state: Mutex::new(State {
                sent: 0,
                kept: VecDeque::new(),
                kept_bytes: 0,
                received: 0,
                attached: None,
                exit: None,
                closed: false,
            }),
            stdin,
        });

        let Process {
            stdin: mut writer,
            stdout,
            exit,
        } = process;
        tokio::spawn(async move {
            while let Some(line) = lines.recv().await {
                let mut bytes = line.into_bytes();
                bytes.push(b'\n');
                if writer.write_all(&bytes).await.is_err() || writer.flush().await.is_err() {
                    break;
                }
            }
        });
        let reader = Arc::clone(&agent);
        tokio::spawn(async move {
            let mut stdout = stdout;
            let mut splitter = LineSplitter::default();
            while let Some(chunk) = stdout.next().await {
                for line in splitter.push(&chunk) {
                    reader.push(line);
                }
            }
            if let Some(line) = splitter.finish() {
                reader.push(line);
            }
            let code = exit.await;
            reader.finish(code);
        });
        agent
    }

    fn push(&self, line: String) {
        let mut state = self.state.lock().unwrap();
        if state.closed {
            return;
        }
        state.sent += 1;
        let seq = state.sent;
        state.kept_bytes += line.len();
        if let Some(out) = &state.attached {
            let params = json!({"workbenchId": self.workbench_id, "seq": seq, "message": line});
            if out
                .send(rpc::notification("client/message", params))
                .is_err()
            {
                state.attached = None;
            }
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

    fn exited(&self, code: Option<i64>) -> String {
        let mut params = json!({"workbenchId": self.workbench_id});
        if let Some(code) = code {
            params["exitCode"] = json!(code);
        }
        rpc::notification("agent/exited", params)
    }

    pub fn prepare_attach(&self, last_received: u64) -> Result<u64, RpcError> {
        let mut state = self.state.lock().unwrap();
        if last_received > state.sent {
            return Err(RpcError::new(INVALID_PARAMS));
        }
        let first_kept = state.sent + 1 - state.kept.len() as u64;
        if first_kept > last_received + 1 {
            return Err(RpcError::new(MESSAGES_GONE));
        }
        while let Some((seq, _)) = state.kept.front() {
            if *seq > last_received {
                break;
            }
            let (_, line) = state.kept.pop_front().unwrap_or_default();
            state.kept_bytes -= line.len();
        }
        Ok(state.received)
    }

    pub fn attach(&self, out: Out) {
        let mut state = self.state.lock().unwrap();
        if state.closed || out.is_closed() {
            return;
        }
        for (seq, line) in &state.kept {
            let params = json!({"workbenchId": self.workbench_id, "seq": seq, "message": line});
            let _ = out.send(rpc::notification("client/message", params));
        }
        if let Some(code) = state.exit {
            let _ = out.send(self.exited(code));
        }
        state.attached = Some(out);
    }

    pub fn detach(&self) {
        self.state.lock().unwrap().attached = None;
    }

    pub fn deliver(&self, params: &Value) {
        let (Some(seq), Some(message)) = (
            params.get("seq").and_then(Value::as_u64),
            params.get("message").and_then(Value::as_str),
        ) else {
            return;
        };
        let mut state = self.state.lock().unwrap();
        if state.closed || state.attached.is_none() || state.exit.is_some() {
            return;
        }
        if seq != state.received + 1 {
            tracing::warn!(workbench = %self.workbench_id, seq, expected = state.received + 1, "ignoring an out-of-order agent message");
            return;
        }
        state.received = seq;
        let _ = self.stdin.send(message.to_string());
    }

    pub fn close(&self) {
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
        let big = vec![b'x'; MAX_LINE + 1];
        assert!(s.push(&big).is_empty());
        assert!(s.push(b"more\nnext\n").len() == 1);
    }
}
