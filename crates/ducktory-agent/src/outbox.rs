use agent_client_protocol::{
    Client, Error,
    v2::{
        ConnectionTo,
        schema::{
            AgentMessage, BackgroundTerminal, BackgroundWork, ContentBlock, ContentChunk, Cost,
            IdempotencyKey, IdleStateUpdate, McpRequestId, McpServerAcpId, MessageId,
            MessageMcpRequest, MessageMcpResponse, PlanEntry, PlanEntryPriority, PlanEntryStatus,
            PlanItems, PlanUpdate, PlanUpdateContent, ReplayComplete, RunningStateUpdate,
            SessionId, SessionUpdate, StateUpdate, StopReason, TerminalExitStatus, TerminalId,
            TerminalUpdate, TextContent, ToolCallId, ToolCallStatus, ToolCallUpdate, ToolKind,
            UpdateSessionNotification, UsageUpdate, UserMessage,
        },
    },
};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::{
    io::Write,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};

use crate::{
    session,
    turn::{McpReply, Report, TodoState, Wire},
};

const FOLDER: &str = "history";
const PLAN: &str = "todos";

#[derive(Serialize, Deserialize)]
struct Entry {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    key: Option<IdempotencyKey>,
    update: SessionUpdate,
}

#[derive(Default)]
struct Live {
    message: Option<(MessageId, String)>,
    tools: Vec<ToolCallId>,
    running: bool,
    background: Vec<(TerminalId, String)>,
}

impl Live {
    fn state(&self, stop_reason: Option<StopReason>) -> SessionUpdate {
        let background: Vec<BackgroundWork> = self
            .background
            .iter()
            .map(|(id, _)| BackgroundWork::Terminal(BackgroundTerminal::new(id.clone())))
            .collect();
        SessionUpdate::StateUpdate(if self.running {
            StateUpdate::Running(RunningStateUpdate::new().background(background))
        } else {
            StateUpdate::Idle(
                IdleStateUpdate::new()
                    .stop_reason(stop_reason)
                    .background(background),
            )
        })
    }
}

pub struct Outbox {
    cx: ConnectionTo<Client>,
    session: SessionId,
    log: PathBuf,
    live: Mutex<Live>,
}

fn kind(tool: &str) -> ToolKind {
    match tool {
        "shell" | "write_stdin" | "task_stop" => ToolKind::Execute,
        "read" => ToolKind::Read,
        "write" => ToolKind::Edit,
        "todo_write" => ToolKind::Think,
        _ => ToolKind::Other,
    }
}

fn entries(log: &Path) -> Vec<Entry> {
    std::fs::read_to_string(log)
        .unwrap_or_default()
        .lines()
        .filter_map(|line| serde_json::from_str(line).ok())
        .collect()
}

fn append(log: &Path, entry: &Entry) -> std::io::Result<()> {
    if let Some(folder) = log.parent() {
        std::fs::create_dir_all(folder)?;
    }
    let mut line = serde_json::to_string(entry)?;
    line.push('\n');
    std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(log)?
        .write_all(line.as_bytes())
}

fn cwd_file(data_dir: &Path, id: &str) -> PathBuf {
    data_dir.join(FOLDER).join(format!("{id}.cwd"))
}

pub fn save_cwd(data_dir: &Path, id: &str, cwd: &str) {
    let saved = std::fs::create_dir_all(data_dir.join(FOLDER))
        .and_then(|()| std::fs::write(cwd_file(data_dir, id), cwd));
    if let Err(e) = saved {
        eprintln!("The session's directory cannot be saved: {e}");
    }
}

pub fn saved_cwd(data_dir: &Path, id: &str) -> Option<PathBuf> {
    let cwd = std::fs::read_to_string(cwd_file(data_dir, id)).ok()?;
    Some(cwd.into()).filter(|cwd: &PathBuf| cwd.is_absolute())
}

fn unfinished(entries: &[Entry], running: &[ToolCallId]) -> Vec<ToolCallId> {
    let mut open: Vec<ToolCallId> = Vec::new();
    for entry in entries {
        if let SessionUpdate::ToolCallUpdate(update) = &entry.update {
            open.retain(|id| id != &update.tool_call_id);
            if update.status.value() == Some(&ToolCallStatus::InProgress) {
                open.push(update.tool_call_id.clone());
            }
        }
    }
    open.retain(|id| !running.contains(id));
    open
}

fn ended(id: ToolCallId, status: ToolCallStatus) -> SessionUpdate {
    SessionUpdate::ToolCallUpdate(ToolCallUpdate::new(id).status(status))
}

fn terminal(id: TerminalId, command: String) -> SessionUpdate {
    SessionUpdate::TerminalUpdate(TerminalUpdate::new(id).command(command))
}

impl Outbox {
    pub fn new(cx: ConnectionTo<Client>, data_dir: &Path, id: &str) -> Arc<Outbox> {
        Arc::new(Outbox {
            cx,
            session: SessionId::new(id.to_owned()),
            log: data_dir.join(FOLDER).join(format!("{id}.jsonl")),
            live: Mutex::new(Live::default()),
        })
    }

    fn send(&self, update: SessionUpdate) -> Result<(), Error> {
        self.cx
            .send_notification(UpdateSessionNotification::new(self.session.clone(), update))
    }

    fn record(&self, key: Option<IdempotencyKey>, update: SessionUpdate) {
        if let Err(e) = append(&self.log, &Entry { key, update }) {
            eprintln!("The history cannot be saved: {e}");
        }
    }

    fn keep(&self, update: SessionUpdate) -> Result<(), Error> {
        self.record(None, update.clone());
        self.send(update)
    }

    fn end_message(&self, live: &mut Live) {
        if let Some((id, text)) = live.message.take() {
            self.record(None, agent_message(id, text));
        }
    }

    pub fn inserted(&self, key: &IdempotencyKey) -> Option<MessageId> {
        entries(&self.log)
            .into_iter()
            .filter(|entry| entry.key.as_ref() == Some(key))
            .find_map(|entry| match entry.update {
                SessionUpdate::UserMessage(message) => Some(message.message_id),
                _ => None,
            })
    }

    pub fn insert(
        &self,
        message: MessageId,
        content: Vec<ContentBlock>,
        key: Option<IdempotencyKey>,
    ) {
        self.end_message(&mut self.live.lock().unwrap());
        let update = SessionUpdate::UserMessage(UserMessage::new(message).content(content));
        self.record(key, update);
    }

    pub fn announce(&self, message: MessageId, content: Vec<ContentBlock>) -> Result<(), Error> {
        self.send(SessionUpdate::UserMessage(
            UserMessage::new(message).content(content),
        ))
    }

    pub fn running(&self) -> Result<(), Error> {
        let mut live = self.live.lock().unwrap();
        live.running = true;
        self.send(live.state(None))
    }

    pub fn finish(&self, stop_reason: StopReason) -> Result<(), Error> {
        let mut live = self.live.lock().unwrap();
        self.end_message(&mut live);
        let status = if stop_reason == StopReason::Cancelled {
            ToolCallStatus::Cancelled
        } else {
            ToolCallStatus::Failed
        };
        for id in std::mem::take(&mut live.tools) {
            self.keep(ended(id, status.clone()))?;
        }
        live.running = false;
        self.send(live.state(Some(stop_reason)))
    }

    pub fn backgrounded(&self, id: String, command: String) -> Result<(), Error> {
        let mut live = self.live.lock().unwrap();
        let id = TerminalId::new(id);
        live.background.push((id.clone(), command.clone()));
        self.send(terminal(id, command))?;
        self.send(live.state(None))
    }

    pub fn ended(&self, id: String, exit_code: Option<i64>) -> Result<(), Error> {
        let mut live = self.live.lock().unwrap();
        let id = TerminalId::new(id);
        live.background.retain(|(running, _)| running != &id);
        self.send(SessionUpdate::TerminalUpdate(
            TerminalUpdate::new(id).exit_status(TerminalExitStatus::new().exit_code(exit_code)),
        ))?;
        self.send(live.state(None))
    }

    pub fn synchronize(&self, replay: bool) -> Result<(), Error> {
        let live = self.live.lock().unwrap();
        if replay {
            let history = entries(&self.log);
            let lost = unfinished(&history, &live.tools);
            for entry in history {
                self.send(entry.update)?;
            }
            for id in lost {
                self.send(ended(id, ToolCallStatus::Failed))?;
            }
            if let Some((id, text)) = &live.message {
                self.send(agent_message(id.clone(), text.clone()))?;
            }
            self.send(SessionUpdate::ReplayComplete(ReplayComplete::new()))?;
        }
        for (id, command) in &live.background {
            self.send(terminal(id.clone(), command.clone()))?;
        }
        self.send(live.state(None))
    }
}

fn agent_message(id: MessageId, text: String) -> SessionUpdate {
    SessionUpdate::AgentMessage(
        AgentMessage::new(id).content(vec![ContentBlock::Text(TextContent::new(text))]),
    )
}

impl Wire for Arc<Outbox> {
    fn report(&self, report: Report) -> Result<(), Error> {
        let mut live = self.live.lock().unwrap();
        match report {
            Report::Text { delta, another } => {
                if another {
                    self.end_message(&mut live);
                }
                let (id, text) = live
                    .message
                    .get_or_insert_with(|| (MessageId::new(session::new_id()), String::new()));
                text.push_str(&delta);
                let chunk =
                    ContentChunk::new(ContentBlock::Text(TextContent::new(delta)), id.clone());
                self.send(SessionUpdate::AgentMessageChunk(chunk))
            }
            Report::ToolStarted { id, name, input } => {
                self.end_message(&mut live);
                let id = ToolCallId::new(id);
                live.tools.push(id.clone());
                let update = ToolCallUpdate::new(id)
                    .title(name.clone())
                    .name(name.clone())
                    .kind(kind(&name))
                    .status(ToolCallStatus::InProgress)
                    .raw_input(input);
                self.keep(SessionUpdate::ToolCallUpdate(update))
            }
            Report::ToolEnded { id, failed, output } => {
                let id = ToolCallId::new(id);
                live.tools.retain(|open| open != &id);
                let status = if failed {
                    ToolCallStatus::Failed
                } else {
                    ToolCallStatus::Completed
                };
                let update = ToolCallUpdate::new(id)
                    .status(status)
                    .content(vec![output.into()]);
                self.keep(SessionUpdate::ToolCallUpdate(update))
            }
            Report::Plan(todos) => {
                let entries = todos
                    .into_iter()
                    .map(|todo| {
                        let status = match todo.state {
                            TodoState::Pending => PlanEntryStatus::Pending,
                            TodoState::InProgress => PlanEntryStatus::InProgress,
                            TodoState::Completed => PlanEntryStatus::Completed,
                        };
                        PlanEntry::new(todo.content, PlanEntryPriority::Medium, status)
                    })
                    .collect();
                self.keep(SessionUpdate::PlanUpdate(PlanUpdate::new(
                    PlanUpdateContent::Items(PlanItems::new(PLAN, entries)),
                )))
            }
            Report::Spent { used, dollars } => self.send(SessionUpdate::UsageUpdate(
                UsageUpdate::new(used, 0).cost(Cost::new(dollars, "USD")),
            )),
        }
    }

    async fn mcp(
        &self,
        server: String,
        request: String,
        method: String,
        params: Map<String, Value>,
    ) -> Result<McpReply, Error> {
        let reply = self
            .cx
            .send_request(
                MessageMcpRequest::new(
                    McpServerAcpId::new(server),
                    McpRequestId::new(request),
                    method,
                )
                .params(params),
            )
            .block_task()
            .await?;
        Ok(match reply {
            MessageMcpResponse::Result { result, .. } => McpReply::Result(result),
            MessageMcpResponse::Error { error, .. } => McpReply::Error(error.message),
            _ => McpReply::Unknown,
        })
    }
}
