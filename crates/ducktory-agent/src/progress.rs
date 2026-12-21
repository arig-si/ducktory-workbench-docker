use agent_client_protocol::{
    Client,
    v1::{
        ConnectionTo,
        schema::{
            ContentBlock, ContentChunk, Plan, PlanEntry, PlanEntryPriority, PlanEntryStatus,
            SessionId, SessionNotification, SessionUpdate, TextContent, ToolCall, ToolCallContent,
            ToolCallStatus, ToolCallUpdate, ToolCallUpdateFields, ToolKind,
        },
    },
};
use serde_json::Value;
use strands::{
    AgentStreamEvent,
    types::{ToolResultContent, ToolResultStatus},
};

const SHOWN_BYTES: usize = 8 * 1024;

#[derive(Clone, Copy, PartialEq)]
pub enum Stop {
    Cancelled,
    TimedOut,
}

#[derive(Default)]
pub struct Progress {
    spoke: bool,
    new_call: bool,
}

fn kind(tool: &str) -> ToolKind {
    match tool {
        "shell" => ToolKind::Execute,
        "read" => ToolKind::Read,
        "write" => ToolKind::Edit,
        "todo_write" => ToolKind::Think,
        _ => ToolKind::Other,
    }
}

fn shown(text: String) -> String {
    if text.len() <= SHOWN_BYTES {
        return text;
    }
    let mut end = SHOWN_BYTES;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    format!(
        "{}\n[... {} more bytes not shown here]",
        &text[..end],
        text.len() - end
    )
}

pub fn plan(todos: &Value) -> Option<Plan> {
    let entries = todos
        .as_array()?
        .iter()
        .filter_map(|todo| {
            let status = match todo["status"].as_str()? {
                "pending" => PlanEntryStatus::Pending,
                "in_progress" => PlanEntryStatus::InProgress,
                "completed" => PlanEntryStatus::Completed,
                _ => return None,
            };
            Some(PlanEntry::new(
                todo["content"].as_str()?,
                PlanEntryPriority::Medium,
                status,
            ))
        })
        .collect();
    Some(Plan::new(entries))
}

impl Progress {
    pub fn report(
        &mut self,
        cx: &ConnectionTo<Client>,
        session: &SessionId,
        event: AgentStreamEvent,
    ) {
        let update = match event {
            AgentStreamEvent::ModelStreamUpdate(data) => {
                let Some(delta) = data.text_delta().filter(|delta| !delta.is_empty()) else {
                    return;
                };
                let text = if self.new_call && self.spoke {
                    format!("\n\n{delta}")
                } else {
                    delta.to_owned()
                };
                self.new_call = false;
                self.spoke = true;
                SessionUpdate::AgentMessageChunk(ContentChunk::new(ContentBlock::Text(
                    TextContent::new(text),
                )))
            }
            AgentStreamEvent::AfterModelCall(_) => {
                self.new_call = true;
                return;
            }
            AgentStreamEvent::BeforeToolCall(data) => SessionUpdate::ToolCall(
                ToolCall::new(
                    data.tool_use.tool_use_id.clone(),
                    data.tool_use.name.clone(),
                )
                .kind(kind(&data.tool_use.name))
                .status(ToolCallStatus::InProgress)
                .raw_input(data.tool_use.input.clone()),
            ),
            AgentStreamEvent::AfterToolCall(data) => {
                let failed = data.result.status == ToolResultStatus::Error;
                let text: Vec<String> = data
                    .result
                    .content
                    .iter()
                    .filter_map(|part| match part {
                        ToolResultContent::Text(text) => Some(text.text.clone()),
                        _ => None,
                    })
                    .collect();
                if data.tool_use.name == "todo_write"
                    && !failed
                    && let Some(plan) = plan(&data.tool_use.input["todos"])
                {
                    send(cx, session, SessionUpdate::Plan(plan));
                }
                SessionUpdate::ToolCallUpdate(ToolCallUpdate::new(
                    data.tool_use.tool_use_id.clone(),
                    ToolCallUpdateFields::new()
                        .status(if failed {
                            ToolCallStatus::Failed
                        } else {
                            ToolCallStatus::Completed
                        })
                        .content(vec![ToolCallContent::from(shown(text.join("\n")))]),
                ))
            }
            _ => return,
        };
        send(cx, session, update);
    }
}

fn send(cx: &ConnectionTo<Client>, session: &SessionId, update: SessionUpdate) {
    if let Err(e) = cx.send_notification(SessionNotification::new(session.clone(), update)) {
        eprintln!("A progress update cannot be sent: {e}");
    }
}
