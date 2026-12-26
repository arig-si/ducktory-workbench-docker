use serde_json::Value;
use strands::{
    AgentStreamEvent,
    types::{ToolResultContent, ToolResultStatus},
};

use crate::turn::{Report, Todo, TodoState, Wire};

const SHOWN_BYTES: usize = 8 * 1024;

#[derive(Default)]
pub struct Progress {
    spoke: bool,
    new_call: bool,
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

pub fn plan(todos: &Value) -> Option<Vec<Todo>> {
    let entries = todos
        .as_array()?
        .iter()
        .filter_map(|todo| {
            let state = match todo["status"].as_str()? {
                "pending" => TodoState::Pending,
                "in_progress" => TodoState::InProgress,
                "completed" => TodoState::Completed,
                _ => return None,
            };
            Some(Todo {
                content: todo["content"].as_str()?.to_owned(),
                state,
            })
        })
        .collect();
    Some(entries)
}

impl Progress {
    pub fn report<W: Wire>(&mut self, wire: &W, event: AgentStreamEvent) {
        let report = match event {
            AgentStreamEvent::ModelStreamUpdate(data) => {
                let Some(delta) = data.text_delta().filter(|delta| !delta.is_empty()) else {
                    return;
                };
                let another = self.new_call && self.spoke;
                self.new_call = false;
                self.spoke = true;
                Report::Text {
                    delta: delta.to_owned(),
                    another,
                }
            }
            AgentStreamEvent::AfterModelCall(_) => {
                self.new_call = true;
                return;
            }
            AgentStreamEvent::BeforeToolCall(data) => Report::ToolStarted {
                id: data.tool_use.tool_use_id.clone(),
                name: data.tool_use.name.clone(),
                input: data.tool_use.input.clone(),
            },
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
                    send(wire, Report::Plan(plan));
                }
                Report::ToolEnded {
                    id: data.tool_use.tool_use_id.clone(),
                    failed,
                    output: shown(text.join("\n")),
                }
            }
            _ => return,
        };
        send(wire, report);
    }
}

fn send<W: Wire>(wire: &W, report: Report) {
    if let Err(e) = wire.report(report) {
        eprintln!("A progress update cannot be sent: {e}");
    }
}
