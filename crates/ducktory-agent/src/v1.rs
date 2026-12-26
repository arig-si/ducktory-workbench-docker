use agent_client_protocol::{
    Agent, Client, ConnectTo, Error,
    schema::ProtocolVersion,
    v1::{
        ConnectionTo,
        schema::{
            AgentCapabilities, CancelNotification, ContentBlock, ContentChunk, Cost,
            InitializeRequest, InitializeResponse, McpCapabilities, McpRequestId, McpServer,
            McpServerAcpId, MessageMcpRequest, MessageMcpResponse, NewSessionRequest,
            NewSessionResponse, Plan, PlanEntry, PlanEntryPriority, PlanEntryStatus, PromptRequest,
            PromptResponse, ResumeSessionRequest, ResumeSessionResponse, SessionCapabilities,
            SessionConfigKind, SessionConfigOption, SessionConfigOptionCategory,
            SessionConfigOptionValue, SessionConfigSelect, SessionConfigSelectOption, SessionId,
            SessionNotification, SessionResumeCapabilities, SessionSystemPromptCapabilities,
            SessionUpdate, SetSessionConfigOptionRequest, SetSessionConfigOptionResponse,
            StopReason, SystemPrompt, SystemPromptMode, TextContent, ToolCall, ToolCallContent,
            ToolCallStatus, ToolCallUpdate, ToolCallUpdateFields, ToolKind, UsageUpdate,
        },
    },
};
use serde_json::{Map, Value};
use std::sync::Arc;
use tokio::sync::Mutex;

use crate::{
    session,
    settings::Settings,
    turn::{self, Ended, MODEL_OPTION, McpReply, Phase, Report, Session, Shared, TodoState, Wire},
};

#[derive(Clone)]
struct Link {
    cx: ConnectionTo<Client>,
    session: SessionId,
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

impl Wire for Link {
    fn report(&self, report: Report) -> Result<(), Error> {
        let update = match report {
            Report::Text { delta, another } => {
                let text = if another {
                    format!("\n\n{delta}")
                } else {
                    delta
                };
                SessionUpdate::AgentMessageChunk(ContentChunk::new(ContentBlock::Text(
                    TextContent::new(text),
                )))
            }
            Report::ToolStarted { id, name, input } => {
                let kind = kind(&name);
                SessionUpdate::ToolCall(
                    ToolCall::new(id, name)
                        .kind(kind)
                        .status(ToolCallStatus::InProgress)
                        .raw_input(input),
                )
            }
            Report::ToolEnded { id, failed, output } => {
                SessionUpdate::ToolCallUpdate(ToolCallUpdate::new(
                    id,
                    ToolCallUpdateFields::new()
                        .status(if failed {
                            ToolCallStatus::Failed
                        } else {
                            ToolCallStatus::Completed
                        })
                        .content(vec![ToolCallContent::from(output)]),
                ))
            }
            Report::Plan(todos) => SessionUpdate::Plan(Plan::new(
                todos
                    .into_iter()
                    .map(|todo| {
                        let status = match todo.state {
                            TodoState::Pending => PlanEntryStatus::Pending,
                            TodoState::InProgress => PlanEntryStatus::InProgress,
                            TodoState::Completed => PlanEntryStatus::Completed,
                        };
                        PlanEntry::new(todo.content, PlanEntryPriority::Medium, status)
                    })
                    .collect(),
            )),
            Report::Spent { used, dollars } => SessionUpdate::UsageUpdate(
                UsageUpdate::new(used, 0).cost(Cost::new(dollars, "USD")),
            ),
        };
        self.cx
            .send_notification(SessionNotification::new(self.session.clone(), update))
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

fn open(
    slot: &mut Session,
    cwd: &std::path::Path,
    servers: Vec<McpServer>,
    system_prompt: Option<SystemPrompt>,
    id: String,
    resumed: bool,
) -> Result<(), Error> {
    if servers
        .iter()
        .any(|server| !matches!(server, McpServer::Acp(_)))
        || cwd.to_str() != Some("/workspace")
        || slot.phase != Phase::Ready
    {
        return Err(Error::invalid_params());
    }
    if let Some(instructions) = system_prompt {
        let [ContentBlock::Text(block)] = instructions.content.as_slice() else {
            return Err(Error::invalid_params());
        };
        if instructions.mode != SystemPromptMode::Append {
            return Err(Error::invalid_params());
        }
        slot.system_prompt = Some(block.text.clone());
    }
    for server in servers {
        if let McpServer::Acp(server) = server {
            slot.servers.push(server.server_id.to_string());
        }
    }
    slot.id = id;
    slot.resumed = resumed;
    slot.phase = Phase::Open;
    Ok(())
}

fn model_option(settings: &Settings, current: &str) -> SessionConfigOption {
    let options = settings
        .models
        .iter()
        .map(|model| SessionConfigSelectOption::new(model.id.clone(), model.id.clone()))
        .collect::<Vec<_>>();
    SessionConfigOption::new(
        MODEL_OPTION,
        "Model",
        SessionConfigKind::Select(SessionConfigSelect::new(current.to_owned(), options)),
    )
    .category(SessionConfigOptionCategory::Model)
}

pub fn agent(shared: Shared) -> impl ConnectTo<Client> {
    let state = Arc::new(Mutex::new(Session::new(&shared.settings)));
    let cancel = shared.cancel.clone();
    let cancel_state = state.clone();
    let initialize = state.clone();
    let new_session = state.clone();
    let configure = state.clone();
    let resume_session = state.clone();
    let new_settings = shared.settings.clone();
    let resume_settings = shared.settings.clone();
    let configure_settings = shared.settings.clone();
    Agent
        .v1()
        .name("ducktory-agent")
        .on_receive_request(
            async move |_: InitializeRequest, responder, _cx| {
                let mut slot = initialize.lock().await;
                if slot.phase != Phase::Starting {
                    return responder.respond_with_error(Error::invalid_params());
                }
                slot.phase = Phase::Ready;
                responder.respond(
                    InitializeResponse::new(ProtocolVersion::V1).agent_capabilities(
                        AgentCapabilities::new()
                            .session_capabilities(
                                SessionCapabilities::new()
                                    .resume(SessionResumeCapabilities::new())
                                    .system_prompt(SessionSystemPromptCapabilities::new()),
                            )
                            .mcp_capabilities(McpCapabilities::new().acp(true)),
                    ),
                )
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            async move |r: NewSessionRequest, responder, _cx| {
                let mut slot = new_session.lock().await;
                let id = session::new_id();
                if let Err(e) = open(
                    &mut slot,
                    &r.cwd,
                    r.mcp_servers,
                    r.system_prompt,
                    id.clone(),
                    false,
                ) {
                    return responder.respond_with_error(e);
                }
                responder.respond(
                    NewSessionResponse::new(SessionId::new(id))
                        .config_options(vec![model_option(&new_settings, &slot.model)]),
                )
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            async move |r: ResumeSessionRequest, responder, _cx| {
                let mut slot = resume_session.lock().await;
                let id = r.session_id.to_string();
                if !session::exists(&resume_settings.data_dir.join(session::FOLDER), &id) {
                    return responder.respond_with_error(Error::invalid_params());
                }
                if let Err(e) = open(&mut slot, &r.cwd, r.mcp_servers, r.system_prompt, id, true) {
                    return responder.respond_with_error(e);
                }
                responder.respond(
                    ResumeSessionResponse::new()
                        .config_options(vec![model_option(&resume_settings, &slot.model)]),
                )
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            async move |r: SetSessionConfigOptionRequest, responder, _cx| {
                let mut slot = configure.lock().await;
                let SessionConfigOptionValue::ValueId { value } = &r.value else {
                    return responder.respond_with_error(Error::invalid_params());
                };
                let value = value.to_string();
                let unchanged = value == slot.model;
                if r.session_id.to_string() != slot.id
                    || r.config_id.to_string() != MODEL_OPTION
                    || !matches!(slot.phase, Phase::Open | Phase::Busy)
                    || !configure_settings.models.iter().any(|m| m.id == value)
                    || (!unchanged && (slot.phase != Phase::Open || slot.agent.is_some()))
                {
                    return responder.respond_with_error(Error::invalid_params());
                }
                slot.model = value;
                responder.respond(SetSessionConfigOptionResponse::new(vec![model_option(
                    &configure_settings,
                    &slot.model,
                )]))
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            async move |r: PromptRequest, responder, cx: ConnectionTo<Client>| {
                let [ContentBlock::Text(prompt)] = r.prompt.as_slice() else {
                    return responder.respond_with_error(Error::invalid_params());
                };
                let mut slot = state.lock().await;
                if r.session_id.to_string() != slot.id || slot.phase != Phase::Open {
                    return responder.respond_with_error(Error::invalid_params());
                }
                let (mut agent, model) = match turn::take_agent(&shared, &mut slot).await {
                    Ok(taken) => taken,
                    Err(e) => return responder.respond_with_error(e),
                };
                slot.phase = Phase::Busy;
                let servers = std::mem::take(&mut slot.servers);
                let meter = slot.meter.clone();
                let session = state.clone();
                let shared = shared.clone();
                drop(slot);
                let prompt = prompt.text.clone();
                let mut cancelled = shared.cancel.subscribe();
                cancelled.borrow_and_update();
                let link = Link {
                    cx: cx.clone(),
                    session: r.session_id.clone(),
                };
                cx.spawn(async move {
                    let mut installed = servers.is_empty();
                    let outcome = async {
                        if !installed {
                            if !turn::install(
                                &shared,
                                &mut agent,
                                link.clone(),
                                &servers,
                                &mut cancelled,
                            )
                            .await?
                            {
                                return Ok(Ended::Cancelled);
                            }
                            installed = true;
                        }
                        turn::run(
                            &shared,
                            &mut agent,
                            prompt,
                            link,
                            model,
                            meter,
                            &mut cancelled,
                        )
                        .await
                        .map_err(|failed| failed.error)
                    }
                    .await;
                    let mut slot = session.lock().await;
                    slot.agent = Some(agent);
                    slot.phase = Phase::Open;
                    if installed {
                        slot.servers.clear();
                    } else {
                        slot.servers = servers;
                    }
                    drop(slot);
                    match outcome {
                        Ok(Ended::Answered(usage)) => {
                            let mut response = PromptResponse::new(StopReason::EndTurn);
                            if let Some(usage) = usage {
                                response = response.usage(usage);
                            }
                            responder.respond(response)
                        }
                        Ok(Ended::Cancelled) => {
                            responder.respond(PromptResponse::new(StopReason::Cancelled))
                        }
                        Err(e) => responder.respond_with_error(e),
                    }
                })
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_notification(
            async move |n: CancelNotification, _cx| {
                if n.session_id.to_string() == cancel_state.lock().await.id {
                    cancel.send_modify(|count| *count += 1);
                }
                Ok(())
            },
            agent_client_protocol::on_receive_notification!(),
        )
}
