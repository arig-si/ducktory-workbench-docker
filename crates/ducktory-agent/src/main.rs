use agent_client_protocol::{
    Agent, Client, Error, Stdio,
    schema::ProtocolVersion,
    v1::{
        ConnectionTo,
        schema::{
            AgentCapabilities, ContentBlock, ContentChunk, Cost, InitializeRequest,
            InitializeResponse, McpCapabilities, McpServer, McpServerAcpId, NewSessionRequest,
            NewSessionResponse, PromptRequest, PromptResponse, SessionCapabilities,
            SessionConfigKind, SessionConfigOption, SessionConfigOptionCategory,
            SessionConfigOptionValue, SessionConfigSelect, SessionConfigSelectOption, SessionId,
            SessionNotification, SessionSystemPromptCapabilities, SessionUpdate,
            SetSessionConfigOptionRequest, SetSessionConfigOptionResponse, StopReason,
            SystemPromptMode, TextContent, UsageUpdate,
        },
    },
};
use std::{sync::Arc, sync::Mutex as StdMutex};
use strands::{
    AfterModelCallEvent, InvokeLimits, InvokeOptions,
    models::openai::{OpenAIApi, OpenAIClientConfig, OpenAIModel},
    models::streaming::Usage as ModelUsage,
};
use tokio::sync::Mutex;

mod container;
mod cost;
mod error;
mod mcp;
mod settings;
mod tools;

use settings::{Api, Settings};

const SESSION: &str = "1";
const MODEL_OPTION: &str = "model";

#[derive(PartialEq)]
enum Phase {
    Starting,
    Ready,
    Open,
    Busy,
}

struct Meter {
    seen: ModelUsage,
    dollars: f64,
}

struct Session {
    phase: Phase,
    model: String,
    system_prompt: Option<String>,
    agent: Option<strands::Agent>,
    servers: Vec<McpServerAcpId>,
    meter: Arc<StdMutex<Meter>>,
}

fn build_agent(
    settings: &Settings,
    bench: Arc<tools::Workbench>,
    model_id: &str,
    system_prompt: Option<String>,
) -> Result<strands::Agent, strands::Error> {
    let config = OpenAIClientConfig::builder()
        .base_url(settings.base_url.clone())
        .max_retries(0)
        .build();
    let api = match settings.api {
        Api::Chat => OpenAIApi::Chat,
        Api::Responses => OpenAIApi::Responses,
    };
    let model = OpenAIModel::builder()
        .model_id(model_id.to_owned())
        .api(api)
        .api_key(settings.api_key.clone())
        .client_config(config)
        .build()?;
    let mut agent = strands::Agent::builder()
        .model(model)
        .retry_strategy(vec![])
        .printer(false)
        .tools(bench.tools())
        .build()?;
    if let Some(text) = system_prompt {
        agent.set_system_prompt(Some(text.into()));
    }
    Ok(agent)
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

async fn run(
    settings: &Settings,
    agent: &mut strands::Agent,
    prompt: String,
    cx: ConnectionTo<Client>,
    session: SessionId,
    model: settings::Model,
    meter: Arc<StdMutex<Meter>>,
) -> Result<(String, PromptResponse), Error> {
    let options = InvokeOptions::builder()
        .limits(
            InvokeLimits::builder()
                .turns(u64::from(settings.max_model_calls))
                .build(),
        )
        .build();
    let before = agent.metrics().accumulated_usage;
    let hook_meter = meter.clone();
    let hook_session = session.clone();
    let hook_cx = cx.clone();
    let hook = agent.add_hook(
        move |event: &mut AfterModelCallEvent<'_>| -> Result<(), strands::Error> {
            let now = event.agent().metrics().accumulated_usage;
            let mut meter = hook_meter.lock().unwrap();
            let Some(usage) = cost::turn_usage(meter.seen, now) else {
                return Ok(());
            };
            meter.seen = now;
            let Some(dollars) = cost::price(&model, &usage) else {
                return Ok(());
            };
            meter.dollars += dollars;
            let update =
                UsageUpdate::new(now.input_tokens, 0).cost(Cost::new(meter.dollars, "USD"));
            hook_cx
                .send_notification(SessionNotification::new(
                    hook_session.clone(),
                    SessionUpdate::UsageUpdate(update),
                ))
                .map_err(strands::Error::other)
        },
    );
    let result =
        tokio::time::timeout(settings.turn_timeout, agent.invoke_with(prompt, options)).await;
    hook.remove();
    let answer = match result {
        Ok(Ok(answer)) => answer,
        Ok(Err(strands::Error::ModelThrottled(error))) => {
            return Err(error::rate_limit(&error.message));
        }
        _ => return Err(Error::internal_error()),
    };
    if answer.stop_reason() != strands::types::StopReason::EndTurn
        || answer.to_string().trim().is_empty()
    {
        return Err(Error::internal_error());
    }
    let mut response = PromptResponse::new(StopReason::EndTurn);
    if let Some(metrics) = answer.metrics()
        && let Some(usage) = cost::turn_usage(before, metrics.accumulated_usage)
    {
        response = response.usage(usage);
    }
    Ok((answer.to_string(), response))
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let settings = Arc::new(Settings::from_env()?);
    let bench = Arc::new(tools::Workbench {
        container: Arc::new(container::Container::connect(settings.container.clone())?),
    });
    let state = Arc::new(Mutex::new(Session {
        phase: Phase::Starting,
        model: settings.models[0].id.clone(),
        system_prompt: None,
        agent: None,
        servers: vec![],
        meter: Arc::new(StdMutex::new(Meter {
            seen: ModelUsage::new(0, 0, 0),
            dollars: 0.0,
        })),
    }));
    let initialize = state.clone();
    let new_session = state.clone();
    let configure = state.clone();
    let new_settings = settings.clone();
    let configure_settings = settings.clone();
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
                if r.mcp_servers
                    .iter()
                    .any(|server| !matches!(server, McpServer::Acp(_)))
                    || r.cwd.to_str() != Some("/workspace")
                    || slot.phase != Phase::Ready
                {
                    return responder.respond_with_error(Error::invalid_params());
                }
                if let Some(instructions) = r.system_prompt {
                    let [ContentBlock::Text(block)] = instructions.content.as_slice() else {
                        return responder.respond_with_error(Error::invalid_params());
                    };
                    if instructions.mode != SystemPromptMode::Append {
                        return responder.respond_with_error(Error::invalid_params());
                    }
                    slot.system_prompt = Some(block.text.clone());
                }
                for server in r.mcp_servers {
                    if let McpServer::Acp(server) = server {
                        slot.servers.push(server.server_id);
                    }
                }
                slot.phase = Phase::Open;
                responder.respond(
                    NewSessionResponse::new(SessionId::new(SESSION))
                        .config_options(vec![model_option(&new_settings, &slot.model)]),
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
                if r.session_id.to_string() != SESSION
                    || r.config_id.to_string() != MODEL_OPTION
                    || slot.phase != Phase::Open
                    || slot.agent.is_some()
                    || !configure_settings.models.iter().any(|m| m.id == value)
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
                if r.session_id.to_string() != SESSION || slot.phase != Phase::Open {
                    return responder.respond_with_error(Error::invalid_params());
                }
                let mut agent = match slot.agent.take() {
                    Some(agent) => agent,
                    None => match build_agent(
                        &settings,
                        bench.clone(),
                        &slot.model,
                        slot.system_prompt.clone(),
                    ) {
                        Ok(agent) => agent,
                        Err(_) => return responder.respond_with_error(Error::internal_error()),
                    },
                };
                slot.phase = Phase::Busy;
                let servers = std::mem::take(&mut slot.servers);
                let meter = slot.meter.clone();
                let model = settings
                    .models
                    .iter()
                    .find(|m| m.id == slot.model)
                    .cloned()
                    .expect("the selected model is configured");
                let session = state.clone();
                let settings = settings.clone();
                drop(slot);
                let prompt = prompt.text.clone();
                cx.clone().spawn(async move {
                    for server in servers {
                        if mcp::install(&mut agent, cx.clone(), server).await.is_err() {
                            return responder.respond_with_error(Error::internal_error());
                        }
                    }
                    let outcome = run(
                        &settings,
                        &mut agent,
                        prompt,
                        cx.clone(),
                        r.session_id.clone(),
                        model,
                        meter,
                    )
                    .await;
                    let mut slot = session.lock().await;
                    slot.agent = Some(agent);
                    slot.phase = Phase::Open;
                    drop(slot);
                    let (text, response) = match outcome {
                        Ok(result) => result,
                        Err(e) => return responder.respond_with_error(e),
                    };
                    cx.send_notification(SessionNotification::new(
                        r.session_id,
                        SessionUpdate::AgentMessageChunk(ContentChunk::new(ContentBlock::Text(
                            TextContent::new(text),
                        ))),
                    ))?;
                    responder.respond(response)
                })
            },
            agent_client_protocol::on_receive_request!(),
        )
        .connect_to(Stdio::new())
        .await?;
    Ok(())
}
