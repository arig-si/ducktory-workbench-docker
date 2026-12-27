use agent_client_protocol::{
    Agent, Client, ConnectTo, Error,
    schema::ProtocolVersion,
    v2::{
        ConnectionTo, Responder,
        schema::{
            self, AgentCapabilities, CancelSessionNotification, CloseSessionRequest,
            CloseSessionResponse, ContentBlock, ErrorStopReason, IdempotencyKey, Implementation,
            InitializeRequest, InitializeResponse, ListSessionsRequest, ListSessionsResponse,
            McpAcpCapabilities, McpCapabilities, McpServer, MessageId, NewSessionRequest,
            NewSessionResponse, PromptRequest, PromptResponse, ReplayFrom, ResumeSessionRequest,
            ResumeSessionResponse, SessionCapabilities, SessionConfigKind, SessionConfigOption,
            SessionConfigOptionCategory, SessionConfigOptionValue, SessionConfigSelect,
            SessionConfigSelectOption, SessionId, SessionInfo, SessionSystemPromptCapabilities,
            SetSessionConfigOptionRequest, SetSessionConfigOptionResponse, StopReason,
            SystemPrompt, SystemPromptMode,
        },
    },
};
use std::{
    collections::VecDeque,
    path::Path,
    sync::{
        Arc, Mutex as Queue,
        atomic::{AtomicBool, Ordering},
    },
};
use tokio::sync::{Mutex, watch};

use crate::{
    outbox::{self, Outbox},
    session,
    settings::Settings,
    tasks::{Change, Tasks},
    turn::{self, Ended, Limit, MODEL_OPTION, Meter, Phase, Session, Shared, Steer},
};

struct Waiting {
    content: Vec<ContentBlock>,
    text: String,
    key: Option<IdempotencyKey>,
    responders: Vec<Responder<PromptResponse>>,
}

impl Waiting {
    fn answer(self, result: Result<MessageId, Error>) {
        for responder in self.responders {
            let answered = responder.respond_with_result(result.clone().map(PromptResponse::new));
            if let Err(e) = answered {
                eprintln!("A prompt cannot be answered: {e}");
            }
        }
    }
}

struct State {
    session: Session,
    outbox: Option<Arc<Outbox>>,
    current: Option<Waiting>,
    closing: bool,
}

impl State {
    fn active(&self, id: &SessionId) -> bool {
        self.session.phase == Phase::Open && !self.closing && id.to_string() == self.session.id
    }
}

#[derive(Clone)]
struct Harness {
    shared: Shared,
    state: Arc<Mutex<State>>,
    held: Arc<Queue<VecDeque<Waiting>>>,
    stale: Arc<AtomicBool>,
    working: Arc<watch::Sender<bool>>,
}

struct Setup {
    cwd: String,
    servers: Vec<String>,
    system_prompt: Option<String>,
}

fn setup(
    cwd: &Path,
    servers: Vec<McpServer>,
    system_prompt: Option<SystemPrompt>,
) -> Result<Setup, Error> {
    if !cwd.is_absolute() {
        return Err(Error::invalid_params());
    }
    let mut names = Vec::new();
    let mut ids = Vec::new();
    for server in servers {
        let McpServer::Acp(server) = server else {
            return Err(Error::invalid_params());
        };
        if names.contains(&server.name) {
            return Err(Error::invalid_params());
        }
        names.push(server.name);
        ids.push(server.server_id.to_string());
    }
    let system_prompt = match system_prompt {
        None => None,
        Some(instructions) => {
            if instructions.mode != SystemPromptMode::Append {
                return Err(Error::invalid_params());
            }
            Some(joined(&instructions.content, |block| match block {
                ContentBlock::Text(block) => Some(block.text.clone()),
                _ => None,
            })?)
        }
    };
    Ok(Setup {
        cwd: cwd.display().to_string(),
        servers: ids,
        system_prompt,
    })
}

fn joined(
    content: &[ContentBlock],
    text: impl Fn(&ContentBlock) -> Option<String>,
) -> Result<String, Error> {
    if content.is_empty() {
        return Err(Error::invalid_params());
    }
    content
        .iter()
        .map(|block| text(block).ok_or_else(Error::invalid_params))
        .collect()
}

fn prompt_text(content: &[ContentBlock]) -> Result<String, Error> {
    joined(content, |block| match block {
        ContentBlock::Text(block) => Some(block.text.clone()),
        ContentBlock::ResourceLink(link) => Some(format!("[{}]({})", link.name, link.uri)),
        _ => None,
    })
}

fn unknown(id: SessionId) -> Error {
    schema::Error::session_not_found(id).into()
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

fn insert(outbox: &Outbox, mut waiting: Waiting) -> Result<String, Error> {
    let message = MessageId::new(session::new_id());
    let content = std::mem::take(&mut waiting.content);
    let text = std::mem::take(&mut waiting.text);
    outbox.insert(message.clone(), content.clone(), waiting.key.take());
    waiting.answer(Ok(message.clone()));
    outbox.announce(message, content)?;
    Ok(text)
}

fn stop_reason(failed: turn::Failed) -> StopReason {
    match failed.limit {
        Some(Limit::Tokens) => StopReason::MaxTokens,
        Some(Limit::ModelCalls) => StopReason::MaxTurnRequests,
        None => StopReason::Error(ErrorStopReason::new().error(schema::Error::from(failed.error))),
    }
}

impl Harness {
    fn tasks(&self) -> &Arc<Tasks> {
        &self.shared.bench.tasks
    }

    fn change_held<T>(&self, change: impl FnOnce(&mut VecDeque<Waiting>) -> T) -> T {
        let mut held = self.held.lock().unwrap();
        let result = change(&mut held);
        self.tasks()
            .prompt_waits(!held.is_empty() && !self.stale.load(Ordering::SeqCst));
        result
    }

    fn set_stale(&self, stale: bool) -> bool {
        self.change_held(|_| self.stale.swap(stale, Ordering::SeqCst))
    }

    fn drop_held(&self) {
        for waiting in self.change_held(std::mem::take) {
            waiting.answer(Err(Error::request_cancelled()));
        }
    }

    fn next_prompt(
        &self,
        outbox: &Outbox,
        cancelled: &watch::Receiver<u64>,
    ) -> Option<Result<String, Error>> {
        self.change_held(|held| {
            if self.stale.load(Ordering::SeqCst) || cancelled.has_changed().unwrap_or(false) {
                return None;
            }
            held.pop_front().map(|waiting| insert(outbox, waiting))
        })
    }

    fn next_notices(&self, cancelled: &watch::Receiver<u64>) -> Option<String> {
        if cancelled.has_changed().unwrap_or(false) || !self.tasks().has_notices() {
            return None;
        }
        Some(self.tasks().take_notices().join("\n"))
    }

    fn steer(&self, outbox: Arc<Outbox>, cancelled: watch::Receiver<u64>) -> Steer {
        let harness = self.clone();
        Arc::new(move || {
            let prompts = std::iter::from_fn(|| harness.next_prompt(&outbox, &cancelled))
                .filter_map(|text| {
                    text.map_err(|e| eprintln!("A prompt cannot be shown: {e}"))
                        .ok()
                });
            harness
                .next_notices(&cancelled)
                .into_iter()
                .chain(prompts)
                .collect()
        })
    }

    fn open_tasks(&self, cwd: String, cx: ConnectionTo<Client>, outbox: Arc<Outbox>) {
        let harness = self.clone();
        let report = move |change| {
            let ended = matches!(change, Change::Ended { .. });
            let sent = match change {
                Change::Backgrounded { id, command } => outbox.backgrounded(id, command),
                Change::Ended { id, exit_code } => outbox.ended(id, exit_code),
            };
            let started = if ended {
                let harness = harness.clone();
                cx.spawn(async move { harness.start_by_itself().await })
            } else {
                Ok(())
            };
            if let Err(e) = sent.and(started) {
                eprintln!("A task cannot be reported: {e}");
            }
        };
        self.tasks().open(cwd, Box::new(report));
    }

    async fn start_by_itself(self) -> Result<(), Error> {
        let state = self.state.lock().await;
        if state.closing || *self.working.borrow() || !self.tasks().has_notices() {
            return Ok(());
        }
        self.working.send_replace(true);
        drop(state);
        self.work().await
    }

    fn options(&self, state: &State) -> Vec<SessionConfigOption> {
        vec![model_option(&self.shared.settings, &state.session.model)]
    }

    fn open(&self, state: &mut State, cx: ConnectionTo<Client>, id: String, setup: Setup) {
        let data_dir = &self.shared.settings.data_dir;
        outbox::save_cwd(data_dir, &id, &setup.cwd);
        let outbox = Outbox::new(cx.clone(), data_dir, &id);
        self.open_tasks(setup.cwd, cx, outbox.clone());
        state.outbox = Some(outbox);
        let session = &mut state.session;
        session.id = id;
        session.resumed = false;
        session.model = self.shared.settings.models[0].id.clone();
        session.system_prompt = setup.system_prompt;
        session.agent = None;
        session.servers = setup.servers;
        session.meter = Meter::new();
        session.phase = Phase::Open;
    }

    async fn new_session(
        &self,
        r: NewSessionRequest,
        responder: Responder<NewSessionResponse>,
        cx: ConnectionTo<Client>,
    ) -> Result<(), Error> {
        let mut state = self.state.lock().await;
        let setup = match setup(&r.cwd.0, r.mcp_servers, r.system_prompt) {
            Ok(setup) if state.session.phase == Phase::Ready => setup,
            Ok(_) => return responder.respond_with_error(Error::invalid_params()),
            Err(e) => return responder.respond_with_error(e),
        };
        let id = session::new_id();
        self.open(&mut state, cx, id.clone(), setup);
        responder.respond(
            NewSessionResponse::new(SessionId::new(id)).config_options(self.options(&state)),
        )
    }

    async fn resume(
        &self,
        r: ResumeSessionRequest,
        responder: Responder<ResumeSessionResponse>,
        cx: ConnectionTo<Client>,
    ) -> Result<(), Error> {
        let mut state = self.state.lock().await;
        let replay = match r.replay_from {
            None => false,
            Some(ReplayFrom::Start(_)) => true,
            Some(_) => return responder.respond_with_error(Error::invalid_params()),
        };
        let setup = match setup(&r.cwd.0, r.mcp_servers, r.system_prompt) {
            Ok(setup) => setup,
            Err(e) => return responder.respond_with_error(e),
        };
        let id = r.session_id.to_string();
        if state.closing {
            return responder.respond_with_error(Error::invalid_params());
        }
        let open = state.session.phase == Phase::Open;
        let folder = self.shared.settings.data_dir.join(session::FOLDER);
        if !(open && id == state.session.id) && !session::exists(&folder, &id) {
            return responder.respond_with_error(unknown(r.session_id));
        }
        if !open {
            self.open(&mut state, cx, id, setup);
        } else if id != state.session.id {
            return responder.respond_with_error(Error::invalid_params());
        } else {
            outbox::save_cwd(&self.shared.settings.data_dir, &id, &setup.cwd);
            self.tasks().set_cwd(setup.cwd);
            let system_prompt = setup
                .system_prompt
                .or_else(|| state.session.system_prompt.clone());
            if setup.servers != state.session.servers
                || system_prompt != state.session.system_prompt
            {
                state.session.servers = setup.servers;
                state.session.system_prompt = system_prompt;
                self.set_stale(true);
            }
        }
        state.session.resumed = true;
        state
            .outbox
            .as_ref()
            .expect("an open session has an outbox")
            .synchronize(replay)?;
        responder.respond(ResumeSessionResponse::new().config_options(self.options(&state)))
    }

    async fn list(
        &self,
        r: ListSessionsRequest,
        responder: Responder<ListSessionsResponse>,
    ) -> Result<(), Error> {
        if r.cursor.is_some() || r.cwd.as_ref().is_some_and(|cwd| !cwd.0.is_absolute()) {
            return responder.respond_with_error(Error::invalid_params());
        }
        let state = self.state.lock().await;
        let data_dir = &self.shared.settings.data_dir;
        let mut ids = session::saved(&data_dir.join(session::FOLDER));
        if state.session.phase == Phase::Open {
            ids.insert(state.session.id.clone());
        }
        let sessions = ids
            .into_iter()
            .filter_map(|id| Some((outbox::saved_cwd(data_dir, &id)?, id)))
            .filter(|(cwd, _)| r.cwd.as_ref().is_none_or(|wanted| wanted.0 == *cwd))
            .map(|(cwd, id)| SessionInfo::new(SessionId::new(id), cwd))
            .collect();
        responder.respond(ListSessionsResponse::new(sessions))
    }

    async fn close(
        &self,
        r: CloseSessionRequest,
        responder: Responder<CloseSessionResponse>,
        cx: ConnectionTo<Client>,
    ) -> Result<(), Error> {
        let mut state = self.state.lock().await;
        if state.session.phase != Phase::Open || r.session_id.to_string() != state.session.id {
            return responder.respond(CloseSessionResponse::new());
        }
        state.closing = true;
        self.drop_held();
        self.shared.cancel.send_modify(|count| *count += 1);
        let mut working = self.working.subscribe();
        let harness = self.clone();
        cx.spawn(async move {
            working
                .wait_for(|working| !working)
                .await
                .map_err(Error::into_internal_error)?;
            harness.tasks().close().await;
            let mut state = harness.state.lock().await;
            if state.closing {
                state.closing = false;
                state.session.phase = Phase::Ready;
                state.session.agent = None;
                state.outbox = None;
            }
            responder.respond(CloseSessionResponse::new())
        })
    }

    async fn configure(
        &self,
        r: SetSessionConfigOptionRequest,
        responder: Responder<SetSessionConfigOptionResponse>,
    ) -> Result<(), Error> {
        let mut state = self.state.lock().await;
        if !state.active(&r.session_id) {
            return responder.respond_with_error(unknown(r.session_id));
        }
        let SessionConfigOptionValue::Id { value } = &r.value else {
            return responder.respond_with_error(Error::invalid_params());
        };
        let value = value.to_string();
        let fixed = *self.working.borrow() || state.session.agent.is_some();
        if r.config_id.to_string() != MODEL_OPTION
            || !self.shared.settings.models.iter().any(|m| m.id == value)
            || (value != state.session.model && fixed)
        {
            return responder.respond_with_error(Error::invalid_params());
        }
        state.session.model = value;
        responder.respond(SetSessionConfigOptionResponse::new(self.options(&state)))
    }

    async fn prompt(
        &self,
        r: PromptRequest,
        responder: Responder<PromptResponse>,
        cx: ConnectionTo<Client>,
    ) -> Result<(), Error> {
        let mut state = self.state.lock().await;
        if !state.active(&r.session_id) {
            return responder.respond_with_error(unknown(r.session_id));
        }
        let text = match prompt_text(&r.prompt) {
            Ok(text) => text,
            Err(e) => return responder.respond_with_error(e),
        };
        if let Some(key) = &r.idempotency_key {
            let mut held = self.held.lock().unwrap();
            if let Some(waiting) = state
                .current
                .iter_mut()
                .chain(held.iter_mut())
                .find(|waiting| waiting.key.as_ref() == Some(key))
            {
                waiting.responders.push(responder);
                return Ok(());
            }
            let outbox = state
                .outbox
                .as_ref()
                .expect("an open session has an outbox");
            if let Some(message) = outbox.inserted(key) {
                return responder.respond(PromptResponse::new(message));
            }
        }
        let waiting = Waiting {
            content: r.prompt,
            text,
            key: r.idempotency_key,
            responders: vec![responder],
        };
        self.change_held(|held| held.push_back(waiting));
        if !*self.working.borrow() {
            self.working.send_replace(true);
            let harness = self.clone();
            cx.spawn(async move { harness.work().await })?;
        }
        Ok(())
    }

    async fn cancel(&self, n: CancelSessionNotification) -> Result<(), Error> {
        let state = self.state.lock().await;
        if state.active(&n.session_id) {
            self.drop_held();
            self.shared.cancel.send_modify(|count| *count += 1);
        }
        Ok(())
    }

    async fn work(self) -> Result<(), Error> {
        let mut starts_by_itself = true;
        loop {
            let mut state = self.state.lock().await;
            let next = self.change_held(VecDeque::pop_front);
            let notices = starts_by_itself && !state.closing && self.tasks().has_notices();
            if next.is_none() && !notices {
                self.working.send_replace(false);
                return Ok(());
            }
            let mut cancelled = self.shared.cancel.subscribe();
            cancelled.borrow_and_update();
            state.current = next;
            drop(state);
            starts_by_itself = match self.turn(&mut cancelled).await {
                Ok(started) => started,
                Err(e) => {
                    eprintln!("The Turn cannot be reported: {e}");
                    false
                }
            };
        }
    }

    async fn reject(&self, outbox: &Outbox, error: Error) -> Result<bool, Error> {
        match self.state.lock().await.current.take() {
            Some(waiting) => waiting.answer(Err(error)),
            None => {
                outbox.running()?;
                outbox.finish(stop_reason(error.into()))?;
            }
        }
        Ok(false)
    }

    async fn reject_as_cancelled(&self) -> Result<bool, Error> {
        if let Some(waiting) = self.state.lock().await.current.take() {
            waiting.answer(Err(Error::request_cancelled()));
        }
        Ok(false)
    }

    async fn turn(&self, cancelled: &mut watch::Receiver<u64>) -> Result<bool, Error> {
        let mut state = self.state.lock().await;
        if self.set_stale(false) {
            state.session.agent = None;
        }
        let installed = state.session.agent.is_some();
        let taken = turn::take_agent(&self.shared, &mut state.session).await;
        let servers = state.session.servers.clone();
        let meter = state.session.meter.clone();
        let outbox = state.outbox.clone().expect("an open session has an outbox");
        drop(state);
        let (mut agent, model) = match taken {
            Ok(taken) => taken,
            Err(e) => {
                return self.reject(&outbox, e).await;
            }
        };
        if !installed && !servers.is_empty() {
            let installing = turn::install(
                &self.shared,
                &mut agent,
                outbox.clone(),
                &servers,
                cancelled,
            );
            match installing.await {
                Ok(true) => {}
                Ok(false) => return self.reject_as_cancelled().await,
                Err(e) => return self.reject(&outbox, e).await,
            }
        }
        let mut state = self.state.lock().await;
        if cancelled.has_changed().unwrap_or(false) {
            state.session.agent = Some(agent);
            drop(state);
            return self.reject_as_cancelled().await;
        }
        let mut text = match state.current.take() {
            Some(waiting) => insert(&outbox, waiting)?,
            None => match self.next_notices(cancelled) {
                Some(notices) => notices,
                None => return Ok(false),
            },
        };
        drop(state);
        outbox.running()?;
        let steering = turn::steering(&agent, self.steer(outbox.clone(), cancelled.clone()));
        let ended = loop {
            let ended = turn::run(
                &self.shared,
                &mut agent,
                text,
                outbox.clone(),
                model.clone(),
                meter.clone(),
                cancelled,
            )
            .await;
            if !matches!(ended, Ok(Ended::Answered)) {
                break ended;
            }
            text = match self.next_prompt(&outbox, cancelled) {
                Some(next) => next?,
                None if !self.held.lock().unwrap().is_empty() => break ended,
                None => match self.next_notices(cancelled) {
                    Some(notices) => notices,
                    None => break ended,
                },
            };
        };
        steering.remove();
        let mut state = self.state.lock().await;
        state.session.agent = Some(agent);
        drop(state);
        outbox.finish(match ended {
            Ok(Ended::Answered) => StopReason::EndTurn,
            Ok(Ended::Cancelled) => StopReason::Cancelled,
            Err(failed) => stop_reason(failed),
        })?;
        Ok(true)
    }
}

pub fn agent(shared: Shared) -> impl ConnectTo<Client> {
    let harness = Harness {
        state: Arc::new(Mutex::new(State {
            session: Session::new(&shared.settings),
            outbox: None,
            current: None,
            closing: false,
        })),
        held: Arc::new(Queue::new(VecDeque::new())),
        stale: Arc::new(AtomicBool::new(false)),
        working: Arc::new(watch::channel(false).0),
        shared,
    };
    let new_session = harness.clone();
    let resume = harness.clone();
    let list = harness.clone();
    let close = harness.clone();
    let configure = harness.clone();
    let prompt = harness.clone();
    Agent
        .v2()
        .name("ducktory-agent")
        .on_receive_request(
            async move |_: InitializeRequest,
                        responder: Responder<InitializeResponse>,
                        _cx: ConnectionTo<Client>| {
                responder.respond(
                    InitializeResponse::new(
                        ProtocolVersion::V2,
                        Implementation::new("ducktory-agent", env!("CARGO_PKG_VERSION")),
                    )
                    .capabilities(
                        AgentCapabilities::new().session(
                            SessionCapabilities::new()
                                .system_prompt(SessionSystemPromptCapabilities::new())
                                .mcp(McpCapabilities::new().acp(McpAcpCapabilities::new())),
                        ),
                    ),
                )
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            async move |r: NewSessionRequest, responder, cx: ConnectionTo<Client>| {
                new_session.new_session(r, responder, cx).await
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            async move |r: ResumeSessionRequest, responder, cx: ConnectionTo<Client>| {
                resume.resume(r, responder, cx).await
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            async move |r: ListSessionsRequest, responder, _cx: ConnectionTo<Client>| {
                list.list(r, responder).await
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            async move |r: CloseSessionRequest, responder, cx: ConnectionTo<Client>| {
                close.close(r, responder, cx).await
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            async move |r: SetSessionConfigOptionRequest, responder, _cx: ConnectionTo<Client>| {
                configure.configure(r, responder).await
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_request(
            async move |r: PromptRequest, responder, cx: ConnectionTo<Client>| {
                prompt.prompt(r, responder, cx).await
            },
            agent_client_protocol::on_receive_request!(),
        )
        .on_receive_notification(
            async move |n: CancelSessionNotification, _cx: ConnectionTo<Client>| {
                harness.cancel(n).await
            },
            agent_client_protocol::on_receive_notification!(),
        )
}
