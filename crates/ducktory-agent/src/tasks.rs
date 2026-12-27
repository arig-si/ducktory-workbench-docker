use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::Duration,
};

use bollard::container::LogOutput;
use futures_util::future::join_all;
use strands::CancelSignal;
use tokio::{
    io::AsyncWriteExt,
    sync::{mpsc, oneshot, watch},
    time::{Instant, sleep, sleep_until, timeout},
};

use crate::{
    container::{Attached, COLUMNS, Container, Exec, Input, ROWS, Runner, Signal, new_tag},
    screen::Screen,
};

const FOLDER: &str = "/tmp/ducktory/tasks";
const ROOT: &str = "/";
const DEFAULT_SECONDS: u64 = 120;
const BEFORE_A_PROMPT_MOVES_IT: Duration = Duration::from_secs(1);
const ENDS_WITHIN: Duration = Duration::from_secs(5);
const READS_WITHIN: Duration = Duration::from_secs(10);
const FILES_WITHIN: Duration = Duration::from_secs(120);
const DRAWN_EVERY: Duration = Duration::from_millis(200);
const POLL: Duration = Duration::from_secs(1);
const LEFT_BEHIND_POLL: Duration = Duration::from_millis(200);

const RUN: &str = "mkdir -p \"${3%/*}\" && exec > \"$3\" 2>&1 && cd -- \"$2\" && exec sh -c \"$1\"";
const RUN_ON_A_TERMINAL: &str =
    "stty cols \"$3\" rows \"$4\" 2>/dev/null; cd -- \"$2\" && exec sh -c \"$1\"";
const DRAW: &str = "mkdir -p \"${1%/*}\"; text=$(cat; echo x); dd of=\"$1\" bs=1 seek=\"$2\" count=0 2>/dev/null; printf %s \"${text%x}\" >> \"$1\"";
const SHOW: &str = "size=$(wc -c < \"$1\") || exit 1; if [ \"$size\" -le 122880 ]; then cat \"$1\"; else head -c 61440 \"$1\"; printf '\\n[... %s bytes cut; all of it is in %s ...]\\n' $((size - 122880)) \"$1\"; tail -c 61440 \"$1\"; fi";

#[derive(Clone, Copy, PartialEq)]
enum State {
    Foreground,
    Background,
    Ended(Option<i64>),
}

pub enum Change {
    Backgrounded { id: String, command: String },
    Ended { id: String, exit_code: Option<i64> },
}

pub type Report = Box<dyn Fn(Change) + Send + Sync>;

struct Open {
    cwd: String,
    report: Report,
}

struct Writing {
    bytes: Vec<u8>,
    close: bool,
    done: oneshot::Sender<Result<(), String>>,
}

pub struct Command {
    pub cmd: String,
    pub cwd: Option<String>,
    pub timeout_sec: Option<u64>,
    pub bg: bool,
    pub pty: bool,
}

struct Task {
    id: u64,
    command: String,
    output: String,
    tag: String,
    pty: bool,
    state: watch::Sender<State>,
    input: Option<Mutex<Option<mpsc::UnboundedSender<Writing>>>>,
}

impl Task {
    fn state(&self) -> State {
        *self.state.borrow()
    }

    async fn left(&self, state: State) {
        let _ = self.state.subscribe().wait_for(|now| *now != state).await;
    }

    async fn ended(&self) {
        let _ = self
            .state
            .subscribe()
            .wait_for(|now| matches!(now, State::Ended(_)))
            .await;
    }

    fn write(
        &self,
        bytes: Vec<u8>,
        close: bool,
    ) -> Result<oneshot::Receiver<Result<(), String>>, String> {
        let id = self.id;
        let input = self.input.as_ref().ok_or_else(|| {
            format!("Task {id} has no input: only a command started with bg or pty has one.")
        })?;
        let mut input = input.lock().unwrap();
        let writings = input
            .as_ref()
            .ok_or_else(|| format!("The input of task {id} is closed."))?;
        let (done, written) = oneshot::channel();
        let writing = Writing { bytes, close, done };
        writings
            .send(writing)
            .map_err(|_| format!("Task {id} has ended."))?;
        if close {
            *input = None;
        }
        Ok(written)
    }
}

pub struct Tasks {
    container: Arc<Container>,
    prompt_waiting: watch::Sender<bool>,
    last_id: tokio::sync::Mutex<Option<u64>>,
    tasks: Mutex<BTreeMap<u64, Arc<Task>>>,
    notices: Mutex<Vec<String>>,
    open: Mutex<Option<Open>>,
}

struct KillInForeground {
    container: Arc<Container>,
    task: Arc<Task>,
}

impl Drop for KillInForeground {
    fn drop(&mut self) {
        if self.task.state() == State::Foreground {
            let (container, task) = (self.container.clone(), self.task.clone());
            tokio::spawn(async move { container.signal(&[&task.tag], Signal::Kill).await });
        }
    }
}

fn exit_code(code: Option<i64>) -> String {
    match code {
        Some(code) => format!("exit code {code}"),
        None => "an exit code that could not be read".into(),
    }
}

async fn feed_input(mut input: Input, mut writings: mpsc::UnboundedReceiver<Writing>) {
    while let Some(writing) = writings.recv().await {
        let written = async {
            input.write_all(&writing.bytes).await?;
            input.flush().await?;
            if writing.close {
                input.shutdown().await?;
            }
            Ok::<(), std::io::Error>(())
        };
        let _ = writing.done.send(written.await.map_err(|e| e.to_string()));
    }
}

impl Tasks {
    pub fn new(container: Arc<Container>) -> Arc<Tasks> {
        Arc::new(Tasks {
            container,
            prompt_waiting: watch::Sender::new(false),
            last_id: tokio::sync::Mutex::new(None),
            tasks: Mutex::default(),
            notices: Mutex::default(),
            open: Mutex::default(),
        })
    }

    pub fn open(&self, cwd: String, report: Report) {
        *self.open.lock().unwrap() = Some(Open { cwd, report });
    }

    pub fn prompt_waits(&self, waits: bool) {
        self.prompt_waiting.send_replace(waits);
    }

    pub fn has_notices(&self) -> bool {
        !self.notices.lock().unwrap().is_empty()
    }

    pub fn take_notices(&self) -> Vec<String> {
        std::mem::take(&mut self.notices.lock().unwrap())
    }

    pub fn move_all_to_background(&self) {
        for task in self.all() {
            self.move_to_background(&task);
        }
    }

    pub async fn close(&self) {
        let tasks = self.all();
        if !tasks.is_empty() {
            let tags: Vec<_> = tasks.iter().map(|task| task.tag.as_str()).collect();
            if let Err(e) = self.container.signal(&tags, Signal::Kill).await {
                eprintln!("The tasks cannot be killed: {e}");
            }
            let ended = join_all(tasks.iter().map(|task| task.ended()));
            let _ = timeout(ENDS_WITHIN, ended).await;
        }
        *self.open.lock().unwrap() = None;
        self.tasks.lock().unwrap().clear();
        self.take_notices();
    }

    pub async fn run(
        self: &Arc<Self>,
        cancel: &CancelSignal,
        command: Command,
    ) -> Result<String, String> {
        let waits = Duration::from_secs(command.timeout_sec.unwrap_or(DEFAULT_SECONDS));
        let task = self.start(command).await?;
        let _kill = KillInForeground {
            container: self.container.clone(),
            task: task.clone(),
        };
        let mut prompt = self.prompt_waiting.subscribe();
        tokio::select! {
            biased;
            _ = task.left(State::Foreground) => {}
            _ = cancel.cancelled() => {}
            _ = sleep(waits) => self.move_to_background(&task),
            _ = async {
                sleep(BEFORE_A_PROMPT_MOVES_IT).await;
                let _ = prompt.wait_for(|waiting| *waiting).await;
            } => self.move_to_background(&task),
        }
        let state = task.state();
        if state == State::Foreground {
            return Err("cancelled; the command was killed".into());
        }
        let output = self.written(&task).await;
        let mut parts = vec![output.trim_end_matches('\n').to_string()];
        match state {
            State::Ended(Some(0)) => {}
            State::Ended(code) => parts.push(exit_code(code)),
            _ => parts.push(format!(
                "[still running, now in the background as task {}; its output goes on in {}; you will be told when it ends]",
                task.id, task.output
            )),
        }
        parts.retain(|part| !part.is_empty());
        Ok(if parts.is_empty() {
            "(no output)".into()
        } else {
            parts.join("\n")
        })
    }

    pub async fn run_in_background(self: &Arc<Self>, command: Command) -> Result<String, String> {
        let task = self.start(command).await?;
        Ok(format!(
            "Task {} runs in the background; its output goes to {}; you will be told when it ends.",
            task.id, task.output
        ))
    }

    pub async fn write_stdin(
        &self,
        cancel: &CancelSignal,
        id: &str,
        data: Option<String>,
        data_file: Option<String>,
        close: bool,
    ) -> Result<String, String> {
        let task = self.find(id)?;
        if close && task.pty {
            return Err(format!(
                "Nothing was written: task {id} runs on a terminal, whose input cannot be closed. Write \\u0004 (Ctrl-D) at the start of a line to end the input of the program that reads it."
            ));
        }
        let bytes = match (data, data_file) {
            (Some(data), None) => data.into_bytes(),
            (None, Some(path)) => {
                let file = timeout(FILES_WITHIN, self.container.file(&path, self.cwd()?));
                tokio::select! {
                    file = file => file.map_err(|_| format!("{path} could not be read in time"))??,
                    _ = cancel.cancelled() => return Err("cancelled".into()),
                }
            }
            _ => return Err("Give exactly one of data and data_file.".into()),
        };
        if let State::Ended(code) = task.state() {
            return Err(format!("Task {id} has ended with {}.", exit_code(code)));
        }
        let length = bytes.len();
        let written = task.write(bytes, close)?;
        let (closed, then_closed) = if close {
            (" and closed its input", ", and then its input is closed")
        } else {
            ("", "")
        };
        tokio::select! {
            written = written => match written {
                Ok(Ok(())) => Ok(format!("Wrote {length} bytes to task {id}{closed}.")),
                Ok(Err(e)) => Err(format!("Writing to task {id} failed: {e}")),
                Err(_) => Err(format!("Task {id} has ended.")),
            },
            _ = sleep(READS_WITHIN) => Ok(format!(
                "Task {id} has not read all {length} bytes yet; the rest is written as it reads{then_closed}."
            )),
            _ = cancel.cancelled() => Err("cancelled".into()),
        }
    }

    pub async fn stop(
        &self,
        cancel: &CancelSignal,
        id: &str,
        force: bool,
    ) -> Result<String, String> {
        let task = self.find(id)?;
        let before = task.state();
        let signal = if force { Signal::Kill } else { Signal::Term };
        let found = self.container.signal(&[&task.tag], signal).await?;
        if let (State::Ended(code), 0) = (before, found) {
            return Ok(format!(
                "Task {id} had already ended with {}.",
                exit_code(code)
            ));
        }
        tokio::select! {
            _ = self.nothing_left(&task) => {}
            _ = sleep(ENDS_WITHIN) => {}
            _ = cancel.cancelled() => {}
        }
        let left = self.container.signal(&[&task.tag], Signal::None).await?;
        Ok(match task.state() {
            State::Ended(code) if left == 0 => format!(
                "Task {id} ended with {}; none of its processes run any more.",
                exit_code(code)
            ),
            State::Ended(code) => format!(
                "Task {id} ended with {}, but {left} of the processes it started still run. force: true kills them.",
                exit_code(code)
            ),
            _ if force => format!("Task {id} was killed but is still running."),
            _ => format!("Task {id} was asked to end and is still running. force: true kills it."),
        })
    }

    pub fn list(&self) -> String {
        let rows: Vec<String> = self
            .all()
            .iter()
            .rev()
            .map(|task| {
                let (state, code) = match task.state() {
                    State::Foreground => ("foreground", String::new()),
                    State::Background => ("background", String::new()),
                    State::Ended(code) => (
                        "ended",
                        code.map_or("unknown".into(), |code| code.to_string()),
                    ),
                };
                let command = task
                    .command
                    .split_whitespace()
                    .collect::<Vec<_>>()
                    .join(" ");
                format!("{}\t{state}\t{code}\t{}\t{command}", task.id, task.output)
            })
            .collect();
        if rows.is_empty() {
            return "No tasks.".into();
        }
        format!("id\tstate\texit code\toutput\tcommand\n{}", rows.join("\n"))
    }

    async fn nothing_left(&self, task: &Task) {
        task.ended().await;
        while self.container.signal(&[&task.tag], Signal::None).await != Ok(0) {
            sleep(LEFT_BEHIND_POLL).await;
        }
    }

    pub fn set_cwd(&self, cwd: String) {
        if let Some(open) = self.open.lock().unwrap().as_mut() {
            open.cwd = cwd;
        }
    }

    pub fn cwd(&self) -> Result<String, String> {
        let open = self.open.lock().unwrap();
        Ok(open.as_ref().ok_or("No session is open.")?.cwd.clone())
    }

    fn all(&self) -> Vec<Arc<Task>> {
        self.tasks.lock().unwrap().values().cloned().collect()
    }

    fn find(&self, id: &str) -> Result<Arc<Task>, String> {
        id.trim()
            .parse()
            .ok()
            .and_then(|id: u64| self.tasks.lock().unwrap().get(&id).cloned())
            .ok_or_else(|| format!("There is no task {id}; task_list shows the tasks."))
    }

    fn tell(&self, change: Change) {
        if let Some(open) = self.open.lock().unwrap().as_ref() {
            (open.report)(change);
        }
    }

    fn move_to_background(&self, task: &Task) {
        task.state.send_if_modified(|state| {
            let moves = *state == State::Foreground;
            if moves {
                *state = State::Background;
                self.tell_backgrounded(task);
            }
            moves
        });
    }

    fn tell_backgrounded(&self, task: &Task) {
        self.tell(Change::Backgrounded {
            id: task.id.to_string(),
            command: task.command.clone(),
        });
    }

    fn end(&self, task: &Task, exit_code: Option<i64>) {
        let tasks = self.tasks.lock().unwrap();
        task.state.send_modify(|state| {
            let was = std::mem::replace(state, State::Ended(exit_code));
            if was == State::Background && tasks.contains_key(&task.id) {
                let code = exit_code.map_or(String::new(), |code| format!(" exit-code=\"{code}\""));
                self.notices.lock().unwrap().push(format!(
                    "<background-task id=\"{}\"{code} output=\"{}\"/>",
                    task.id, task.output
                ));
                self.tell(Change::Ended {
                    id: task.id.to_string(),
                    exit_code,
                });
            }
        });
    }

    async fn new_id(&self) -> Result<u64, String> {
        let mut last = self.last_id.lock().await;
        let before = match *last {
            Some(id) => id,
            None => self.last_id_in_the_folder().await?,
        };
        *last = Some(before + 1);
        Ok(before + 1)
    }

    async fn last_id_in_the_folder(&self) -> Result<u64, String> {
        let script = "ls \"$1\" 2>/dev/null || true";
        let files = self.script(script, &[FOLDER], None).await?;
        Ok(files
            .lines()
            .filter_map(|name| name.strip_suffix(".log")?.parse().ok())
            .max()
            .unwrap_or(0))
    }

    async fn script(
        &self,
        script: &str,
        arguments: &[&str],
        stdin: Option<Vec<u8>>,
    ) -> Result<String, String> {
        let command = ["sh", "-c", script, "sh"]
            .iter()
            .chain(arguments)
            .map(|part| part.to_string())
            .collect();
        let output = self
            .container
            .run(command, ROOT.into(), stdin, FILES_WITHIN)
            .await?;
        if output.exit_code != Some(0) {
            return Err(String::from_utf8_lossy(&output.stderr).into_owned());
        }
        Ok(String::from_utf8_lossy(&output.stdout).into_owned())
    }

    async fn written(&self, task: &Task) -> String {
        self.script(SHOW, &[&task.output], None)
            .await
            .unwrap_or_else(|e| format!("The output cannot be read: {}", e.trim_end()))
    }

    async fn start(self: &Arc<Self>, command: Command) -> Result<Arc<Task>, String> {
        let id = self.new_id().await?;
        let output = format!("{FOLDER}/{id}.log");
        let cwd = command.cwd.unwrap_or_else(|| ".".into());
        let (columns, rows) = (COLUMNS.to_string(), ROWS.to_string());
        let mut line = vec!["sh", "-c", RUN, "sh", &command.cmd, &cwd, &output];
        if command.pty {
            line = vec!["sh", "-c", RUN_ON_A_TERMINAL, "sh", &command.cmd, &cwd];
            line.extend([columns.as_str(), rows.as_str()]);
        }
        let exec = Exec {
            command: line.into_iter().map(String::from).collect(),
            cwd: self.cwd()?,
            tag: new_tag(),
            input: command.bg || command.pty,
            pty: command.pty,
            poll: POLL,
        };
        let (tag, takes_input) = (exec.tag.clone(), exec.input);
        let (attached, input) = self.container.attach(exec).await?;
        let (writings, queue) = mpsc::unbounded_channel();
        let state = if command.bg {
            State::Background
        } else {
            State::Foreground
        };
        let task = Arc::new(Task {
            id,
            command: command.cmd,
            output,
            tag,
            pty: command.pty,
            state: watch::Sender::new(state),
            input: takes_input.then(|| Mutex::new(Some(writings))),
        });
        if takes_input {
            let fed = task.clone();
            tokio::spawn(async move {
                tokio::select! {
                    _ = fed.ended() => {}
                    _ = feed_input(input, queue) => {}
                }
            });
        }
        self.tasks.lock().unwrap().insert(id, task.clone());
        if command.bg {
            self.tell_backgrounded(&task);
        }
        let screen = command.pty.then(Screen::new);
        let (tasks, followed) = (self.clone(), task.clone());
        tokio::spawn(async move { tasks.follow(&followed, attached, screen).await });
        Ok(task)
    }

    async fn follow(&self, task: &Task, mut attached: Attached, screen: Option<Screen>) {
        match screen {
            None => {
                let mut not_started = Vec::new();
                while let Some(Ok(frame)) = attached.next().await {
                    not_started.extend_from_slice(&frame.into_bytes());
                }
                if !not_started.is_empty() {
                    self.write_output(task, 0, not_started).await;
                }
            }
            Some(screen) => self.draw_until_the_end(task, &mut attached, screen).await,
        }
        let exit_code = attached.exit_code().await;
        self.end(task, exit_code);
    }

    async fn draw_until_the_end(&self, task: &Task, attached: &mut Attached, mut screen: Screen) {
        let mut settled = 0;
        let mut draw_at = Some(Instant::now());
        loop {
            tokio::select! {
                frame = attached.next() => {
                    let Some(Ok(frame)) = frame else { break };
                    let answers = screen.feed(&LogOutput::into_bytes(frame));
                    if !answers.is_empty() {
                        let _ = task.write(answers.into_bytes(), false);
                    }
                    draw_at.get_or_insert_with(|| Instant::now() + DRAWN_EVERY);
                }
                _ = async { sleep_until(draw_at.expect("armed")).await }, if draw_at.is_some() => {
                    self.draw(task, &mut screen, &mut settled).await;
                    draw_at = None;
                }
            }
        }
        self.draw(task, &mut screen, &mut settled).await;
    }

    async fn draw(&self, task: &Task, screen: &mut Screen, settled: &mut usize) {
        let lines = screen.take_settled();
        let text = format!("{lines}{}", screen.shown());
        let from = *settled;
        *settled += lines.len();
        self.write_output(task, from, text.into_bytes()).await;
    }

    async fn write_output(&self, task: &Task, from: usize, bytes: Vec<u8>) {
        let from = from.to_string();
        let written = self.script(DRAW, &[&task.output, &from], Some(bytes)).await;
        if let Err(e) = written {
            eprintln!("The output of task {} cannot be written: {e}", task.id);
        }
    }
}
