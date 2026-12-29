use std::collections::BTreeMap;
use std::sync::Mutex;
use std::time::Duration;

use std::sync::Arc;

use async_trait::async_trait;
use futures_util::StreamExt;
use tokio::io::{AsyncBufReadExt, BufReader, DuplexStream};
use tokio::sync::{mpsc, oneshot};

use crate::docker::{
    ContainerSpec, Docker, ExecSpec, Exit, FileSpec, Found, OFFER_LABEL, PROVIDER_LABEL, Process,
    Ran, RunSpec, WORKBENCH_LABEL,
};
use crate::file::Body;

pub struct FakeProcess {
    stdout: Option<mpsc::UnboundedSender<Result<Vec<u8>, String>>>,
    exit: Option<oneshot::Sender<Exit>>,
    stdin: Option<Arc<tokio::sync::Mutex<BufReader<DuplexStream>>>>,
}

#[derive(Default)]
pub struct FakeDocker {
    pub containers: Mutex<BTreeMap<String, (ContainerSpec, bool)>>,
    pub fail_with: Mutex<Option<String>>,
    pub delay: Mutex<Duration>,
    pub created: Mutex<u32>,
    pub execs: Mutex<Vec<ExecSpec>>,
    pub processes: Mutex<Vec<FakeProcess>>,
    pub restarts: Mutex<Vec<String>>,
    pub restart_fails: Mutex<Option<String>>,
    pub runs: Mutex<Vec<RunSpec>>,
    pub ran: Mutex<Option<Ran>>,
    pub files: Mutex<Vec<(String, Vec<u8>)>>,
    pub readable: Mutex<BTreeMap<String, Vec<u8>>>,
}

impl FakeDocker {
    pub fn say(&self, process: usize, text: &str) {
        let processes = self.processes.lock().unwrap();
        let _ = processes[process]
            .stdout
            .as_ref()
            .unwrap()
            .send(Ok(text.as_bytes().to_vec()));
    }

    pub fn finish(&self, process: usize, code: Option<i64>) {
        self.end(process, Exit::Gone(code));
    }

    pub fn finish_running(&self, process: usize) {
        self.end(process, Exit::Running);
    }

    fn end(&self, process: usize, exit: Exit) {
        let mut processes = self.processes.lock().unwrap();
        processes[process].stdout = None;
        let _ = processes[process].exit.take().unwrap().send(exit);
    }

    pub fn fail_stdout(&self, process: usize) {
        let processes = self.processes.lock().unwrap();
        let _ = processes[process]
            .stdout
            .as_ref()
            .unwrap()
            .send(Err("stream error".into()));
    }

    pub fn break_stdin(&self, process: usize) {
        self.processes.lock().unwrap()[process].stdin = None;
    }

    pub fn set_running(&self, container: &str, running: bool) {
        self.containers
            .lock()
            .unwrap()
            .get_mut(container)
            .unwrap()
            .1 = running;
    }

    pub async fn heard(&self, process: usize) -> String {
        let stdin = self.processes.lock().unwrap()[process]
            .stdin
            .clone()
            .unwrap();
        let mut line = String::new();
        tokio::time::timeout(
            Duration::from_secs(10),
            stdin.lock().await.read_line(&mut line),
        )
        .await
        .expect("the agent heard nothing")
        .unwrap();
        line
    }

    pub fn preexisting(
        &self,
        provider: &str,
        workbench: &str,
        offer: &str,
        running: bool,
    ) -> String {
        let id = format!(
            "{:0>64}",
            workbench.len() * 7919 + self.containers.lock().unwrap().len()
        );
        let labels = BTreeMap::from([
            (PROVIDER_LABEL.to_string(), provider.to_string()),
            (WORKBENCH_LABEL.to_string(), workbench.to_string()),
            (OFFER_LABEL.to_string(), offer.to_string()),
        ]);
        let spec = ContainerSpec {
            network: None,
            env: Vec::new(),
            image: "x".into(),
            labels,
        };
        self.containers
            .lock()
            .unwrap()
            .insert(id.clone(), (spec, running));
        id
    }
}

#[async_trait]
impl Docker for FakeDocker {
    async fn create(&self, spec: &ContainerSpec) -> Result<String, String> {
        let delay = *self.delay.lock().unwrap();
        tokio::time::sleep(delay).await;
        if let Some(message) = self.fail_with.lock().unwrap().clone() {
            return Err(message);
        }
        let mut containers = self.containers.lock().unwrap();
        *self.created.lock().unwrap() += 1;
        let id = format!(
            "{:0>64x}",
            0xabc000 + containers.len() as u64 * 17 + *self.created.lock().unwrap() as u64
        );
        containers.insert(id.clone(), (spec.clone(), true));
        Ok(id)
    }

    async fn list(&self, provider: &str) -> Result<Vec<Found>, String> {
        Ok(self
            .containers
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, (spec, _))| spec.labels[PROVIDER_LABEL] == provider)
            .map(|(id, (spec, running))| Found {
                workbench_id: spec.labels[WORKBENCH_LABEL].clone(),
                offer: spec.labels[OFFER_LABEL].clone(),
                container_id: id.clone(),
                running: *running,
            })
            .collect())
    }

    async fn remove(&self, container_id: &str) -> Result<(), String> {
        self.containers.lock().unwrap().remove(container_id);
        Ok(())
    }

    async fn restart(&self, container_id: &str) -> Result<(), String> {
        if let Some(message) = self.restart_fails.lock().unwrap().clone() {
            return Err(message);
        }
        let mut containers = self.containers.lock().unwrap();
        let (_, running) = containers
            .get_mut(container_id)
            .ok_or("no such container")?;
        *running = true;
        self.restarts.lock().unwrap().push(container_id.to_string());
        Ok(())
    }

    async fn exec(&self, spec: &ExecSpec) -> Result<Process, String> {
        if !self
            .containers
            .lock()
            .unwrap()
            .contains_key(&spec.container_id)
        {
            return Err("no such container".into());
        }
        self.execs.lock().unwrap().push(spec.clone());
        let (stdout_tx, mut stdout_rx) = mpsc::unbounded_channel::<Result<Vec<u8>, String>>();
        let (exit_tx, exit_rx) = oneshot::channel();
        let (writer, reader) = tokio::io::duplex(1 << 20);
        self.processes.lock().unwrap().push(FakeProcess {
            stdout: Some(stdout_tx),
            exit: Some(exit_tx),
            stdin: Some(Arc::new(tokio::sync::Mutex::new(BufReader::new(reader)))),
        });
        let stdout = futures_util::stream::poll_fn(move |cx| stdout_rx.poll_recv(cx)).boxed();
        Ok(Process {
            stdin: Box::pin(writer),
            stdout,
            exit: Box::pin(async move { exit_rx.await.unwrap_or(Exit::Gone(None)) }),
            stop: None,
        })
    }

    async fn run(&self, spec: &RunSpec) -> Result<Ran, String> {
        self.runs.lock().unwrap().push(spec.clone());
        let delay = *self.delay.lock().unwrap();
        tokio::time::sleep(delay).await;
        self.ran
            .lock()
            .unwrap()
            .clone()
            .ok_or("nothing to run".into())
    }

    async fn write_file(&self, spec: &FileSpec, mut body: Body) -> Result<(), String> {
        let mut bytes = Vec::new();
        while let Some(chunk) = body.next().await {
            bytes.extend(chunk?);
        }
        self.files.lock().unwrap().push((spec.path.clone(), bytes));
        Ok(())
    }

    async fn read_file(&self, spec: &FileSpec) -> Result<(u64, Body), String> {
        let bytes = self
            .readable
            .lock()
            .unwrap()
            .get(&spec.path)
            .cloned()
            .ok_or(format!("{} is not a file", spec.path))?;
        let size = bytes.len() as u64;
        Ok((size, futures_util::stream::iter([Ok(bytes)]).boxed()))
    }
}
