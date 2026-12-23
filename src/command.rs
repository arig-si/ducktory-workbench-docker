use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use bollard::container::LogOutput;
use bollard::exec::{CreateExecOptions, StartExecOptions, StartExecResults};
use futures_util::StreamExt;
use serde_json::{Value, json};
use tokio::io::AsyncWriteExt;
use tokio::time::Instant;

use crate::agent::MAX_FRAME;
use crate::docker::{Ran, RunSpec, describe};
use crate::rpc;

const KEPT: usize = 1_000_000;
const POLL: Duration = Duration::from_millis(100);
const AFTER_EXIT: Duration = Duration::from_millis(300);
const TAG_VARIABLE: &str = "DUCKTORY_EXEC";
static NEXT_TAG: AtomicU64 = AtomicU64::new(1);

const KILL_SCRIPT: &str = "for p in /proc/[0-9]*; do pid=${p#/proc/}; [ \"$pid\" = \"$$\" ] && continue; if tr '\\0' '\\n' < \"$p/environ\" 2>/dev/null | grep -qx \"DUCKTORY_EXEC=$1\"; then kill -9 \"$pid\" 2>/dev/null; fi; done";

#[derive(Debug, Default, Clone, PartialEq)]
pub struct Tail {
    bytes: VecDeque<u8>,
    cut: bool,
}

impl Tail {
    pub fn push(&mut self, bytes: &[u8]) {
        self.bytes.extend(bytes);
        if self.bytes.len() > KEPT {
            self.bytes.drain(..self.bytes.len() - KEPT);
            self.cut = true;
        }
    }

    fn text(mut self) -> (String, bool) {
        let bytes = self.bytes.make_contiguous();
        let mut start = 0;
        if self.cut {
            while start < 3 && bytes.get(start).is_some_and(|b| b & 0xC0 == 0x80) {
                start += 1;
            }
        }
        (
            String::from_utf8_lossy(&bytes[start..]).into_owned(),
            self.cut,
        )
    }
}

fn escaped_length(c: char) -> usize {
    match c {
        '"' | '\\' | '\n' | '\r' | '\t' | '\u{8}' | '\u{c}' => 2,
        '\0'..='\u{1f}' => 6,
        c => c.len_utf8(),
    }
}

fn last_that_fits(text: &str, budget: usize) -> &str {
    let mut length = 0;
    let start = text
        .char_indices()
        .rev()
        .find(|(_, c)| {
            length += escaped_length(*c);
            length > budget
        })
        .map_or(0, |(at, c)| at + c.len_utf8());
    &text[start..]
}

pub fn result(request_id: &Value, exit_code: i64, stdout: Tail, stderr: Tail) -> Value {
    let (stdout, stdout_cut) = stdout.text();
    let (stderr, stderr_cut) = stderr.text();
    let answer = |stdout: &str, stderr: &str, truncated: bool| json!({"exitCode": exit_code, "stdout": stdout, "stderr": stderr, "truncated": truncated});
    let whole = answer(&stdout, &stderr, stdout_cut || stderr_cut);
    let length = rpc::result(request_id, whole.clone()).len();
    if length <= MAX_FRAME {
        return whole;
    }
    let envelope = rpc::result(request_id, answer("", "", false)).len();
    let budget = (MAX_FRAME - envelope) / 2;
    answer(
        last_that_fits(&stdout, budget),
        last_that_fits(&stderr, budget),
        true,
    )
}

async fn kill_tagged(docker: &bollard::Docker, container: &str, tag: &str) -> Result<(), String> {
    let options = CreateExecOptions {
        attach_stdout: Some(true),
        attach_stderr: Some(true),
        cmd: Some(
            ["sh", "-c", KILL_SCRIPT, "sh", tag]
                .map(String::from)
                .to_vec(),
        ),
        ..Default::default()
    };
    let created = docker
        .create_exec(container, options)
        .await
        .map_err(describe)?;
    if let StartExecResults::Attached { mut output, .. } = docker
        .start_exec(&created.id, None)
        .await
        .map_err(describe)?
    {
        while output.next().await.is_some() {}
    }
    Ok(())
}

pub async fn run(docker: &bollard::Docker, spec: &RunSpec) -> Result<Ran, String> {
    let tag = format!(
        "{}-{}",
        std::process::id(),
        NEXT_TAG.fetch_add(1, Ordering::Relaxed)
    );
    let mut env = spec.env.clone();
    env.push(format!("{TAG_VARIABLE}={tag}"));
    let options = CreateExecOptions {
        attach_stdin: Some(spec.stdin.is_some()),
        attach_stdout: Some(true),
        attach_stderr: Some(true),
        tty: Some(false),
        env: Some(env),
        cmd: Some(spec.command.clone()),
        ..Default::default()
    };
    let created = docker
        .create_exec(&spec.container_id, options)
        .await
        .map_err(describe)?;
    let start = StartExecOptions {
        detach: false,
        tty: false,
        output_capacity: None,
    };
    let StartExecResults::Attached {
        mut output,
        mut input,
    } = docker
        .start_exec(&created.id, Some(start))
        .await
        .map_err(describe)?
    else {
        return Err("Docker did not attach to the process".into());
    };
    let deadline = Instant::now() + spec.within;
    let stdin = spec.stdin.clone();
    let writer = tokio::spawn(async move {
        if let Some(bytes) = stdin {
            let _ = input.write_all(&bytes).await;
            let _ = input.shutdown().await;
        }
    });
    let mut stdout = Tail::default();
    let mut stderr = Tail::default();
    let mut open = true;
    let mut ended: Option<(Instant, Option<i64>)> = None;
    let mut tick = tokio::time::interval(POLL);
    let exit_code = loop {
        tokio::select! {
            frame = output.next(), if open => match frame {
                None => open = false,
                Some(Ok(LogOutput::StdOut { message })) => stdout.push(&message),
                Some(Ok(LogOutput::StdErr { message })) => stderr.push(&message),
                Some(Ok(_)) => {}
                Some(Err(e)) => {
                    writer.abort();
                    return Err(describe(e));
                }
            },
            _ = tick.tick() => {
                if ended.is_none() {
                    let inspected = docker.inspect_exec(&created.id).await.map_err(describe)?;
                    if inspected.running == Some(false) {
                        ended = Some((Instant::now(), inspected.exit_code));
                    }
                }
                match ended {
                    Some((at, code)) if !open || at.elapsed() >= AFTER_EXIT => break code,
                    None if Instant::now() >= deadline => {
                        writer.abort();
                        if let Err(e) = kill_tagged(docker, &spec.container_id, &tag).await {
                            tracing::warn!(error = %e, "cannot kill a command that timed out");
                        }
                        return Ok(Ran::TimedOut);
                    }
                    _ => {}
                }
            }
        }
    };
    writer.abort();
    Ok(Ran::Exited {
        exit_code: exit_code.ok_or("Docker reported no exit code")?,
        stdout,
        stderr,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tail(bytes: &[u8]) -> Tail {
        let mut tail = Tail::default();
        for chunk in bytes.chunks(7_000) {
            tail.push(chunk);
        }
        tail
    }

    #[test]
    fn each_stream_keeps_its_last_bytes_and_says_that_it_cut() {
        let long = format!("{}end", "x".repeat(KEPT));
        let answer = result(&json!(1), 0, tail(long.as_bytes()), tail(b"short"));
        assert_eq!(answer["stdout"].as_str().unwrap(), &long[3..]);
        assert_eq!(answer["stderr"], "short");
        assert_eq!(answer["truncated"], true);
        let whole = result(&json!(1), 0, tail(&long.as_bytes()[3..]), Tail::default());
        assert_eq!(whole["truncated"], false);
    }

    #[test]
    fn a_cut_in_the_middle_of_a_character_leaves_no_replacement_character() {
        let long = "é".repeat(KEPT / 2) + "a";
        let answer = result(&json!(1), 0, tail(long.as_bytes()), Tail::default());
        assert!(answer["stdout"].as_str().unwrap().starts_with('é'));
    }

    #[test]
    fn an_answer_that_would_not_fit_in_a_frame_is_cut_further() {
        let zeros = vec![0; KEPT];
        let answer = result(&json!(1), 0, tail(&zeros), tail(&zeros));
        assert_eq!(answer["truncated"], true);
        let length = rpc::result(&json!(1), answer).len();
        assert!(length <= MAX_FRAME && length > MAX_FRAME - 100, "{length}");
    }
}
