//! The supervisor: one child process per connector,
//! each handed its own spec, secret included, and its own token for the core's API, on STDIN as one
//! JSON line (never argv, never the environment, never another child's). A child that exits is
//! started again, after 1 s doubling to 60 s. SIGTERM ends the children, then the supervisor.
//!
//! `PHEME_CONNECTORS` holds every secret and `PHEME_API_TOKEN` opens every connector's batches, and a
//! process's `/proc/<pid>/environ` shows the environment it was started with whatever it removes later
//! (and the stack forbids the `unsafe` `remove_var`). So the program the container starts
//! (`hand_over`) reads both, makes each child's line, and replaces itself (`exec`, the same pid) with
//! `--supervise` in an environment without them, which reads the lines from STDIN. A pipe holds only
//! 64 KiB until it is read, and nothing reads it before the exec, so a `--feed` process in an empty
//! environment takes the lines first and writes them into the new image's STDIN. The supervisor then
//! keeps each child's line only to start that child again.

use std::io::{Read, Write};
use std::os::unix::process::CommandExt;
use std::process::Stdio;
use std::time::Instant;

use tokio::io::AsyncWriteExt;
use tokio::process::Command;
use tokio::sync::watch;

use crate::api::connector_token;
use crate::api_types::ConnectorSpec;
use crate::connect::child::Handed;
use crate::connect::deliver::Backoff;
use crate::restarts;

/// The program the container starts: every child's line to a `--feed` process, then `exec` as
/// `--supervise` without `PHEME_CONNECTORS` and `PHEME_API_TOKEN`. Returns only when it cannot.
pub fn hand_over() -> Result<(), String> {
	let raw = std::env::var("PHEME_CONNECTORS").unwrap_or_else(|_| "[]".to_string());
	let specs: Vec<ConnectorSpec> =
		serde_json::from_str(&raw).map_err(|e| format!("PHEME_CONNECTORS does not parse: {e}"))?;
	drop(raw);
	let base =
		std::env::var("PHEME_API_TOKEN").map_err(|_| "PHEME_API_TOKEN is not set".to_string())?;
	let handed: Vec<Handed> = specs
		.into_iter()
		.map(|spec| Handed {
			token: connector_token(&base, &spec.id),
			spec,
		})
		.collect();
	drop(base);
	let payload = serde_json::to_vec(&handed).map_err(|e| e.to_string())?;
	drop(handed);
	let exe = std::env::current_exe().map_err(|e| format!("finding this program: {e}"))?;
	// Its exit is never collected: one finished process for the container's life.
	let mut feeder = std::process::Command::new(&exe)
		.arg("--feed")
		.env_clear()
		.stdin(Stdio::piped())
		.stdout(Stdio::piped())
		.stderr(Stdio::inherit())
		.spawn()
		.map_err(|e| format!("starting the feeder: {e}"))?;
	let mut to_feeder = feeder
		.stdin
		.take()
		.ok_or_else(|| "the feeder has no STDIN".to_string())?;
	to_feeder
		.write_all(&payload)
		.map_err(|e| format!("handing the connectors to the feeder: {e}"))?;
	drop(to_feeder);
	drop(payload);
	let lines = feeder
		.stdout
		.take()
		.ok_or_else(|| "the feeder has no STDOUT".to_string())?;
	let e = std::process::Command::new(&exe)
		.arg("--supervise")
		.env_remove("PHEME_CONNECTORS")
		.env_remove("PHEME_API_TOKEN")
		.stdin(Stdio::from(lines))
		.exec();
	Err(format!("starting {} --supervise: {e}", exe.display()))
}

/// `--feed`: all of STDIN, then all of it to STDOUT (read whole first, so `hand_over` is never left
/// waiting on a full pipe before its exec).
pub fn feed() -> Result<(), String> {
	let mut all = Vec::new();
	std::io::stdin()
		.read_to_end(&mut all)
		.map_err(|e| format!("feeder: reading: {e}"))?;
	let mut out = std::io::stdout().lock();
	out.write_all(&all)
		.and_then(|()| out.flush())
		.map_err(|e| format!("feeder: writing: {e}"))
}

/// `--supervise`: the children's lines from STDIN, one child each, until SIGTERM.
pub async fn run() -> Result<(), String> {
	let mut raw = Vec::new();
	std::io::stdin()
		.read_to_end(&mut raw)
		.map_err(|e| format!("reading the connectors from STDIN: {e}"))?;
	let handed: Vec<Handed> = serde_json::from_slice(&raw)
		.map_err(|e| format!("the connectors on STDIN do not parse: {e}"))?;
	drop(raw);
	let exe = std::env::current_exe().map_err(|e| format!("finding this program: {e}"))?;
	let (stop_tx, stop_rx) = watch::channel(false);
	let mut tasks = Vec::new();
	for one in handed {
		let line = serde_json::to_string(&one).map_err(|e| e.to_string())? + "\n";
		let exe = exe.clone();
		let stop = stop_rx.clone();
		tracing::info!(connector = %one.spec.id, kind = %one.spec.kind, "starting");
		tasks.push(tokio::spawn(keep_running(
			exe,
			one.spec.id,
			one.spec.kind,
			line,
			stop,
		)));
	}
	wait_for_terminate().await;
	tracing::info!("stopping the connectors");
	let _ = stop_tx.send(true);
	for task in tasks {
		let _ = task.await;
	}
	Ok(())
}

async fn wait_for_terminate() {
	let mut term = match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
		Ok(term) => term,
		Err(e) => {
			tracing::warn!(error = %e, "cannot listen for SIGTERM; only Ctrl-C stops");
			let _ = tokio::signal::ctrl_c().await;
			return;
		}
	};
	tokio::select! {
		_ = term.recv() => {}
		_ = tokio::signal::ctrl_c() => {}
	}
}

/// One connector's child, started again whenever it exits, until `stop`.
async fn keep_running(
	exe: std::path::PathBuf,
	id: String,
	kind: String,
	line: String,
	mut stop: watch::Receiver<bool>,
) {
	let mut failures = 0;
	// When its processes ended, for the core to tell (`restarts.rs`).
	let mut ends: Vec<i64> = Vec::new();
	loop {
		let started = Instant::now();
		ends.retain(|t| restarts::seconds() - t < restarts::WITHIN);
		match start(&exe, &id, &kind, &line, &ends).await {
			Ok(mut child) => {
				tokio::select! {
					status = child.wait() => {
						tracing::warn!(connector = %id, status = ?status, "the child exited");
						ends.push(restarts::seconds());
					}
					_ = stop.changed() => {
						let _ = child.start_kill();
						let _ = child.wait().await;
						return;
					}
				}
			}
			Err(e) => tracing::error!(connector = %id, error = %e, "starting the child"),
		}
		// A child that ran longer than the longest wait starts the backoff over.
		if started.elapsed() > Backoff::STANDARD.max {
			failures = 0;
		}
		failures += 1;
		let wait = Backoff::STANDARD.after(failures);
		tokio::select! {
			_ = tokio::time::sleep(wait) => {}
			_ = stop.changed() => return,
		}
	}
}

/// `snout-pheme --child <id>`, its line (spec and token) written to its STDIN and closed.
async fn start(
	exe: &std::path::Path,
	id: &str,
	kind: &str,
	line: &str,
	ends: &[i64],
) -> Result<tokio::process::Child, String> {
	let mut command = Command::new(exe);
	let ends = serde_json::to_string(ends).map_err(|e| e.to_string())?;
	command
		.env("PHEME_ENDED", ends)
		.arg("--child")
		.arg(id)
		.stdin(Stdio::piped())
		.stdout(Stdio::inherit())
		.stderr(Stdio::inherit())
		.kill_on_drop(true);
	// There may be twenty of them in the container, each with one thing to do at a time. A source reads and works at once.
	if kind != "mysql" {
		command
			.env("TOKIO_WORKER_THREADS", "1")
			.env("MALLOC_ARENA_MAX", "1")
			.env("MALLOC_TRIM_THRESHOLD_", "131072")
			.env("MALLOC_MMAP_THRESHOLD_", "65536")
			.env("MALLOC_TOP_PAD_", "65536");
	}
	// Only SQS assumes a role with the pod's base credentials; no other child is told where they are.
	if kind != "sqs" {
		command.env_remove("PHEME_AWS_CREDENTIALS_FILE");
	}
	let mut child = command.spawn().map_err(|e| e.to_string())?;
	let mut stdin = child
		.stdin
		.take()
		.ok_or_else(|| "the child has no STDIN".to_string())?;
	stdin
		.write_all(line.as_bytes())
		.await
		.map_err(|e| format!("writing the child's spec: {e}"))?;
	drop(stdin);
	Ok(child)
}
