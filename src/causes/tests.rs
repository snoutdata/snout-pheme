use std::time::Duration;

use super::in_full;
use crate::s3::S3;

/// The storage's client, pointed at `port` of this machine.
async fn storage(port: u16, within: Duration) -> (S3, tempfile_path::Path) {
	let path = tempfile_path::Path::new();
	std::fs::write(
		&path.0,
		r#"{"accessKeyId":"a","secretAccessKey":"b","sessionToken":"c"}"#,
	)
	.unwrap();
	let s3 = S3::within(
		"bucket".into(),
		"us-west-2".into(),
		Some(format!("http://127.0.0.1:{port}")),
		path.0.clone(),
		within,
	);
	(s3, path)
}

mod tempfile_path {
	/// A file of this test's own, removed at its end.
	pub struct Path(pub std::path::PathBuf);
	impl Path {
		pub fn new() -> Path {
			use std::sync::atomic::{AtomicU32, Ordering};
			static N: AtomicU32 = AtomicU32::new(0);
			let n = N.fetch_add(1, Ordering::Relaxed);
			Path(std::env::temp_dir().join(format!("pheme-causes-{}-{n}", std::process::id())))
		}
	}
	impl Drop for Path {
		fn drop(&mut self) {
			let _ = std::fs::remove_file(&self.0);
		}
	}
}

#[tokio::test]
async fn storage_that_refuses_is_told_from_one_that_does_not_answer() {
	let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
	let port = listener.local_addr().unwrap().port();
	// Takes the connection and says nothing.
	let (s3, _file) = storage(port, Duration::from_millis(300)).await;
	let silent = s3.get("k").await.unwrap_err().to_string();
	assert!(silent.contains("timed out"), "{silent}");
	assert!(silent.contains("/bucket/k"), "which object: {silent}");
	drop(listener);
	let (s3, _file) = storage(port, Duration::from_secs(5)).await;
	let refused = s3.get("k").await.unwrap_err().to_string();
	assert!(refused.to_lowercase().contains("refused"), "{refused}");
	assert!(!refused.contains("timed out"), "{refused}");
}

#[test]
fn every_cause_is_said_once() {
	#[derive(Debug, thiserror::Error)]
	#[error("outer")]
	struct Outer(#[source] std::io::Error);
	assert_eq!(
		in_full(&Outer(std::io::Error::other("inner"))),
		"outer: inner"
	);
	assert_eq!(in_full(&std::io::Error::other("alone")), "alone");
}
