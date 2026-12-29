//! snout-pheme: every row change of a project's databases, kept in a stored log of its own and
//! delivered by connectors.
//!
//! The core (`snout-pheme`) reads the nodes, keeps the log and serves it on 127.0.0.1; the
//! connectors (`PHEME_PROCESS=connect`) are a supervisor and one child process per connector, each
//! holding only its own secret.

pub mod api;
pub mod api_types;
pub mod causes;
pub mod cluster;
pub mod config;
pub mod connect;
pub mod copy;
pub mod event;
pub mod heard;
pub mod lease;
pub mod limit;
pub mod log;
pub mod pgoutput;
pub mod positions;
pub mod reader;
pub mod replication;
pub mod restarts;
pub mod run;
pub mod s3;
pub mod serve;
pub mod sigv4;
pub mod source;
pub mod status;
pub mod turns;
pub mod values;
