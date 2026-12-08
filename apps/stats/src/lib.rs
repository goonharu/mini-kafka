//! `mk-stats`: a consumer group member (D13) that counts chat messages per
//! room (the message key) and prints the counts and each partition's lag (D3).
//! PLAN §1 demo steps 3–4.

pub mod app;
pub mod config;
pub mod reader;
pub mod tally;
