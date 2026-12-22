//! Records every message of one venue. One thread reads all connections, a
//! second one compresses and writes. See README.md for the control protocol.
pub mod connection;
pub mod queue;
pub mod recorder;
pub mod venue;
pub mod writer;
