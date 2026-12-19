#![doc = include_str!("../README.md")]

mod executor;
mod mpsc;
mod preempt;
mod yield_once;

mod join;
mod queue;
mod stats;
mod task;

pub use executor::{yield_maybe, Executor, ExecutorBuilder, QueueHandle};
pub use join::{JoinError, JoinHandle};
pub use queue::{Queue, QueueKey};
