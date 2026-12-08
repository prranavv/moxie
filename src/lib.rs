//! # Moxie
//!
//! **Moxie** is a multithreaded asynchronous runtime built from scratch in Rust,
//! designed to explore the internals of asynchronous execution and systems programming in general
//!
//! Moxie exposes a runtime API for spawning tasks, executing futures, managing runtime contexts
//! and coordinating graceful shutdown
//!
//! The motivation behind Moxie came from an interview where I realized
//! that my understanding of asynchronous runtime internals was not
//! as deep as I thought.
//!
//! Rather than simply studying existing implementations, I decided
//! to build an asynchronous runtime from scratch to develop a deeper,
//! practical understanding of its architecture.
//!
//! # Features
//!  It currently supports the following features
//! - Multithreaded Execution
//! - Task scheduling
//! - Runtime handles
//! - Global task spawning
//! - Blocking execution of futures
//! - Graceful shutdown
//! - Fallible runtime construction
//!
//! # Quick Start
//!
//! To execute asynchronous futures, create a runtime using either
//! [`RuntimeBuilder`] or [`Runtime`].
//!
//! ```
//! use moxie::RuntimeBuilder;
//!
//! fn main() {
//!     let rt = RuntimeBuilder::new().build().unwrap();
//!
//!     let result = rt.block_on(async { 42 });
//!     assert_eq!(result, 42);
//!
//!     rt.shutdown().unwrap();
//! }
//! ```
//! # Error Handling
//!
//! Moxie provides both fallible and panicking runtime constructors.
//!
//! [`Runtime::try_new`] and [`RuntimeBuilder::build`] return a
//! [`RuntimeBuildError`] if runtime construction fails.
//!
//! [`Runtime::new`] panics if runtime construction fails.
//!
//! Task spawning operations return a [`SpawnError`] when a task
//! cannot be submitted to the runtime.
//!
//! # Limitations
//!
//! Moxie is currently under active development. The following
//! features are not yet implemented:
//!
//! - I/O reactor
//! - Asynchronous networking
//! - Timer driver
//! - Task cancellation
//! - Task join handles
//! - Task panic isolation
//! - Work stealing
//!
//! Graceful shutdown may wait indefinitely for unfinished tasks.
//! Panics in spawned tasks may terminate worker threads and
//! prevent the runtime from shutting down successfully.

extern crate self as moxie;

mod executor;
mod runtime;
mod scheduler;
mod task;
mod waker;
mod worker;

pub use moxie_macros::main;
pub use moxie_macros::test;
pub use runtime::builder::RuntimeBuilder;
pub use runtime::error::{RuntimeBuildError, SpawnError};
pub use runtime::handle::RuntimeHandle;
pub use runtime::runtime::Runtime;
pub use runtime::spawn::spawn;


#[cfg(test)]
mod macro_tests{

    #[crate::main]
    async fn internal_async_function() -> usize{
        42
    }

    #[test]
    fn test_internal_main_macro(){
        let x =internal_async_function();
        assert_eq!(x,42)
    }
}