//! # Moxie
//!
//! **Moxie** is a multithreaded asynchronous runtime built from scratch in Rust,
//! designed to explore the internals of asynchronous execution and systems programming.
//!
//! Moxie provides APIs for spawning tasks, executing futures, managing runtime
//! contexts and coordinating graceful shutdown. It also provides procedural macros
//! for asynchronous entry points and tests.
//!
//! ## Motivation
//!
//! The motivation behind Moxie came from an interview where I realized
//! that my understanding of asynchronous runtime internals was not
//! as deep as I thought.
//!
//! Rather than simply studying existing implementations, I decided
//! to build an asynchronous runtime from scratch to develop a deeper,
//! practical understanding of its architecture.
//!
//! ## Features
//!
//! - Multithreaded execution with a configurable worker pool.
//! - Task scheduling and wake-driven polling of futures.
//! - Runtime handles and thread-local runtime contexts.
//! - Global task spawning.
//! - Blocking execution of futures with `block_on`.
//! - Graceful shutdown.
//! - Fallible runtime construction.
//! - `#[moxie_runtime::main]` and `#[moxie_runtime::test]` procedural macros.
//!
//! ## Quick start
//!
//! ### Using the main macro
//!
//! `#[moxie_runtime::main]` transforms an asynchronous function into a synchronous
//! wrapper that constructs a runtime, executes the future on the calling thread
//! and gracefully shuts down the runtime before returning the result.
//!
//! ```rust
//! #[moxie_runtime::main]
//! async fn main() {
//!     let result = async { 42 }.await;
//!     assert_eq!(result, 42);
//! }
//! ```
//!
//! ### Configuring worker threads and spawning tasks
//!
//! Both macros accept an optional `worker_threads` argument, which must be a
//! positive integer literal (unsuffixed or suffixed with `usize`). By default,
//! Moxie uses the available parallelism reported by the standard library,
//! falling back to one worker if that information is unavailable.
//!
//! ```rust
//! #[moxie_runtime::main(worker_threads = 4)]
//! async fn main() {
//!     moxie_runtime::spawn(async {
//!         println!("Running on a Moxie worker");
//!     })
//!     .unwrap();
//! }
//! ```
//!
//! The root future runs on the calling thread; spawned tasks execute on the
//! worker pool. Global [`spawn`] requires an active runtime context and currently
//! accepts futures with `Output = ()` that are `Send + 'static`. On normal
//! completion of the root future, the macro waits for graceful shutdown.
//!
//! ### Using the runtime directly
//!
//! Use [`RuntimeBuilder`] or [`Runtime`] when explicit control over construction,
//! execution and shutdown is needed.
//!
//! ```rust
//! use moxie_runtime::RuntimeBuilder;
//!
//! fn main() {
//!     let rt = RuntimeBuilder::new()
//!         .worker_threads(2)
//!         .build()
//!         .unwrap();
//!
//!     let result = rt.block_on(async { 42 });
//!     assert_eq!(result, 42);
//!
//!     rt.shutdown().unwrap();
//! }
//! ```
//!
//! `block_on` supports futures that are not `Send` or `'static`, and returns
//! their output directly. Runtime handles can be cloned and used to submit tasks
//! from other threads while the runtime is running.
//!
//! ### Writing asynchronous tests
//!
//! Use `#[moxie_runtime::test]` in a Rust test module or integration test file.
//! The macro generates a synchronous test function that runs the asynchronous
//! body using a Moxie runtime. No additional `#[test]` attribute is needed.
//!
//! ```rust,no_run
//! #[moxie_runtime::test(worker_threads = 2)]
//! async fn async_test() {
//!     let result = async { 42 }.await;
//!     assert_eq!(result, 42);
//! }
//! ```
//!
//! This example illustrates a test definition; run such tests with `cargo test`.
//!
//! The test macro also supports `Result`-returning tests and standard test
//! attributes such as `#[should_panic]` and `#[ignore]`. Test functions cannot
//! take arguments or declare generic parameters.
//!
//! ## Error handling
//!
//! [`Runtime::try_new`] and [`RuntimeBuilder::build`] return a [`RuntimeBuildError`]
//! if runtime construction fails. [`Runtime::new`] panics on construction failure.
//!
//! Task spawning operations return a [`SpawnError`] when a task cannot be
//! submitted to the runtime.
//!
//! The procedural macros panic if runtime construction or explicit shutdown
//! returns an error. They preserve the annotated function's return type,
//! including `Result` values. A returned `Err` does not bypass graceful
//! shutdown. Nested runtime execution through `block_on` is not supported.
//!
//! ## Limitations
//!
//! Moxie is under active development and is intended as a learning project,
//! not as a production-ready replacement for established asynchronous runtimes.
//!
//! The following features are not yet implemented:
//!
//! - I/O reactor.
//! - Asynchronous networking.
//! - Timer driver.
//! - Task cancellation.
//! - Task join handles.
//! - Task panic isolation.
//! - Work stealing.
//!
//! Graceful shutdown may wait indefinitely for unfinished tasks. Panics in
//! spawned tasks may terminate worker threads and prevent the runtime from
//! shutting down successfully. If the root future panics, the macro's explicit
//! shutdown call is skipped; dropping the runtime initiates shutdown without
//! joining the worker threads.
//!
//! The macros require safe asynchronous Rust functions without `const`, explicit
//! ABI or variadic signatures. The main macro supports ordinary named parameters
//! (including mutable bindings), generics and borrowed return values, but not
//! destructuring parameter patterns, `ref` bindings, `@` bindings or receivers.

extern crate self as moxie_runtime;

mod executor;
mod runtime;
mod scheduler;
mod task;
mod waker;
mod worker;
#[cfg(target_os = "linux")]
mod reactor;

pub use moxie_macros::main;
pub use moxie_macros::test;
pub use runtime::builder::RuntimeBuilder;
pub use runtime::error::{RuntimeBuildError, SpawnError};
pub use runtime::handle::RuntimeHandle;
pub use runtime::runtime::Runtime;
pub use runtime::spawn::spawn;

#[cfg(test)]
mod macro_tests {

    #[crate::main]
    async fn internal_async_function() -> usize {
        42
    }

    #[test]
    fn test_internal_main_macro() {
        let x = internal_async_function();
        assert_eq!(x, 42)
    }
}
