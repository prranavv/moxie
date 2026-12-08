mod config;
mod expand;
mod validate;
use config::MacroConfig;
use expand::expand;
use validate::{validate_test_attributes, validate_test_signature};

use proc_macro::TokenStream;
use quote::quote;
use syn::{ItemFn, parse_macro_input, parse_quote};

/// Transforms an asynchronous function into a synchronous function that executes
/// using a Moxie runtime.
///
/// Although commonly used on the program's entry point, this attribute can also
/// be applied to other asynchronous functions. Each invocation constructs a new
/// multithreaded runtime, executes the function body using `Runtime::block_on`,
/// and gracefully shuts down the runtime before returning the result.
/// The generated function is synchronous and must be called without `.await`.
///
/// # Configuration
///
/// The optional `worker_threads` argument specifies the number of worker threads
/// used by the runtime. It must be a positive integer literal, either unsuffixed
/// or suffixed with `usize`. If omitted, the runtime builder uses the available
/// parallelism of the system, falling back to one worker if it cannot be determined.
///
/// # Execution Behaviour
///
/// The generated wrapper constructs a runtime using `RuntimeBuilder`, executes
/// the original body in an `async move` block on the calling thread, and invokes
/// `Runtime::shutdown` after the block returns. Early returns and error propagation
/// using `?` inside the block still allow the wrapper to perform graceful shutdown.
/// The root future does not need to implement `Send` or have a `'static` lifetime.
/// Spawned tasks are executed by the runtime's worker threads and remain subject
/// to the requirements of Moxie's task spawning API.
///
/// # Supported Signatures
///
/// Supports named parameters (including mutable bindings), generic parameters,
/// trait bounds, borrowed parameters and borrowed or owned return values.
/// Non-async functions, `const` functions, `unsafe` functions, explicit ABIs,
/// variadic arguments, receiver parameters and destructuring patterns are not
/// supported. Reference bindings (`ref` and `ref mut`) and `@` bindings are also
/// rejected. Explicit `unsafe` blocks inside a safe function are permitted.
///
/// # Examples
///
/// Execute an asynchronous entry point using the default configuration:
///
/// ```
/// #[moxie_runtime::main]
/// async fn main() {
///     let value = async { 42 }.await;
///     assert_eq!(value, 42);
/// }
/// ```
///
/// Configure the number of worker threads:
///
/// ```
/// #[moxie_runtime::main(worker_threads = 4)]
/// async fn main() {
///     let value = async { 42 }.await;
///     assert_eq!(value, 42);
/// }
/// ```
///
/// Return a value from a function other than the entry point:
///
/// ```
/// #[moxie_runtime::main]
/// async fn calculate(value: usize) -> usize {
///     async { value * 2 }.await
/// }
///
/// fn main() {
///     assert_eq!(calculate(21), 42);
/// }
/// ```
///
/// # Panics
///
/// The generated wrapper panics if runtime construction fails, if `block_on`
/// is invoked from within an active Moxie runtime execution on the calling
/// thread, or if graceful shutdown returns an error. Panics in the root future
/// propagate to the caller; in this case explicit shutdown is skipped and the
/// runtime's destructor initiates shutdown instead.
///
/// # Limitations
///
/// Graceful shutdown may wait indefinitely for unfinished tasks. Panics in
/// spawned tasks may terminate worker threads and prevent successful shutdown,
/// because task panic isolation is not currently implemented. This attribute
/// does not make blocking operations inside asynchronous code nonblocking.
#[proc_macro_attribute]
pub fn main(attr: TokenStream, item: TokenStream) -> TokenStream {
    let config = parse_macro_input!(attr as MacroConfig);
    let function = parse_macro_input!(item as ItemFn);
    let function = expand(config, function);
    let function = match function {
        Ok(f) => f,
        Err(e) => return e.into_compile_error().into(),
    };
    let generated = quote! {#function};
    generated.into()
}

/// Transforms an asynchronous test function into a synchronous Rust test that
/// executes using a Moxie runtime.
///
/// Each test invocation creates its own multithreaded runtime, executes the
/// original function body using `Runtime::block_on`, and gracefully shuts down
/// the runtime before returning the result to Rust's test harness.
/// The standard `#[test]` attribute is added automatically.
///
/// # Configuration
///
/// The optional `worker_threads` argument specifies the number of worker threads
/// used by the test's runtime. It must be a positive integer literal, either
/// unsuffixed or suffixed with `usize`. When omitted, the runtime builder uses
/// available parallelism, falling back to one worker if it cannot be determined.
///
/// # Supported Test Functions
///
/// The function must be asynchronous and must not accept arguments or declare
/// generic parameters. It must also satisfy Rust's ordinary test function
/// requirements. For example, it can return `()` or a `Result<(), E>` where
/// `E` implements `Debug`. Returning `Err` reports a test failure to Rust's test
/// harness; successful completion reports a passing test (subject to attributes
/// such as `#[should_panic]`). Early returns and the `?` operator are supported.
///
/// The macro preserves other attributes, including `#[ignore]`, `#[should_panic]`,
/// conditional compilation attributes and lint attributes. Do not add a separate
/// built-in `#[test]` attribute, since the macro supplies it.
///
/// `const`, `unsafe` and non-async functions, explicit ABIs and variadic
/// arguments are not supported. Safe functions may contain explicit `unsafe`
/// blocks. The root test future need not be `Send` or `'static`.
///
/// # Examples
///
/// Define a basic asynchronous test in a Cargo test target:
///
/// ```no_run
/// #[moxie_runtime::test]
/// async fn test_basic() {
///     let value = async { 42 }.await;
///     assert_eq!(value, 42);
/// }
///
/// # fn main() {}
/// ```
///
/// Configure worker threads and use `Result`-based error propagation:
///
/// ```no_run
/// async fn calculate() -> Result<usize, &'static str> {
///     Ok(42)
/// }
///
/// #[moxie_runtime::test(worker_threads = 2)]
/// async fn test_result() -> Result<(), &'static str> {
///     let value = calculate().await?;
///     assert_eq!(value, 42);
///     Ok(())
/// }
///
/// # fn main() {}
/// ```
///
/// Preserve standard test attributes:
///
/// ```no_run
/// #[moxie_runtime::test]
/// #[should_panic(expected = "expected failure")]
/// async fn test_panic() {
///     panic!("expected failure");
/// }
///
/// # fn main() {}
/// ```
///
/// Run these tests with `cargo test` in a test target. The documentation examples
/// illustrate test definitions rather than executing them through Rust's test
/// harness as doctests.
///
/// # Panics
///
/// The generated wrapper panics if runtime construction fails, if `block_on`
/// is invoked from within an active Moxie runtime execution on the calling
/// thread, or if graceful shutdown returns an error. Panics in the root test
/// future propagate to the test harness, and the runtime's destructor initiates
/// shutdown when unwinding skips explicit shutdown.
///
/// # Limitations
///
/// Graceful shutdown may wait indefinitely for unfinished tasks. Panics in
/// spawned tasks may terminate worker threads and prevent successful shutdown,
/// because task panic isolation is not currently implemented. A separate runtime
/// per test does not isolate other shared process state between tests.
#[proc_macro_attribute]
pub fn test(attr: TokenStream, item: TokenStream) -> TokenStream {
    let config = parse_macro_input!(attr as MacroConfig);
    let function = parse_macro_input!(item as ItemFn);
    let validate = validate_test_signature(&function);
    if let Err(err) = validate {
        return err.into_compile_error().into();
    }
    let validate = validate_test_attributes(&function);
    if let Err(err) = validate {
        return err.into_compile_error().into();
    }
    let function = expand(config, function);
    let mut function = match function {
        Ok(f) => f,
        Err(e) => return e.into_compile_error().into(),
    };
    let attribute: syn::Attribute = parse_quote! {
        #[::core::prelude::v1::test]
    };
    function.attrs.insert(0, attribute);
    let generated = quote! {#function};
    generated.into()
}
