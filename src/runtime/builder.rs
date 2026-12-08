use std::thread::available_parallelism;

use crate::runtime::{error::RuntimeBuildError, runtime::Runtime};

/// A builder for configuring and constructing a [`Runtime`].
///
/// `RuntimeBuilder` provides a configurable alternative to
/// [`Runtime::new`] and [`Runtime::try_new`].
///
/// By default, the number of worker threads is determined using
/// [`std::thread::available_parallelism`]. If the available
/// parallelism cannot be determined, the builder defaults to
/// a single worker thread.
///
/// Builder methods consume and return the builder, allowing
/// configuration options to be chained.
///
/// Once configured, call [`RuntimeBuilder::build`] to construct
/// the runtime.
///
/// # Examples
///
/// Constructing a runtime with the default configuration:
///
/// ```
/// use moxie_runtime::RuntimeBuilder;
///
/// let rt = RuntimeBuilder::new().build().unwrap();
/// rt.shutdown().unwrap();
/// ```
///
/// Constructing a runtime with a custom worker count:
///
/// ```
/// use moxie_runtime::RuntimeBuilder;
///
/// let rt = RuntimeBuilder::new()
///     .worker_threads(4)
///     .build()
///     .unwrap();
///
/// rt.shutdown().unwrap();
/// ```
pub struct RuntimeBuilder {
    worker_count: usize,
}

impl RuntimeBuilder {
    /// Creates a builder with the default runtime configuration.
    ///
    /// The default worker count is determined by
    /// [`std::thread::available_parallelism`], or is one if the
    /// available parallelism cannot be determined.
    ///
    /// This method does not create any worker threads. The runtime
    /// is constructed when [`Self::build`] is called.
    pub fn new() -> Self {
        let worker_count = available_parallelism()
            .map(|count| count.get())
            .unwrap_or(1);
        Self { worker_count }
    }

    /// Sets the number of worker threads to create.
    ///
    /// This method consumes the builder and returns it with the updated
    /// configuration. Calling it more than once replaces the previous
    /// worker count with the most recent value.
    ///
    /// The count is validated by [`Self::build`], not by this method.
    /// A count of zero causes construction to return
    /// [`RuntimeBuildError::InvalidWorkerCount`].
    ///
    /// # Examples
    ///
    /// ```
    /// use moxie_runtime::RuntimeBuilder;
    ///
    /// let rt = RuntimeBuilder::new()
    ///     .worker_threads(2)
    ///     .worker_threads(4)
    ///     .build()
    ///     .unwrap();
    /// rt.shutdown().unwrap();
    /// ```
    pub fn worker_threads(mut self, worker_count: usize) -> Self {
        self.worker_count = worker_count;
        self
    }

    /// Consumes the builder and constructs a runtime using its configuration.
    ///
    /// Worker threads are created during construction. If creation fails
    /// partway through, the workers already created are shut down and joined
    /// before the error is returned.
    ///
    /// # Errors
    ///
    /// - [`RuntimeBuildError::InvalidWorkerCount`] if the configured worker
    ///   count is zero.
    /// - [`RuntimeBuildError::ThreadCreationFailed`] if the operating system
    ///   fails to create a worker thread.
    ///
    /// # Examples
    ///
    /// ```
    /// use moxie_runtime::{RuntimeBuilder, RuntimeBuildError};
    ///
    /// let result = RuntimeBuilder::new().worker_threads(0).build();
    /// assert!(matches!(result, Err(RuntimeBuildError::InvalidWorkerCount)));
    /// ```
    pub fn build(self) -> Result<Runtime, RuntimeBuildError> {
        Runtime::try_new(self.worker_count)
    }
}

impl Default for RuntimeBuilder {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use std::thread::available_parallelism;

    use crate::runtime::{builder::RuntimeBuilder, error::RuntimeBuildError};

    #[test]
    fn test_builder_default_worker_count() {
        let builder = RuntimeBuilder::new();
        let val = available_parallelism().map(|c| c.get()).unwrap_or(1);
        assert_eq!(val, builder.worker_count);
        assert!(builder.worker_count > 0);
    }

    #[test]
    fn test_builder_custom_worker_count() {
        let builder = RuntimeBuilder::new();
        let builder = builder.worker_threads(4);
        assert!(builder.worker_count == 4)
    }

    #[test]
    fn test_builder_configuration_override() {
        let builder = RuntimeBuilder::new();
        let builder = builder.worker_threads(4);
        assert!(builder.worker_count == 4);
        let builder = builder.worker_threads(8);
        assert!(builder.worker_count == 8);
        let builder = builder.worker_threads(2);
        assert!(builder.worker_count == 2);
    }

    #[test]
    fn test_builder_invalid_worker_count() {
        let builder = RuntimeBuilder::new();
        let builder = builder.worker_threads(0);
        let rt = builder.build();
        assert!(matches!(rt, Err(RuntimeBuildError::InvalidWorkerCount)));
    }

    #[test]
    fn test_builder_runtime_construction() {
        let rt = RuntimeBuilder::new().worker_threads(4).build().unwrap();
        let n = rt.block_on(async { 42 });
        assert_eq!(n, 42)
    }
}
