use crate::{
    RuntimeBuildError,
    runtime::{
        context::{enter, enter_execution, is_executing},
        error::SpawnError,
        handle::RuntimeHandle,
        spawn::spawn_task,
        task_id::TaskIdGenerator,
    },
    scheduler::scheduler::Scheduler,
    waker::waker::ThreadWaker,
    worker::worker_pool::WorkerPool,
};
use std::{
    future::Future,
    pin::pin,
    sync::Arc,
    task::{Context, Poll, Waker},
};

/// A multithreaded asynchronous runtime for executing futures
/// and managing asynchronous tasks.
///
/// `Runtime` manages a thread-safe scheduler, a pool of worker
/// threads, and the resources required for task execution.
///
/// # Execution Model
///
/// Tasks submitted through [`Runtime::spawn`] are scheduled for
/// execution on the runtime's worker threads.
///
/// Futures passed to [`Runtime::block_on`] are executed directly
/// on the calling thread, independently of the worker pool.
///
/// The runtime also provides a cloneable [`RuntimeHandle`], which
/// allows tasks to be submitted from other threads without
/// transferring ownership of the runtime.
///
/// # Construction
///
/// A runtime can be constructed using:
///
/// - [`Runtime::new`] for direct construction.
/// - [`Runtime::try_new`] for fallible construction.
/// - [`crate::RuntimeBuilder`] for configurable construction.
///
/// # Lifecycle and Shutdown
///
/// Calling [`Runtime::shutdown`] initiates graceful shutdown,
/// prevents new tasks from being registered, and waits for
/// worker threads to terminate.
///
/// Dropping the runtime initiates shutdown without waiting
/// for worker threads to terminate.
///
/// Graceful shutdown may wait indefinitely if registered tasks
/// never complete.
///
/// # Examples
///
/// ```
/// use moxie_runtime::Runtime;
///
/// let rt = Runtime::new(4);
///
/// rt.spawn(async {
///     println!("Executing on a worker thread");
/// }).unwrap();
///
/// let result = rt.block_on(async {
///     42
/// });
///
/// assert_eq!(result, 42);
///
/// rt.shutdown().unwrap();
/// ```
pub struct Runtime {
    scheduler: Arc<Scheduler>,
    worker_pool: Option<WorkerPool>,
    task_id_generator: Arc<TaskIdGenerator>,
}

impl Runtime {
    /// Creates a new runtime with the specified number of worker threads.
    ///
    /// The worker threads are initialized during construction and are
    /// immediately available to execute asynchronous tasks.
    ///
    /// For fallible runtime construction, use [`Runtime::try_new`].
    /// For configurable runtime construction, use [`crate::RuntimeBuilder`].
    ///
    /// # Arguments
    ///
    /// * `worker_count` - The number of worker threads to create.
    ///
    /// # Panics
    ///
    /// Panics if:
    ///
    /// - `worker_count` is zero.
    /// - The operating system fails to create a worker thread.
    ///
    /// # Examples
    ///
    /// ```
    /// use moxie_runtime::Runtime;
    ///
    /// let rt = Runtime::new(4);
    /// rt.shutdown().unwrap();
    /// ```
    pub fn new(worker_count: usize) -> Self {
        Self::try_new(worker_count).unwrap_or_else(|e| panic!("Failed to create runtime: {}", e))
    }

    /// Attempts to create a runtime with the specified number of worker threads.
    ///
    /// Unlike [`Runtime::new`], this constructor returns an error if
    /// runtime construction fails rather than panicking on worker
    /// creation failure or invalid worker count.
    ///
    /// If worker thread creation fails after some workers have already
    /// been created, the runtime initiates scheduler shutdown and joins
    /// the previously created workers before returning the error.
    ///
    /// # Arguments
    ///
    /// * `worker_count` - The number of worker threads to create.
    ///
    /// # Errors
    ///
    /// Returns:
    ///
    /// - [`RuntimeBuildError::InvalidWorkerCount`] if `worker_count` is zero.
    /// - [`RuntimeBuildError::ThreadCreationFailed`] if the operating system
    ///   fails to create a worker thread.
    ///
    /// # Examples
    ///
    /// Successful runtime construction:
    ///
    /// ```
    /// use moxie_runtime::Runtime;
    ///
    /// let rt = Runtime::try_new(4).unwrap();
    /// rt.shutdown().unwrap();
    /// ```
    ///
    /// Handling an invalid worker count:
    ///
    /// ```
    /// use moxie_runtime::{Runtime, RuntimeBuildError};
    ///
    /// let result = Runtime::try_new(0);
    ///
    /// assert!(matches!(
    ///     result,
    ///     Err(RuntimeBuildError::InvalidWorkerCount)
    /// ));
    /// ```
    pub fn try_new(worker_count: usize) -> Result<Self, RuntimeBuildError> {
        Self::try_new_with_pool_factory(worker_count, WorkerPool::new)
    }

    fn try_new_with_pool_factory<F>(
        worker_count: usize,
        pool_factory: F,
    ) -> Result<Self, RuntimeBuildError>
    where
        F: FnOnce(Arc<Scheduler>, usize, RuntimeHandle) -> std::io::Result<WorkerPool>,
    {
        if worker_count == 0 {
            return Err(RuntimeBuildError::InvalidWorkerCount);
        };
        let scheduler = Arc::new(Scheduler::new());
        let task_id_generator = Arc::new(TaskIdGenerator::new());
        let runtime_handle = RuntimeHandle::new(&scheduler, &task_id_generator);
        let worker_pool = pool_factory(scheduler.clone(), worker_count, runtime_handle)
            .map_err(RuntimeBuildError::ThreadCreationFailed)?;
        Ok(Self {
            scheduler,
            worker_pool: Some(worker_pool),
            task_id_generator,
        })
    }

    /// Initiates graceful shutdown of the runtime and waits for its
    /// worker threads to terminate.
    ///
    /// Once shutdown is initiated, the scheduler stops accepting new
    /// tasks. Previously registered tasks remain eligible for execution
    /// and rescheduling until they complete.
    ///
    /// This method consumes the runtime, preventing further use of
    /// the runtime instance.
    ///
    /// Existing runtime handles may outlive the runtime, but subsequent
    /// attempts to spawn tasks through them will return an error.
    ///
    /// # Blocking Behaviour
    ///
    /// This method blocks the calling thread while waiting for all
    /// worker threads to terminate.
    ///
    /// Dropping the runtime instead initiates shutdown without joining
    /// the worker threads.
    ///
    /// # Errors
    ///
    /// Returns the first encountered worker thread panic payload if
    /// joining a worker thread fails and shutdown is able to complete.
    ///
    /// # Panics
    ///
    /// Panics if called from within an active Moxie runtime execution
    /// on the same thread, including execution on a worker thread.
    ///
    /// # Limitations
    ///
    /// Shutdown may block indefinitely if a registered task never
    /// completes.
    ///
    /// Task panic isolation is not currently supported. A panic in
    /// a spawned task may leave the task registered with the scheduler
    /// and prevent graceful shutdown from completing.
    ///
    /// # Examples
    ///
    /// ```
    /// use moxie_runtime::Runtime;
    /// use std::sync::{Arc, atomic::{AtomicUsize, Ordering}};
    ///
    /// let rt = Runtime::new(4);
    /// let counter = Arc::new(AtomicUsize::new(0));
    ///
    /// for _ in 0..10 {
    ///     let counter = Arc::clone(&counter);
    ///
    ///     rt.spawn(async move {
    ///         counter.fetch_add(1, Ordering::Relaxed);
    ///     }).unwrap();
    /// }
    ///
    /// rt.shutdown().unwrap();
    ///
    /// assert_eq!(counter.load(Ordering::Relaxed), 10);
    /// ```
    pub fn shutdown(mut self) -> std::thread::Result<()> {
        if is_executing() {
            panic!("Cannot call shutdown from within an active runtime execution")
        }
        let worker_pool = self
            .worker_pool
            .take()
            .expect("Runtime invariant violated: missing worker pool");
        worker_pool.shutdown()
    }

    /// Executes a future on the calling thread until it completes.
    ///
    /// Unlike [`Runtime::spawn`], this method polls the supplied future
    /// directly on the calling thread rather than submitting it to
    /// the worker pool.
    ///
    /// If the future returns `Poll::Pending`, the calling thread waits
    /// for a wake notification before polling the future again.
    ///
    /// The runtime's worker threads continue executing spawned tasks
    /// independently while the calling thread is blocked.
    ///
    /// # Future Requirements
    ///
    /// The supplied future is not required to implement `Send` or
    /// satisfy the `'static` lifetime bound. This allows the future
    /// to borrow local data and use non-thread-safe types.
    ///
    /// # Returns
    ///
    /// Returns the output of the supplied future once it completes.
    ///
    /// # Runtime Context
    ///
    /// A runtime context is established for the duration of execution,
    /// allowing [`crate::spawn`] to be called from within the future.
    ///
    /// The previous runtime context is restored when this method exits,
    /// including during panic unwinding.
    ///
    /// # Panics
    ///
    /// Panics if called from within an active Moxie runtime execution
    /// on the same thread, including execution on a worker thread.
    ///
    /// Any panic originating from the supplied future is propagated
    /// to the caller.
    ///
    /// # Examples
    ///
    /// ```
    /// use moxie_runtime::Runtime;
    ///
    /// let rt = Runtime::new(4);
    ///
    /// let result = rt.block_on(async {
    ///     21 * 2
    /// });
    ///
    /// assert_eq!(result, 42);
    ///
    /// rt.shutdown().unwrap();
    /// ```
    ///
    /// Executing a non-Send future that borrows local data:
    ///
    /// ```
    /// use moxie_runtime::Runtime;
    /// use std::rc::Rc;
    ///
    /// let rt = Runtime::new(2);
    /// let value = Rc::new(42);
    ///
    /// let result = rt.block_on(async {
    ///     *value
    /// });
    ///
    /// assert_eq!(result, 42);
    ///
    /// rt.shutdown().unwrap();
    /// ```
    ///
    /// # Limitations
    ///
    /// This method may block indefinitely if the supplied future
    /// never completes.
    pub fn block_on<F: Future>(&self, future: F) -> F::Output {
        let _execution_guard = enter_execution();
        if _execution_guard.is_none() {
            panic!("Cannot call block_on from within an active runtime execution")
        }
        let handle = self.handle();
        let _guard = enter(handle);

        let mut pinned_future = pin!(future);

        let thread_waker = Arc::new(ThreadWaker::new());
        let rawwaker = thread_waker.create_raw_waker();
        let waker = unsafe { Waker::from_raw(rawwaker) };
        let mut cx = Context::from_waker(&waker);

        loop {
            match pinned_future.as_mut().poll(&mut cx) {
                Poll::Ready(val) => {
                    return val;
                }
                Poll::Pending => {
                    thread_waker.wait();
                }
            }
        }
    }

    /// Spawns an asynchronous task onto the runtime.
    ///
    /// The submitted future is registered with the scheduler and queued
    /// for execution by an available worker thread.
    ///
    /// This method returns after submitting the task without waiting
    /// for the future to complete. The task may begin executing before
    /// this method returns.
    ///
    /// # Requirements
    ///
    /// The submitted future must:
    ///
    /// - Implement `Send` so that it can be transferred between worker threads.
    /// - Satisfy the `'static` lifetime bound so that it does not borrow
    ///   data with a shorter lifetime.
    /// - Have an output type of `()`.
    ///
    /// # Errors
    ///
    /// Returns:
    ///
    /// - [`SpawnError::IdExhausted`] if the runtime's task ID space is exhausted.
    /// - [`SpawnError::RuntimeNotRunning`] if the scheduler is shutting down
    ///   or has stopped.
    ///
    /// # Examples
    ///
    /// ```
    /// use moxie_runtime::Runtime;
    ///
    /// let rt = Runtime::new(4);
    ///
    /// rt.spawn(async {
    ///     println!("Hello from Moxie!");
    /// }).unwrap();
    ///
    /// rt.shutdown().unwrap();
    /// ```
    ///
    /// # Limitations
    ///
    /// This method does not currently return a task join handle.
    /// Individual spawned tasks cannot be awaited or cancelled
    /// through the runtime API.
    pub fn spawn<F>(&self, future: F) -> Result<(), SpawnError>
    where
        F: Future<Output = ()> + Send + 'static,
    {
        spawn_task(&self.scheduler, &self.task_id_generator, future)
    }

    /// Returns a cloneable handle to this runtime.
    ///
    /// A [`RuntimeHandle`] allows tasks to be submitted to the runtime
    /// without transferring ownership of the runtime itself.
    ///
    /// The handle implements `Send` and `Sync`, allowing it to be
    /// transferred and shared across multiple threads.
    ///
    /// # Ownership and Lifecycle
    ///
    /// A runtime handle does not keep the runtime or its worker
    /// threads alive.
    ///
    /// Handles may outlive the runtime. However, attempts to spawn
    /// tasks through a handle after shutdown has been initiated
    /// will return an error.
    ///
    /// # Examples
    ///
    /// ```
    /// use moxie_runtime::Runtime;
    /// use std::thread;
    ///
    /// let rt = Runtime::new(4);
    /// let handle = rt.handle();
    ///
    /// let thread = thread::spawn(move || {
    ///     handle.spawn(async {
    ///         println!("Task submitted from another thread");
    ///     }).unwrap();
    /// });
    ///
    /// thread.join().unwrap();
    /// rt.shutdown().unwrap();
    /// ```
    pub fn handle(&self) -> RuntimeHandle {
        RuntimeHandle::new(&self.scheduler, &self.task_id_generator)
    }
}

impl Drop for Runtime {
    fn drop(&mut self) {
        let worker_pool = self.worker_pool.take();
        if let Some(worker_pool) = worker_pool {
            worker_pool.initiate_shutdown();
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::{
        RuntimeBuildError,
        runtime::{
            builder::RuntimeBuilder,
            context::{current_handle, enter, is_executing},
            error::SpawnError,
            handle::RuntimeHandle,
            runtime::Runtime,
        },
        spawn,
        task::id::Id,
    };
    use std::{
        cell::{Cell, RefCell},
        future::poll_fn,
        panic::{AssertUnwindSafe, catch_unwind},
        pin::{Pin, pin},
        rc::Rc,
        sync::{
            Arc, Barrier, Mutex,
            atomic::{AtomicUsize, Ordering},
            mpsc::{self, channel},
        },
        task::{Context, Poll, Waker},
        thread,
        time::{Duration, Instant},
    };

    #[test]
    fn test_runtime_ownership() {
        let rt = Runtime::new(4);
        assert_eq!(Arc::strong_count(&rt.scheduler), 6);

        let weak = Arc::downgrade(&rt.scheduler);

        rt.shutdown().unwrap();

        assert!(weak.upgrade().is_none())
    }

    #[test]
    #[should_panic(expected = "Failed to create runtime: Worker count can't be zero")]
    fn test_runtime_zero_workers() {
        let _rt = Runtime::new(0);
    }

    #[test]
    fn test_runtime_block_on_regression() {
        let rt = Runtime::new(4);
        let x = rt.block_on(async { 42 });
        assert_eq!(x, 42);
        rt.shutdown().unwrap()
    }

    #[test]
    fn test_independent_runtime_id_generators() {
        let rt = Runtime::new(2);
        let rt2 = Runtime::new(2);

        assert!(!Arc::ptr_eq(&rt.scheduler, &rt2.scheduler));

        assert_eq!(rt.task_id_generator.allocate(), Some(Id(1)));
        assert_eq!(rt.task_id_generator.allocate(), Some(Id(2)));
        assert_eq!(rt.task_id_generator.allocate(), Some(Id(3)));

        assert_eq!(rt2.task_id_generator.allocate(), Some(Id(1)));
        assert_eq!(rt2.task_id_generator.allocate(), Some(Id(2)));

        rt.shutdown().unwrap();
        rt2.shutdown().unwrap();
    }

    #[test]
    fn test_runtime_spawn() {
        let rt = Runtime::new(4);

        let thread_id = thread::current().id();

        let (tx, rx) = mpsc::channel();
        let x = rt.spawn(async move {
            let thread_id = thread::current().id();
            tx.send(thread_id).unwrap()
        });
        assert!(x.is_ok());

        let rec = rx.recv_timeout(Duration::from_secs(5)).unwrap();
        assert_ne!(rec, thread_id);

        rt.shutdown().unwrap();
    }

    #[test]
    fn test_runtime_spawn_multiple_tasks() {
        let rt = Runtime::new(4);
        let atomic = Arc::new(AtomicUsize::new(0));
        for _ in 0..100 {
            let clone = atomic.clone();
            rt.spawn(async move {
                clone.fetch_add(1, Ordering::Relaxed);
            })
            .unwrap();
        }
        rt.shutdown().unwrap();

        assert_eq!(atomic.load(Ordering::Relaxed), 100)
    }

    #[test]
    fn test_runtime_spawn_self_waking_future() {
        let rt = Runtime::new(4);
        let atomic = Arc::new(AtomicUsize::new(0));
        let clone = atomic.clone();
        let future = poll_fn(move |cx| {
            let previous = clone.fetch_add(1, Ordering::SeqCst);
            if previous == 4 {
                return Poll::Ready(());
            }
            cx.waker().wake_by_ref();
            Poll::Pending
        });
        rt.spawn(future).unwrap();

        rt.shutdown().unwrap();

        assert_eq!(atomic.load(Ordering::SeqCst), 5);
    }

    #[test]
    fn test_runtime_spawn_after_shutdown() {
        let rt = Runtime::new(4);
        let atomic = Arc::new(AtomicUsize::new(0));
        let clone = atomic.clone();
        rt.scheduler.initiate_shutdown();

        let x = rt.spawn(async move {
            clone.fetch_add(1, Ordering::Relaxed);
        });
        assert_eq!(x, Err(SpawnError::RuntimeNotRunning));

        rt.shutdown().unwrap();
        assert_eq!(atomic.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn test_runtime_spawn_id_exhaustion() {
        let rt = Runtime::new(4);
        let atomic = Arc::new(AtomicUsize::new(0));
        let clone = atomic.clone();
        rt.task_id_generator.set_last_id(u64::MAX - 1);

        let x = rt.spawn(async move {
            clone.fetch_add(1, Ordering::Relaxed);
        });
        assert_eq!(x, Ok(()));
        let clone = atomic.clone();

        let x = rt.spawn(async move {
            clone.fetch_add(1, Ordering::Relaxed);
        });
        assert_eq!(x, Err(SpawnError::IdExhausted));
        let clone = atomic.clone();

        let x = rt.spawn(async move {
            clone.fetch_add(1, Ordering::Relaxed);
        });
        assert_eq!(x, Err(SpawnError::IdExhausted));

        rt.shutdown().unwrap();

        assert_eq!(atomic.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn test_runtime_concurrent_spawn() {
        let rt = Arc::new(Runtime::new(4));
        let atomic = Arc::new(AtomicUsize::new(0));

        let barrier = Arc::new(Barrier::new(4));
        let mut handles = vec![];
        for _ in 0..4 {
            let clone = atomic.clone();
            let clone_barrier = barrier.clone();
            let clone_rt = rt.clone();
            let handle = thread::spawn(move || {
                clone_barrier.wait();
                for _ in 0..100 {
                    let cx = clone_rt.clone();
                    let c2 = clone.clone();
                    cx.spawn(async move {
                        c2.fetch_add(1, Ordering::Relaxed);
                    })
                    .unwrap();
                }
            });
            handles.push(handle);
        }

        for h in handles {
            h.join().unwrap();
        }

        let x = Arc::try_unwrap(rt).ok().unwrap();
        x.shutdown().unwrap();

        assert_eq!(atomic.load(Ordering::Relaxed), 400)
    }

    #[test]
    fn test_runtime_handle_ownership() {
        let rt = RuntimeBuilder::new().worker_threads(4).build().unwrap();
        assert_eq!(Arc::strong_count(&rt.scheduler), 6);
        assert_eq!(Arc::strong_count(&rt.task_id_generator), 5);
        assert_eq!(Arc::weak_count(&rt.scheduler), 4);

        let handle = rt.handle();
        assert_eq!(Arc::strong_count(&rt.scheduler), 6);
        assert_eq!(Arc::strong_count(&rt.task_id_generator), 6);
        assert_eq!(Arc::weak_count(&rt.scheduler), 5);

        drop(handle);
        assert_eq!(Arc::strong_count(&rt.scheduler), 6);
        assert_eq!(Arc::strong_count(&rt.task_id_generator), 5);
        assert_eq!(Arc::weak_count(&rt.scheduler), 4);

        rt.shutdown().unwrap();
    }
    #[test]
    fn test_runtime_handle_cloning() {
        let rt = RuntimeBuilder::new().worker_threads(4).build().unwrap();
        assert_eq!(Arc::strong_count(&rt.scheduler), 6);
        assert_eq!(Arc::weak_count(&rt.scheduler), 4);
        assert_eq!(Arc::strong_count(&rt.task_id_generator), 5);

        let handle1 = rt.handle();
        assert_eq!(Arc::strong_count(&rt.scheduler), 6);
        assert_eq!(Arc::weak_count(&rt.scheduler), 5);
        assert_eq!(Arc::strong_count(&rt.task_id_generator), 6);

        let handle2 = handle1.clone();
        assert_eq!(Arc::strong_count(&rt.scheduler), 6);
        assert_eq!(Arc::weak_count(&rt.scheduler), 6);
        assert_eq!(Arc::strong_count(&rt.task_id_generator), 7);

        let handle3 = handle1.clone();
        assert_eq!(Arc::strong_count(&rt.scheduler), 6);
        assert_eq!(Arc::weak_count(&rt.scheduler), 7);
        assert_eq!(Arc::strong_count(&rt.task_id_generator), 8);

        drop(handle1);
        assert_eq!(Arc::strong_count(&rt.scheduler), 6);
        assert_eq!(Arc::weak_count(&rt.scheduler), 6);
        assert_eq!(Arc::strong_count(&rt.task_id_generator), 7);

        drop(handle2);
        assert_eq!(Arc::strong_count(&rt.scheduler), 6);
        assert_eq!(Arc::weak_count(&rt.scheduler), 5);
        assert_eq!(Arc::strong_count(&rt.task_id_generator), 6);

        drop(handle3);
        assert_eq!(Arc::strong_count(&rt.scheduler), 6);
        assert_eq!(Arc::weak_count(&rt.scheduler), 4);
        assert_eq!(Arc::strong_count(&rt.task_id_generator), 5);

        rt.shutdown().unwrap();
    }

    #[test]
    fn test_runtime_handle_spawn() {
        let rt = RuntimeBuilder::new().worker_threads(4).build().unwrap();
        let handle = rt.handle();

        let atomic = Arc::new(AtomicUsize::new(0));
        let ca = atomic.clone();
        let external_thread = thread::spawn(move || {
            for _ in 0..100 {
                let clone_handle = handle.clone();
                let clone_counter = atomic.clone();
                clone_handle
                    .spawn(async move {
                        clone_counter.fetch_add(1, Ordering::Relaxed);
                    })
                    .unwrap();
            }
        });

        external_thread.join().unwrap();

        rt.shutdown().unwrap();

        assert_eq!(ca.load(Ordering::Relaxed), 100)
    }

    #[test]
    fn test_runtime_handle_shared_id_namespace() {
        let rt = RuntimeBuilder::new().worker_threads(4).build().unwrap();
        let handle = rt.handle();
        let handle2 = rt.handle();

        let atomic = Arc::new(AtomicUsize::new(0));
        let clone1 = atomic.clone();
        let clone2 = atomic.clone();
        let clone3 = atomic.clone();
        let clone4 = atomic.clone();
        let clone5 = atomic.clone();
        rt.spawn(async move {
            atomic.fetch_add(1, Ordering::Relaxed);
        })
        .unwrap();

        handle
            .spawn(async move {
                clone1.fetch_add(1, Ordering::Relaxed);
            })
            .unwrap();

        handle2
            .spawn(async move {
                clone2.fetch_add(1, Ordering::Relaxed);
            })
            .unwrap();

        rt.spawn(async move {
            clone3.fetch_add(1, Ordering::Relaxed);
        })
        .unwrap();

        handle
            .spawn(async move {
                clone4.fetch_add(1, Ordering::Relaxed);
            })
            .unwrap();

        assert_eq!(rt.task_id_generator.allocate(), Some(Id(6)));

        rt.shutdown().unwrap();

        assert_eq!(clone5.load(Ordering::Relaxed), 5);
    }

    #[test]
    fn test_runtime_handle_after_shutdown() {
        let rt = RuntimeBuilder::new().worker_threads(4).build().unwrap();
        let handle = rt.handle();
        let handle2 = rt.handle();

        let weak_scheduler = Arc::downgrade(&rt.scheduler);

        let atomic = Arc::new(AtomicUsize::new(0));
        let clone = atomic.clone();
        let clone2 = atomic.clone();
        rt.shutdown().unwrap();

        assert!(weak_scheduler.upgrade().is_none());

        let x = handle.spawn(async move {
            clone.fetch_add(1, Ordering::Relaxed);
        });

        assert_eq!(x, Err(SpawnError::RuntimeNotRunning));

        let x = handle2.spawn(async move {
            clone2.fetch_add(1, Ordering::Relaxed);
        });

        assert_eq!(x, Err(SpawnError::RuntimeNotRunning));
        assert_eq!(atomic.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn test_runtime_handle_spawn_child_tasks() {
        let rt = RuntimeBuilder::new().worker_threads(4).build().unwrap();
        let handle = rt.handle();

        let atomic = Arc::new(AtomicUsize::new(0));
        let clone = atomic.clone();
        let clone2 = atomic.clone();
        let clone3 = atomic.clone();
        let clone4 = atomic.clone();
        let clone5 = atomic.clone();
        let clone6 = atomic.clone();

        let (tx, rx) = mpsc::channel();

        rt.spawn(async move {
            handle
                .spawn(async move {
                    clone.fetch_add(1, Ordering::Relaxed);
                })
                .unwrap();
            handle
                .spawn(async move {
                    clone2.fetch_add(1, Ordering::Relaxed);
                })
                .unwrap();
            handle
                .spawn(async move {
                    clone3.fetch_add(1, Ordering::Relaxed);
                })
                .unwrap();
            handle
                .spawn(async move {
                    clone4.fetch_add(1, Ordering::Relaxed);
                })
                .unwrap();
            handle
                .spawn(async move {
                    clone5.fetch_add(1, Ordering::Relaxed);
                })
                .unwrap();
            clone6.fetch_add(1, Ordering::Relaxed);
            tx.send(()).unwrap();
        })
        .unwrap();

        rx.recv_timeout(Duration::from_secs(5)).unwrap();
        rt.shutdown().unwrap();

        assert_eq!(atomic.load(Ordering::Relaxed), 6)
    }

    #[test]
    fn test_runtime_handle_concurrent_spawn_and_shutdown() {
        let rt = RuntimeBuilder::new().worker_threads(4).build().unwrap();
        let handle = rt.handle();

        let weak_scheduler = Arc::downgrade(&rt.scheduler);
        let atomic = Arc::new(AtomicUsize::new(0));
        let clone1 = atomic.clone();

        let success = Arc::new(AtomicUsize::new(0));
        let rejected = Arc::new(AtomicUsize::new(0));

        let clone_success = success.clone();
        let clone_rejected = rejected.clone();

        let barrier = Arc::new(Barrier::new(2));
        let (tx, rx) = mpsc::channel::<()>();
        let clone_barrier = barrier.clone();
        let producer = thread::spawn(move || {
            clone_barrier.wait();
            for _ in 0..100 {
                let clone2 = clone1.clone();
                let result = handle.spawn(async move {
                    clone2.fetch_add(1, Ordering::Relaxed);
                });
                match result {
                    Ok(()) => {
                        clone_success.fetch_add(1, Ordering::Relaxed);
                    }
                    Err(SpawnError::RuntimeNotRunning) => {
                        clone_rejected.fetch_add(1, Ordering::Relaxed);
                    }
                    Err(e) => {
                        panic!("Unexpected spawn error: {:?}", e)
                    }
                }
            }
        });

        let result = thread::spawn(move || {
            barrier.wait();
            rt.shutdown().unwrap();
            tx.send(()).unwrap();
        });
        producer.join().unwrap();

        rx.recv_timeout(Duration::from_secs(5)).unwrap();

        result.join().unwrap();

        assert_eq!(
            atomic.load(Ordering::Relaxed),
            success.load(Ordering::Relaxed)
        );

        assert_eq!(
            success.load(Ordering::Relaxed) + rejected.load(Ordering::Relaxed),
            100
        );
        assert!(weak_scheduler.upgrade().is_none())
    }

    #[test]
    fn test_global_spawn_id_exhaustion() {
        let rt = Runtime::new(4);
        rt.task_id_generator.set_last_id(u64::MAX - 1);

        let _guard = enter(rt.handle());
        let counter = Arc::new(AtomicUsize::new(0));
        let clone = counter.clone();

        let r = spawn(async move {
            clone.fetch_add(1, Ordering::Relaxed);
        });

        assert!(r.is_ok());

        let clone = counter.clone();
        let r = spawn(async move {
            clone.fetch_add(1, Ordering::Relaxed);
        });
        assert_eq!(r, Err(SpawnError::IdExhausted));
        let clone = counter.clone();
        let r = spawn(async move {
            clone.fetch_add(1, Ordering::Relaxed);
        });
        assert_eq!(r, Err(SpawnError::IdExhausted));

        drop(_guard);

        rt.shutdown().unwrap();
        assert_eq!(counter.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn test_block_on_notification_survives_token_consumption() {
        let (tx, rx) = mpsc::channel();
        let t = thread::spawn(move || {
            let mut poll_counter = 0;
            let future = poll_fn(|cx| {
                if poll_counter == 1 {
                    return Poll::Ready(42);
                }
                poll_counter += 1;
                cx.waker().wake_by_ref();
                thread::park();
                Poll::Pending
            });

            let rt = Runtime::new(4);
            let r = rt.block_on(future);

            rt.shutdown().unwrap();
            tx.send(r).unwrap();
        });
        let r = rx.recv_timeout(Duration::from_secs(4)).unwrap();
        assert_eq!(r, 42);
        t.join().unwrap();
    }

    struct SharedResult<T> {
        result: Option<T>,
        waker: Option<Waker>,
    }

    struct ResultFuture<T> {
        shared_result: Arc<Mutex<SharedResult<T>>>,
    }

    impl<T> ResultFuture<T> {
        fn new() -> Self {
            let shared_result = SharedResult {
                result: None,
                waker: None,
            };
            Self {
                shared_result: Arc::new(Mutex::new(shared_result)),
            }
        }
    }

    impl<T> Future for ResultFuture<T> {
        type Output = T;

        fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
            let mut lock = self.shared_result.lock().unwrap();
            if let Some(result) = lock.result.take() {
                lock.waker.take();
                drop(lock);
                return Poll::Ready(result);
            }
            lock.waker = Some(cx.waker().clone());
            drop(lock);
            Poll::Pending
        }
    }

    fn publish_result<T>(shared_result: &Mutex<SharedResult<T>>, result: T) {
        let mut state = shared_result.lock().unwrap();
        state.result = Some(result);
        let waker = state.waker.take();
        drop(state);
        if let Some(waker) = waker {
            waker.wake();
        }
    }

    #[test]
    fn test_block_on_awaits_worker_result() {
        let (tx, rx) = channel();
        let external = thread::spawn(move || {
            let rt = Runtime::new(4);
            let val = rt.block_on(async {
                let r: ResultFuture<u64> = ResultFuture::new();
                let state = r.shared_result.clone();
                spawn(async move {
                    publish_result(&state, 42);
                })
                .unwrap();

                r.await
            });
            rt.shutdown().unwrap();
            tx.send(val).unwrap();
        });

        let v = rx.recv_timeout(Duration::from_secs(5)).unwrap();
        assert_eq!(v, 42);

        external.join().unwrap();
    }

    #[test]
    fn test_result_published_before_first_poll() {
        let r: ResultFuture<u64> = ResultFuture::new();
        let state = r.shared_result.clone();
        publish_result(&state, 42);

        assert_eq!(state.lock().unwrap().result, Some(42));

        let future = pin!(r);
        let waker = Waker::noop();

        let mut context = Context::from_waker(waker);

        let result = future.poll(&mut context);
        assert_eq!(Poll::Ready(42), result);

        assert!(state.lock().unwrap().result.is_none());
        assert!(state.lock().unwrap().waker.is_none());
    }

    #[test]
    fn test_worker_wakes_pending_root_future() {
        let (tx, rx) = channel();
        let external = thread::spawn(move || {
            let rt = Runtime::new(4);
            let val = rt.block_on(async {
                let r: ResultFuture<u64> = ResultFuture::new();
                let barrier = Arc::new(Barrier::new(2));
                let clone_barrier = barrier.clone();
                let state = r.shared_result.clone();
                spawn(async move {
                    clone_barrier.wait();
                    publish_result(&state, 42);
                })
                .unwrap();

                let clone_barrier = barrier.clone();
                let mut future = pin!(r);
                let mut first_poll = true;

                poll_fn(move |cx| {
                    let result = future.as_mut().poll(cx);
                    if first_poll {
                        assert_eq!(result, Poll::Pending);
                        first_poll = false;
                        clone_barrier.wait();
                    }
                    result
                })
                .await
            });
            rt.shutdown().unwrap();
            tx.send(val).unwrap();
        });

        let v = rx.recv_timeout(Duration::from_secs(5)).unwrap();
        assert_eq!(v, 42);

        external.join().unwrap();
    }

    #[test]
    fn test_block_on_executes_on_calling_thread() {
        let rt = Runtime::new(4);
        let thread_id = thread::current().id();

        let t2 = rt.block_on(async { thread::current().id() });

        assert_eq!(t2, thread_id);

        rt.shutdown().unwrap()
    }

    #[test]
    fn test_block_on_accepts_non_send_future() {
        let rt = Runtime::new(4);

        let val = Rc::new(RefCell::new(10_u64));
        let clone_val = val.clone();

        let value = rt.block_on(async move {
            let mut x = clone_val.borrow_mut();
            *x += 32;
            *x
        });

        assert_eq!(value, *val.borrow());

        rt.shutdown().unwrap()
    }

    #[test]
    fn test_block_on_accepts_non_static_future() {
        let rt = Runtime::new(4);
        let mut var = 10_u64;
        let x = rt.block_on(async {
            var += 32;
            var
        });

        assert_eq!(x, var);
        assert_eq!(x, 42);

        rt.shutdown().unwrap();
    }

    #[test]
    fn test_block_on_restores_context_after_panic() {
        let rt_a = Runtime::new(4);
        let rt_b = Runtime::new(4);

        let _guard = enter(rt_a.handle());
        let result = catch_unwind(AssertUnwindSafe(|| {
            rt_b.block_on(async {
                assert!(current_handle().unwrap().same_runtime(&rt_b.handle()));
                panic!("Intentional root future panic");
            });
        }));
        assert!(result.is_err());
        assert!(current_handle().unwrap().same_runtime(&rt_a.handle()));

        drop(_guard);
        assert!(current_handle().is_none());

        rt_a.shutdown().unwrap();
        rt_b.shutdown().unwrap();
    }

    #[test]
    fn test_block_on_can_execute_after_panic() {
        let rt = Runtime::new(4);
        let result = catch_unwind(AssertUnwindSafe(|| {
            rt.block_on(async {
                assert!(current_handle().unwrap().same_runtime(&rt.handle()));
                panic!("Intentional root future panic");
            });
        }));
        assert!(result.is_err());
        assert!(current_handle().is_none());

        let val = rt.block_on(async {
            assert!(current_handle().unwrap().same_runtime(&rt.handle()));
            42
        });
        assert_eq!(val, 42);
        assert!(current_handle().is_none());

        rt.shutdown().unwrap();
    }

    struct DropCheckFuture {
        expected_handle: RuntimeHandle,
        dropped_with_context: Rc<Cell<bool>>,
    }

    impl Future for DropCheckFuture {
        type Output = ();

        fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
            Poll::Ready(())
        }
    }

    impl Drop for DropCheckFuture {
        fn drop(&mut self) {
            let matches =
                current_handle().is_some_and(|handle| handle.same_runtime(&self.expected_handle));

            self.dropped_with_context.set(matches);
        }
    }

    #[test]
    fn test_block_on_drops_future_with_runtime_context() {
        let rt = Runtime::new(4);
        let x = Rc::new(Cell::new(false));
        let drop_future = DropCheckFuture {
            expected_handle: rt.handle(),
            dropped_with_context: x.clone(),
        };

        rt.block_on(drop_future);
        assert!(x.get());
        assert!(current_handle().is_none());

        rt.shutdown().unwrap();
    }

    #[test]
    fn test_handle_rejects_spawn_after_runtime_drop() {
        let rt = Runtime::new(4);
        let handle = rt.handle();
        let scheduler = rt.scheduler.clone();

        drop(rt);

        let result = handle.spawn(async {});
        assert_eq!(result, Err(SpawnError::RuntimeNotRunning));

        drop(scheduler);
    }

    #[test]
    fn test_runtime_drop_releases_scheduler() {
        let rt = Runtime::new(4);

        let weak_scheduler = Arc::downgrade(&rt.scheduler);
        drop(rt);

        let start = Instant::now();

        while weak_scheduler.strong_count() > 0 {
            assert!(start.elapsed() < Duration::from_secs(5));
            thread::yield_now();
        }

        assert!(weak_scheduler.strong_count() == 0);
        assert!(weak_scheduler.upgrade().is_none())
    }

    #[test]
    fn test_runtime_drop_drains_registered_tasks() {
        let (tx2, rx2) = channel();
        let counter = Arc::new(AtomicUsize::new(0));
        let counter_clone = counter.clone();
        let external = thread::spawn(move || {
            let rt = Runtime::new(1);
            let (tx, rx) = channel();
            rt.spawn(async move {
                rx.recv_timeout(Duration::from_secs(5)).unwrap();
            })
            .unwrap();

            for _ in 0..10 {
                let value = tx2.clone();
                let clone = counter.clone();
                rt.spawn(async move {
                    clone.fetch_add(1, Ordering::Relaxed);
                    value.send(()).unwrap();
                })
                .unwrap();
            }
            drop(rt);

            tx.send(()).unwrap();
        });
        for _ in 0..10 {
            rx2.recv_timeout(Duration::from_secs(5)).unwrap();
        }

        assert_eq!(counter_clone.load(Ordering::Relaxed), 10);

        external.join().unwrap()
    }

    #[test]
    fn test_runtime_drop_does_not_wait_for_active_tasks() {
        let rt = Runtime::new(1);

        let (tx, rx) = channel();
        let (tx2, rx2) = channel::<()>();
        let (completed_tx, completed_rx) = channel::<()>();

        rt.spawn(async move {
            tx.send(()).unwrap();
            rx2.recv().unwrap();
            completed_tx.send(()).unwrap();
        })
        .unwrap();

        rx.recv_timeout(Duration::from_secs(5)).unwrap();

        let (tx3, rx3) = channel::<()>();
        let external = thread::spawn(move || {
            drop(rt);
            tx3.send(()).unwrap();
        });

        rx3.recv_timeout(Duration::from_secs(5)).unwrap();
        tx2.send(()).unwrap();

        completed_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        external.join().unwrap();
    }

    #[test]
    fn test_runtime_can_be_dropped_inside_own_worker() {
        let rt = Runtime::new(1);
        let handle = rt.handle();
        let weak_scheduler = Arc::downgrade(&rt.scheduler);

        let (completed_tx, completed_rx) = channel::<()>();
        handle
            .spawn(async move {
                drop(rt);
                completed_tx.send(()).unwrap()
            })
            .unwrap();

        completed_rx.recv_timeout(Duration::from_secs(5)).unwrap();

        let start = Instant::now();

        while weak_scheduler.strong_count() > 0 {
            assert!(start.elapsed() < Duration::from_secs(5));
            thread::yield_now();
        }

        assert!(weak_scheduler.strong_count() == 0);
        assert!(weak_scheduler.upgrade().is_none())
    }

    #[test]
    fn test_shutdown_rejected_inside_own_worker() {
        let rt = Runtime::new(1);
        let handle = rt.handle();
        let weak_scheduler = Arc::downgrade(&rt.scheduler);

        let (completed_tx, completed_rx) = channel();
        handle
            .spawn(async move {
                let result = catch_unwind(AssertUnwindSafe(move || {
                    rt.shutdown().unwrap();
                }));
                completed_tx.send(result).unwrap()
            })
            .unwrap();
        let result = completed_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        assert!(result.is_err());

        let error = result.unwrap_err();

        assert_eq!(
            error.downcast_ref::<&str>().copied(),
            Some("Cannot call shutdown from within an active runtime execution")
        );

        let start = Instant::now();
        while weak_scheduler.strong_count() > 0 {
            assert!(start.elapsed() < Duration::from_secs(5));
            thread::yield_now();
        }

        assert!(weak_scheduler.strong_count() == 0);
        assert!(weak_scheduler.upgrade().is_none())
    }

    #[test]
    fn test_shutdown_rejected_inside_root_future() {
        let rt_a = Runtime::new(4);
        let rt_b = Runtime::new(4);

        let weak_scheduler = Arc::downgrade(&rt_b.scheduler);
        let val = rt_a.block_on(async {
            let result = catch_unwind(AssertUnwindSafe(move || {
                rt_b.shutdown().unwrap();
            }));
            assert!(result.is_err());

            let error = result.unwrap_err();

            assert_eq!(
                error.downcast_ref::<&str>().copied(),
                Some("Cannot call shutdown from within an active runtime execution")
            );

            assert!(current_handle().unwrap().same_runtime(&rt_a.handle()));
            42
        });
        assert_eq!(val, 42);
        assert!(current_handle().is_none());

        let start = Instant::now();
        while weak_scheduler.strong_count() > 0 {
            assert!(start.elapsed() < Duration::from_secs(5));
            thread::yield_now();
        }

        rt_a.shutdown().unwrap();
    }

    #[test]
    fn test_shutdown_with_existing_runtime_context() {
        let rt = Runtime::new(4);
        let handle = rt.handle();
        let weak_scheduler = Arc::downgrade(&rt.scheduler);
        let _guard = enter(handle.clone());

        assert!(current_handle().unwrap().same_runtime(&rt.handle()));
        assert!(!is_executing());

        rt.shutdown().unwrap();

        assert!(current_handle().unwrap().same_runtime(&handle));

        assert!(weak_scheduler.upgrade().is_none());
        drop(_guard);
        assert!(current_handle().is_none());
    }

    #[test]
    fn test_try_new_zero_workers() {
        let rt = Runtime::try_new(0);
        assert!(matches!(rt, Err(RuntimeBuildError::InvalidWorkerCount)));
    }

    #[test]
    fn test_try_new_valid_worker_count() {
        let rt = Runtime::try_new(4).unwrap();
        rt.shutdown().unwrap();
    }

    #[test]
    fn test_runtime_thread_creation_failure() {
        let mut counter = 0;
        let rt = Runtime::try_new_with_pool_factory(4, |_a, _s, _h| {
            counter += 1;
            Err(std::io::Error::other("Simulated pool creation failure"))
        });

        assert!(rt.is_err());

        match rt {
            Err(RuntimeBuildError::ThreadCreationFailed(e)) => {
                assert_eq!(e.kind(), std::io::ErrorKind::Other);
                assert_eq!(e.to_string(), "Simulated pool creation failure");
            }
            _ => panic!("Expected ThreadCreationFailed"),
        };

        assert_eq!(counter, 1);
    }
}
