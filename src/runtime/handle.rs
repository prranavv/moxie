use std::sync::{Arc, Weak};

use crate::{
    runtime::{error::SpawnError, spawn::spawn_task, task_id::TaskIdGenerator},
    scheduler::scheduler::Scheduler,
};

/// A cloneable handle for submitting tasks to a runtime.
///
/// Obtain a handle using [`crate::Runtime::handle`]. Handles can be
/// cloned, transferred between threads, and shared across threads.
/// Clones refer to the same runtime and share its task ID generator.
///
/// A handle does not keep the runtime or its scheduler alive and may
/// outlive the runtime. Once the runtime is no longer accepting tasks,
/// spawning through the handle returns an error.
///
/// # Examples
///
/// ```
/// use moxie_runtime::{Runtime, SpawnError};
///
/// let rt = Runtime::new(2);
/// let handle = rt.handle();
/// let clone = handle.clone();
/// clone.spawn(async {}).unwrap();
///
/// rt.shutdown().unwrap();
/// assert!(matches!(
///     handle.spawn(async {}),
///     Err(SpawnError::RuntimeNotRunning)
/// ));
/// ```
#[derive(Clone)]
pub struct RuntimeHandle {
    scheduler: Weak<Scheduler>,
    task_id_generator: Arc<TaskIdGenerator>,
}

impl RuntimeHandle {
    pub(crate) fn new(
        scheduler: &Arc<Scheduler>,
        task_id_generator: &Arc<TaskIdGenerator>,
    ) -> Self {
        Self {
            scheduler: Arc::downgrade(scheduler),
            task_id_generator: Arc::clone(task_id_generator),
        }
    }

    /// Submits a future for execution by the associated runtime's worker pool.
    ///
    /// The future must implement `Send`, satisfy the `'static` lifetime bound,
    /// and have an output type of `()`. The method does not wait for the task
    /// to finish; an accepted task may begin executing before it returns.
    ///
    /// No thread-local runtime context is required. The handle determines
    /// which runtime receives the task.
    ///
    /// # Errors
    ///
    /// - [`SpawnError::RuntimeNotRunning`] if the scheduler is no longer
    ///   available or rejects registration because shutdown has begun.
    /// - [`SpawnError::IdExhausted`] if a live scheduler's runtime cannot
    ///   allocate another unique task ID.
    ///
    /// If the scheduler is still alive, ID allocation occurs before task
    /// registration, so ID exhaustion can take precedence over a shutdown
    /// error.
    ///
    /// # Panics
    ///
    /// Panics if an internal task registration or initial scheduling
    /// invariant is violated.
    ///
    /// # Examples
    ///
    /// ```
    /// use moxie_runtime::Runtime;
    /// use std::thread;
    ///
    /// let rt = Runtime::new(2);
    /// let handle = rt.handle();
    ///
    /// thread::spawn(move || {
    ///     handle.spawn(async {
    ///         println!("Running on a Moxie worker");
    ///     }).unwrap();
    /// }).join().unwrap();
    ///
    /// rt.shutdown().unwrap();
    /// ```
    ///
    /// # Limitations
    ///
    /// No task join handle is returned; individual tasks cannot be awaited
    /// or cancelled through this API.
    pub fn spawn<F>(&self, future: F) -> Result<(), SpawnError>
    where
        F: Future<Output = ()> + Send + 'static,
    {
        let weak_scheduler = &self.scheduler;
        let scheduler = weak_scheduler
            .upgrade()
            .ok_or(SpawnError::RuntimeNotRunning)?;

        spawn_task(&scheduler, &self.task_id_generator, future)
    }

    #[cfg(test)]
    pub(crate) fn same_runtime(&self, other: &Self) -> bool {
        Weak::ptr_eq(&self.scheduler, &other.scheduler)
    }
}
