use std::sync::Arc;

use crate::{
    runtime::{context::current_handle, error::SpawnError, task_id::TaskIdGenerator},
    scheduler::{error::RegisterTaskError, scheduler::Scheduler},
    task::task::Task,
};

/// Registers and schedules a new task on the supplied scheduler.
///
/// The task ID generator must belong to the same runtime as the scheduler.
/// IDs are allocated before registration; a rejected registration may
/// therefore consume an ID. Successful registration must be followed by
/// exactly one initial scheduling request.
///
/// # Panics
///
/// Panics on duplicate task IDs or failure to schedule a newly registered
/// task, both of which indicate internal invariant violations.
pub(crate) fn spawn_task<F>(
    scheduler: &Arc<Scheduler>,
    task_id_generator: &TaskIdGenerator,
    future: F,
) -> Result<(), SpawnError>
where
    F: Future<Output = ()> + Send + 'static,
{
    let id = task_id_generator
        .allocate()
        .ok_or(SpawnError::IdExhausted)?;

    let weak_scheduler = Arc::downgrade(scheduler);

    let task = Arc::new(Task::new(future, id, weak_scheduler));

    let register = scheduler.register_task(task.clone());
    match register {
        Ok(()) => {}
        Err(RegisterTaskError::DuplicateTaskId) => {
            panic!("Runtime invariant violated: duplicate task ID");
        }
        Err(RegisterTaskError::SchedulerNotRunning) => return Err(SpawnError::RuntimeNotRunning),
    }

    assert!(
        task.request_schedule(),
        "Runtime invariant violated: initial task scheduling failed"
    );
    Ok(())
}

/// Spawns an asynchronous task on the runtime associated with the calling thread.
///
/// The current runtime context is established while executing a root future
/// through [`crate::Runtime::block_on`] or while executing tasks on a
/// Moxie worker thread. This function uses that context to select the runtime.
///
/// Creating a runtime does not itself establish a context on the calling
/// thread. For submission outside a context, use [`crate::Runtime::spawn`]
/// or [`crate::RuntimeHandle::spawn`] instead.
///
/// The submitted future must implement `Send`, satisfy the `'static`
/// lifetime bound, and return `()`. A successful result indicates that the
/// task was accepted, not that it has completed. The task may start before
/// this function returns.
///
/// # Errors
///
/// - [`SpawnError::NoRuntimeContext`] if no runtime context is available
///   on the calling thread.
/// - [`SpawnError::RuntimeNotRunning`] if the associated scheduler is
///   unavailable or no longer accepts new tasks.
/// - [`SpawnError::IdExhausted`] if the runtime cannot allocate another
///   unique task ID.
///
/// # Panics
///
/// Panics if an internal task registration or initial scheduling
/// invariant is violated.
///
/// # Examples
///
/// Spawning from within a root future:
///
/// ```
/// use moxie_runtime::{spawn, Runtime};
///
/// let rt = Runtime::new(2);
/// rt.block_on(async {
///     spawn(async {
///         println!("Running on a Moxie worker");
///     }).unwrap();
/// });
/// rt.shutdown().unwrap();
/// ```
///
/// Calling outside a runtime context:
///
/// ```
/// use moxie_runtime::{spawn, SpawnError};
///
/// assert!(matches!(spawn(async {}), Err(SpawnError::NoRuntimeContext)));
/// ```
///
/// # Limitations
///
/// No task join handle is returned; individual tasks cannot be awaited
/// or cancelled through this API.
pub fn spawn<F>(future: F) -> Result<(), SpawnError>
where
    F: Future<Output = ()> + Send + 'static,
{
    let handle = current_handle().ok_or(SpawnError::NoRuntimeContext)?;
    handle.spawn(future)
}

#[cfg(test)]
mod tests {
    use std::{
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
            mpsc,
        },
        time::Duration,
    };

    use crate::{
        SpawnError,
        runtime::{
            context::{current_handle, enter},
            runtime::Runtime,
        },
        spawn,
    };

    #[test]
    fn test_global_spawn_without_runtime_context() {
        assert!(current_handle().is_none());

        let counter = Arc::new(AtomicUsize::new(0));
        let clone = counter.clone();
        let result = spawn(async move {
            clone.fetch_add(1, Ordering::Relaxed);
        });
        assert_eq!(result, Err(SpawnError::NoRuntimeContext));
        assert_eq!(counter.load(Ordering::Relaxed), 0)
    }

    #[test]
    fn test_global_spawn_inside_worker() {
        let rt = Runtime::new(4);
        let counter = Arc::new(AtomicUsize::new(0));
        let clone = counter.clone();

        let (tx, rx) = mpsc::channel();

        rt.spawn(async move {
            let result = spawn(async move {
                clone.fetch_add(1, Ordering::Relaxed);
            });
            tx.send(result).unwrap();
        })
        .unwrap();

        let result = rx.recv_timeout(Duration::from_secs(5)).unwrap();
        assert_eq!(result, Ok(()));

        rt.shutdown().unwrap();

        assert_eq!(counter.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn test_global_spawn_multiple_tasks() {
        let rt = Runtime::new(4);
        let counter = Arc::new(AtomicUsize::new(0));
        let clone = counter.clone();

        let (tx, rx) = mpsc::channel();
        rt.spawn(async move {
            let mut results = vec![];
            for _ in 0..100 {
                let clone = clone.clone();
                let result = spawn(async move {
                    clone.fetch_add(1, Ordering::Relaxed);
                });
                results.push(result);
            }
            tx.send(results).unwrap();
        })
        .unwrap();

        let results = rx.recv_timeout(Duration::from_secs(5)).unwrap();
        let r = results.iter().filter(|&x| x.is_ok()).count();
        assert_eq!(r, 100);
        rt.shutdown().unwrap();

        assert_eq!(counter.load(Ordering::Relaxed), 100);
    }

    #[test]
    fn test_global_spawn_nested_runtime_contexts() {
        let rt_a = Runtime::new(4);
        let rt_b = Runtime::new(4);

        let (tx, rx) = mpsc::channel();
        let _guard = enter(rt_a.handle());
        spawn(async move {
            tx.send(current_handle()).unwrap();
        })
        .unwrap();

        let (tx2, rx2) = mpsc::channel();
        let _guard_b = enter(rt_b.handle());
        spawn(async move {
            tx2.send(current_handle()).unwrap();
        })
        .unwrap();

        drop(_guard_b);

        let (tx3, rx3) = mpsc::channel();
        spawn(async move {
            tx3.send(current_handle()).unwrap();
        })
        .unwrap();

        drop(_guard);

        let result = spawn(async {});
        assert_eq!(result, Err(SpawnError::NoRuntimeContext));

        let h1 = rx.recv_timeout(Duration::from_secs(5)).unwrap().unwrap();

        let h2 = rx2.recv_timeout(Duration::from_secs(5)).unwrap().unwrap();

        let h3 = rx3.recv_timeout(Duration::from_secs(5)).unwrap().unwrap();

        assert!(h1.same_runtime(&rt_a.handle()));
        assert!(h2.same_runtime(&rt_b.handle()));
        assert!(h3.same_runtime(&rt_a.handle()));

        rt_a.shutdown().unwrap();
        rt_b.shutdown().unwrap();
    }

    #[test]
    fn test_global_spawn_independent_runtimes() {
        let rt_a = Runtime::new(4);
        let rt_b = Runtime::new(4);

        let (tx, rx) = mpsc::channel();
        let (tx2, rx2) = mpsc::channel();
        rt_a.spawn(async move {
            spawn(async move { tx.send(current_handle()).unwrap() }).unwrap();
        })
        .unwrap();

        rt_b.spawn(async move {
            spawn(async move { tx2.send(current_handle()).unwrap() }).unwrap();
        })
        .unwrap();

        let h1 = rx.recv_timeout(Duration::from_secs(5)).unwrap().unwrap();

        let h2 = rx2.recv_timeout(Duration::from_secs(5)).unwrap().unwrap();

        assert!(h1.same_runtime(&rt_a.handle()));
        assert!(h2.same_runtime(&rt_b.handle()));

        rt_a.shutdown().unwrap();
        rt_b.shutdown().unwrap();
    }

    #[test]
    fn test_global_spawn_stale_runtime_context() {
        let rt_a = Runtime::new(4);
        let _guard = enter(rt_a.handle());

        let counter = Arc::new(AtomicUsize::new(0));
        let clone = counter.clone();
        rt_a.shutdown().unwrap();

        assert!(current_handle().is_some());

        let r = spawn(async move {
            clone.fetch_add(1, Ordering::Relaxed);
        });

        assert_eq!(r, Err(SpawnError::RuntimeNotRunning));
        assert_eq!(counter.load(Ordering::Relaxed), 0);

        drop(_guard);
        assert!(current_handle().is_none());
    }
}
