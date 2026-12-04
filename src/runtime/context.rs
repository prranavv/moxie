use std::{
    cell::{Cell, RefCell},
    marker::PhantomData,
    rc::Rc,
};

use crate::runtime::handle::RuntimeHandle;

// Runtime association and active execution are separate thread-local states.
// CURRENT_RUNTIME selects the target for global spawn; IS_EXECUTING prevents
// nested execution even if a different runtime handle would be selected.
thread_local! {
    // The handle may outlive its runtime; a context alone does not establish
    // that the scheduler is still alive or accepting work.
    static CURRENT_RUNTIME: RefCell<Option<RuntimeHandle>> = const { RefCell::new(None) };
    // At most one execution guard can be active on each thread.
    static IS_EXECUTING: Cell<bool> = const { Cell::new(false) };
}

/// Restores the previous thread-local runtime handle when dropped.
///
/// Nested contexts are supported only with LIFO restoration. This guard
/// must remain alive for its intended scope and must not be forgotten.
/// `PhantomData<Rc<()>>` makes it neither Send nor Sync without allocating
/// an Rc, so it cannot be transferred to another thread for restoration.
///
/// Guards must be dropped in reverse order of creation
#[must_use = "The runtime context is restored when the guard is dropped"]
pub(crate) struct RuntimeContextGuard {
    previous: Option<RuntimeHandle>,
    _not_send: PhantomData<Rc<()>>,
}

/// Owns the active-execution flag on the current thread until dropped.
///
/// Unlike runtime contexts, active execution cannot be nested. Only a
/// successful `enter_execution` may construct this guard. Forgetting it
/// leaves the thread marked as executing. The marker makes it !Send and !Sync.
#[must_use]
pub(crate) struct ExecutionGuard {
    _not_send: PhantomData<Rc<()>>,
}

impl Drop for ExecutionGuard {
    fn drop(&mut self) {
        // This guard is the sole successful owner of the active flag.
        // A failed nested entry must never create another guard.
        IS_EXECUTING.with(|x| x.set(false));
    }
}

/// Marks this thread as executing Moxie, or rejects a nested entry.
///
/// A failed entry leaves the existing execution flag set. The successful
/// guard clears the flag on normal scope exit or ordinary panic unwinding.
/// This is a per-thread restriction, not a global runtime lock.
pub(crate) fn enter_execution() -> Option<ExecutionGuard> {
    let previous = IS_EXECUTING.with(|x| x.replace(true));
    if previous {
        return None;
    }
    Some(ExecutionGuard {
        _not_send: PhantomData,
    })
}

/// Clones the current thread's runtime handle, if any.
/// The RefCell borrow ends before the caller uses the returned handle, so
/// scheduler operations do not execute under a TLS borrow.
pub(crate) fn current_handle() -> Option<RuntimeHandle> {
    CURRENT_RUNTIME.with(|x| x.borrow().clone())
}

/// Swaps the current context and transfers the previous handle to the caller.
/// No TLS borrow is kept after the replacement.
fn replace_current(handle: Option<RuntimeHandle>) -> Option<RuntimeHandle> {
    CURRENT_RUNTIME.with(|x| x.replace(handle))
}

/// Installs a runtime handle on the current thread and returns a restoration guard.
///
/// This changes the spawning context only; it does not mark execution as
/// active. The caller must drop nested guards in reverse creation order.
/// In worker and block_on scopes, retain the execution guard separately.
pub(crate) fn enter(handle: RuntimeHandle) -> RuntimeContextGuard {
    let previous = replace_current(Some(handle));
    RuntimeContextGuard {
        previous,
        _not_send: PhantomData,
    }
}

/// Reports whether this thread is inside an active Moxie execution scope.
/// Independent of the presence or identity of the current runtime handle.
pub(crate) fn is_executing() -> bool {
    IS_EXECUTING.with(|x| x.get())
}

impl Drop for RuntimeContextGuard {
    fn drop(&mut self) {
        let previous = self.previous.take();
        let x = replace_current(previous);
        // Drop the displaced handle after the RefCell borrow has ended.
        drop(x);
    }
}

#[cfg(test)]
mod tests {
    use crate::runtime::{
        context::{IS_EXECUTING, RuntimeContextGuard, current_handle, enter, enter_execution},
        handle::RuntimeHandle,
        runtime::Runtime,
    };
    use static_assertions::{assert_impl_all, assert_not_impl_any};
    use std::{
        panic::{AssertUnwindSafe, catch_unwind},
        sync::{Arc, Barrier, mpsc},
        thread,
        time::Duration,
    };

    #[test]
    fn test_default_runtime_context() {
        assert!(current_handle().is_none());

        let rt = Runtime::new(4);
        assert!(current_handle().is_none());

        rt.shutdown().unwrap();
        assert!(current_handle().is_none());
    }

    #[test]
    fn test_enter_and_leave_runtime_context() {
        let rt = Runtime::new(4);
        assert!(current_handle().is_none());

        let _context_guard = enter(rt.handle());
        assert!(current_handle().is_some());

        drop(_context_guard);
        assert!(current_handle().is_none());

        rt.shutdown().unwrap();
    }

    #[test]
    fn test_nested_runtime_context_restoration() {
        let rt_a = Runtime::new(4);
        let rt_b = Runtime::new(4);
        assert!(current_handle().is_none());

        let _guarda = enter(rt_a.handle());
        assert!(current_handle().unwrap().same_runtime(&rt_a.handle()));

        let _guardb = enter(rt_b.handle());
        assert!(current_handle().unwrap().same_runtime(&rt_b.handle()));

        drop(_guardb);
        assert!(current_handle().unwrap().same_runtime(&rt_a.handle()));

        drop(_guarda);
        assert!(current_handle().is_none());

        rt_a.shutdown().unwrap();
        rt_b.shutdown().unwrap();
    }

    #[test]
    fn test_runtime_context_restoration_on_panic() {
        let rt_a = Runtime::new(4);
        let rt_b = Runtime::new(4);
        assert!(current_handle().is_none());

        let _guard_a = enter(rt_a.handle());

        let handle_b = rt_b.handle();
        let result = catch_unwind(move || {
            let _guard_b = enter(handle_b.clone());
            assert!(current_handle().unwrap().same_runtime(&handle_b));
            panic!();
        });

        assert!(result.is_err());
        assert!(current_handle().unwrap().same_runtime(&rt_a.handle()));

        drop(_guard_a);
        assert!(current_handle().is_none());

        rt_a.shutdown().unwrap();
        rt_b.shutdown().unwrap();
    }

    #[test]
    fn test_runtime_context_thread_isolation() {
        let rt_a = Runtime::new(4);
        let rt_b = Runtime::new(4);
        assert!(current_handle().is_none());

        let _guard_a = enter(rt_a.handle());
        let barrier = Arc::new(Barrier::new(2));
        let cloned_barrier = barrier.clone();
        let handle_b = rt_b.handle();

        let external = thread::spawn(move || {
            let barrier = cloned_barrier.clone();
            assert!(current_handle().is_none());

            let _guard_b = enter(handle_b.clone());
            barrier.wait();

            assert!(current_handle().unwrap().same_runtime(&handle_b));
            barrier.wait();

            drop(_guard_b);
            assert!(current_handle().is_none());
        });

        barrier.wait();
        assert!(current_handle().unwrap().same_runtime(&rt_a.handle()));

        barrier.wait();

        external.join().unwrap();

        assert!(current_handle().unwrap().same_runtime(&rt_a.handle()));

        drop(_guard_a);
        assert!(current_handle().is_none());

        rt_a.shutdown().unwrap();
        rt_b.shutdown().unwrap();
    }

    #[test]
    fn test_runtime_context_thread_affinity() {
        assert_impl_all!(RuntimeHandle: Send, Sync);
        assert_not_impl_any!(RuntimeContextGuard: Send, Sync);
    }

    #[test]
    fn test_runtime_context_inside_worker() {
        let rt = Runtime::new(4);
        assert!(current_handle().is_none());

        let (tx, rx) = mpsc::channel();
        rt.spawn(async move {
            let handle = current_handle();
            tx.send(handle).unwrap();
        })
        .unwrap();

        let result = rx.recv_timeout(Duration::from_secs(5)).unwrap();

        let handle = result.expect("Worker has no runtime context");

        assert!(handle.same_runtime(&rt.handle()));
        rt.shutdown().unwrap();
    }

    #[test]
    fn test_runtime_context_independent_runtimes() {
        let rt_a = Runtime::new(4);
        let rt_b = Runtime::new(4);

        let (tx, rx) = mpsc::channel();
        let (tx2, rx2) = mpsc::channel();

        rt_a.spawn(async move {
            let handle = current_handle();
            tx.send(handle).unwrap();
        })
        .unwrap();

        rt_b.spawn(async move {
            let handle = current_handle();
            tx2.send(handle).unwrap();
        })
        .unwrap();

        let r1 = rx.recv_timeout(Duration::from_secs(5)).unwrap().unwrap();
        let r2 = rx2.recv_timeout(Duration::from_secs(5)).unwrap().unwrap();

        assert!(r1.same_runtime(&rt_a.handle()));
        assert!(r2.same_runtime(&rt_b.handle()));

        assert!(!r1.same_runtime(&rt_b.handle()));
        assert!(!r2.same_runtime(&rt_a.handle()));

        assert!(current_handle().is_none());

        rt_a.shutdown().unwrap();
        rt_b.shutdown().unwrap();
    }

    #[test]
    fn test_execution_guard_lifecycle() {
        let _execution_guard = enter_execution().unwrap();
        assert!(IS_EXECUTING.get());

        let try_again = enter_execution().is_none();
        assert!(try_again);

        assert!(IS_EXECUTING.get());

        let try_again = enter_execution().is_none();
        assert!(try_again);

        drop(_execution_guard);
        assert!(!IS_EXECUTING.get());

        let _execution_guard = enter_execution().unwrap();
        assert!(IS_EXECUTING.get());

        drop(_execution_guard);
        assert!(!IS_EXECUTING.get());
    }

    #[test]
    fn test_execution_guard_restoration_on_panic() {
        assert!(!IS_EXECUTING.get());
        let result = catch_unwind(|| {
            let _execution_guard = enter_execution().unwrap();
            panic!()
        });

        assert!(result.is_err());
        assert!(!IS_EXECUTING.get());

        let _execution_guard = enter_execution().unwrap();
        assert!(IS_EXECUTING.get());

        drop(_execution_guard);
        assert!(!IS_EXECUTING.get());
    }

    #[test]
    fn test_nested_block_on_rejected() {
        let rt_a = Runtime::new(4);
        let rt_b = Runtime::new(4);
        let x = rt_a.block_on(async {
            let result = catch_unwind(AssertUnwindSafe(|| {
                rt_b.block_on(async {});
            }));
            let error = result.unwrap_err();

            assert_eq!(
                error
                    .downcast_ref::<&str>()
                    .copied()
                    .or_else(|| { error.downcast_ref::<String>().map(String::as_str) }),
                Some("Cannot call block_on from within an active runtime execution")
            );

            assert!(current_handle().unwrap().same_runtime(&rt_a.handle()));

            let result = catch_unwind(AssertUnwindSafe(|| {
                rt_b.block_on(async {});
            }));
            let error = result.unwrap_err();

            assert_eq!(
                error
                    .downcast_ref::<&str>()
                    .copied()
                    .or_else(|| { error.downcast_ref::<String>().map(String::as_str) }),
                Some("Cannot call block_on from within an active runtime execution")
            );
            42
        });

        assert_eq!(x, 42);
        assert!(current_handle().is_none());
        rt_a.shutdown().unwrap();
        rt_b.shutdown().unwrap();
    }

    #[test]
    fn test_block_on_rejected_inside_worker() {
        let rt_a = Runtime::new(4);
        let rt_b = Runtime::new(4);
        let (tx, rx) = mpsc::channel();

        rt_a.spawn(async move {
            let result = catch_unwind(AssertUnwindSafe(|| {
                rt_b.block_on(async {});
            }));
            tx.send((result, current_handle(), rt_b)).unwrap();
        })
        .unwrap();

        let (result, current_handle, rt_b) = rx.recv_timeout(Duration::from_secs(5)).unwrap();

        let error = result.unwrap_err();

        assert_eq!(
            error
                .downcast_ref::<&str>()
                .copied()
                .or_else(|| { error.downcast_ref::<String>().map(String::as_str) }),
            Some("Cannot call block_on from within an active runtime execution")
        );

        assert!(current_handle.unwrap().same_runtime(&rt_a.handle()));

        rt_a.shutdown().unwrap();
        rt_b.shutdown().unwrap();
    }

    #[test]
    fn test_sequential_block_on_calls() {
        let rt = Runtime::new(4);

        let r1 = rt.block_on(async {
            assert!(current_handle().unwrap().same_runtime(&rt.handle()));
            10
        });
        assert_eq!(r1, 10);
        assert!(current_handle().is_none());

        let r2 = rt.block_on(async {
            assert!(current_handle().unwrap().same_runtime(&rt.handle()));
            20
        });
        assert_eq!(r2, 20);
        assert!(current_handle().is_none());
        let r3 = rt.block_on(async {
            assert!(current_handle().unwrap().same_runtime(&rt.handle()));
            30
        });
        assert_eq!(r3, 30);
        assert!(current_handle().is_none());

        rt.shutdown().unwrap();
    }

    #[test]
    fn test_block_on_with_existing_runtime_context() {
        let rt_a = Runtime::new(4);
        let rt_b = Runtime::new(4);

        let _guard = enter(rt_a.handle());
        assert!(current_handle().unwrap().same_runtime(&rt_a.handle()));

        let r = rt_b.block_on(async {
            assert!(current_handle().unwrap().same_runtime(&rt_b.handle()));
            42
        });
        assert_eq!(r, 42);

        assert!(current_handle().unwrap().same_runtime(&rt_a.handle()));
        drop(_guard);

        assert!(current_handle().is_none());

        rt_a.shutdown().unwrap();
        rt_b.shutdown().unwrap();
    }
}
