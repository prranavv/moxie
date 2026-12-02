use std::{cell::{Cell, RefCell}, marker::PhantomData, rc::Rc};

use crate::runtime::handle::RuntimeHandle;

thread_local! {
    static CURRENT_RUNTIME: RefCell<Option<RuntimeHandle>> = const { RefCell::new(None) };
    static IS_EXECUTING: Cell<bool> = const { Cell::new(false) };
}

/// Guards must be dropped in reverse order of creation
#[must_use = "The runtime context is restored when the guard is dropped"]
pub(crate) struct RuntimeContextGuard{
    previous: Option<RuntimeHandle>,
    _not_send: PhantomData<Rc<()>>
}

#[must_use]
pub(crate) struct ExecutionGuard {
    _not_send: PhantomData<Rc<()>>,
}

impl Drop for ExecutionGuard{
    fn drop(&mut self) {
        IS_EXECUTING.with(|x|x.set(false));
    }
}

pub(crate) fn enter_execution() -> Option<ExecutionGuard>{
    let previous = IS_EXECUTING.with(|x|x.replace(true));
    if previous{
        return None;
    }
    Some(ExecutionGuard{_not_send: PhantomData})
}

pub(crate) fn current_handle()->Option<RuntimeHandle>{
    CURRENT_RUNTIME.with(|x| x.borrow().clone())
}

fn replace_current(handle: Option<RuntimeHandle>)->Option<RuntimeHandle>{
    CURRENT_RUNTIME.with(|x| x.replace(handle))
}

pub(crate) fn enter(handle: RuntimeHandle)->RuntimeContextGuard{
    let previous=replace_current(Some(handle));
    RuntimeContextGuard { previous, _not_send: PhantomData }
}

impl Drop for RuntimeContextGuard{
    fn drop(&mut self) {
        let previous = self.previous.take();
        let x=replace_current(previous);
        drop(x);
    }
}

#[cfg(test)]
mod tests{
    use std::{panic::catch_unwind, sync::{Arc, Barrier, mpsc}, thread, time::Duration};
    use static_assertions::{assert_impl_all, assert_not_impl_any};
    use crate::runtime::{context::{RuntimeContextGuard, current_handle, enter}, handle::RuntimeHandle, runtime::Runtime};


    #[test]
    fn test_default_runtime_context(){
        assert!(current_handle().is_none());

        let rt = Runtime::new(4);
        assert!(current_handle().is_none());

        rt.shutdown().unwrap();
        assert!(current_handle().is_none());
    }

    #[test]
    fn test_enter_and_leave_runtime_context(){
        let rt = Runtime::new(4);
        assert!(current_handle().is_none());

        let _context_guard=enter(rt.handle());
        assert!(current_handle().is_some());

        drop(_context_guard);
        assert!(current_handle().is_none());

        rt.shutdown().unwrap();
    }

    #[test]
    fn test_nested_runtime_context_restoration(){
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
    fn test_runtime_context_restoration_on_panic(){
        let rt_a = Runtime::new(4);
        let rt_b = Runtime::new(4);
        assert!(current_handle().is_none());

        let _guard_a = enter(rt_a.handle());

        let handle_b= rt_b.handle();
        let result = catch_unwind(move ||{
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
    fn test_runtime_context_thread_isolation(){
        let rt_a = Runtime::new(4);
        let rt_b = Runtime::new(4);
        assert!(current_handle().is_none());

        let _guard_a =  enter(rt_a.handle());
        let barrier = Arc::new(Barrier::new(2));
        let cloned_barrier = barrier.clone();
        let handle_b= rt_b.handle();

        let external=thread::spawn(move ||{
            let barrier=cloned_barrier.clone();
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

        assert!(
            current_handle().unwrap().same_runtime(&rt_a.handle())
        );

        drop(_guard_a);
        assert!(current_handle().is_none());
        
        rt_a.shutdown().unwrap();
        rt_b.shutdown().unwrap();
    }

    #[test]
    fn test_runtime_context_thread_affinity(){
        assert_impl_all!(RuntimeHandle: Send, Sync);
        assert_not_impl_any!(RuntimeContextGuard: Send, Sync);
    }

    #[test]
    fn test_runtime_context_inside_worker(){
        let rt = Runtime::new(4);
        assert!(current_handle().is_none());
    
        let (tx,rx) = mpsc::channel();
        rt.spawn(async move{
            let handle=current_handle();
            tx.send(handle).unwrap();
        }).unwrap();
        
        let result = rx.recv_timeout(Duration::from_secs(5)).unwrap();

        let handle = result.expect("Worker has no runtime context");

        assert!(handle.same_runtime(&rt.handle()));
        rt.shutdown().unwrap();
    }

    #[test]
    fn test_runtime_context_independent_runtimes(){
        let rt_a = Runtime::new(4);
        let rt_b = Runtime::new(4);

        let (tx,rx) = mpsc::channel();
        let (tx2,rx2) = mpsc::channel();

        rt_a.spawn(async move{
            let handle=current_handle();
            tx.send(handle).unwrap();
        }).unwrap();

        rt_b.spawn(async move{
            let handle=current_handle();
            tx2.send(handle).unwrap();
        }).unwrap();

        let r1 =rx.recv_timeout(Duration::from_secs(5)).unwrap().unwrap();
        let r2 =rx2.recv_timeout(Duration::from_secs(5)).unwrap().unwrap();
    
        assert!(r1.same_runtime(&rt_a.handle()));
        assert!(r2.same_runtime(&rt_b.handle()));

        assert!(!r1.same_runtime(&rt_b.handle()));
        assert!(!r2.same_runtime(&rt_a.handle()));

        assert!(current_handle().is_none());

        rt_a.shutdown().unwrap();
        rt_b.shutdown().unwrap();
    }
}