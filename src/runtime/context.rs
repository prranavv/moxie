use std::cell::RefCell;

use crate::runtime::handle::RuntimeHandle;

thread_local! {
    static CURRENT_RUNTIME: RefCell<Option<RuntimeHandle>> = const { RefCell::new(None) };
}

/// Guards must be dropped in reverse order of creation
#[must_use = "The runtime context is restored when the guard is dropped"]
pub struct RuntimeContextGuard{
    previous: Option<RuntimeHandle>
}

pub(crate) fn current_handle()->Option<RuntimeHandle>{
    CURRENT_RUNTIME.with(|x| x.borrow().clone())
}

fn replace_current(handle: Option<RuntimeHandle>)->Option<RuntimeHandle>{
    CURRENT_RUNTIME.with(|x| x.replace(handle))
}

pub(crate) fn enter(handle: RuntimeHandle)->RuntimeContextGuard{
    let previous=replace_current(Some(handle));
    RuntimeContextGuard { previous }
}

impl Drop for RuntimeContextGuard{
    fn drop(&mut self) {
        let previous = self.previous.take();
        let x=replace_current(previous);
        drop(x);
    }
}