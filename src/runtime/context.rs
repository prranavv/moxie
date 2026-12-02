use std::cell::RefCell;

use crate::runtime::handle::RuntimeHandle;

thread_local! {
    static CURRENT_RUNTIME: RefCell<Option<RuntimeHandle>> = const { RefCell::new(None) };
}

pub(crate) fn current_handle()->Option<RuntimeHandle>{
    CURRENT_RUNTIME.with(|x| x.borrow().clone())
}

fn replace_current(handle: Option<RuntimeHandle>)->Option<RuntimeHandle>{
    CURRENT_RUNTIME.with(|x| x.replace(handle))
}