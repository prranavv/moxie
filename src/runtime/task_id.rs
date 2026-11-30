use std::sync::atomic::{AtomicU64, Ordering};

use crate::task::id::Id;

pub(crate) struct TaskIdGenerator{
    last_id: AtomicU64
}

impl TaskIdGenerator {
    pub(crate) fn new()->Self{
        let n = AtomicU64::new(0);
        Self { last_id: n }
    }

    pub(crate) fn allocate(&self)->Option<Id>{
        let previous = &self.last_id;
        let x=previous.try_update(
            Ordering::Relaxed, 
            Ordering::Relaxed,
             |x|{ x.checked_add(1) });
        match x{
            Ok(x)=>Some(Id(x+1)),
            Err(_)=>None
        }
    }
}