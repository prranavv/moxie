use std::sync::{Arc, Weak};

use crate::task::task::Task;

pub struct ScheduleHandle{
    task: Weak<Task>
}

impl ScheduleHandle {
    pub(crate) fn new(task:&Arc<Task>)->Self{
        let weak =  Arc::downgrade(task);
        Self { task: weak }
    }

    pub(crate) fn schedule(&self)->bool{
        let opt_task =self.task.upgrade();
        let task = match opt_task{
            Some(x)=>x,
            None=>return false
        };
        task.request_schedule()
    }
}

