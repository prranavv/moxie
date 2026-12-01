use std::sync::{Arc, Weak};

use crate::{runtime::task_id::TaskIdGenerator, scheduler::scheduler::Scheduler};

#[derive(Clone)]
pub struct RuntimeHandle{
    scheduler: Weak<Scheduler>,
    task_id_generator: Arc<TaskIdGenerator>
}

impl RuntimeHandle{
    pub(crate) fn new(scheduler: &Arc<Scheduler>,task_id_generator: &Arc<TaskIdGenerator>)->Self{
        Self { scheduler: Arc::downgrade(scheduler), task_id_generator: Arc::clone(task_id_generator) }
    }
}