use std::sync::{Arc, Weak};

use crate::{runtime::{error::SpawnError, spawn::spawn_task, task_id::TaskIdGenerator}, scheduler::scheduler::Scheduler};

#[derive(Clone)]
pub struct RuntimeHandle{
    scheduler: Weak<Scheduler>,
    task_id_generator: Arc<TaskIdGenerator>
}

impl RuntimeHandle{
    pub(crate) fn new(scheduler: &Arc<Scheduler>,task_id_generator: &Arc<TaskIdGenerator>)->Self{
        Self { scheduler: Arc::downgrade(scheduler), task_id_generator: Arc::clone(task_id_generator) }
    }

    pub fn spawn<F>(&self, future: F) -> Result<(), SpawnError>
    where
        F: Future<Output = ()> + Send + 'static,
    {
        let weak_scheduler = &self.scheduler;
        let scheduler = weak_scheduler.upgrade().ok_or(SpawnError::RuntimeNotRunning)?;

        spawn_task(&scheduler, &self.task_id_generator, future)
    }

    #[cfg(test)]
    pub(crate) fn same_runtime(&self, other: &Self) -> bool{
        Weak::ptr_eq(&self.scheduler, &other.scheduler)
    }
}