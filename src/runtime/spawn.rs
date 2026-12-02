use std::sync::Arc;

use crate::{runtime::{context::current_handle, error::SpawnError, task_id::TaskIdGenerator}, scheduler::{error::RegisterTaskError, scheduler::Scheduler}, task::task::Task};

pub(crate) fn spawn_task<F>(
    scheduler: &Arc<Scheduler>,
    task_id_generator: &TaskIdGenerator,
    future: F
)->Result<(),SpawnError>
where F: Future<Output = ()> + Send + 'static
{
    let id =task_id_generator.allocate().ok_or(SpawnError::IdExhausted)?;
    
    let weak_scheduler = Arc::downgrade(scheduler);
    
    let task = Arc::new(Task::new(future, id, weak_scheduler));
    
    let register = scheduler.register_task(task.clone());
    match register {
        Ok(()) => {}
        Err(RegisterTaskError::DuplicateTaskId) => {
            panic!("Runtime invariant violated: duplicate task ID");
        }
        Err(RegisterTaskError::SchedulerNotRunning) => {
            return Err(SpawnError::RuntimeNotRunning)
        }
    }

    assert!(
        task.request_schedule(),
        "Runtime invariant violated: initial task scheduling failed"
    );
    Ok(())
}

pub fn spawn<F>(future: F) -> Result<(), SpawnError>
where
    F: Future<Output = ()> + Send + 'static
{
    let handle = current_handle().ok_or(SpawnError::NoRuntimeContext)?;
    handle.spawn(future)
}