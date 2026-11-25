use std::{collections::{HashMap, VecDeque, hash_map::Entry}, sync::{Arc, Mutex}};

use crate::{scheduler::{active_task_registry::ActiveTaskRegistry, error::RegisterTaskError}, task::task::Task};

pub struct SchedulerState{
    ready_queue:VecDeque<Arc<Task>>,
    active_task_registry: ActiveTaskRegistry
}

pub struct Scheduler{
    state: Mutex<SchedulerState>,
}

impl Scheduler {
    pub(crate) fn new()->Self{
        let scheduler_state = SchedulerState{ready_queue:VecDeque::new(),active_task_registry:HashMap::new()};
        Scheduler { state: Mutex::new(scheduler_state) }
    }

    pub(crate) fn register_task(&self,task:Arc<Task>)->Result<(),RegisterTaskError>{
        let mut scheduler_state_mutex = self.state.lock().unwrap();
        let task_id= task.id();

        let entry = scheduler_state_mutex.active_task_registry.entry(task_id);
        match entry{
            Entry::Vacant(entry)=>{
                entry.insert(task);
                Ok(())
            },
            Entry::Occupied(_)=>{
                Err(RegisterTaskError::DuplicateTaskId)
            }
        }
    }
}