use std::{collections::{HashMap, VecDeque}, sync::{Arc, Mutex}};

use crate::{scheduler::active_task_registry::ActiveTaskRegistry, task::{id::Id, task::Task}};

pub struct SchedulerState{
    ready_queue:VecDeque<Arc<Task>>,
    active_task_registry: ActiveTaskRegistry
}

pub struct Scheduler{
    state: Mutex<SchedulerState>,
}

impl Scheduler {
    pub fn new()->Self{
        let scheduler_state = SchedulerState{ready_queue:VecDeque::new(),active_task_registry:HashMap::new()};
        Scheduler { state: Mutex::new(scheduler_state) }
    }
}