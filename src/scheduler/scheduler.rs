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

#[cfg(test)]
mod tests{
    use std::sync::Arc;
    use crate::{scheduler::{error::RegisterTaskError, scheduler::Scheduler}, task::{id::Id, scheduling_state::ScheduleState, task::Task}};

    async fn foo(){}

    fn create_task(task_id:u64,scheduler: &Arc<Scheduler>)->Task{
        let x =foo();
        let id = Id(task_id);
        let weak_scheduler=Arc::downgrade(scheduler);
        let task =Task::new(x, id, weak_scheduler);
        task
    }

    #[test]
    fn test_register_single_task(){
        let scheduler = Arc::new(Scheduler::new());
        let task = create_task(1,&scheduler);
        let arc_task =Arc::new(task);   
        let result =scheduler.register_task(arc_task.clone());
        assert_eq!(result,Ok(()));

        let state = scheduler.state.lock().unwrap();
        let registered_task = state.active_task_registry.get(&Id(1)).unwrap();

        assert!(Arc::ptr_eq(registered_task, &arc_task));
        assert_eq!(state.active_task_registry.len(),1);
        assert_eq!(state.ready_queue.len(),0);
        assert_eq!(registered_task.state(),ScheduleState::Waiting)
    }

    #[test]
    fn test_register_duplicate_task(){
        let scheduler = Arc::new(Scheduler::new());

        let task= create_task(1,&scheduler);   
        let arc_task = Arc::new(task);

        let result =scheduler.register_task(arc_task.clone());
        assert_eq!(result,Ok(()));

        let state = scheduler.state.lock().unwrap();
        let registered_task = state.active_task_registry.get(&Id(1)).unwrap();
        assert_eq!(state.active_task_registry.len(),1);
        assert!(state.ready_queue.is_empty());
        assert_eq!(registered_task.state(),ScheduleState::Waiting);
        assert!(Arc::ptr_eq(registered_task, &arc_task));

        drop(state);

        let task_2= create_task(1,&scheduler);
        let arc_task_2 = Arc::new(task_2);
        let result = scheduler.register_task(arc_task_2.clone());
        assert_eq!(result,Err(RegisterTaskError::DuplicateTaskId));

        let state = scheduler.state.lock().unwrap();
        let registered_task = state.active_task_registry.get(&Id(1)).unwrap();

        assert_eq!(state.active_task_registry.len(),1);
        assert!(state.ready_queue.is_empty());
        assert_eq!(registered_task.state(),ScheduleState::Waiting);
        assert!(Arc::ptr_eq(registered_task, &arc_task));
    }    
}