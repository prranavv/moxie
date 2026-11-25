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

    pub(crate) fn schedule_task(&self,task:Arc<Task>)->bool{
        let mut state = self.state.lock().unwrap();

        let registered_task=match state.active_task_registry.get(&task.id()){
            Some(r)=>r,
            None=>return false
        };

        if !Arc::ptr_eq(registered_task, &task){
            return false
        }
        let enqueue =task.notify();
        if enqueue{
            state.ready_queue.push_back(task);
            return true;
        }
        false
    }
}

#[cfg(test)]
mod tests{
    use std::{sync::{Arc, Barrier}, thread};
    use crate::{scheduler::{error::RegisterTaskError, scheduler::{Scheduler}}, task::{id::Id, scheduling_state::ScheduleState, task::Task}};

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

    #[test]
    fn test_register_multiple_tasks(){
        let scheduler = Arc::new(Scheduler::new());

        let task1= create_task(1,&scheduler);   
        let arc_task1 = Arc::new(task1);

        let task2= create_task(2,&scheduler);   
        let arc_task2 = Arc::new(task2);

        let task3= create_task(3,&scheduler);   
        let arc_task3 = Arc::new(task3);

        let result =scheduler.register_task(arc_task1.clone());
        assert_eq!(result,Ok(()));

        let result =scheduler.register_task(arc_task2.clone());
        assert_eq!(result,Ok(()));
        
        let result =scheduler.register_task(arc_task3.clone());
        assert_eq!(result,Ok(()));

        let state = scheduler.state.lock().unwrap();
        assert_eq!(state.active_task_registry.len(),3);
        assert!(state.ready_queue.is_empty());

        let registered_task1 = state.active_task_registry.get(&Id(1)).unwrap();
        let registered_task2= state.active_task_registry.get(&Id(2)).unwrap();
        let registered_task3 = state.active_task_registry.get(&Id(3)).unwrap();

        assert!(Arc::ptr_eq(registered_task1, &arc_task1));
        assert!(Arc::ptr_eq(registered_task2, &arc_task2));
        assert!(Arc::ptr_eq(registered_task3, &arc_task3));

        assert_eq!(registered_task1.state(),ScheduleState::Waiting);
        assert_eq!(registered_task2.state(),ScheduleState::Waiting);
        assert_eq!(registered_task3.state(),ScheduleState::Waiting);
    }

    #[test]
    fn test_registry_ownership(){
        let scheduler = Arc::new(Scheduler::new());

        let task1= create_task(1,&scheduler);   
        let arc_task1 = Arc::new(task1);
        let weak_task = Arc::downgrade(&arc_task1);

        let result =scheduler.register_task(arc_task1.clone());
        assert_eq!(result,Ok(()));

        drop(arc_task1);
        assert!(weak_task.upgrade().is_some());

        drop(scheduler);
        assert!(weak_task.upgrade().is_none())
    }

    #[test]
    fn test_concurrent_registration_same_id(){
        let scheduler = Arc::new(Scheduler::new());
        
        let scheduler1=scheduler.clone();
        let scheduler2=scheduler.clone();
        
        let task1= create_task(1,&scheduler);   
        let arc_task1 = Arc::new(task1);
        let cloned_arc_task1 = arc_task1.clone();

        let task2= create_task(1,&scheduler);   
        let arc_task2 = Arc::new(task2);
        let cloned_arc_task2= arc_task2.clone();
        let arc_barrier = Arc::new(Barrier::new(2));

        let b1=arc_barrier.clone();
        let b2=arc_barrier.clone();

        let handle1=thread::spawn(move ||{
            b1.wait();
            scheduler1.register_task(cloned_arc_task1)
        });

        let handle2=thread::spawn(move ||{
            b2.wait();
            scheduler2.register_task(cloned_arc_task2)
        });

        let mut results=Vec::new();

        let r1=handle1.join().unwrap();
        let r2=handle2.join().unwrap();

        results.push(r1);
        results.push(r2);

        let ok = results.iter().filter(|x|x.is_ok()).count();
        assert_eq!(ok,1);
        let err = results.iter().filter(|x|x.is_err()).count();
        assert_eq!(err,1);

        let state = scheduler.state.lock().unwrap();
        
        assert_eq!(state.active_task_registry.len(),1);
        assert!(state.ready_queue.is_empty());

        assert_eq!(arc_task1.state(),ScheduleState::Waiting);
        assert_eq!(arc_task2.state(),ScheduleState::Waiting);

        let registerd_task = state.active_task_registry.get(&Id(1)).unwrap();
        if let Ok(_) = r1 {
            assert!(Arc::ptr_eq(registerd_task, &arc_task1));
        }
        if let Ok(_)=r2{
            assert!(Arc::ptr_eq(registerd_task, &arc_task2));
        }
    }    

    #[test]
    fn test_concurrent_registration_diff_ids(){
        let scheduler = Arc::new(Scheduler::new());
        
        let scheduler1=scheduler.clone();
        let scheduler2=scheduler.clone();
        
        let task1= create_task(1,&scheduler);   
        let arc_task1 = Arc::new(task1);
        let cloned_arc_task1 = arc_task1.clone();

        let task2= create_task(2,&scheduler);   
        let arc_task2 = Arc::new(task2);
        let cloned_arc_task2= arc_task2.clone();
        let arc_barrier = Arc::new(Barrier::new(2));

        let b1=arc_barrier.clone();
        let b2=arc_barrier.clone();

        let handle1=thread::spawn(move ||{
            b1.wait();
            scheduler1.register_task(cloned_arc_task1)
        });

        let handle2=thread::spawn(move ||{
            b2.wait();
            scheduler2.register_task(cloned_arc_task2)
        });

        let mut results=Vec::new();

        let r1=handle1.join().unwrap();
        let r2=handle2.join().unwrap();

        results.push(r1);
        results.push(r2);

        let ok = results.iter().filter(|x|x.is_ok()).count();
        assert_eq!(ok,2);
        let err = results.iter().filter(|x|x.is_err()).count();
        assert_eq!(err,0);

        let state = scheduler.state.lock().unwrap();
        
        assert_eq!(state.active_task_registry.len(),2);
        assert!(state.ready_queue.is_empty());

        assert_eq!(arc_task1.state(),ScheduleState::Waiting);
        assert_eq!(arc_task2.state(),ScheduleState::Waiting);

        let registerd_task1 = state.active_task_registry.get(&Id(1)).unwrap();
        assert!(Arc::ptr_eq(registerd_task1, &arc_task1));

        let registerd_task2 = state.active_task_registry.get(&Id(2)).unwrap();
        assert!(Arc::ptr_eq(registerd_task2, &arc_task2));
    }

    #[test]
    fn test_schedule_registered_task(){
        let scheduler = Arc::new(Scheduler::new());
        
        let task = create_task(1,&scheduler);
        let arc_task =Arc::new(task);   
        assert_eq!(arc_task.state(),ScheduleState::Waiting);

        let result =scheduler.register_task(arc_task.clone());
        assert_eq!(result,Ok(()));

        let result = scheduler.schedule_task(arc_task.clone());
        assert!(result);
        assert_eq!(arc_task.state(),ScheduleState::Queued);

        let state=scheduler.state.lock().unwrap();

        let ready_queue_count = state.ready_queue.len();
        assert_eq!(ready_queue_count,1);

        let registry_count = state.active_task_registry.len();
        assert_eq!(registry_count,1);

        let queued_task = &state.ready_queue.front().unwrap();
        assert!(Arc::ptr_eq(queued_task, &arc_task));

        let registry_task = state.active_task_registry.get(&arc_task.id()).unwrap();
        assert!(Arc::ptr_eq(registry_task, &arc_task));
    }
}