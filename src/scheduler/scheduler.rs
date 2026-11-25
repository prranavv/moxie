use std::{collections::{HashMap, VecDeque, hash_map::Entry}, sync::{Arc, Mutex}};

use crate::{scheduler::{active_task_registry::ActiveTaskRegistry, error::RegisterTaskError}, task::{scheduling_state::ScheduleState, task::Task}};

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

    pub(crate) fn pop_task(&self)->Option<Arc<Task>>{
        let mut state = self.state.lock().unwrap();
        state.ready_queue.pop_front()
    }

    pub(crate) fn remove_completed_task(&self,task:&Arc<Task>)->bool{
        let mut state = self.state.lock().unwrap();

        let t=match state.active_task_registry.get(&task.id()){
            Some(val)=>val,
            None=>return false,
        };
        if !Arc::ptr_eq(t, task){
            return false;
        };
        if t.state()!=ScheduleState::Completed{
            return false
        };
        state.active_task_registry.remove(&task.id());
        true
    }
}

#[cfg(test)]
mod tests{
    use std::{future::poll_fn, sync::{Arc, Barrier, Weak}, task::{Context, Poll, Wake, Waker}, thread, vec};
    use crate::{scheduler::{error::RegisterTaskError, scheduler::Scheduler}, task::{id::Id, poll::TaskPollResult, scheduling_state::ScheduleState, task::Task}};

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

    #[test]
    fn test_schedule_unregistered_task(){
        let scheduler = Arc::new(Scheduler::new());
        
        let task = create_task(1,&scheduler);
        let arc_task =Arc::new(task);   
        assert_eq!(arc_task.state(),ScheduleState::Waiting);

        let result = scheduler.schedule_task(arc_task.clone());
        assert!(!result);

        let state = scheduler.state.lock().unwrap();

        let ready_queue_length = state.ready_queue.len();
        assert_eq!(ready_queue_length,0);

        let registry_length = state.active_task_registry.len();
        assert_eq!(registry_length,0);

        assert_eq!(arc_task.state(),ScheduleState::Waiting);
    }

    #[test]
    fn test_schedule_different_allocation_same_id(){
        let scheduler = Arc::new(Scheduler::new());
        let task1= create_task(1,&scheduler);   
        let arc_task1 = Arc::new(task1);

        let task2= create_task(1,&scheduler);   
        let arc_task2 = Arc::new(task2);

        assert_eq!(arc_task1.id(),arc_task2.id());

        assert!(!Arc::ptr_eq(&arc_task1, &arc_task2));

        let result =scheduler.register_task(arc_task1.clone());
        assert_eq!(result,Ok(()));

        let result = scheduler.schedule_task(arc_task2.clone());
        assert!(!result);

        let state = scheduler.state.lock().unwrap();

        assert!(state.ready_queue.is_empty());

        let registry_length = state.active_task_registry.len();
        assert_eq!(registry_length,1);

        assert_eq!(arc_task1.state(),ScheduleState::Waiting);
        assert_eq!(arc_task2.state(),ScheduleState::Waiting);

        let registered_task = state.active_task_registry.get(&Id(1)).unwrap();
        assert!(Arc::ptr_eq(registered_task, &arc_task1))
    }

    #[test]
    fn test_schedule_same_task_multiple_times(){
        let scheduler = Arc::new(Scheduler::new());
        
        let task = create_task(1,&scheduler);
        let arc_task =Arc::new(task);   
        assert_eq!(arc_task.state(),ScheduleState::Waiting);

        let result =scheduler.register_task(arc_task.clone());
        assert_eq!(result,Ok(()));

        let result = scheduler.schedule_task(arc_task.clone());
        assert!(result);

        let result = scheduler.schedule_task(arc_task.clone());
        assert!(!result);

        let result = scheduler.schedule_task(arc_task.clone());
        assert!(!result);

        assert_eq!(arc_task.state(),ScheduleState::Queued);

        let state = scheduler.state.lock().unwrap();

        let ready_queue_length = state.ready_queue.len();
        assert_eq!(ready_queue_length,1);

        let registry_length = state.active_task_registry.len();
        assert_eq!(registry_length,1);

        let queued_task = state.ready_queue.front().unwrap();

        assert!(Arc::ptr_eq(queued_task, &arc_task));

        let registered_task = state.active_task_registry.get(&Id(1)).unwrap();
        assert!(Arc::ptr_eq(registered_task, &arc_task))
    }

    #[test]
    fn test_schedule_multiple_tasks_fifo(){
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

        let result = scheduler.schedule_task(arc_task3.clone());
        assert!(result);

        let result = scheduler.schedule_task(arc_task1.clone());
        assert!(result);

        let result = scheduler.schedule_task(arc_task2.clone());
        assert!(result);
        
        assert_eq!(arc_task1.state(),ScheduleState::Queued);
        assert_eq!(arc_task2.state(),ScheduleState::Queued);
        assert_eq!(arc_task3.state(),ScheduleState::Queued);

        let state = scheduler.state.lock().unwrap();

        let ready_queue_length = state.ready_queue.len();
        assert_eq!(ready_queue_length,3);

        let registry_length = state.active_task_registry.len();
        assert_eq!(registry_length,3);

        let index_0 = &state.ready_queue[0];
        let index_1 = &state.ready_queue[1];
        let index_2 = &state.ready_queue[2];

        assert!(Arc::ptr_eq(index_0, &arc_task3));
        assert!(Arc::ptr_eq(index_1, &arc_task1));
        assert!(Arc::ptr_eq(index_2, &arc_task2));

        let registered_task1 = state.active_task_registry.get(&Id(1)).unwrap();
        assert!(Arc::ptr_eq(registered_task1, &arc_task1));

        let registered_task2 = state.active_task_registry.get(&Id(2)).unwrap();
        assert!(Arc::ptr_eq(registered_task2, &arc_task2));

        let registered_task3 = state.active_task_registry.get(&Id(3)).unwrap();
        assert!(Arc::ptr_eq(registered_task3, &arc_task3))
    }

    #[test]
    fn test_schedule_completed_task(){
        let scheduler = Arc::new(Scheduler::new());

        let task1= create_task(1,&scheduler);   
        let arc_task1 = Arc::new(task1);

        let result =scheduler.register_task(arc_task1.clone());
        assert_eq!(result,Ok(()));

        let result = scheduler.schedule_task(arc_task1.clone());
        assert!(result);

        let mut state = scheduler.state.lock().unwrap();
        let popped=state.ready_queue.pop_front().unwrap();
        assert!(Arc::ptr_eq(&popped, &arc_task1));

        drop(state);

        let waker = Waker::noop();
        let mut cx= Context::from_waker(waker);

        let result=arc_task1.poll_future(&mut cx);
        assert_eq!(result,TaskPollResult::Completed);

        assert_eq!(arc_task1.state(),ScheduleState::Completed);

        let result = scheduler.schedule_task(arc_task1.clone());
        assert!(!result);
        assert_eq!(arc_task1.state(),ScheduleState::Completed);

        let state = scheduler.state.lock().unwrap();

        assert!(state.ready_queue.is_empty());
        assert_eq!(state.active_task_registry.len(),1);

        let registered_task1 = state.active_task_registry.get(&Id(1)).unwrap();
        assert!(Arc::ptr_eq(registered_task1, &arc_task1));
    }

    fn bar(cx:&mut Context<'_>)->Poll<()>{
        cx.waker().wake_by_ref();
        Poll::Pending
    }

    struct TestSchedulerWaker {
        scheduler: Weak<Scheduler>,
        task: Weak<Task>,
    }

    impl Wake for TestSchedulerWaker {
        fn wake(self: Arc<Self>) {
            let task =self.task.upgrade().unwrap();
            assert_eq!(task.state(),ScheduleState::BeingPolled);
            let scheduler =self.scheduler.upgrade().unwrap();
            let result=scheduler.schedule_task(task.clone());
            assert!(!result);
            assert_eq!(task.state(),ScheduleState::Notified);

            let state = scheduler.state.lock().unwrap();
            assert!(state.ready_queue.is_empty())
        }
    }

    #[test]
    fn test_schedule_task_during_polling(){
        let result=poll_fn(bar);

        let scheduler = Arc::new(Scheduler::new());
        let weak = Arc::downgrade(&scheduler);
        
        let task =Task::new(result, Id(1), weak.clone());
        let arc_task1 = Arc::new(task);
        let weak_arc_task1 = Arc::downgrade(&arc_task1);

        let result =scheduler.register_task(arc_task1.clone());
        assert_eq!(result,Ok(()));

        let result = scheduler.schedule_task(arc_task1.clone());
        assert!(result);

        let mut state = scheduler.state.lock().unwrap();
        let popped=state.ready_queue.pop_front().unwrap();
        assert!(Arc::ptr_eq(&popped, &arc_task1));

        drop(state);

        let tsw = TestSchedulerWaker{scheduler:weak,task:weak_arc_task1};

        let waker = Waker::from(Arc::new(tsw));

        let mut cx = Context::from_waker(&waker);

        let result =arc_task1.poll_future(&mut cx);
        assert_eq!(result,TaskPollResult::Requeue);

        assert_eq!(arc_task1.state(),ScheduleState::Queued);

        let state = scheduler.state.lock().unwrap();

        assert!(state.ready_queue.is_empty());
        assert_eq!(state.active_task_registry.len(),1);

        let registered_task1 = state.active_task_registry.get(&Id(1)).unwrap();
        assert!(Arc::ptr_eq(registered_task1, &arc_task1));
    }

    #[test]
    fn test_concurrent_schedule_same_task(){
        let scheduler = Arc::new(Scheduler::new());

        let task1= create_task(1,&scheduler);   
        let arc_task1 = Arc::new(task1);

        let result =scheduler.register_task(arc_task1.clone());
        assert_eq!(result,Ok(()));

        let barrier = Arc::new(Barrier::new(8));
        
        let mut handles =  Vec::new();

        for _ in 0..8{
            let clone_scheduler = scheduler.clone();
            let clone_task = arc_task1.clone();
            let clone_barrier = barrier.clone();
            let handle = thread::spawn(move ||{
                clone_barrier.wait();
                clone_scheduler.schedule_task(clone_task)
            });
            handles.push(handle);    
        }
        let mut results = Vec::new();

        for h in handles{
            let r=h.join().unwrap();
            results.push(r);
        }

        let count = results.iter().filter(|&&x|x).count();
        assert_eq!(count,1);

        let state = scheduler.state.lock().unwrap();

        assert_eq!(state.ready_queue.len(),1);
        assert_eq!(state.active_task_registry.len(),1);

        let registered_task1 = state.active_task_registry.get(&Id(1)).unwrap();
        assert!(Arc::ptr_eq(registered_task1, &arc_task1));

        assert_eq!(arc_task1.state(),ScheduleState::Queued);

        let first_element = &state.ready_queue[0];
        assert!(Arc::ptr_eq(first_element, &arc_task1));
    }

    #[test]
    fn test_concurrent_schedule_distinct_tasks(){
        let scheduler = Arc::new(Scheduler::new());
        let mut tasks = Vec::new();
        for i in 1..9{
            let clone_scheduler = scheduler.clone();
            let task1= create_task(i,&clone_scheduler);   
            let arc_task1 = Arc::new(task1);
            let result=clone_scheduler.register_task(arc_task1.clone());
            assert_eq!(result,Ok(()));
            tasks.push(arc_task1);
        }

        let tasks2=tasks.clone();
        let barrier = Arc::new(Barrier::new(8));

        let mut handles = vec![];
        for task in tasks{
            let clone_scheduler = scheduler.clone();
            let clone_barrier = barrier.clone();
            let handle=thread::spawn(move ||{
                clone_barrier.wait();
                clone_scheduler.schedule_task(task.clone())
            });
            handles.push(handle);
        }

        let mut results = vec![];
        for h in handles{
            results.push(h.join().unwrap())
        }

        let count = results.iter().filter(|&&x|x).count();
        assert_eq!(count,8);

        let state = scheduler.state.lock().unwrap();

        assert_eq!(state.ready_queue.len(),8);
        assert_eq!(state.active_task_registry.len(),8);
    
        for task in tasks2{
            let id =task.id();
            let registered_task = state.active_task_registry.get(&id).unwrap();
            assert_eq!(state.ready_queue.iter().filter(|&x|Arc::ptr_eq(&x, &task)).count(),1);
            assert!(Arc::ptr_eq(&task, registered_task));
            assert_eq!(task.state(),ScheduleState::Queued);
        }
    }

    #[test]
    fn test_concurrent_schedule_valid_and_invalid_allocations(){
        let scheduler = Arc::new(Scheduler::new());

        let task1= create_task(1,&scheduler);   
        let arc_task1 = Arc::new(task1);

        let task2= create_task(1,&scheduler);   
        let arc_task2 = Arc::new(task2);

        assert_eq!(arc_task1.id(),arc_task2.id());
        assert!(!Arc::ptr_eq(&arc_task1, &arc_task2));
    
        let result =scheduler.register_task(arc_task1.clone());
        assert_eq!(result,Ok(()));

        let barrier = Arc::new(Barrier::new(8));

        let mut handles1 = vec![];
        let mut handles2 = vec![];

        for _ in 0..4{
            let clone_barrier = barrier.clone();
            let clone_arc_task1=arc_task1.clone();
            let clone_scheduler = scheduler.clone();
            let handle=thread::spawn(move ||{
                clone_barrier.wait();
                clone_scheduler.schedule_task(clone_arc_task1)
            });
            handles1.push(handle);
        }

        for _ in 0..4{
            let clone_barrier = barrier.clone();
            let clone_arc_task2=arc_task2.clone();
            let clone_scheduler = scheduler.clone();
            let handle=thread::spawn(move ||{
                clone_barrier.wait();
                clone_scheduler.schedule_task(clone_arc_task2)
            });
            handles2.push(handle);
        }

        let mut results1= vec![];
        let mut results2= vec![];

        for h in handles1{
            results1.push(h.join().unwrap())
        }

        for h in handles2{
            results2.push(h.join().unwrap())
        }

        let true_1 = results1.iter().filter(|&&x|x).count();
        assert_eq!(true_1,1);

        let false_3 = results1.iter().filter(|&&x|!x).count();
        assert_eq!(false_3,3);

        let false_4 = results2.iter().filter(|&&x|!x).count();
        assert_eq!(false_4,4);

        assert_eq!(arc_task1.state(),ScheduleState::Queued);
        assert_eq!(arc_task2.state(),ScheduleState::Waiting);

        let state = scheduler.state.lock().unwrap();

        assert_eq!(state.ready_queue.len(),1);
        assert_eq!(state.active_task_registry.len(),1);

        let registered_task1 = state.active_task_registry.get(&Id(1)).unwrap();
        assert!(Arc::ptr_eq(registered_task1, &arc_task1));

        let index_0 = &state.ready_queue[0];
        assert!(Arc::ptr_eq(index_0, &arc_task1));
    }

    #[test]
    fn test_pop_empty_queue(){
        let scheduler = Arc::new(Scheduler::new());
        let task=scheduler.pop_task();
        assert!(task.is_none());

        let state =  scheduler.state.lock().unwrap();
        assert!(state.ready_queue.is_empty());
        assert!(state.active_task_registry.is_empty());
    }

    #[test]
    fn test_pop_single_task(){
        let scheduler = Arc::new(Scheduler::new());
        let task1= create_task(1,&scheduler);   
        let arc_task1 = Arc::new(task1);

        let result =scheduler.register_task(arc_task1.clone());
        assert_eq!(result,Ok(()));

        let result = scheduler.schedule_task(arc_task1.clone());
        assert!(result);

        let opt=scheduler.pop_task();
        assert!(opt.is_some());

        let task =opt.unwrap();
        assert_eq!(task.state(),ScheduleState::Queued);
        assert!(Arc::ptr_eq(&task, &arc_task1));

        let state =  scheduler.state.lock().unwrap();
        assert!(state.ready_queue.is_empty());
        assert_eq!(state.active_task_registry.len(),1);
    
        let registered = state.active_task_registry.get(&task.id()).unwrap();
        assert!(Arc::ptr_eq(&registered, &arc_task1));
    }

    #[test]
    fn test_pop_multiple_tasks_fifo(){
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

        let result = scheduler.schedule_task(arc_task3.clone());
        assert!(result);

        let result = scheduler.schedule_task(arc_task1.clone());
        assert!(result);

        let result = scheduler.schedule_task(arc_task2.clone());
        assert!(result);
        
        assert_eq!(arc_task1.state(),ScheduleState::Queued);
        assert_eq!(arc_task2.state(),ScheduleState::Queued);
        assert_eq!(arc_task3.state(),ScheduleState::Queued);

        let t3=scheduler.pop_task().unwrap();
        let t1=scheduler.pop_task().unwrap();
        let t2=scheduler.pop_task().unwrap();

        assert!(Arc::ptr_eq(&t3, &arc_task3));
        assert!(Arc::ptr_eq(&t1, &arc_task1));
        assert!(Arc::ptr_eq(&t2, &arc_task2));

        let state = scheduler.state.lock().unwrap();
        assert!(state.ready_queue.is_empty());
        assert_eq!(state.active_task_registry.len(),3);

        let registered_task1 = state.active_task_registry.get(&Id(1)).unwrap();
        assert!(Arc::ptr_eq(registered_task1, &arc_task1));

        let registered_task2 = state.active_task_registry.get(&Id(2)).unwrap();
        assert!(Arc::ptr_eq(registered_task2, &arc_task2));

        let registered_task3 = state.active_task_registry.get(&Id(3)).unwrap();
        assert!(Arc::ptr_eq(registered_task3, &arc_task3));

        assert_eq!(arc_task1.state(),ScheduleState::Queued);
        assert_eq!(arc_task2.state(),ScheduleState::Queued);
        assert_eq!(arc_task3.state(),ScheduleState::Queued);
    }

    #[test]
    fn test_pop_until_empty(){
        let scheduler = Arc::new(Scheduler::new());
        let task1= create_task(1,&scheduler);   
        let arc_task1 = Arc::new(task1);

        let task2= create_task(2,&scheduler);   
        let arc_task2 = Arc::new(task2);

        let result =scheduler.register_task(arc_task1.clone());
        assert_eq!(result,Ok(()));

        let result =scheduler.register_task(arc_task2.clone());
        assert_eq!(result,Ok(()));

        let result = scheduler.schedule_task(arc_task1.clone());
        assert!(result);

        let result = scheduler.schedule_task(arc_task2.clone());
        assert!(result);

        assert_eq!(arc_task1.state(),ScheduleState::Queued);
        assert_eq!(arc_task2.state(),ScheduleState::Queued);

        let t1=scheduler.pop_task().unwrap();
        let t2=scheduler.pop_task().unwrap();

        assert!(Arc::ptr_eq(&t1, &arc_task1));
        assert!(Arc::ptr_eq(&t2, &arc_task2));

        assert_eq!(t1.state(),ScheduleState::Queued);
        assert_eq!(t2.state(),ScheduleState::Queued);

        let n1 = scheduler.pop_task();
        assert!(n1.is_none());
        
        let n2 = scheduler.pop_task();
        assert!(n2.is_none());
        
        let n3 = scheduler.pop_task();
        assert!(n3.is_none());

        assert_eq!(t1.state(),ScheduleState::Queued);
        assert_eq!(t2.state(),ScheduleState::Queued);

        let state = scheduler.state.lock().unwrap();
        assert!(state.ready_queue.is_empty());
        assert_eq!(state.active_task_registry.len(),2);

        let registered_task1 = state.active_task_registry.get(&Id(1)).unwrap();
        assert!(Arc::ptr_eq(registered_task1, &arc_task1));

        let registered_task2 = state.active_task_registry.get(&Id(2)).unwrap();
        assert!(Arc::ptr_eq(registered_task2, &arc_task2));
    }

    #[test]
    fn test_pop_preserves_registry(){
        let scheduler = Arc::new(Scheduler::new());
        let task1= create_task(1,&scheduler);   
        let arc_task1 = Arc::new(task1);

        let task2= create_task(2,&scheduler);   
        let arc_task2 = Arc::new(task2);

        let task3= create_task(3,&scheduler);   
        let arc_task3 = Arc::new(task3);

        let task4= create_task(4,&scheduler);   
        let arc_task4 = Arc::new(task4);

        let result =scheduler.register_task(arc_task1.clone());
        assert_eq!(result,Ok(()));

        let result =scheduler.register_task(arc_task2.clone());
        assert_eq!(result,Ok(()));

        let result =scheduler.register_task(arc_task3.clone());
        assert_eq!(result,Ok(()));

        let result =scheduler.register_task(arc_task4.clone());
        assert_eq!(result,Ok(()));

        let result = scheduler.schedule_task(arc_task2.clone());
        assert!(result);

        let result = scheduler.schedule_task(arc_task4.clone());
        assert!(result);

        let t2=scheduler.pop_task().unwrap();
        let t4=scheduler.pop_task().unwrap();

        assert!(Arc::ptr_eq(&t2, &arc_task2));
        assert!(Arc::ptr_eq(&t4, &arc_task4));

        assert_eq!(t2.state(),ScheduleState::Queued);
        assert_eq!(t4.state(),ScheduleState::Queued);

        let n1 = scheduler.pop_task();
        assert!(n1.is_none());

        let state = scheduler.state.lock().unwrap();
        assert!(state.ready_queue.is_empty());
        assert_eq!(state.active_task_registry.len(),4);

        assert_eq!(t2.state(),ScheduleState::Queued);
        assert_eq!(t4.state(),ScheduleState::Queued);
        assert_eq!(arc_task1.state(),ScheduleState::Waiting);
        assert_eq!(arc_task3.state(),ScheduleState::Waiting);

        let registered_task1 = state.active_task_registry.get(&Id(1)).unwrap();
        assert!(Arc::ptr_eq(registered_task1, &arc_task1));

        let registered_task2 = state.active_task_registry.get(&Id(2)).unwrap();
        assert!(Arc::ptr_eq(registered_task2, &arc_task2));

        let registered_task3 = state.active_task_registry.get(&Id(3)).unwrap();
        assert!(Arc::ptr_eq(registered_task3, &arc_task3));

        let registered_task4 = state.active_task_registry.get(&Id(4)).unwrap();
        assert!(Arc::ptr_eq(registered_task4, &arc_task4));
    }

    #[test]
    fn test_concurrent_pop_tasks(){
        let scheduler = Arc::new(Scheduler::new());
        let task1= create_task(1,&scheduler);   
        let arc_task1 = Arc::new(task1);

        let task2= create_task(2,&scheduler);   
        let arc_task2 = Arc::new(task2);

        let task3= create_task(3,&scheduler);   
        let arc_task3 = Arc::new(task3);

        let task4= create_task(4,&scheduler);   
        let arc_task4 = Arc::new(task4);

        let result =scheduler.register_task(arc_task1.clone());
        assert_eq!(result,Ok(()));

        let result =scheduler.register_task(arc_task2.clone());
        assert_eq!(result,Ok(()));

        let result =scheduler.register_task(arc_task3.clone());
        assert_eq!(result,Ok(()));

        let result =scheduler.register_task(arc_task4.clone());
        assert_eq!(result,Ok(()));

        let result = scheduler.schedule_task(arc_task1.clone());
        assert!(result);

        let result = scheduler.schedule_task(arc_task2.clone());
        assert!(result);

        let result = scheduler.schedule_task(arc_task3.clone());
        assert!(result);

        let result = scheduler.schedule_task(arc_task4.clone());
        assert!(result);

        let barrier = Arc::new(Barrier::new(8));

        let mut handles =  Vec::new();
        for _ in 0..8{
            let clone_barrier=barrier.clone();
            let clone_scheduler=scheduler.clone();
            let handle=thread::spawn(move||{
                clone_barrier.wait();
                clone_scheduler.pop_task()
            });
            handles.push(handle);
        }

        let mut results = Vec::new();
        for h in handles{
            let r=h.join().unwrap();
            results.push(r)
        }

        let no_of_some = results.iter().filter(|&x|x.is_some()).count();
        let no_of_none = results.iter().filter(|&x|x.is_none()).count();

        assert_eq!(no_of_none,4);
        assert_eq!(no_of_some,4);

        let state = scheduler.state.lock().unwrap();
        assert!(state.ready_queue.is_empty());
        assert_eq!(state.active_task_registry.len(),4);

        assert_eq!(arc_task1.state(),ScheduleState::Queued);
        assert_eq!(arc_task2.state(),ScheduleState::Queued);
        assert_eq!(arc_task3.state(),ScheduleState::Queued);
        assert_eq!(arc_task4.state(),ScheduleState::Queued);

        let registered_task1 = state.active_task_registry.get(&Id(1)).unwrap();
        assert!(Arc::ptr_eq(registered_task1, &arc_task1));

        let registered_task2 = state.active_task_registry.get(&Id(2)).unwrap();
        assert!(Arc::ptr_eq(registered_task2, &arc_task2));

        let registered_task3 = state.active_task_registry.get(&Id(3)).unwrap();
        assert!(Arc::ptr_eq(registered_task3, &arc_task3));

        let registered_task4 = state.active_task_registry.get(&Id(4)).unwrap();
        assert!(Arc::ptr_eq(registered_task4, &arc_task4));

        let tasks = [&arc_task1,&arc_task2, &arc_task3, &arc_task4];
        
        for task in tasks{
            let iter = results.iter().flatten();
            let x = iter.filter(|&x|Arc::ptr_eq(&x, task)).count();
            assert_eq!(x,1);
        }
    }

    #[test]
    fn test_concurrent_schedule_and_pop_tasks(){
        let scheduler = Arc::new(Scheduler::new());
        let task1= create_task(1,&scheduler);   
        let arc_task1 = Arc::new(task1);

        let task2= create_task(2,&scheduler);   
        let arc_task2 = Arc::new(task2);

        let task3= create_task(3,&scheduler);   
        let arc_task3 = Arc::new(task3);

        let task4= create_task(4,&scheduler);   
        let arc_task4 = Arc::new(task4);

        let result =scheduler.register_task(arc_task1.clone());
        assert_eq!(result,Ok(()));

        let result =scheduler.register_task(arc_task2.clone());
        assert_eq!(result,Ok(()));

        let result =scheduler.register_task(arc_task3.clone());
        assert_eq!(result,Ok(()));

        let result =scheduler.register_task(arc_task4.clone());
        assert_eq!(result,Ok(()));

        let barrier = Arc::new(Barrier::new(8));

        let tasks = vec![arc_task1.clone(),arc_task2.clone(),arc_task3.clone(),arc_task4.clone()];

        let mut handles1 = vec![];
        let mut handles2 = vec![];

        for task in &tasks{
            let cloned_barrier = barrier.clone();
            let cloned_scheduler = scheduler.clone();
            let cloned_task=task.clone();
            let handle = thread::spawn(move||{
                cloned_barrier.wait();
                cloned_scheduler.schedule_task(cloned_task)
            });
            handles1.push(handle);
        }

        for _ in 0..tasks.len(){
            let cloned_barrier = barrier.clone();
            let cloned_scheduler = scheduler.clone();
            let handle = thread::spawn(move||{
                cloned_barrier.wait();
                cloned_scheduler.pop_task()
            });
            handles2.push(handle);
        }

        let mut results1=vec![];
        let mut results2=vec![];

        for h in handles1{
            results1.push(h.join().unwrap())
        }
        
        for h in handles2{
            results2.push(h.join().unwrap())
        }

        let c1 = results1.iter().filter(|&&x|x).count();
        assert_eq!(c1,4);

        let mut results3=vec![];
        while let Some(x) = scheduler.pop_task() {
            results3.push(x);
        }

        let state = scheduler.state.lock().unwrap();

        assert!(state.ready_queue.is_empty());
        assert_eq!(state.active_task_registry.len(),4);

        assert_eq!(arc_task1.state(),ScheduleState::Queued);
        assert_eq!(arc_task2.state(),ScheduleState::Queued);
        assert_eq!(arc_task3.state(),ScheduleState::Queued);
        assert_eq!(arc_task4.state(),ScheduleState::Queued);

        let registered_task1 = state.active_task_registry.get(&Id(1)).unwrap();
        assert!(Arc::ptr_eq(registered_task1, &arc_task1));

        let registered_task2 = state.active_task_registry.get(&Id(2)).unwrap();
        assert!(Arc::ptr_eq(registered_task2, &arc_task2));

        let registered_task3 = state.active_task_registry.get(&Id(3)).unwrap();
        assert!(Arc::ptr_eq(registered_task3, &arc_task3));

        let registered_task4 = state.active_task_registry.get(&Id(4)).unwrap();
        assert!(Arc::ptr_eq(registered_task4, &arc_task4));

        let tasks = [&arc_task1,&arc_task2, &arc_task3, &arc_task4];
        
        for task in tasks{
            let iter = results2.iter().flatten().chain(results3.iter());
            assert_eq!(iter.clone().count(),4);
            let x = iter.filter(|&x|Arc::ptr_eq(&x, task)).count();
            assert_eq!(x,1);
        }
    }
}