use std::{sync::Arc, task::{Wake, Waker}};

use crate::{scheduler::schedule_handle::ScheduleHandle, task::task::Task};

pub(crate) struct TaskWaker{
    schedule_handle: ScheduleHandle
}

impl TaskWaker {
    pub(crate) fn new(task:&Arc<Task>)->Self{
        let schedule_handle = ScheduleHandle::new(task);
        Self { schedule_handle }
    }

    pub(crate) fn create_waker(task:&Arc<Task>)->Waker{
        let task_waker = TaskWaker::new(task);
        let arc_task_waker = Arc::new(task_waker);
        let waker = Waker::from(arc_task_waker);
        waker
    }
}

impl Wake for TaskWaker{
    fn wake(self: Arc<Self>) {
        self.schedule_handle.schedule();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.schedule_handle.schedule();
    }
}

#[cfg(test)]
mod tests{
    use std::{future::poll_fn, sync::{Arc, Mutex}, task::{Context, Poll, Waker}};
    use crate::{scheduler::scheduler::Scheduler, task::{id::Id, poll::TaskPollResult, scheduling_state::ScheduleState, task::Task}, waker::task_waker::TaskWaker};


    async fn foo(){}

    fn create_task(task_id:u64,scheduler: &Arc<Scheduler>)->Task{
        let x =foo();
        let id = Id(task_id);
        let weak_scheduler=Arc::downgrade(scheduler);
        let task =Task::new(x, id, weak_scheduler);
        task
    }

    #[test]
    fn test_task_waker_ownership(){
        let scheduler = Arc::new(Scheduler::new());
        let task = create_task(1,&scheduler);
        let arc_task =Arc::new(task);
        assert_eq!(arc_task.state(),ScheduleState::Waiting); 

        assert_eq!(Arc::strong_count(&arc_task),1);
        assert_eq!(Arc::weak_count(&arc_task),0);

        let waker = TaskWaker::create_waker(&arc_task);
        assert_eq!(Arc::strong_count(&arc_task),1);
        assert_eq!(Arc::weak_count(&arc_task),1);
        
        let clone= waker.clone();
        assert_eq!(Arc::strong_count(&arc_task),1);
        assert_eq!(Arc::weak_count(&arc_task),1);

        drop(waker);
        assert_eq!(Arc::strong_count(&arc_task),1);
        assert_eq!(Arc::weak_count(&arc_task),1);
        drop(clone);

        assert_eq!(Arc::strong_count(&arc_task),1);
        assert_eq!(Arc::weak_count(&arc_task),0);
        assert_eq!(arc_task.state(),ScheduleState::Waiting); 

        assert!(scheduler.pop_task().is_none())
    }

    #[test]
    fn test_task_waker_wake(){
        let scheduler = Arc::new(Scheduler::new());
        let task = create_task(1,&scheduler);
        let arc_task =Arc::new(task);
        assert_eq!(arc_task.state(),ScheduleState::Waiting); 

        let result =scheduler.register_task(arc_task.clone());
        assert_eq!(result,Ok(()));

        assert_eq!(arc_task.state(),ScheduleState::Waiting); 
        assert_eq!(Arc::strong_count(&arc_task),2);
        assert_eq!(Arc::weak_count(&arc_task),0);

        let waker = TaskWaker::create_waker(&arc_task);
        assert_eq!(Arc::strong_count(&arc_task), 2);
        assert_eq!(Arc::weak_count(&arc_task), 1);
        waker.wake();

        assert_eq!(arc_task.state(),ScheduleState::Queued); 
        assert_eq!(Arc::strong_count(&arc_task),3);
        assert_eq!(Arc::weak_count(&arc_task),0);

        let t = scheduler.pop_task().unwrap();
        assert!(Arc::ptr_eq(&t, &arc_task));
        assert!(scheduler.pop_task().is_none())
    }

    #[test]
    fn test_task_waker_wake_by_ref(){
        let scheduler = Arc::new(Scheduler::new());
        let task = create_task(1,&scheduler);
        let arc_task =Arc::new(task);
        assert_eq!(arc_task.state(),ScheduleState::Waiting); 

        let result =scheduler.register_task(arc_task.clone());
        assert_eq!(result,Ok(()));

        let waker = TaskWaker::create_waker(&arc_task);
        assert_eq!(Arc::strong_count(&arc_task), 2);
        assert_eq!(Arc::weak_count(&arc_task), 1);
        waker.wake_by_ref();

        assert_eq!(arc_task.state(),ScheduleState::Queued); 
        assert_eq!(Arc::strong_count(&arc_task),3);
        assert_eq!(Arc::weak_count(&arc_task),1);

        drop(waker);

        assert_eq!(arc_task.state(),ScheduleState::Queued); 
        assert_eq!(Arc::strong_count(&arc_task),3);
        assert_eq!(Arc::weak_count(&arc_task),0);

        let t = scheduler.pop_task().unwrap();
        assert!(Arc::ptr_eq(&t, &arc_task));
        assert!(scheduler.pop_task().is_none())
    }

    #[test]
    fn test_task_waker_repeated_waking(){
        let scheduler = Arc::new(Scheduler::new());
        let task = create_task(1,&scheduler);
        let arc_task =Arc::new(task);
        assert_eq!(arc_task.state(),ScheduleState::Waiting); 

        let result =scheduler.register_task(arc_task.clone());
        assert_eq!(result,Ok(()));

        let waker = TaskWaker::create_waker(&arc_task);
        assert_eq!(Arc::strong_count(&arc_task), 2);
        assert_eq!(Arc::weak_count(&arc_task), 1);
        
        waker.wake_by_ref();
        waker.wake_by_ref();
        waker.wake_by_ref();

        assert_eq!(arc_task.state(),ScheduleState::Queued); 
        assert_eq!(Arc::strong_count(&arc_task),3);
        assert_eq!(Arc::weak_count(&arc_task),1);

        drop(waker);

        assert_eq!(arc_task.state(),ScheduleState::Queued); 
        assert_eq!(Arc::strong_count(&arc_task),3);
        assert_eq!(Arc::weak_count(&arc_task),0);

        let t = scheduler.pop_task().unwrap();
        assert!(Arc::ptr_eq(&t, &arc_task));
        assert!(scheduler.pop_task().is_none())
    }

    #[test]
    fn test_task_waker_stale(){
        let scheduler = Arc::new(Scheduler::new());
        let task = create_task(1,&scheduler);
        let arc_task =Arc::new(task);
        assert_eq!(arc_task.state(),ScheduleState::Waiting); 

        let waker = TaskWaker::create_waker(&arc_task);
        assert_eq!(Arc::strong_count(&arc_task), 1);
        assert_eq!(Arc::weak_count(&arc_task), 1);

        let weak_task = Arc::downgrade(&arc_task);
        drop(arc_task);
        assert!(weak_task.upgrade().is_none());

        waker.wake_by_ref();
        waker.wake_by_ref();

        waker.wake();

        assert!(scheduler.pop_task().is_none())
    }

    #[test]
    fn test_task_waker_self_waking_future(){
        let mut poll_count=0;
        let result=poll_fn(move |cx|{
            if poll_count==1{
                return Poll::Ready(())
            }
            cx.waker().wake_by_ref();
            poll_count+=1;
            Poll::Pending
        });

        let scheduler = Arc::new(Scheduler::new());
        let weak = Arc::downgrade(&scheduler);
        
        let task =Task::new(result, Id(1), weak.clone());
        let arc_task1 = Arc::new(task);
    
        let result =scheduler.register_task(arc_task1.clone());
        assert_eq!(result,Ok(()));

        let waker = TaskWaker::create_waker(&arc_task1);
        waker.wake_by_ref();

        let t = scheduler.pop_task().unwrap();
        assert!(Arc::ptr_eq(&t, &arc_task1));

        let mut cx = Context::from_waker(&waker);
        let r=arc_task1.poll_future(&mut cx);
        assert_eq!(r,TaskPollResult::Requeue);
        assert_eq!(arc_task1.state(),ScheduleState::Queued);

        assert!(scheduler.pop_task().is_none());

        let x = scheduler.requeue_task(arc_task1.clone());
        assert!(x);
        let t = scheduler.pop_task().unwrap();
        assert!(Arc::ptr_eq(&t, &arc_task1));

        let r2=arc_task1.poll_future(&mut cx);
        assert_eq!(r2,TaskPollResult::Completed);
        assert_eq!(arc_task1.state(),ScheduleState::Completed);
        assert!(scheduler.remove_completed_task(&arc_task1));
        assert!(scheduler.pop_task().is_none());
    }


    struct Event {
        ready: bool,
        waker: Option<Waker>,
    }

    #[test]
    fn test_task_waker_externally_woken_future(){
        let event = Event{ready:false,waker:None};
        let shared = Arc::new(Mutex::new(event));
        let shared1 = shared.clone();
        let result=poll_fn(move |cx|{
            let mut state =  shared1.lock().unwrap();
            if state.ready{
                return Poll::Ready(())
            }
            state.waker=Some(cx.waker().clone());
            Poll::Pending
        });

         let scheduler = Arc::new(Scheduler::new());
        let weak = Arc::downgrade(&scheduler);
        
        let task =Task::new(result, Id(1), weak.clone());
        let arc_task1 = Arc::new(task);
    
        let result =scheduler.register_task(arc_task1.clone());
        assert_eq!(result,Ok(()));

        let waker = TaskWaker::create_waker(&arc_task1);

        waker.wake_by_ref();
   
        let t = scheduler.pop_task().unwrap();
        assert!(Arc::ptr_eq(&t, &arc_task1));

        let mut cx = Context::from_waker(&waker);
        let r=t.poll_future(&mut cx);

        assert_eq!(r,TaskPollResult::Waiting);
        assert_eq!(arc_task1.state(),ScheduleState::Waiting);

        let mut state =shared.lock().unwrap();
        state.ready=true;
        let w=state.waker.take().unwrap();

        drop(state);

        w.wake();

        let t = scheduler.pop_task().unwrap();
        assert!(Arc::ptr_eq(&t, &arc_task1));

        let mut cx = Context::from_waker(&waker);
        let r=t.poll_future(&mut cx);

        assert_eq!(r,TaskPollResult::Completed);
        assert_eq!(arc_task1.state(),ScheduleState::Completed);

        assert!(scheduler.remove_completed_task(&arc_task1));
        assert!(scheduler.pop_task().is_none());
    }
}