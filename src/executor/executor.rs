use std::{sync::Arc, task::Context};

use crate::{scheduler::scheduler::Scheduler, task::{poll::TaskPollResult, task::Task}, task_waker::TaskWaker};

pub(crate) struct Executor{
    scheduler: Arc<Scheduler>
}

impl Executor {
    pub(crate) fn new(scheduler: Arc<Scheduler>)->Self{
        Self { scheduler }
    }

    pub(crate) fn poll_task(&self,task: &Arc<Task>)->TaskPollResult{
        let waker = TaskWaker::create_waker(task);
        let mut cx = Context::from_waker(&waker);
        task.poll_future(&mut cx)
    }

    fn handle_poll_result(&self,task:Arc<Task>,result:TaskPollResult){
        match result {
            TaskPollResult::Completed=>{
                let r=self.scheduler.remove_completed_task(&task);
                assert!(r,"Executor invariant violated: completed task removal failed")
            },
            TaskPollResult::Rejected=>{
                panic!("Executor invariant violated: polling a retrieved task was rejected")
            },
            TaskPollResult::Requeue=>{
                let r=self.scheduler.requeue_task(task);
                assert!(r,"Executor invariant violated: task requeue failed")
            },
            TaskPollResult::Waiting=>{

            }
        }
    }

    pub(crate) fn run_once(&self)->bool{
        let opt_task = self.scheduler.pop_task();
        let task = match opt_task{
            Some(t)=>t,
            None=>return false
        };
        let result=self.poll_task(&task);
        self.handle_poll_result(task, result);
        true
    }
}

#[cfg(test)]
mod tests{
    use std::{future::{self, poll_fn}, sync::Arc, task::Poll};
    use crate::{executor::executor::Executor, scheduler::scheduler::Scheduler, task::{id::Id, poll::TaskPollResult, scheduling_state::ScheduleState, task::Task}, task_waker::TaskWaker};
    
    #[test]
    fn test_executor_creation(){
        let scheduler = Arc::new(Scheduler::new());
        assert_eq!(Arc::strong_count(&scheduler),1);

        let clone = scheduler.clone();
        let executor = Executor::new(clone);
        assert_eq!(Arc::strong_count(&scheduler),2);
        assert!(Arc::ptr_eq(&scheduler, &executor.scheduler));
        drop(executor);
        assert_eq!(Arc::strong_count(&scheduler),1);
    }

    #[test]
    fn test_executor_scheduler_ownership(){
        let scheduler = Arc::new(Scheduler::new());
        let weak = Arc::downgrade(&scheduler);

        let clone = scheduler.clone();
        let executor = Executor::new(clone);
        drop(scheduler);

        assert!(weak.upgrade().is_some());

        drop(executor);
        assert!(weak.upgrade().is_none());
    }

    #[test]
    fn test_executor_poll_task_completed(){
        let scheduler = Arc::new(Scheduler::new());
        let clone = scheduler.clone();
        let executor = Executor::new(clone);
        let future = future::ready(());

        let weak = Arc::downgrade(&scheduler);
        
        let task =Task::new(future, Id(1), weak.clone());
        let arc_task1 = Arc::new(task);

        let result =scheduler.register_task(arc_task1.clone());
        assert_eq!(result,Ok(()));

        let waker1 = TaskWaker::create_waker(&arc_task1);
        waker1.wake_by_ref();

        let t =  scheduler.pop_task().unwrap();
        assert!(Arc::ptr_eq(&t, &arc_task1));

        let x = executor.poll_task(&t);

        assert_eq!(x,TaskPollResult::Completed);
        assert_eq!(arc_task1.state(),ScheduleState::Completed);

        assert!(scheduler.pop_task().is_none());

        let x = scheduler.remove_completed_task(&arc_task1);
        assert!(x);
    }

    #[test]
    fn test_executor_poll_task_waiting(){
        let scheduler = Arc::new(Scheduler::new());
        let clone = scheduler.clone();
        let executor = Executor::new(clone);
        let future = future::pending();

        let weak = Arc::downgrade(&scheduler);
        
        let task =Task::new(future, Id(1), weak.clone());
        let arc_task1 = Arc::new(task);

        let result =scheduler.register_task(arc_task1.clone());
        assert_eq!(result,Ok(()));

        let waker1 = TaskWaker::create_waker(&arc_task1);
        waker1.wake_by_ref();

        let t =  scheduler.pop_task().unwrap();
        assert!(Arc::ptr_eq(&t, &arc_task1));

        let x = executor.poll_task(&t);

        assert_eq!(x,TaskPollResult::Waiting);
        assert_eq!(arc_task1.state(),ScheduleState::Waiting);

        assert!(scheduler.pop_task().is_none());

        let x = scheduler.remove_completed_task(&arc_task1);
        assert!(!x);

        assert!(scheduler.schedule_task(arc_task1.clone()));
        assert_eq!(arc_task1.state(), ScheduleState::Queued);

        let t = scheduler.pop_task().unwrap();
        assert!(Arc::ptr_eq(&t, &arc_task1));
        assert!(scheduler.pop_task().is_none());
    }

    #[test]
    fn test_executor_poll_task_requeue(){
        let mut poll_count=0;
        let future=poll_fn(move |cx|{
            if poll_count==1{
                return Poll::Ready(())
            }
            cx.waker().wake_by_ref();
            poll_count+=1;
            Poll::Pending
        });

        let scheduler = Arc::new(Scheduler::new());
        let clone = scheduler.clone();
        let executor = Executor::new(clone);

        let weak = Arc::downgrade(&scheduler);
        
        let task =Task::new(future, Id(1), weak.clone());
        let arc_task1 = Arc::new(task);

        let result =scheduler.register_task(arc_task1.clone());
        assert_eq!(result,Ok(()));

        let waker1 = TaskWaker::create_waker(&arc_task1);
        waker1.wake_by_ref();

        let t =  scheduler.pop_task().unwrap();
        assert!(Arc::ptr_eq(&t, &arc_task1));

        let x = executor.poll_task(&t);

        assert_eq!(x,TaskPollResult::Requeue);
        assert_eq!(arc_task1.state(),ScheduleState::Queued);

        assert!(scheduler.pop_task().is_none());
        let y=scheduler.requeue_task(arc_task1.clone());
        assert!(y);

        let t =  scheduler.pop_task().unwrap();
        assert!(Arc::ptr_eq(&t, &arc_task1));

        let x = executor.poll_task(&t);

        assert_eq!(x,TaskPollResult::Completed);
        assert_eq!(arc_task1.state(),ScheduleState::Completed);
        
        assert!(scheduler.pop_task().is_none());

        let x = scheduler.remove_completed_task(&arc_task1);
        assert!(x);
    }

    #[test]
    fn test_executor_poll_task_rejected(){
        let scheduler = Arc::new(Scheduler::new());
        let clone = scheduler.clone();
        let executor = Executor::new(clone);
        let future = future::ready(());

        let weak = Arc::downgrade(&scheduler);
        
        let task =Task::new(future, Id(1), weak.clone());
        let arc_task1 = Arc::new(task);

        let result =scheduler.register_task(arc_task1.clone());
        assert_eq!(result,Ok(()));

        let x = executor.poll_task(&arc_task1);

        assert_eq!(x,TaskPollResult::Rejected);
        assert_eq!(arc_task1.state(),ScheduleState::Waiting);
        
        assert!(scheduler.pop_task().is_none());

        let waker1 = TaskWaker::create_waker(&arc_task1);
        waker1.wake_by_ref();

        let t =  scheduler.pop_task().unwrap();
        assert!(Arc::ptr_eq(&t, &arc_task1));

        let x = executor.poll_task(&t);

        assert_eq!(x,TaskPollResult::Completed);
        assert_eq!(arc_task1.state(),ScheduleState::Completed);

        assert!(scheduler.pop_task().is_none());

        let x = scheduler.remove_completed_task(&arc_task1);
        assert!(x);
    }
    
    #[test]
    fn test_executor_handle_poll_result_completed(){
        let scheduler = Arc::new(Scheduler::new());
        let clone = scheduler.clone();
        let executor = Executor::new(clone);
        let future = future::ready(());

        let weak = Arc::downgrade(&scheduler);
        
        let task =Task::new(future, Id(1), weak.clone());
        let arc_task1 = Arc::new(task);
        let weak_task = Arc::downgrade(&arc_task1);

        let result =scheduler.register_task(arc_task1.clone());
        assert_eq!(result,Ok(()));

        let waker1 = TaskWaker::create_waker(&arc_task1);
        waker1.wake_by_ref();

        let t =  scheduler.pop_task().unwrap();
        assert!(Arc::ptr_eq(&t, &arc_task1));

        let x = executor.poll_task(&t);

        assert_eq!(x,TaskPollResult::Completed);
        assert_eq!(arc_task1.state(),ScheduleState::Completed);

        drop(arc_task1);

        executor.handle_poll_result(t, x);

        assert!(weak_task.upgrade().is_none());
        assert!(scheduler.pop_task().is_none());
    }

    #[test]
    fn test_executor_handle_poll_result_waiting(){
        let scheduler = Arc::new(Scheduler::new());
        let clone = scheduler.clone();
        let executor = Executor::new(clone);
        let future = future::pending();

        let weak = Arc::downgrade(&scheduler);
        
        let task =Task::new(future, Id(1), weak.clone());
        let arc_task1 = Arc::new(task);
        let weak_task = Arc::downgrade(&arc_task1);

        let result =scheduler.register_task(arc_task1.clone());
        assert_eq!(result,Ok(()));

        let waker1 = TaskWaker::create_waker(&arc_task1);
        waker1.wake_by_ref();

        let t =  scheduler.pop_task().unwrap();
        assert!(Arc::ptr_eq(&t, &arc_task1));

        let x = executor.poll_task(&t);

        assert_eq!(x,TaskPollResult::Waiting);
        assert_eq!(arc_task1.state(),ScheduleState::Waiting);

        drop(arc_task1);
        assert_eq!(Arc::strong_count(&t),2);

        executor.handle_poll_result(t, x);
        assert_eq!(weak_task.strong_count(), 1);

        assert!(scheduler.pop_task().is_none());
    
        let t = weak_task.upgrade().unwrap();
        assert_eq!(t.state(),ScheduleState::Waiting);
    }

    #[test]
    fn test_executor_handle_poll_result_requeue(){
        let mut poll_count=0;
        let future=poll_fn(move |cx|{
            if poll_count==1{
                return Poll::Ready(())
            }
            cx.waker().wake_by_ref();
            poll_count+=1;
            Poll::Pending
        });

        let scheduler = Arc::new(Scheduler::new());
        let clone = scheduler.clone();
        let executor = Executor::new(clone);

        let weak = Arc::downgrade(&scheduler);
        
        let task =Task::new(future, Id(1), weak.clone());
        let arc_task1 = Arc::new(task);
        let weak_task = Arc::downgrade(&arc_task1);

        let result =scheduler.register_task(arc_task1.clone());
        assert_eq!(result,Ok(()));

        let waker1 = TaskWaker::create_waker(&arc_task1);
        waker1.wake_by_ref();

        let t =  scheduler.pop_task().unwrap();
        assert!(Arc::ptr_eq(&t, &arc_task1));

        let x = executor.poll_task(&t);

        assert_eq!(x,TaskPollResult::Requeue);
        assert_eq!(arc_task1.state(),ScheduleState::Queued);

        assert!(scheduler.pop_task().is_none());

        drop(arc_task1);
        assert_eq!(Arc::strong_count(&t), 2);

        executor.handle_poll_result(t, x);
        assert_eq!(weak_task.strong_count(),2);

        let upgrade = weak_task.upgrade().unwrap();
        let t =  scheduler.pop_task().unwrap();
        assert!(Arc::ptr_eq(&t, &upgrade));
        drop(upgrade);

        let x = executor.poll_task(&t);

        assert_eq!(x,TaskPollResult::Completed);
        assert_eq!(t.state(),ScheduleState::Completed);

        executor.handle_poll_result(t, x);

        assert!(scheduler.pop_task().is_none());
        assert!(weak_task.upgrade().is_none());
    }

    #[test]
    #[should_panic(expected = "Executor invariant violated: polling a retrieved task was rejected")]
    fn test_executor_handle_poll_result_rejected(){
        let scheduler = Arc::new(Scheduler::new());
        let clone = scheduler.clone();
        let executor = Executor::new(clone);
        let future = future::ready(());

        let weak = Arc::downgrade(&scheduler);
        
        let task =Task::new(future, Id(1), weak.clone());
        let arc_task1 = Arc::new(task);

        let result =scheduler.register_task(arc_task1.clone());
        assert_eq!(result,Ok(()));

        let x = executor.poll_task(&arc_task1);

        assert_eq!(x,TaskPollResult::Rejected);
        assert_eq!(arc_task1.state(),ScheduleState::Waiting);

        assert!(scheduler.pop_task().is_none());

        executor.handle_poll_result(arc_task1, x);
    }
}