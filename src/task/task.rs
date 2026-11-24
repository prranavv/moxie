use std::ops::{Deref, DerefMut};
use std::sync::{Mutex, Weak};
use std::pin::Pin;
use std::task::{Context, Poll};

use crate::{scheduler::scheduler::Scheduler, task::{id::Id, scheduling_state::ScheduleState}};

type BoxFuture = Pin<Box<dyn Future<Output = ()> + Send + 'static>>;

pub struct Task{
    future: Mutex<Option<BoxFuture>>,
    id: Id,
    state: Mutex<ScheduleState>,
    scheduler: Weak<Scheduler>
}

impl Task {
    pub fn new<F>(
        f:F,
        id: Id,
        scheduler: Weak<Scheduler>
    )->Self 
    where 
        F: Future<Output = ()> + Send + 'static,
        {
        Self { future:Mutex::new(Some(Box::pin(f))), id, state: Mutex::new(ScheduleState::Waiting), scheduler }
    }

    pub fn id(&self)->Id{
        self.id
    }

    pub fn poll_future(&self,cx:&mut Context<'_>)->Poll<()>{
        let taken ={
            let mut lock = self.future.lock().unwrap();
            lock.take()
        };
        let mut future = taken.unwrap();
        let mut_fut = future.as_mut();
        match mut_fut.poll(cx){
            Poll::Ready(_)=>{
                Poll::Ready(())
            },
            Poll::Pending=>{
                {
                    let mut lock = self.future.lock().unwrap();
                    if lock.is_some(){
                        println!("funky biz");
                    }
                    lock.replace(future);
                }
                Poll::Pending
            }
        }
    }

    fn notify(&self)->bool{
        let mut state = self.state.lock().unwrap();
        let (next_state,enqueue)=match *state{
            ScheduleState::Waiting=>(ScheduleState::Queued,true),
            ScheduleState::Queued=>(ScheduleState::Queued,false),
            ScheduleState::BeingPolled=>(ScheduleState::Notified,false),
            ScheduleState::Notified=>(ScheduleState::Notified,false),
            ScheduleState::Completed=>(ScheduleState::Completed,false),
        };
        *state=next_state;
        enqueue
    }
}

#[cfg(test)]
mod tests{

    struct CounterFuture{
        shared_state:Arc<Mutex<Event>>
    }

    impl CounterFuture{
        fn new()->Self{
            let event = Event{counter:0,waker:None};
            let x = Arc::new(Mutex::new(event));
            Self { shared_state: x }
        }
    }

    #[derive(Debug)]
    struct Event{
        counter:u64,
        waker:Option<Waker>
    }

    impl Future for CounterFuture{
        type Output = ();

        fn poll(self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> std::task::Poll<Self::Output> {
            println!("Invoked poll");
            let mut shared_state= self.shared_state.lock().unwrap();
            if shared_state.counter==2{
                std::task::Poll::Ready(())
            }else{
                let waker =cx.waker().clone();
                shared_state.waker=Some(waker);  
                shared_state.counter+=1;
                println!("Before Returning Pending");          
                std::task::Poll::Pending
            }
        }
    }

    use std::{sync::{Arc, Mutex}, task::{Context, Poll, Waker}};

    use crate::{scheduler::scheduler::Scheduler, task::{id::Id, scheduling_state::ScheduleState, task::Task}, waker::waker::ThreadWaker};


    async fn foo(){
        println!("hi");
    }

    fn create_task(task_id:u64)->(Task,Arc<Scheduler>){
        let x =foo();
        let id = Id(task_id);
        let scheduler = Arc::new(Scheduler::new());
        let weak_scheduler=Arc::downgrade(&scheduler);
        let task =Task::new(x, id, weak_scheduler);
        (task,scheduler)
    }
    #[test]
    fn test_task_creation(){
        let (task,_scheduler) = create_task(1);   
        assert_eq!(task.id,Id(1));

        let future = task.future.lock().unwrap().is_some();
        assert!(future);

        let state = task.state.into_inner().unwrap();
        assert_eq!(state,ScheduleState::Waiting);
    }

    #[test]
    fn test_task_poll(){
        let (task,_scheduler) = create_task(1);   

        let rawwaker =  ThreadWaker::create_raw_waker();
        let waker = unsafe{ Waker::from_raw(rawwaker) };
        let mut cx = Context::from_waker(&waker);
        
        let result =task.poll_future(&mut cx);
        assert_eq!(result,Poll::Ready(()));

        let future =task.future.lock().unwrap().is_none();
        assert_eq!(future,true);
    }

    #[test]
    fn test_multiple_poll_attempts(){
        let counter_future = CounterFuture::new();
        let id = Id(1);
        let scheduler = Arc::new(Scheduler::new());
        let weak_scheduler=Arc::downgrade(&scheduler);
        let task = Task::new(counter_future, id, weak_scheduler);

        let rawwaker =  ThreadWaker::create_raw_waker();
        let waker = unsafe{ Waker::from_raw(rawwaker) };
        let mut cx = Context::from_waker(&waker);

        let result = task.poll_future(&mut cx);
        assert_eq!(result,Poll::Pending);
        let future =task.future.lock().unwrap().is_some();
        assert_eq!(future,true);
        let result = task.poll_future(&mut cx);
        assert_eq!(result,Poll::Pending);
        let future =task.future.lock().unwrap().is_some();
        assert_eq!(future,true);
        let result = task.poll_future(&mut cx);
        assert_eq!(result,Poll::Ready(()));
        let future =task.future.lock().unwrap().is_none();
        assert_eq!(future,true);
    }
}