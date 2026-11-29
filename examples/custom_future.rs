// use std::{ sync::{Arc, Mutex}, task::Waker, thread::{sleep}, time::Duration};
// use moxie::runtime::runtime::Runtime;
// // use moxie::Runtime;
fn main(){
    
}
// fn main(){
//     let rt =Runtime::new();
//     let timer_future1 = TimerFuture::new();
//     let shared_state1 = Arc::clone(&timer_future1.shared_state);

//     let timer_future2 = TimerFuture::new();
//     let shared_state2 = Arc::clone(&timer_future2.shared_state);

//     std::thread::spawn(move || {
//         sleep(Duration::new(6, 0));
//         let waker ={
//             let mut state = shared_state1.lock().unwrap();
//             state.ready=true;
//             state.waker.take()
//         };
//         if let Some(waker) = waker{
//             waker.wake();
//         }
//     });

//     std::thread::spawn(move || {
//         sleep(Duration::new(3, 0));
//         let waker ={
//             let mut state = shared_state2.lock().unwrap();
//             state.ready=true;
//             state.waker.take()
//         };
//         if let Some(waker) = waker{
//             waker.wake();
//         }
//     });
//     rt.block_on(foo(timer_future1,timer_future2));
// }

// struct TimerFuture{
//     shared_state:Arc<Mutex<Event>>
// }

// impl TimerFuture{
//     fn new()->Self{
//         let event = Event{ready:false,waker:None};
//         let x = Arc::new(Mutex::new(event));
//         Self { shared_state: x }
//     }
// }

// #[derive(Debug)]
// struct Event{
//     ready:bool,
//     waker:Option<Waker>
// }

// impl Future for TimerFuture{
//     type Output = ();

//     fn poll(self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> std::task::Poll<Self::Output> {
//         println!("Invoked poll");
//         let mut shared_state= self.shared_state.lock().unwrap();
//         if shared_state.ready{
//             std::task::Poll::Ready(())
//         }else{
//             let waker =cx.waker().clone();
//             shared_state.waker=Some(waker);  
//             println!("Before Returning Pending");          
//             std::task::Poll::Pending
//         }
//     }
// }

// async fn foo(tf:TimerFuture,tf2:TimerFuture){
//     println!("Starting");
//     tf.await;
//     println!("Resumed");
//     tf2.await;
//     println!("TF2 done")
