use std::{cell::RefCell, future::poll_fn, os::linux::raw::stat, panic::catch_unwind, rc::Rc, sync::{Arc, Mutex, atomic::{AtomicBool, AtomicUsize, Ordering}, mpsc}, task::Waker, thread};

use moxie::spawn;

#[test]
fn test_main_macro_async_execution(){
    hope()
}

async fn helper() -> usize {
    42
}

#[moxie::main]
async fn hope(){
    let x= helper().await;
    assert_eq!(x,42)
}

#[test]
fn test_main_macro_return_value(){
    let x =new();
    assert_eq!(x,42)
}

#[moxie::main]
async fn new()->usize{
    let x =helper().await;
    x
}

#[test]
fn test_main_macro_result_return_value(){
    let x=new2(true);
    assert_eq!(x,Ok(42));

    let x= new2(false);
    assert_eq!(x, Err("Failed"))
}

async fn t3(b:bool)->Result<usize,&'static str>{
    if b{
        return Ok(42)
    }
    Err("Failed")
}

#[moxie::main]
async fn new2(b:bool)->Result<usize,&'static str>{
    let x =t3(b).await?;
    Ok(x)
}

#[test]
fn test_main_macro_early_return(){
    let x =new3(true);
    assert_eq!(x,42);

    let x = new3(false);
    assert_eq!(x,100);
}

#[moxie::main]
async fn new3(b:bool)->usize{
    if b{
        return 42
    }
    100
}

#[test]
fn test_main_macro_drains_spawned_tasks(){
    let counter = Arc::new(AtomicUsize::new(0));
    new4(counter.clone());
    assert_eq!(counter.load(Ordering::Relaxed),100)
}

#[moxie::main]
async fn new4(couter: Arc<AtomicUsize>){
    for _ in 0..100{
        let c = couter.clone();
        spawn(async move{c.fetch_add(1, Ordering::Relaxed);}).unwrap();
    }
}

#[test]
fn test_main_macro_panic_recovery(){
    let result = catch_unwind(|| {
        new5();
    });
    assert!(result.is_err());

    let error = result.unwrap_err();
    let message = error.downcast_ref::<&str>().copied().unwrap();
    assert_eq!(message, "panic");

    assert_eq!(spawn(async{}),Err(moxie::SpawnError::NoRuntimeContext));  
    assert_eq!(new(),42)
}

#[moxie::main]
async fn new5(){
    panic!("panic");
}

#[test]
fn test_main_macro_shutdown_after_early_return(){
    let counter = Arc::new(AtomicUsize::new(0));
    let x= new6(counter.clone());
    assert_eq!(x,42);
    assert_eq!(counter.load(Ordering::Relaxed),100)
}

#[moxie::main]
async fn new6(counter: Arc<AtomicUsize>)->usize{
    for _ in 0..100{
        let c = counter.clone();
        spawn(async move{c.fetch_add(1, Ordering::Relaxed);}).unwrap();
    }
    return 42
}

#[test]
fn test_main_macro_shutdown_after_error_propagation(){
    let counter = Arc::new(AtomicUsize::new(0));
    let x = new7(counter.clone());
    assert_eq!(x,Err("Failed"));
    assert_eq!(counter.load(Ordering::Relaxed),100)
}

#[moxie::main]
async fn new7(counter: Arc<AtomicUsize>)->Result<usize,&'static str>{
    for _ in 0..100{
        let c = counter.clone();
        spawn(async move{c.fetch_add(1, Ordering::Relaxed);}).unwrap();
    }
    let x=t3(false).await?;
    Ok(x)
}

#[test]
fn test_main_macro_identifier_collision(){
    let x = new8(32);
    assert_eq!(x,42)
}

#[moxie::main]
async fn new8(rt:usize)->usize{
    rt+10
}

struct DropProbe{
    dropped_in_runtime:Arc<AtomicBool>
}

impl Drop for DropProbe{
    fn drop(&mut self) {
        let x=spawn(async {});
        match x{
            Ok(())=>self.dropped_in_runtime.store(true, Ordering::Relaxed),
            Err(_e)=>self.dropped_in_runtime.store(false, Ordering::Relaxed),
        }
    }
}

#[moxie::main]
async fn new9(d: DropProbe){
    std::hint::black_box(&d);
}


#[test]
fn test_main_macro_argument_drop_context(){
    let b = Arc::new(AtomicBool::new(false));

    let probe = DropProbe {
        dropped_in_runtime: b.clone(),
    };

    new9(probe);

    assert!(b.load(Ordering::Relaxed));

}   

#[moxie::main]
async fn new10(_probe: DropProbe) {
    // Empty function body
}

#[test]
fn test_main_macro_unused_argument_drop_context(){
    let b = Arc::new(AtomicBool::new(false));

    let probe = DropProbe {
        dropped_in_runtime: b.clone(),
    };

    new10(probe);

    assert!(b.load(Ordering::Relaxed));
}

#[test]
fn test_main_macro_self_waking_future(){
    let r =new11();
    assert_eq!(r,42)
}

#[moxie::main]
async fn new11()->usize{
    let counter=Arc::new(AtomicUsize::new(0));
    let future = poll_fn(move|cx|{
        if counter.load(Ordering::Relaxed)==1{
            return std::task::Poll::Ready(42)
        }
        counter.fetch_add(1, Ordering::Relaxed);
        cx.waker().wake_by_ref();
        std::task::Poll::Pending
    });

    future.await
}

struct ExternalEvent {
    ready: bool,
    waker: Option<Waker>,
}

#[test]
fn test_main_macro_external_wake(){
    let x =new12();
    assert_eq!(x,42)    
}

#[moxie::main]
async fn new12()->usize{
    let event = ExternalEvent{ready:false, waker:None};
    let state = Arc::new(Mutex::new(event));
    let clone=state.clone();

    let (tx,rx) = mpsc::channel();
    let future = poll_fn(move|cx|{
        let mut s = clone.lock().unwrap();
        if s.ready{
            return std::task::Poll::Ready(42)
        }
        s.waker=Some(cx.waker().clone());
        drop(s);
        tx.send(()).unwrap();
        std::task::Poll::Pending
    });

    let clone = state.clone();
    let t=thread::spawn(move ||{
        rx.recv().unwrap();
        let mut s =clone.lock().unwrap();
        s.ready=true;
        let waker = s.waker.take().unwrap();
        waker.wake();
        drop(s);
    });

    let x=future.await;
    t.join().unwrap();
    x
}

#[test]
fn test_main_macro_non_send_future(){
    let x = new13();
    assert_eq!(x,42)
}

#[moxie::main]
async fn new13()->usize{
    let n = Rc::new(RefCell::new(32_usize));
    let counter=Arc::new(AtomicUsize::new(0));
    let future = poll_fn(move|cx|{
        if counter.load(Ordering::Relaxed)==1{
            return std::task::Poll::Ready(())
        }
        counter.fetch_add(1, Ordering::Relaxed);
        cx.waker().wake_by_ref();
        std::task::Poll::Pending
    });
    future.await;
    *n.borrow_mut()+=10;
    let v = n.borrow();
    *v
}

#[test]
fn test_main_macro_borrowed_return_value(){
    let s = String::from("Moxie");
    let x = new14(&s);
    assert_eq!(x,"Moxie");
    assert!(std::ptr::eq(x, &*s));
}

#[moxie::main]
async fn new14<'a>(value: &'a str) -> &'a str {
    let counter=Arc::new(AtomicUsize::new(0));
    let future = poll_fn(move|cx|{
        if counter.load(Ordering::Relaxed)==1{
            return std::task::Poll::Ready(42)
        }
        counter.fetch_add(1, Ordering::Relaxed);
        cx.waker().wake_by_ref();
        std::task::Poll::Pending
    });
    future.await;
    value
}