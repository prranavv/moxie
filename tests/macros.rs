use std::{panic::catch_unwind, sync::{Arc, atomic::{AtomicUsize, Ordering}}};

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