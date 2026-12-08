use std::{
    cell::RefCell,
    future::poll_fn,
    panic::{AssertUnwindSafe, catch_unwind},
    rc::Rc,
    str::FromStr,
    sync::{Arc, Mutex, mpsc},
    task::{Poll, Waker},
    thread,
    time::Duration,
};

use moxie_runtime::{Runtime, SpawnError, spawn};

#[test]
fn test_public_block_on_return_value() {
    let rt = Runtime::new(4);
    let r = rt.block_on(async { 42 });
    assert_eq!(r, 42);
    let r = rt.block_on(async { String::from_str("s").unwrap() });
    assert_eq!(r, String::from("s"));
    let r = rt.block_on(async { vec![1, 2] });
    assert_eq!(r, vec![1, 2]);

    rt.shutdown().unwrap()
}

#[test]
fn test_public_block_on_calling_thread() {
    let rt = Runtime::new(4);
    let thread_id = thread::current().id();
    let i = rt.block_on(async { thread::current().id() });
    assert_eq!(i, thread_id);

    rt.shutdown().unwrap()
}

#[test]
fn test_public_block_on_non_send_future() {
    let rt = Runtime::new(4);
    let counter = Rc::new(RefCell::new(0));
    let clone = counter.clone();

    rt.block_on(async move {
        clone.replace(42);
    });

    assert_eq!(*counter.borrow(), 42);
    rt.shutdown().unwrap()
}

#[test]
fn test_public_block_on_borrowed_future() {
    let rt = Runtime::new(4);
    let mut i = 0;
    rt.block_on(async {
        i = 42;
    });
    assert_eq!(i, 42);
    rt.shutdown().unwrap()
}

#[test]
fn test_public_block_on_self_waking_future() {
    let rt = Runtime::new(4);
    let mut counter = 0;

    let future = poll_fn(|cx| {
        counter += 1;
        if counter == 1 {
            cx.waker().wake_by_ref();
            return std::task::Poll::Pending;
        }
        std::task::Poll::Ready(42)
    });

    let x = rt.block_on(future);
    assert_eq!(x, 42);
    assert_eq!(counter, 2);

    rt.shutdown().unwrap();
}

struct Event {
    ready: bool,
    waker: Option<Waker>,
}

#[test]
fn test_public_block_on_externally_woken_future() {
    let rt = Runtime::new(4);
    let event = Event {
        ready: false,
        waker: None,
    };
    let event_arc = Arc::new(Mutex::new(event));
    let clone = event_arc.clone();
    let (tx, rx) = mpsc::channel();

    let h = thread::spawn(move || {
        rx.recv_timeout(Duration::from_secs(5)).unwrap();
        let mut state = event_arc.lock().unwrap();
        state.ready = true;
        let waker = state.waker.take().unwrap();
        drop(state);
        waker.wake();
    });

    let future = poll_fn(move |cx| {
        let mut state = clone.lock().unwrap();
        if state.ready {
            return Poll::Ready(42);
        }
        state.waker = Some(cx.waker().clone());
        tx.send(()).unwrap();
        drop(state);
        Poll::Pending
    });

    let r = rt.block_on(future);
    h.join().unwrap();
    assert_eq!(r, 42);
    rt.shutdown().unwrap();
}

#[test]
fn test_public_block_on_panic_recovery() {
    let rt = Runtime::new(4);
    let result = catch_unwind(AssertUnwindSafe(|| rt.block_on(async { panic!() })));
    assert!(result.is_err());

    let r = spawn(async {});
    assert_eq!(r, Err(SpawnError::NoRuntimeContext));

    let r = rt.block_on(async { 42 });
    assert_eq!(r, 42);

    rt.shutdown().unwrap();
}

#[test]
fn test_public_block_on_nested_rejected() {
    let rt = Runtime::new(4);
    let result = catch_unwind(AssertUnwindSafe(|| {
        rt.block_on(async { rt.block_on(async {}) })
    }));

    let error = result.unwrap_err();
    let e = error.downcast_ref::<&str>().copied();
    assert_eq!(
        e.unwrap(),
        "Cannot call block_on from within an active runtime execution"
    );

    let r = rt.block_on(async { 42 });
    assert_eq!(r, 42);

    rt.shutdown().unwrap();
}
