use std::{
    future::poll_fn,
    sync::{
        Arc, Barrier, Mutex,
        atomic::{AtomicUsize, Ordering},
        mpsc,
    },
    task::{Poll, Waker},
    thread,
    time::Duration,
};

use moxie_runtime::Runtime;

#[test]
fn test_public_spawn_single_task() {
    let rt = Runtime::new(4);
    let counter = Arc::new(AtomicUsize::new(0));
    let clone_counter = counter.clone();
    rt.spawn(async move {
        clone_counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    })
    .unwrap();
    rt.shutdown().unwrap();
    assert_eq!(counter.load(std::sync::atomic::Ordering::Relaxed), 1);
}

#[test]
fn test_public_spawn_multiple_tasks() {
    let rt = Runtime::new(4);
    let counter = Arc::new(AtomicUsize::new(0));
    for _ in 0..100 {
        let clone_counter = counter.clone();
        rt.spawn(async move {
            clone_counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        })
        .unwrap();
    }
    rt.shutdown().unwrap();
    assert_eq!(counter.load(std::sync::atomic::Ordering::Relaxed), 100);
}

#[test]
fn test_public_spawn_concurrent() {
    let rt = Arc::new(Runtime::new(4));
    let counter = Arc::new(AtomicUsize::new(0));

    let barrier = Arc::new(Barrier::new(4));
    let mut handles = vec![];
    for _ in 0..4 {
        let clone_barrier = barrier.clone();
        let clone_counter = counter.clone();
        let val = rt.clone();
        let h = thread::spawn(move || {
            clone_barrier.wait();
            for _ in 0..100 {
                let x = clone_counter.clone();
                val.spawn(async move {
                    x.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                })
                .unwrap();
            }
        });
        handles.push(h);
    }

    for h in handles {
        h.join().unwrap();
    }

    let rt = Arc::try_unwrap(rt).ok().unwrap();
    rt.shutdown().unwrap();
    assert_eq!(counter.load(std::sync::atomic::Ordering::Relaxed), 400);
}

#[test]
fn test_public_spawn_self_waking_future() {
    let rt = Runtime::new(4);
    let mut counter = 0;
    let shared = Arc::new(AtomicUsize::new(0));
    let clone_shared = shared.clone();
    let future = poll_fn(move |cx| {
        counter += 1;
        if counter == 1 {
            cx.waker().wake_by_ref();
            return std::task::Poll::Pending;
        }
        clone_shared.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        std::task::Poll::Ready(())
    });
    rt.spawn(future).unwrap();

    rt.shutdown().unwrap();
    assert_eq!(shared.load(std::sync::atomic::Ordering::SeqCst), 1);
}

struct Event {
    ready: bool,
    waker: Option<Waker>,
}

#[test]
fn test_public_spawn_externally_woken_future() {
    let rt = Runtime::new(4);
    let counter = Arc::new(AtomicUsize::new(0));
    let clone_counter = counter.clone();
    let event = Event {
        ready: false,
        waker: None,
    };
    let event_arc = Arc::new(Mutex::new(event));
    let clone = event_arc.clone();

    let (tx, rx) = mpsc::channel();
    let future = poll_fn(move |cx| {
        let mut state = clone.lock().unwrap();
        if state.ready {
            clone_counter.fetch_add(1, Ordering::Relaxed);
            return Poll::Ready(());
        }
        state.ready = true;
        state.waker = Some(cx.waker().clone());
        tx.send(()).unwrap();
        drop(state);
        Poll::Pending
    });

    rt.spawn(future).unwrap();

    rx.recv_timeout(Duration::from_secs(5)).unwrap();
    let mut state = event_arc.lock().unwrap();
    let waker = state.waker.take().unwrap();
    waker.wake();
    drop(state);
    rt.shutdown().unwrap();

    assert_eq!(counter.load(std::sync::atomic::Ordering::SeqCst), 1);
}
