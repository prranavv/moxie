use std::{
    future::poll_fn,
    panic::{AssertUnwindSafe, catch_unwind},
    sync::{
        Arc, Barrier, Mutex,
        atomic::{AtomicUsize, Ordering},
        mpsc,
    },
    task::{Poll, Waker},
    thread,
    time::{Duration, Instant},
};

use moxie_runtime::{Runtime, SpawnError};

#[test]
fn test_public_shutdown_idle_runtime() {
    let rt = Runtime::new(4);
    rt.shutdown().unwrap();
}

#[test]
fn test_public_shutdown_drains_tasks() {
    let rt = Runtime::new(4);
    let counter = Arc::new(AtomicUsize::new(0));
    let handle = rt.handle();

    let barrier = Arc::new(Barrier::new(2));
    let clone_barrier = barrier.clone();
    let clone_counter = counter.clone();
    rt.spawn(async move {
        clone_barrier.wait();
        clone_counter.fetch_add(1, Ordering::Relaxed);
    })
    .unwrap();
    let external = thread::spawn(move || {
        rt.shutdown().unwrap();
    });

    let start = Instant::now();

    let shutdown_detected = loop {
        match handle.spawn(async {}) {
            Err(SpawnError::RuntimeNotRunning) => break true,
            Err(_) => break false,
            Ok(()) => {}
        }

        if start.elapsed() >= Duration::from_secs(5) {
            break false;
        }

        thread::yield_now();
    };

    barrier.wait();
    external.join().unwrap();

    assert!(shutdown_detected);
    assert_eq!(counter.load(Ordering::Relaxed), 1);
}

struct Event {
    ready: bool,
    waker: Option<Waker>,
}

#[test]
fn test_public_shutdown_pending_future() {
    let rt = Runtime::new(4);
    let counter = Arc::new(AtomicUsize::new(0));
    let clone_counter = counter.clone();
    let event = Event {
        ready: false,
        waker: None,
    };
    let event_arc = Arc::new(Mutex::new(event));
    let clone = event_arc.clone();

    let handle = rt.handle();

    let (tx, rx) = mpsc::channel();
    let future = poll_fn(move |cx| {
        let mut state = clone.lock().unwrap();
        if state.ready {
            clone_counter.fetch_add(1, Ordering::Relaxed);
            return Poll::Ready(());
        }
        state.waker = Some(cx.waker().clone());
        tx.send(()).unwrap();
        drop(state);
        Poll::Pending
    });
    handle.spawn(future).unwrap();
    rx.recv_timeout(Duration::from_secs(5)).unwrap();

    let external = thread::spawn(move || {
        rt.shutdown().unwrap();
    });
    let start = Instant::now();

    let shutdown_detected = loop {
        match handle.spawn(async {}) {
            Err(SpawnError::RuntimeNotRunning) => break true,
            Err(_) => break false,
            Ok(()) => {}
        }

        if start.elapsed() >= Duration::from_secs(5) {
            break false;
        }

        thread::yield_now();
    };

    let mut state = event_arc.lock().unwrap();
    state.ready = true;
    let waker = state.waker.take().unwrap();
    waker.wake();
    drop(state);

    external.join().unwrap();

    assert!(shutdown_detected);
    assert_eq!(counter.load(Ordering::Relaxed), 1);
}

#[test]
fn test_public_drop_drains_tasks() {
    let rt = Runtime::new(4);
    let (tx, rx) = mpsc::channel();
    for _ in 0..100 {
        let clone_tx = tx.clone();
        rt.spawn(async move {
            clone_tx.send(()).unwrap();
        })
        .unwrap();
    }
    drop(tx);

    drop(rt);

    for _ in 0..100 {
        rx.recv_timeout(Duration::from_secs(5)).unwrap();
    }

    assert!(rx.recv_timeout(Duration::from_secs(5)).is_err())
}

#[test]
fn test_public_drop_does_not_wait() {
    let rt = Runtime::new(4);
    let (tx, rx) = mpsc::channel();
    let (tx2, rx2) = mpsc::channel();
    let (tx3, rx3) = mpsc::channel();
    let (tx4, rx4) = mpsc::channel();

    rt.spawn(async move {
        tx.send(()).unwrap();
        rx2.recv().unwrap();
        tx4.send(()).unwrap();
    })
    .unwrap();

    rx.recv_timeout(Duration::from_secs(5)).unwrap();
    let external = thread::spawn(move || {
        drop(rt);
        tx3.send(true).unwrap();
    });

    let x = rx3.recv_timeout(Duration::from_secs(5));
    tx2.send(()).unwrap();

    external.join().unwrap();

    rx4.recv_timeout(Duration::from_secs(5)).unwrap();
    assert_eq!(x, Ok(true))
}

#[test]
fn test_public_concurrent_spawn_shutdown() {
    let rt = Runtime::new(4);
    let handle = rt.handle();

    let counter = Arc::new(AtomicUsize::new(0));
    let clone_counter = counter.clone();
    let barrier = Arc::new(Barrier::new(2));
    let barrier1 = barrier.clone();
    let external = thread::spawn(move || {
        barrier1.wait();
        let mut success = 0;
        let mut reject = 0;
        for _ in 0..100 {
            let clone_counter1 = clone_counter.clone();
            let r = handle.spawn(async move {
                clone_counter1.fetch_add(1, Ordering::Relaxed);
            });
            match r {
                Ok(_x) => success += 1,
                Err(_e) => reject += 1,
            }
        }
        (success, reject)
    });

    let t2 = thread::spawn(move || {
        barrier.wait();
        rt.shutdown().unwrap();
    });

    let (success, reject) = external.join().unwrap();
    t2.join().unwrap();

    assert_eq!(success + reject, 100);
    assert_eq!(success, counter.load(Ordering::Relaxed))
}

#[test]
fn test_public_shutdown_inside_runtime_rejected() {
    let rt1 = Arc::new(Runtime::new(4));
    let rt2 = Runtime::new(4);
    let rt1_c = rt1.clone();
    let result = catch_unwind(AssertUnwindSafe(move || {
        rt1.block_on(async move {
            rt2.shutdown().unwrap();
        });
    }));

    let error = result.unwrap_err();
    let e = error.downcast_ref::<&str>().copied().unwrap();
    assert_eq!(
        e,
        "Cannot call shutdown from within an active runtime execution"
    );

    rt1_c.block_on(async { 42 });
    let r = Arc::try_unwrap(rt1_c).ok().unwrap();
    r.shutdown().unwrap()
}
