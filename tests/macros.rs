use std::{
    cell::RefCell,
    collections::HashSet,
    future::poll_fn,
    panic::catch_unwind,
    rc::Rc,
    sync::{
        Arc, Barrier, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
        mpsc,
    },
    task::Waker,
    thread::{self, ThreadId},
    time::Duration,
};

use moxie_runtime::spawn;

#[test]
fn test_main_macro_async_execution() {
    hope()
}

async fn helper() -> usize {
    42
}

#[moxie_runtime::main]
async fn hope() {
    let x = helper().await;
    assert_eq!(x, 42)
}

#[test]
fn test_main_macro_return_value() {
    let x = new();
    assert_eq!(x, 42)
}

#[moxie_runtime::main]
async fn new() -> usize {
    helper().await
}

#[test]
fn test_main_macro_result_return_value() {
    let x = new2(true);
    assert_eq!(x, Ok(42));

    let x = new2(false);
    assert_eq!(x, Err("Failed"))
}

async fn t3(b: bool) -> Result<usize, &'static str> {
    if b {
        return Ok(42);
    }
    Err("Failed")
}

#[moxie_runtime::main]
async fn new2(b: bool) -> Result<usize, &'static str> {
    let x = t3(b).await?;
    Ok(x)
}

#[test]
fn test_main_macro_early_return() {
    let x = new3(true);
    assert_eq!(x, 42);

    let x = new3(false);
    assert_eq!(x, 100);
}

#[moxie_runtime::main]
async fn new3(b: bool) -> usize {
    if b {
        return 42;
    }
    100
}

#[test]
fn test_main_macro_drains_spawned_tasks() {
    let counter = Arc::new(AtomicUsize::new(0));
    new4(counter.clone());
    assert_eq!(counter.load(Ordering::Relaxed), 100)
}

#[moxie_runtime::main]
async fn new4(couter: Arc<AtomicUsize>) {
    for _ in 0..100 {
        let c = couter.clone();
        spawn(async move {
            c.fetch_add(1, Ordering::Relaxed);
        })
        .unwrap();
    }
}

#[test]
fn test_main_macro_panic_recovery() {
    let result = catch_unwind(|| {
        new5();
    });
    assert!(result.is_err());

    let error = result.unwrap_err();
    let message = error.downcast_ref::<&str>().copied().unwrap();
    assert_eq!(message, "panic");

    assert_eq!(
        spawn(async {}),
        Err(moxie_runtime::SpawnError::NoRuntimeContext)
    );
    assert_eq!(new(), 42)
}

#[moxie_runtime::main]
async fn new5() {
    panic!("panic");
}

#[test]
fn test_main_macro_shutdown_after_early_return() {
    let counter = Arc::new(AtomicUsize::new(0));
    let x = new6(counter.clone());
    assert_eq!(x, 42);
    assert_eq!(counter.load(Ordering::Relaxed), 100)
}

#[moxie_runtime::main]
async fn new6(counter: Arc<AtomicUsize>) -> usize {
    for _ in 0..100 {
        let c = counter.clone();
        spawn(async move {
            c.fetch_add(1, Ordering::Relaxed);
        })
        .unwrap();
    }
    return 42;
}

#[test]
fn test_main_macro_shutdown_after_error_propagation() {
    let counter = Arc::new(AtomicUsize::new(0));
    let x = new7(counter.clone());
    assert_eq!(x, Err("Failed"));
    assert_eq!(counter.load(Ordering::Relaxed), 100)
}

#[moxie_runtime::main]
async fn new7(counter: Arc<AtomicUsize>) -> Result<usize, &'static str> {
    for _ in 0..100 {
        let c = counter.clone();
        spawn(async move {
            c.fetch_add(1, Ordering::Relaxed);
        })
        .unwrap();
    }
    let x = t3(false).await?;
    Ok(x)
}

#[test]
fn test_main_macro_identifier_collision() {
    let x = new8(32);
    assert_eq!(x, 42)
}

#[moxie_runtime::main]
async fn new8(rt: usize) -> usize {
    rt + 10
}

struct DropProbe {
    dropped_in_runtime: Arc<AtomicBool>,
}

impl Drop for DropProbe {
    fn drop(&mut self) {
        let x = spawn(async {});
        match x {
            Ok(()) => self.dropped_in_runtime.store(true, Ordering::Relaxed),
            Err(_e) => self.dropped_in_runtime.store(false, Ordering::Relaxed),
        }
    }
}

#[moxie_runtime::main]
async fn new9(d: DropProbe) {
    std::hint::black_box(&d);
}

#[test]
fn test_main_macro_argument_drop_context() {
    let b = Arc::new(AtomicBool::new(false));

    let probe = DropProbe {
        dropped_in_runtime: b.clone(),
    };

    new9(probe);

    assert!(b.load(Ordering::Relaxed));
}

#[moxie_runtime::main]
async fn new10(_probe: DropProbe) {
    // Empty function body
}

#[test]
fn test_main_macro_unused_argument_drop_context() {
    let b = Arc::new(AtomicBool::new(false));

    let probe = DropProbe {
        dropped_in_runtime: b.clone(),
    };

    new10(probe);

    assert!(b.load(Ordering::Relaxed));
}

#[test]
fn test_main_macro_self_waking_future() {
    let r = new11();
    assert_eq!(r, 42)
}

#[moxie_runtime::main]
async fn new11() -> usize {
    let counter = Arc::new(AtomicUsize::new(0));
    let future = poll_fn(move |cx| {
        if counter.load(Ordering::Relaxed) == 1 {
            return std::task::Poll::Ready(42);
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
fn test_main_macro_external_wake() {
    let x = new12();
    assert_eq!(x, 42)
}

#[moxie_runtime::main]
async fn new12() -> usize {
    let event = ExternalEvent {
        ready: false,
        waker: None,
    };
    let state = Arc::new(Mutex::new(event));
    let clone = state.clone();

    let (tx, rx) = mpsc::channel();
    let future = poll_fn(move |cx| {
        let mut s = clone.lock().unwrap();
        if s.ready {
            return std::task::Poll::Ready(42);
        }
        s.waker = Some(cx.waker().clone());
        drop(s);
        tx.send(()).unwrap();
        std::task::Poll::Pending
    });

    let clone = state.clone();
    let t = thread::spawn(move || {
        rx.recv().unwrap();
        let mut s = clone.lock().unwrap();
        s.ready = true;
        let waker = s.waker.take().unwrap();
        waker.wake();
        drop(s);
    });

    let x = future.await;
    t.join().unwrap();
    x
}

#[test]
fn test_main_macro_non_send_future() {
    let x = new13();
    assert_eq!(x, 42)
}

#[moxie_runtime::main]
async fn new13() -> usize {
    let n = Rc::new(RefCell::new(32_usize));
    let counter = Arc::new(AtomicUsize::new(0));
    let future = poll_fn(move |cx| {
        if counter.load(Ordering::Relaxed) == 1 {
            return std::task::Poll::Ready(());
        }
        counter.fetch_add(1, Ordering::Relaxed);
        cx.waker().wake_by_ref();
        std::task::Poll::Pending
    });
    future.await;
    *n.borrow_mut() += 10;
    let v = n.borrow();
    *v
}

#[test]
fn test_main_macro_borrowed_return_value() {
    let s = String::from("Moxie");
    let x = new14(&s);
    assert_eq!(x, "Moxie");
    assert!(std::ptr::eq(x, &*s));
}

#[moxie_runtime::main]
async fn new14<'a>(value: &'a str) -> &'a str {
    let counter = Arc::new(AtomicUsize::new(0));
    let future = poll_fn(move |cx| {
        if counter.load(Ordering::Relaxed) == 1 {
            return std::task::Poll::Ready(42);
        }
        counter.fetch_add(1, Ordering::Relaxed);
        cx.waker().wake_by_ref();
        std::task::Poll::Pending
    });
    future.await;
    value
}

#[test]
fn test_main_macro_configured_worker_threads() {
    let t = new15();
    let state = t.lock().unwrap();
    assert!(state.len() == 4)
}

#[moxie_runtime::main(worker_threads = 4)]
async fn new15() -> Arc<Mutex<HashSet<ThreadId>>> {
    let barrier = Arc::new(Barrier::new(4));
    let thread_id: Arc<Mutex<HashSet<ThreadId>>> = Arc::new(Mutex::new(HashSet::new()));

    for _ in 0..4 {
        let clone = thread_id.clone();
        let clone_barrier = barrier.clone();
        spawn(async move {
            let mut state = clone.lock().unwrap();
            let t_id = thread::current().id();
            state.insert(t_id);
            drop(state);
            clone_barrier.wait();
        })
        .unwrap();
    }
    thread_id
}

#[test]
fn test_main_macro_worker_count_upper_bound() {
    new16();
}

#[moxie_runtime::main(worker_threads = 4)]
async fn new16() {
    let (tx, rx) = mpsc::channel::<()>();
    let (tx2, rx2) = mpsc::channel::<()>();
    let (tx3, rx3) = mpsc::channel::<()>();
    let (tx4, rx4) = mpsc::channel::<()>();
    let (tx5, rx5) = mpsc::channel::<()>();

    let clone_tx = tx.clone();
    spawn(async move {
        clone_tx.send(()).unwrap();
        rx2.recv().unwrap();
    })
    .unwrap();

    let clone_tx = tx.clone();
    spawn(async move {
        clone_tx.send(()).unwrap();
        rx3.recv().unwrap();
    })
    .unwrap();

    let clone_tx = tx.clone();
    spawn(async move {
        clone_tx.send(()).unwrap();
        rx4.recv().unwrap();
    })
    .unwrap();

    let clone_tx = tx.clone();
    spawn(async move {
        clone_tx.send(()).unwrap();
        rx5.recv().unwrap();
    })
    .unwrap();

    rx.recv_timeout(Duration::from_secs(5)).unwrap();
    rx.recv_timeout(Duration::from_secs(5)).unwrap();
    rx.recv_timeout(Duration::from_secs(5)).unwrap();
    rx.recv_timeout(Duration::from_secs(5)).unwrap();

    let (fifth_tx, fifth_rx) = mpsc::channel::<()>();

    spawn(async move {
        fifth_tx.send(()).unwrap();
    })
    .unwrap();

    let early_result = fifth_rx.recv_timeout(Duration::from_millis(200));

    tx2.send(()).unwrap();
    tx3.send(()).unwrap();
    tx4.send(()).unwrap();
    tx5.send(()).unwrap();

    drop(tx2);
    drop(tx3);
    drop(tx4);
    drop(tx5);

    assert_eq!(early_result, Err(mpsc::RecvTimeoutError::Timeout));

    assert_eq!(fifth_rx.recv_timeout(Duration::from_secs(5)), Ok(()));
}

#[test]
fn test_main_macro_single_worker_thread() {
    let (thread_id, counter) = new17();
    let state = thread_id.lock().unwrap();
    assert_eq!(state.len(), 1);
    assert_eq!(counter.load(Ordering::Relaxed), 100)
}

#[moxie_runtime::main(worker_threads = 1)]
async fn new17() -> (Arc<Mutex<HashSet<ThreadId>>>, Arc<AtomicUsize>) {
    let thread_id: Arc<Mutex<HashSet<ThreadId>>> = Arc::new(Mutex::new(HashSet::new()));
    let counter = Arc::new(AtomicUsize::new(0));
    for _ in 0..100 {
        let c_counter = counter.clone();
        let c = thread_id.clone();
        spawn(async move {
            let mut state = c.lock().unwrap();
            state.insert(thread::current().id());
            drop(state);
            c_counter.fetch_add(1, Ordering::SeqCst);
        })
        .unwrap();
    }
    (thread_id, counter)
}

#[test]
fn test_main_macro_trailing_comma() {
    let f = new18();
    assert_eq!(f, 42)
}

#[moxie_runtime::main(worker_threads = 2)]
async fn new18() -> usize {
    async { 42 }.await
}

#[test]
fn test_main_macro_default_configuration() {
    let x = new19();
    assert_eq!(x.load(Ordering::Relaxed), 100)
}

#[moxie_runtime::main()]
async fn new19() -> Arc<AtomicUsize> {
    let counter = Arc::new(AtomicUsize::new(0));
    for _ in 0..100 {
        let c_counter = counter.clone();
        spawn(async move {
            c_counter.fetch_add(1, Ordering::SeqCst);
        })
        .unwrap();
    }
    counter
}

#[moxie_runtime::test]
async fn test_async_macro_basic() {
    let value = async { 42 }.await;
    assert_eq!(value, 42);
}

#[moxie_runtime::test(worker_threads = 2)]
async fn test_async_macro_configured_workers() {
    let hashset: Arc<Mutex<HashSet<ThreadId>>> = Arc::new(Mutex::new(HashSet::new()));
    let barrier = Arc::new(Barrier::new(3));
    let clone = hashset.clone();
    let clone_barrier = barrier.clone();
    spawn(async move {
        let t = thread::current().id();
        let mut state = clone.lock().unwrap();
        state.insert(t);
        drop(state);
        clone_barrier.wait();
    })
    .unwrap();

    let clone_barrier = barrier.clone();
    let clone = hashset.clone();
    spawn(async move {
        let t = thread::current().id();
        let mut state = clone.lock().unwrap();
        state.insert(t);
        drop(state);
        clone_barrier.wait();
    })
    .unwrap();

    barrier.wait();

    let state = hashset.lock().unwrap();
    assert_eq!(state.len(), 2)
}

#[moxie_runtime::test]
#[should_panic]
async fn test_async_macro_should_panic() {
    let counter = Arc::new(AtomicUsize::new(0));
    let clone_counter = counter.clone();
    let future = poll_fn(|cx| {
        if clone_counter.load(Ordering::Relaxed) == 1 {
            return std::task::Poll::Ready(());
        }
        clone_counter.fetch_add(1, Ordering::Relaxed);
        cx.waker().wake_by_ref();
        std::task::Poll::Pending
    });

    future.await;
    panic!()
}

#[moxie_runtime::test]
#[should_panic(expected = "Intentional panic")]
async fn test_async_macro_should_panic_expected() {
    let counter = Arc::new(AtomicUsize::new(0));
    let clone_counter = counter.clone();
    let future = poll_fn(|cx| {
        if clone_counter.load(Ordering::Relaxed) == 1 {
            return std::task::Poll::Ready(());
        }
        clone_counter.fetch_add(1, Ordering::Relaxed);
        cx.waker().wake_by_ref();
        std::task::Poll::Pending
    });

    future.await;
    panic!("Intentional panic")
}

#[moxie_runtime::test]
#[ignore = "Testing ignore attribute preservation"]
async fn test_async_macro_ignore() {
    let future = async { 42 }.await;
    assert_eq!(future, 42);
}

#[moxie_runtime::test]
#[cfg(test)]
async fn test_async_macro_cfg_enabled() {
    let future = async { 42 }.await;
    assert_eq!(future, 42);
}

#[moxie_runtime::test]
#[cfg(any())]
async fn test_async_macro_cfg_disabled() {
    panic!("This test should not execute");
}

#[moxie_runtime::test]
#[deny(unused_variables)]
#[allow(unused_variables)]
async fn test_async_macro_lint_preservation() {
    let value = 10_usize;
    let future = async { 42 }.await;
    assert_eq!(future, 42);
}

#[moxie_runtime::test]
async fn test_async_macro_result_success() -> Result<(), &'static str> {
    let x = t3(true).await?;
    assert_eq!(x, 42);

    let y = helper().await;
    assert_eq!(y, 42);
    Ok(())
}

#[moxie_runtime::test(worker_threads = 2)]
async fn test_async_macro_global_spawn() {
    let counter = Arc::new(AtomicUsize::new(0));

    let (tx, rx) = mpsc::channel();
    for _ in 0..100 {
        let c = counter.clone();
        let clone_tx = tx.clone();
        spawn(async move {
            c.fetch_add(1, Ordering::Relaxed);
            clone_tx.send(()).unwrap();
        })
        .unwrap();
    }

    for _ in 0..100 {
        rx.recv_timeout(Duration::from_secs(5)).unwrap();
    }

    assert_eq!(counter.load(Ordering::Relaxed), 100)
}

#[moxie_runtime::test]
async fn test_async_macro_external_wake() {
    let event = ExternalEvent {
        ready: false,
        waker: None,
    };
    let state = Arc::new(Mutex::new(event));
    let clone = state.clone();

    let (tx, rx) = mpsc::channel();
    let future = poll_fn(move |cx| {
        let mut s = clone.lock().unwrap();
        if s.ready {
            return std::task::Poll::Ready(42);
        }
        s.waker = Some(cx.waker().clone());
        drop(s);
        tx.send(()).unwrap();
        std::task::Poll::Pending
    });

    let clone = state.clone();
    let t = thread::spawn(move || {
        rx.recv().unwrap();
        let mut s = clone.lock().unwrap();
        s.ready = true;
        let waker = s.waker.take().unwrap();
        drop(s);
        waker.wake();
    });

    let x = future.await;
    t.join().unwrap();
    assert_eq!(x, 42)
}

#[moxie_runtime::test]
async fn test_async_macro_non_send_future() {
    let n = Rc::new(RefCell::new(32_usize));
    let counter = Arc::new(AtomicUsize::new(0));
    let future = poll_fn(move |cx| {
        if counter.load(Ordering::Relaxed) == 1 {
            return std::task::Poll::Ready(());
        }
        counter.fetch_add(1, Ordering::Relaxed);
        cx.waker().wake_by_ref();
        std::task::Poll::Pending
    });
    future.await;
    *n.borrow_mut() += 10;
    let v = n.borrow();
    assert_eq!(*v, 42)
}

#[moxie_runtime::test]
async fn test_async_macro_context_isolation() {
    spawn(async {}).unwrap();

    let t = thread::spawn(|| spawn(async {}));

    let r = t.join().unwrap();
    assert_eq!(r, Err(moxie_runtime::SpawnError::NoRuntimeContext));

    spawn(async {}).unwrap();
}
