use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
        mpsc,
    },
    thread,
    time::Duration,
};

use moxie_runtime::{Runtime, SpawnError, spawn};

#[test]
fn test_global_spawn_without_context() {
    let r = spawn(async {});
    assert_eq!(r, Err(SpawnError::NoRuntimeContext))
}

#[test]
fn test_global_spawn_inside_block_on() {
    let rt = Runtime::new(4);
    let counter = Arc::new(AtomicUsize::new(0));
    let clone_counter = counter.clone();

    rt.block_on(async move {
        spawn(async move {
            clone_counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        })
        .unwrap()
    });
    rt.shutdown().unwrap();
    assert_eq!(counter.load(std::sync::atomic::Ordering::Relaxed), 1);
}

#[test]
fn test_global_spawn_inside_worker() {
    let rt = Runtime::new(4);
    let counter = Arc::new(AtomicUsize::new(0));
    let clone_counter = counter.clone();

    let (tx, rx) = mpsc::channel();
    rt.spawn(async move {
        spawn(async move {
            clone_counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        })
        .unwrap();
        tx.send(()).unwrap();
    })
    .unwrap();

    rx.recv_timeout(Duration::from_secs(5)).unwrap();

    rt.shutdown().unwrap();
    assert_eq!(counter.load(std::sync::atomic::Ordering::SeqCst), 1);
}

#[test]
fn test_global_spawn_context_restoration() {
    let rt = Runtime::new(4);
    let r = spawn(async {});
    assert_eq!(r, Err(SpawnError::NoRuntimeContext));

    rt.block_on(async move { spawn(async move {}).unwrap() });

    let r = spawn(async {});
    assert_eq!(r, Err(SpawnError::NoRuntimeContext));

    rt.shutdown().unwrap();
}

#[test]
fn test_global_spawn_independent_runtimes() {
    let rt1 = Runtime::new(4);
    let rt2 = Runtime::new(4);

    let counter1 = Arc::new(AtomicUsize::new(0));
    let counter2 = Arc::new(AtomicUsize::new(0));

    let c1 = counter1.clone();
    let c2 = counter2.clone();
    let c3 = counter2.clone();
    rt1.block_on(async move {
        for _ in 0..100 {
            let cc1 = c1.clone();
            spawn(async move {
                cc1.fetch_add(1, Ordering::Relaxed);
            })
            .unwrap();
        }
    });

    rt2.block_on(async move {
        for _ in 0..200 {
            let cc2 = c2.clone();
            spawn(async move {
                cc2.fetch_add(1, Ordering::Relaxed);
            })
            .unwrap();
        }
    });

    rt1.shutdown().unwrap();
    assert_eq!(counter1.load(std::sync::atomic::Ordering::SeqCst), 100);

    rt2.block_on(async move {
        spawn(async move {
            counter2.fetch_add(1, Ordering::Relaxed);
        })
        .unwrap();
    });

    rt2.shutdown().unwrap();
    assert_eq!(c3.load(std::sync::atomic::Ordering::SeqCst), 201);
}

#[test]
fn test_global_spawn_external_thread_isolation() {
    let rt = Runtime::new(4);

    rt.block_on(async move {
        spawn(async move {}).unwrap();
        let t = thread::spawn(move || {
            let r = spawn(async {});
            assert_eq!(r, Err(SpawnError::NoRuntimeContext));
        });
        t.join().unwrap();

        spawn(async move {}).unwrap();
    });

    rt.shutdown().unwrap();
}
