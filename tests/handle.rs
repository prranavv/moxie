use std::{
    sync::{Arc, Barrier, atomic::AtomicUsize},
    thread,
};

use moxie_runtime::{Runtime, RuntimeHandle};

#[test]
fn test_public_handle_spawn() {
    let rt = Runtime::new(4);
    let counter = Arc::new(AtomicUsize::new(0));
    let clone_counter = counter.clone();
    let handle = rt.handle();
    handle
        .spawn(async move {
            clone_counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        })
        .unwrap();
    rt.shutdown().unwrap();
    assert_eq!(counter.load(std::sync::atomic::Ordering::Relaxed), 1);
}

#[test]
fn test_public_handle_cross_thread_spawn() {
    let rt = Runtime::new(4);
    let counter = Arc::new(AtomicUsize::new(0));
    let clone_counter = counter.clone();
    let handle = rt.handle();

    thread::spawn(move || {
        handle
            .spawn(async move {
                clone_counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            })
            .unwrap();
    })
    .join()
    .unwrap();

    rt.shutdown().unwrap();
    assert_eq!(counter.load(std::sync::atomic::Ordering::Relaxed), 1);
}

#[test]
fn test_public_cloned_handles() {
    let rt = Arc::new(Runtime::new(4));
    let counter = Arc::new(AtomicUsize::new(0));
    let handle = rt.handle();
    let barrier = Arc::new(Barrier::new(4));
    let mut handles = vec![];
    for _ in 0..4 {
        let cloned_handle = handle.clone();
        let clone_barrier = barrier.clone();
        let clone_counter = counter.clone();
        let h = thread::spawn(move || {
            clone_barrier.wait();
            for _ in 0..100 {
                let x = clone_counter.clone();
                cloned_handle
                    .spawn(async move {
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
fn test_public_handle_after_shutdown() {
    let rt = Runtime::new(4);
    let handle = rt.handle();
    rt.shutdown().unwrap();

    let x = handle.spawn(async {});
    assert_eq!(x, Err(moxie_runtime::SpawnError::RuntimeNotRunning))
}

#[test]
fn test_public_handle_after_runtime_drop() {
    let rt = Runtime::new(4);
    let handle = rt.handle();
    drop(rt);

    let x = handle.spawn(async {});
    assert_eq!(x, Err(moxie_runtime::SpawnError::RuntimeNotRunning))
}

fn assert_handle_bounds<T: Send + Sync + Clone + 'static>() {}

#[test]
fn test_public_handle_trait_bounds() {
    assert_handle_bounds::<RuntimeHandle>();
}
