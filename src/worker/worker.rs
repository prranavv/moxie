use std::{
    sync::Arc,
    thread::{self, JoinHandle},
};

use crate::{
    executor::executor::Executor,
    runtime::{
        context::{enter, enter_execution},
        handle::RuntimeHandle,
    },
    scheduler::scheduler::Scheduler,
};

/// Owns the join handle of one OS thread running a Moxie executor.
///
/// The thread holds its own scheduler reference until execution ends. Dropping
/// this handle detaches the thread; it does not request scheduler shutdown.
pub(crate) struct Worker {
    handle: JoinHandle<()>,
}

impl Worker {
    /// Starts a worker with the scheduler and matching runtime handle.
    ///
    /// Returns an I/O error if the OS cannot create the thread. The closure
    /// owns its scheduler and handle; no caller stack references are borrowed.
    /// Runtime context is installed on the new thread before the executor runs,
    /// enabling global spawning and preventing nested runtime execution.
    ///
    /// Successful creation returns a join handle, not a guarantee that the
    /// worker has entered its loop or will finish without panicking.
    pub(crate) fn spawn(
        scheduler: Arc<Scheduler>,
        runtime_handle: RuntimeHandle,
    ) -> std::io::Result<Self> {
        let handle = thread::Builder::new().spawn(move || {
            // A freshly created worker must not already be executing Moxie.
            // Keep both guards alive until the executor has been dropped.
            let _execution_guard =
                enter_execution().expect("Worker invariant violated: execution already active");
            let _context_guard = enter(runtime_handle);
            // Reverse declaration-order destruction drops the executor, then
            // restores the runtime context, then clears the execution flag.
            // This also applies during ordinary panic unwinding.
            let executor = Executor::new(scheduler);
            executor.run()
        })?;
        Ok(Self { handle })
    }

    /// Consumes the handle and waits for the worker thread to terminate.
    ///
    /// Does not initiate shutdown. The caller must arrange for the worker to
    /// exit and must not join the current thread. An unhandled worker panic
    /// is returned as the thread's panic payload if the join completes.
    /// Successful joining synchronizes with the completed worker's operations.
    pub(crate) fn join(self) -> thread::Result<()> {
        self.handle.join()
    }
}

#[cfg(test)]
mod tests {
    use crate::{
        runtime::{handle::RuntimeHandle, task_id::TaskIdGenerator},
        scheduler::scheduler::Scheduler,
        task::{id::Id, task::Task},
        waker::task_waker::TaskWaker,
        worker::worker::Worker,
    };
    use std::{
        future::{self, poll_fn},
        sync::{Arc, Mutex, mpsc},
        task::{Poll, Waker},
        thread,
        time::{Duration, Instant},
    };

    #[test]
    fn test_worker_scheduler_ownership() {
        let scheduler = Arc::new(Scheduler::new());
        assert_eq!(Arc::strong_count(&scheduler), 1);

        let task_id_generator = Arc::new(TaskIdGenerator::new());

        let runtime_handle = RuntimeHandle::new(&scheduler, &task_id_generator);

        let w = Worker::spawn(scheduler.clone(), runtime_handle).unwrap();
        assert_eq!(Arc::strong_count(&scheduler), 2);

        scheduler.initiate_shutdown();

        w.join().unwrap();
        assert_eq!(Arc::strong_count(&scheduler), 1);
    }

    #[test]
    fn test_worker_executes_tasks() {
        let scheduler = Arc::new(Scheduler::new());
        let future = future::ready(());

        let weak = Arc::downgrade(&scheduler);

        let task = Task::new(future.clone(), Id(1), weak.clone());
        let arc_task1 = Arc::new(task);
        let weak_task1 = Arc::downgrade(&arc_task1);

        let task2 = Task::new(future.clone(), Id(2), weak.clone());
        let arc_task2 = Arc::new(task2);
        let weak_task2 = Arc::downgrade(&arc_task2);

        let task3 = Task::new(future, Id(3), weak.clone());
        let arc_task3 = Arc::new(task3);
        let weak_task3 = Arc::downgrade(&arc_task3);

        let result = scheduler.register_task(arc_task1.clone());
        assert_eq!(result, Ok(()));

        let result = scheduler.register_task(arc_task2.clone());
        assert_eq!(result, Ok(()));

        let result = scheduler.register_task(arc_task3.clone());
        assert_eq!(result, Ok(()));

        let waker1 = TaskWaker::create_waker(&arc_task1);
        waker1.wake_by_ref();

        let waker2 = TaskWaker::create_waker(&arc_task2);
        waker2.wake_by_ref();

        let waker3 = TaskWaker::create_waker(&arc_task3);
        waker3.wake_by_ref();

        drop(arc_task1);
        drop(arc_task2);
        drop(arc_task3);

        let task_id_generator = Arc::new(TaskIdGenerator::new());

        let runtime_handle = RuntimeHandle::new(&scheduler, &task_id_generator);
        let w = Worker::spawn(scheduler.clone(), runtime_handle).unwrap();

        let start = Instant::now();

        while weak_task1.upgrade().is_some()
            || weak_task2.upgrade().is_some()
            || weak_task3.upgrade().is_some()
        {
            assert!(
                start.elapsed() < Duration::from_secs(4),
                "Task was not released within the timeout"
            );

            thread::sleep(Duration::from_millis(1));
        }

        scheduler.initiate_shutdown();

        w.join().unwrap();

        assert!(scheduler.pop_task().is_none());
        assert_eq!(Arc::strong_count(&scheduler), 1)
    }

    #[derive(Clone)]
    struct Event {
        ready: bool,
        waker: Option<Waker>,
    }

    #[test]
    fn test_worker_graceful_shutdown() {
        let (poll_tx, poll_rx) = mpsc::channel::<()>();
        let event = Event {
            ready: false,
            waker: None,
        };
        let shared = Arc::new(Mutex::new(event));
        let shared1 = shared.clone();
        let future = poll_fn(move |cx| {
            let mut state = shared1.lock().unwrap();
            if state.ready {
                return Poll::Ready(());
            }
            state.waker = Some(cx.waker().clone());
            poll_tx.send(()).unwrap();
            Poll::Pending
        });

        let scheduler = Arc::new(Scheduler::new());

        let weak = Arc::downgrade(&scheduler);

        let task = Task::new(future, Id(1), weak.clone());
        let arc_task1 = Arc::new(task);
        let weak_task1 = Arc::downgrade(&arc_task1);

        let result = scheduler.register_task(arc_task1.clone());
        assert_eq!(result, Ok(()));

        let waker1 = TaskWaker::create_waker(&arc_task1);
        waker1.wake_by_ref();
        drop(arc_task1);

        let task_id_generator = Arc::new(TaskIdGenerator::new());

        let runtime_handle = RuntimeHandle::new(&scheduler, &task_id_generator);

        let w = Worker::spawn(scheduler.clone(), runtime_handle).unwrap();

        poll_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        assert!(scheduler.initiate_shutdown());

        assert!(!w.handle.is_finished());

        let mut state = shared.lock().unwrap();
        state.ready = true;
        let w1 = state.waker.take().unwrap();

        drop(state);

        w1.wake();

        let start = Instant::now();

        while !w.handle.is_finished() {
            assert!(
                start.elapsed() < Duration::from_secs(4),
                "Task was not released within the timeout"
            );

            thread::sleep(Duration::from_millis(1));
        }

        w.join().unwrap();
        assert!(weak_task1.upgrade().is_none());
        assert!(scheduler.pop_task().is_none());
        assert_eq!(Arc::strong_count(&scheduler), 1)
    }

    #[test]
    fn test_worker_join_propagates_panic() {
        let future = poll_fn(|_cx| -> Poll<()> {
            panic!("Intentional worker panic");
        });

        let scheduler = Arc::new(Scheduler::new());

        let weak = Arc::downgrade(&scheduler);

        let task = Task::new(future, Id(1), weak.clone());
        let arc_task1 = Arc::new(task);

        let result = scheduler.register_task(arc_task1.clone());
        assert_eq!(result, Ok(()));

        let waker1 = TaskWaker::create_waker(&arc_task1);
        waker1.wake_by_ref();
        drop(arc_task1);

        let task_id_generator = Arc::new(TaskIdGenerator::new());

        let runtime_handle = RuntimeHandle::new(&scheduler, &task_id_generator);

        let worker = Worker::spawn(scheduler.clone(), runtime_handle).unwrap();
        let start = Instant::now();

        while !worker.handle.is_finished() {
            assert!(
                start.elapsed() < Duration::from_secs(4),
                "Task was not released within the timeout"
            );

            thread::sleep(Duration::from_millis(1));
        }
        assert!(worker.join().is_err());
        assert_eq!(weak.strong_count(), 1)
    }
}
