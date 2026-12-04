use std::{sync::Arc, task::Context};

use crate::{
    scheduler::scheduler::Scheduler,
    task::{poll::TaskPollResult, task::Task},
    waker::task_waker::TaskWaker,
};

/// Drives spawned tasks on a worker thread using the shared scheduler.
///
/// Each executor holds a strong scheduler reference. Task polling takes place
/// outside the scheduler lock, so other workers can retrieve tasks and wakers
/// can schedule work while a future is being polled.
///
/// The executor must process each successful poll outcome exactly once. A panic
/// from user code currently unwinds out of the executor; task panic isolation
/// and recovery of the affected task's scheduling state are not implemented.
pub(crate) struct Executor {
    scheduler: Arc<Scheduler>,
}

impl Executor {
    /// Creates an executor sharing the scheduler's lifetime through `Arc`.
    pub(crate) fn new(scheduler: Arc<Scheduler>) -> Self {
        Self { scheduler }
    }

    /// Creates a task-specific waker and attempts one poll of its future.
    ///
    /// The task state machine, not the executor or the waker, grants exclusive
    /// polling rights. Production callers must first retrieve the task from
    /// the ready queue; tests may deliberately exercise rejected attempts.
    /// The waker uses weak task ownership, so retaining it does not keep a
    /// completed task alive.
    fn poll_task(&self, task: &Arc<Task>) -> TaskPollResult {
        let waker = TaskWaker::create_waker(task);
        let mut cx = Context::from_waker(&waker);
        task.poll_future(&mut cx)
    }

    /// Performs the scheduler-side action corresponding to one poll outcome.
    ///
    /// `Completed` removes the task from the active registry. `Requeue` must
    /// insert it exactly once; the task has already transitioned to `Queued`.
    /// `Waiting` requires no action because the registry retains the task and
    /// a concurrent wake may already have scheduled it again.
    ///
    /// # Panics
    ///
    /// A rejected poll of a retrieved task, failed removal of a completed task,
    /// or failed requeue indicates a violation of the scheduler/task protocol.
    fn handle_poll_result(&self, task: Arc<Task>, result: TaskPollResult) {
        match result {
            TaskPollResult::Completed => {
                let r = self.scheduler.remove_completed_task(&task);
                assert!(
                    r,
                    "Executor invariant violated: completed task removal failed"
                )
            }
            TaskPollResult::Rejected => {
                panic!("Executor invariant violated: polling a retrieved task was rejected")
            }
            TaskPollResult::Requeue => {
                // Do not call schedule_task here: notify() would coalesce a
                // wake for the already-Queued task instead of inserting it.
                let r = self.scheduler.requeue_task(task);
                assert!(r, "Executor invariant violated: task requeue failed")
            }
            TaskPollResult::Waiting => {}
        }
    }

    /// Test-only, nonblocking attempt to retrieve and process one ready task.
    /// Returns false if the queue is empty at the instant of retrieval.
    #[cfg(test)]
    fn run_once(&self) -> bool {
        let opt_task = self.scheduler.pop_task();
        let task = match opt_task {
            Some(t) => t,
            None => return false,
        };
        let result = self.poll_task(&task);
        self.handle_poll_result(task, result);
        true
    }

    /// Test-only helper that polls until no ready task is observed.
    /// An empty queue does not imply that all registered tasks have completed.
    #[cfg(test)]
    fn run_until_idle(&self) {
        while self.run_once() {}
    }

    /// Runs the worker's execution loop until the scheduler reports `Stopped`.
    ///
    /// The scheduler waits on its condition variable when the ready queue is
    /// empty. During graceful shutdown, registered tasks may still be woken
    /// and requeued. There is no busy polling of an empty queue here.
    ///
    /// A pending task that is never woken or a future that never completes can
    /// prevent the loop from terminating. Panics from polling or invariant
    /// checks propagate to the worker thread.
    pub(crate) fn run(&self) {
        while let Some(t) = self.scheduler.wait_for_task() {
            let result = self.poll_task(&t);
            self.handle_poll_result(t, result);
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::{
        executor::executor::Executor,
        scheduler::scheduler::Scheduler,
        task::{id::Id, poll::TaskPollResult, scheduling_state::ScheduleState, task::Task},
        waker::task_waker::TaskWaker,
    };
    use std::{
        future::{self, poll_fn},
        sync::{Arc, Barrier, Mutex, mpsc},
        task::{Poll, Waker},
        thread,
        time::{Duration, Instant},
    };

    #[test]
    fn test_executor_creation() {
        let scheduler = Arc::new(Scheduler::new());
        assert_eq!(Arc::strong_count(&scheduler), 1);

        let clone = scheduler.clone();
        let executor = Executor::new(clone);
        assert_eq!(Arc::strong_count(&scheduler), 2);
        assert!(Arc::ptr_eq(&scheduler, &executor.scheduler));
        drop(executor);
        assert_eq!(Arc::strong_count(&scheduler), 1);
    }

    #[test]
    fn test_executor_scheduler_ownership() {
        let scheduler = Arc::new(Scheduler::new());
        let weak = Arc::downgrade(&scheduler);

        let clone = scheduler.clone();
        let executor = Executor::new(clone);
        drop(scheduler);

        assert!(weak.upgrade().is_some());

        drop(executor);
        assert!(weak.upgrade().is_none());
    }

    #[test]
    fn test_executor_poll_task_completed() {
        let scheduler = Arc::new(Scheduler::new());
        let clone = scheduler.clone();
        let executor = Executor::new(clone);
        let future = future::ready(());

        let weak = Arc::downgrade(&scheduler);

        let task = Task::new(future, Id(1), weak.clone());
        let arc_task1 = Arc::new(task);

        let result = scheduler.register_task(arc_task1.clone());
        assert_eq!(result, Ok(()));

        let waker1 = TaskWaker::create_waker(&arc_task1);
        waker1.wake_by_ref();

        let t = scheduler.pop_task().unwrap();
        assert!(Arc::ptr_eq(&t, &arc_task1));

        let x = executor.poll_task(&t);

        assert_eq!(x, TaskPollResult::Completed);
        assert_eq!(arc_task1.state(), ScheduleState::Completed);

        assert!(scheduler.pop_task().is_none());

        let x = scheduler.remove_completed_task(&arc_task1);
        assert!(x);
    }

    #[test]
    fn test_executor_poll_task_waiting() {
        let scheduler = Arc::new(Scheduler::new());
        let clone = scheduler.clone();
        let executor = Executor::new(clone);
        let future = future::pending();

        let weak = Arc::downgrade(&scheduler);

        let task = Task::new(future, Id(1), weak.clone());
        let arc_task1 = Arc::new(task);

        let result = scheduler.register_task(arc_task1.clone());
        assert_eq!(result, Ok(()));

        let waker1 = TaskWaker::create_waker(&arc_task1);
        waker1.wake_by_ref();

        let t = scheduler.pop_task().unwrap();
        assert!(Arc::ptr_eq(&t, &arc_task1));

        let x = executor.poll_task(&t);

        assert_eq!(x, TaskPollResult::Waiting);
        assert_eq!(arc_task1.state(), ScheduleState::Waiting);

        assert!(scheduler.pop_task().is_none());

        let x = scheduler.remove_completed_task(&arc_task1);
        assert!(!x);

        assert!(scheduler.schedule_task(arc_task1.clone()));
        assert_eq!(arc_task1.state(), ScheduleState::Queued);

        let t = scheduler.pop_task().unwrap();
        assert!(Arc::ptr_eq(&t, &arc_task1));
        assert!(scheduler.pop_task().is_none());
    }

    #[test]
    fn test_executor_poll_task_requeue() {
        let mut poll_count = 0;
        let future = poll_fn(move |cx| {
            if poll_count == 1 {
                return Poll::Ready(());
            }
            cx.waker().wake_by_ref();
            poll_count += 1;
            Poll::Pending
        });

        let scheduler = Arc::new(Scheduler::new());
        let clone = scheduler.clone();
        let executor = Executor::new(clone);

        let weak = Arc::downgrade(&scheduler);

        let task = Task::new(future, Id(1), weak.clone());
        let arc_task1 = Arc::new(task);

        let result = scheduler.register_task(arc_task1.clone());
        assert_eq!(result, Ok(()));

        let waker1 = TaskWaker::create_waker(&arc_task1);
        waker1.wake_by_ref();

        let t = scheduler.pop_task().unwrap();
        assert!(Arc::ptr_eq(&t, &arc_task1));

        let x = executor.poll_task(&t);

        assert_eq!(x, TaskPollResult::Requeue);
        assert_eq!(arc_task1.state(), ScheduleState::Queued);

        assert!(scheduler.pop_task().is_none());
        let y = scheduler.requeue_task(arc_task1.clone());
        assert!(y);

        let t = scheduler.pop_task().unwrap();
        assert!(Arc::ptr_eq(&t, &arc_task1));

        let x = executor.poll_task(&t);

        assert_eq!(x, TaskPollResult::Completed);
        assert_eq!(arc_task1.state(), ScheduleState::Completed);

        assert!(scheduler.pop_task().is_none());

        let x = scheduler.remove_completed_task(&arc_task1);
        assert!(x);
    }

    #[test]
    fn test_executor_poll_task_rejected() {
        let scheduler = Arc::new(Scheduler::new());
        let clone = scheduler.clone();
        let executor = Executor::new(clone);
        let future = future::ready(());

        let weak = Arc::downgrade(&scheduler);

        let task = Task::new(future, Id(1), weak.clone());
        let arc_task1 = Arc::new(task);

        let result = scheduler.register_task(arc_task1.clone());
        assert_eq!(result, Ok(()));

        let x = executor.poll_task(&arc_task1);

        assert_eq!(x, TaskPollResult::Rejected);
        assert_eq!(arc_task1.state(), ScheduleState::Waiting);

        assert!(scheduler.pop_task().is_none());

        let waker1 = TaskWaker::create_waker(&arc_task1);
        waker1.wake_by_ref();

        let t = scheduler.pop_task().unwrap();
        assert!(Arc::ptr_eq(&t, &arc_task1));

        let x = executor.poll_task(&t);

        assert_eq!(x, TaskPollResult::Completed);
        assert_eq!(arc_task1.state(), ScheduleState::Completed);

        assert!(scheduler.pop_task().is_none());

        let x = scheduler.remove_completed_task(&arc_task1);
        assert!(x);
    }

    #[test]
    fn test_executor_handle_poll_result_completed() {
        let scheduler = Arc::new(Scheduler::new());
        let clone = scheduler.clone();
        let executor = Executor::new(clone);
        let future = future::ready(());

        let weak = Arc::downgrade(&scheduler);

        let task = Task::new(future, Id(1), weak.clone());
        let arc_task1 = Arc::new(task);
        let weak_task = Arc::downgrade(&arc_task1);

        let result = scheduler.register_task(arc_task1.clone());
        assert_eq!(result, Ok(()));

        let waker1 = TaskWaker::create_waker(&arc_task1);
        waker1.wake_by_ref();

        let t = scheduler.pop_task().unwrap();
        assert!(Arc::ptr_eq(&t, &arc_task1));

        let x = executor.poll_task(&t);

        assert_eq!(x, TaskPollResult::Completed);
        assert_eq!(arc_task1.state(), ScheduleState::Completed);

        drop(arc_task1);

        executor.handle_poll_result(t, x);

        assert!(weak_task.upgrade().is_none());
        assert!(scheduler.pop_task().is_none());
    }

    #[test]
    fn test_executor_handle_poll_result_waiting() {
        let scheduler = Arc::new(Scheduler::new());
        let clone = scheduler.clone();
        let executor = Executor::new(clone);
        let future = future::pending();

        let weak = Arc::downgrade(&scheduler);

        let task = Task::new(future, Id(1), weak.clone());
        let arc_task1 = Arc::new(task);
        let weak_task = Arc::downgrade(&arc_task1);

        let result = scheduler.register_task(arc_task1.clone());
        assert_eq!(result, Ok(()));

        let waker1 = TaskWaker::create_waker(&arc_task1);
        waker1.wake_by_ref();

        let t = scheduler.pop_task().unwrap();
        assert!(Arc::ptr_eq(&t, &arc_task1));

        let x = executor.poll_task(&t);

        assert_eq!(x, TaskPollResult::Waiting);
        assert_eq!(arc_task1.state(), ScheduleState::Waiting);

        drop(arc_task1);
        assert_eq!(Arc::strong_count(&t), 2);

        executor.handle_poll_result(t, x);
        assert_eq!(weak_task.strong_count(), 1);

        assert!(scheduler.pop_task().is_none());

        let t = weak_task.upgrade().unwrap();
        assert_eq!(t.state(), ScheduleState::Waiting);
    }

    #[test]
    fn test_executor_handle_poll_result_requeue() {
        let mut poll_count = 0;
        let future = poll_fn(move |cx| {
            if poll_count == 1 {
                return Poll::Ready(());
            }
            cx.waker().wake_by_ref();
            poll_count += 1;
            Poll::Pending
        });

        let scheduler = Arc::new(Scheduler::new());
        let clone = scheduler.clone();
        let executor = Executor::new(clone);

        let weak = Arc::downgrade(&scheduler);

        let task = Task::new(future, Id(1), weak.clone());
        let arc_task1 = Arc::new(task);
        let weak_task = Arc::downgrade(&arc_task1);

        let result = scheduler.register_task(arc_task1.clone());
        assert_eq!(result, Ok(()));

        let waker1 = TaskWaker::create_waker(&arc_task1);
        waker1.wake_by_ref();

        let t = scheduler.pop_task().unwrap();
        assert!(Arc::ptr_eq(&t, &arc_task1));

        let x = executor.poll_task(&t);

        assert_eq!(x, TaskPollResult::Requeue);
        assert_eq!(arc_task1.state(), ScheduleState::Queued);

        assert!(scheduler.pop_task().is_none());

        drop(arc_task1);
        assert_eq!(Arc::strong_count(&t), 2);

        executor.handle_poll_result(t, x);
        assert_eq!(weak_task.strong_count(), 2);

        let upgrade = weak_task.upgrade().unwrap();
        let t = scheduler.pop_task().unwrap();
        assert!(Arc::ptr_eq(&t, &upgrade));
        drop(upgrade);

        let x = executor.poll_task(&t);

        assert_eq!(x, TaskPollResult::Completed);
        assert_eq!(t.state(), ScheduleState::Completed);

        executor.handle_poll_result(t, x);

        assert!(scheduler.pop_task().is_none());
        assert!(weak_task.upgrade().is_none());
    }

    #[test]
    #[should_panic(expected = "Executor invariant violated: polling a retrieved task was rejected")]
    fn test_executor_handle_poll_result_rejected() {
        let scheduler = Arc::new(Scheduler::new());
        let clone = scheduler.clone();
        let executor = Executor::new(clone);
        let future = future::ready(());

        let weak = Arc::downgrade(&scheduler);

        let task = Task::new(future, Id(1), weak.clone());
        let arc_task1 = Arc::new(task);

        let result = scheduler.register_task(arc_task1.clone());
        assert_eq!(result, Ok(()));

        let x = executor.poll_task(&arc_task1);

        assert_eq!(x, TaskPollResult::Rejected);
        assert_eq!(arc_task1.state(), ScheduleState::Waiting);

        assert!(scheduler.pop_task().is_none());

        executor.handle_poll_result(arc_task1, x);
    }
    #[test]
    fn test_executor_run_once_empty_queue() {
        let scheduler = Arc::new(Scheduler::new());
        let clone = scheduler.clone();
        let executor = Executor::new(clone);
        let result = executor.run_once();
        assert!(!result);
        assert!(scheduler.pop_task().is_none());
    }

    #[test]
    fn test_executor_run_once_completed() {
        let scheduler = Arc::new(Scheduler::new());
        let clone = scheduler.clone();
        let executor = Executor::new(clone);
        let future = future::ready(());

        let weak = Arc::downgrade(&scheduler);

        let task = Task::new(future, Id(1), weak.clone());
        let arc_task1 = Arc::new(task);
        let weak_task = Arc::downgrade(&arc_task1);

        let result = scheduler.register_task(arc_task1.clone());
        assert_eq!(result, Ok(()));

        let waker1 = TaskWaker::create_waker(&arc_task1);
        waker1.wake_by_ref();

        drop(arc_task1);
        let x = executor.run_once();
        assert!(x);

        assert!(weak_task.upgrade().is_none());
        assert!(scheduler.pop_task().is_none());

        let x = executor.run_once();
        assert!(!x);
    }

    #[test]
    fn test_executor_run_once_waiting() {
        let scheduler = Arc::new(Scheduler::new());
        let clone = scheduler.clone();
        let executor = Executor::new(clone);
        let future = future::pending();

        let weak = Arc::downgrade(&scheduler);

        let task = Task::new(future, Id(1), weak.clone());
        let arc_task1 = Arc::new(task);
        let weak_task = Arc::downgrade(&arc_task1);

        let result = scheduler.register_task(arc_task1.clone());
        assert_eq!(result, Ok(()));

        let waker1 = TaskWaker::create_waker(&arc_task1);
        waker1.wake_by_ref();

        drop(arc_task1);
        let x = executor.run_once();
        assert!(x);

        let t = weak_task.upgrade().unwrap();
        assert_eq!(t.state(), ScheduleState::Waiting);
        drop(t);

        assert!(scheduler.pop_task().is_none());

        let x = executor.run_once();
        assert!(!x);

        assert!(weak_task.upgrade().is_some())
    }
    #[test]
    fn test_executor_run_once_requeue() {
        let mut poll_count = 0;
        let future = poll_fn(move |cx| {
            if poll_count == 1 {
                return Poll::Ready(());
            }
            cx.waker().wake_by_ref();
            poll_count += 1;
            Poll::Pending
        });

        let scheduler = Arc::new(Scheduler::new());
        let clone = scheduler.clone();
        let executor = Executor::new(clone);

        let weak = Arc::downgrade(&scheduler);

        let task = Task::new(future, Id(1), weak.clone());
        let arc_task1 = Arc::new(task);
        let weak_task = Arc::downgrade(&arc_task1);

        let result = scheduler.register_task(arc_task1.clone());
        assert_eq!(result, Ok(()));

        let waker1 = TaskWaker::create_waker(&arc_task1);
        waker1.wake_by_ref();

        drop(arc_task1);
        let x = executor.run_once();
        assert!(x);

        let t = weak_task.upgrade().unwrap();
        assert_eq!(t.state(), ScheduleState::Queued);
        drop(t);

        let x = executor.run_once();
        assert!(x);

        assert!(weak_task.upgrade().is_none());

        assert!(scheduler.pop_task().is_none());

        let x = executor.run_once();
        assert!(!x);
    }

    #[test]
    fn test_executor_run_once_multiple_tasks() {
        let scheduler = Arc::new(Scheduler::new());
        let clone = scheduler.clone();
        let executor = Executor::new(clone);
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

        let x = executor.run_once();
        assert!(x);
        assert!(weak_task1.upgrade().is_none());
        assert!(weak_task2.upgrade().is_some());
        assert!(weak_task3.upgrade().is_some());

        let x = executor.run_once();
        assert!(x);
        assert!(weak_task2.upgrade().is_none());
        assert!(weak_task1.upgrade().is_none());
        assert!(weak_task3.upgrade().is_some());

        let x = executor.run_once();
        assert!(x);
        assert!(weak_task3.upgrade().is_none());
        assert!(weak_task2.upgrade().is_none());
        assert!(weak_task1.upgrade().is_none());

        let x = executor.run_once();
        assert!(!x);

        assert!(scheduler.pop_task().is_none());
    }

    #[test]
    fn test_executor_run_until_idle_empty_queue() {
        let scheduler = Arc::new(Scheduler::new());
        let clone = scheduler.clone();
        let executor = Executor::new(clone);
        let future = future::ready(());

        let weak = Arc::downgrade(&scheduler);

        let task = Task::new(future.clone(), Id(1), weak.clone());
        let arc_task1 = Arc::new(task);

        let result = scheduler.register_task(arc_task1.clone());
        assert_eq!(result, Ok(()));

        executor.run_until_idle();

        assert!(scheduler.pop_task().is_none());

        let x = executor.run_once();
        assert!(!x);

        assert_eq!(arc_task1.state(), ScheduleState::Waiting);
        assert!(scheduler.schedule_task(arc_task1.clone()));
    }

    #[test]
    fn test_executor_run_until_idle_multiple_tasks() {
        let scheduler = Arc::new(Scheduler::new());
        let clone = scheduler.clone();
        let executor = Executor::new(clone);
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

        executor.run_until_idle();

        assert!(weak_task3.upgrade().is_none());
        assert!(weak_task2.upgrade().is_none());
        assert!(weak_task1.upgrade().is_none());

        assert!(scheduler.pop_task().is_none());
        assert!(!executor.run_once())
    }

    #[derive(Clone)]
    struct Event {
        ready: bool,
        waker: Option<Waker>,
    }

    #[test]
    fn test_executor_run_until_idle_self_waking_tasks() {
        let mut poll_count1 = 0;
        let mut poll_count2 = 0;
        let mut poll_count3 = 0;
        let future1 = poll_fn(move |cx| {
            if poll_count1 == 1 {
                return Poll::Ready(());
            }
            cx.waker().wake_by_ref();
            poll_count1 += 1;
            Poll::Pending
        });

        let future2 = poll_fn(move |cx| {
            if poll_count2 == 2 {
                return Poll::Ready(());
            }
            cx.waker().wake_by_ref();
            poll_count2 += 1;
            Poll::Pending
        });

        let future3 = poll_fn(move |cx| {
            if poll_count3 == 3 {
                return Poll::Ready(());
            }
            cx.waker().wake_by_ref();
            poll_count3 += 1;
            Poll::Pending
        });

        let scheduler = Arc::new(Scheduler::new());
        let clone = scheduler.clone();
        let executor = Executor::new(clone);

        let weak = Arc::downgrade(&scheduler);

        let task = Task::new(future1, Id(1), weak.clone());
        let arc_task1 = Arc::new(task);

        let task2 = Task::new(future2, Id(2), weak.clone());
        let arc_task2 = Arc::new(task2);

        let task3 = Task::new(future3, Id(3), weak.clone());
        let arc_task3 = Arc::new(task3);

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

        let weak_task1 = Arc::downgrade(&arc_task1);
        let weak_task2 = Arc::downgrade(&arc_task2);
        let weak_task3 = Arc::downgrade(&arc_task3);

        drop(arc_task1);
        drop(arc_task2);
        drop(arc_task3);

        executor.run_until_idle();

        assert!(weak_task1.upgrade().is_none());
        assert!(weak_task2.upgrade().is_none());
        assert!(weak_task3.upgrade().is_none());

        assert!(scheduler.pop_task().is_none());
        assert!(!executor.run_once())
    }

    #[test]
    fn test_executor_run_until_idle_mixed_lifecycles() {
        let mut poll_count = 0;
        let future2 = poll_fn(move |cx| {
            if poll_count == 1 {
                return Poll::Ready(());
            }
            cx.waker().wake_by_ref();
            poll_count += 1;
            Poll::Pending
        });

        let event = Event {
            ready: false,
            waker: None,
        };
        let shared = Arc::new(Mutex::new(event));
        let shared1 = shared.clone();
        let future3 = poll_fn(move |cx| {
            let mut state = shared1.lock().unwrap();
            if state.ready {
                return Poll::Ready(());
            }
            state.waker = Some(cx.waker().clone());
            Poll::Pending
        });

        let future1 = poll_fn(move |_cx| Poll::Ready(()));

        let scheduler = Arc::new(Scheduler::new());
        let weak = Arc::downgrade(&scheduler);
        let clone = scheduler.clone();
        let executor = Executor::new(clone);

        let task = Task::new(future1, Id(1), weak.clone());
        let arc_task1 = Arc::new(task);

        let result = scheduler.register_task(arc_task1.clone());
        assert_eq!(result, Ok(()));

        let task2 = Task::new(future2, Id(2), weak.clone());
        let arc_task2 = Arc::new(task2);

        let result = scheduler.register_task(arc_task2.clone());
        assert_eq!(result, Ok(()));

        let task3 = Task::new(future3, Id(3), weak.clone());
        let arc_task3 = Arc::new(task3);

        let result = scheduler.register_task(arc_task3.clone());
        assert_eq!(result, Ok(()));

        let waker1 = TaskWaker::create_waker(&arc_task1);
        waker1.wake_by_ref();

        let waker2 = TaskWaker::create_waker(&arc_task2);
        waker2.wake_by_ref();

        let waker3 = TaskWaker::create_waker(&arc_task3);
        waker3.wake_by_ref();

        executor.run_until_idle();

        assert_eq!(arc_task1.state(), ScheduleState::Completed);
        assert_eq!(arc_task2.state(), ScheduleState::Completed);
        assert_eq!(arc_task3.state(), ScheduleState::Waiting);
        assert!(scheduler.pop_task().is_none());

        let mut state = shared.lock().unwrap();
        state.ready = true;
        let w = state.waker.take().unwrap();

        drop(state);

        w.wake();

        executor.run_until_idle();
        assert_eq!(arc_task3.state(), ScheduleState::Completed);
        assert!(scheduler.pop_task().is_none());
        assert!(!executor.run_once());

        assert_eq!(Arc::strong_count(&arc_task1), 1);
        assert_eq!(Arc::strong_count(&arc_task2), 1);
        assert_eq!(Arc::strong_count(&arc_task3), 1);
    }

    #[test]
    fn test_executor_run_multiple_ready_tasks() {
        let scheduler = Arc::new(Scheduler::new());
        let clone = scheduler.clone();
        let executor = Executor::new(clone);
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

        assert!(scheduler.initiate_shutdown());

        executor.run();

        assert!(weak_task1.upgrade().is_none());
        assert!(weak_task2.upgrade().is_none());
        assert!(weak_task3.upgrade().is_none());

        assert!(scheduler.wait_for_task().is_none());

        assert!(scheduler.pop_task().is_none())
    }

    #[test]
    fn test_executor_run_self_waking_tasks() {
        let mut poll_count1 = 0;
        let mut poll_count2 = 0;
        let future1 = poll_fn(move |cx| {
            if poll_count1 == 1 {
                return Poll::Ready(());
            }
            cx.waker().wake_by_ref();
            poll_count1 += 1;
            Poll::Pending
        });

        let future2 = poll_fn(move |cx| {
            if poll_count2 == 2 {
                return Poll::Ready(());
            }
            cx.waker().wake_by_ref();
            poll_count2 += 1;
            Poll::Pending
        });

        let scheduler = Arc::new(Scheduler::new());
        let clone = scheduler.clone();
        let executor = Executor::new(clone);

        let weak = Arc::downgrade(&scheduler);

        let task = Task::new(future1, Id(1), weak.clone());
        let arc_task1 = Arc::new(task);

        let task2 = Task::new(future2, Id(2), weak.clone());
        let arc_task2 = Arc::new(task2);

        let result = scheduler.register_task(arc_task1.clone());
        assert_eq!(result, Ok(()));

        let result = scheduler.register_task(arc_task2.clone());
        assert_eq!(result, Ok(()));

        let waker1 = TaskWaker::create_waker(&arc_task1);
        waker1.wake_by_ref();

        let waker2 = TaskWaker::create_waker(&arc_task2);
        waker2.wake_by_ref();

        let weak_task1 = Arc::downgrade(&arc_task1);
        let weak_task2 = Arc::downgrade(&arc_task2);

        drop(arc_task1);
        drop(arc_task2);

        assert!(scheduler.initiate_shutdown());

        executor.run();

        assert!(weak_task1.upgrade().is_none());
        assert!(weak_task2.upgrade().is_none());

        assert!(scheduler.wait_for_task().is_none());

        assert!(scheduler.pop_task().is_none())
    }

    #[test]
    fn test_executor_run_externally_woken_task() {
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
        let clone = scheduler.clone();
        let executor = Executor::new(clone);
        let weak = Arc::downgrade(&scheduler);
        let task = Task::new(future, Id(1), weak.clone());
        let arc_task1 = Arc::new(task);
        let weak_task1 = Arc::downgrade(&arc_task1);

        let result = scheduler.register_task(arc_task1.clone());
        assert_eq!(result, Ok(()));

        let waker1 = TaskWaker::create_waker(&arc_task1);
        waker1.wake_by_ref();

        drop(arc_task1);

        assert!(scheduler.initiate_shutdown());

        let (tx, rx) = mpsc::channel::<()>();

        let handle = thread::spawn(move || {
            executor.run();
            tx.send(()).unwrap();
        });
        poll_rx.recv_timeout(Duration::from_secs(1)).unwrap();
        let r = rx.recv_timeout(Duration::from_secs(1));
        assert!(r.is_err());

        let mut state = shared.lock().unwrap();
        state.ready = true;
        let w = state.waker.take().unwrap();

        drop(state);

        w.wake();

        rx.recv_timeout(Duration::from_secs(1)).unwrap();
        handle.join().unwrap();

        assert!(weak_task1.upgrade().is_none());
        assert!(scheduler.wait_for_task().is_none())
    }

    #[test]
    fn test_executor_run_shutdown_while_idle() {
        let scheduler = Arc::new(Scheduler::new());
        let clone = scheduler.clone();
        let executor = Executor::new(clone);

        let (tx, rx) = mpsc::channel::<()>();

        let barrier = Arc::new(Barrier::new(2));
        let cb = barrier.clone();
        let handle = thread::spawn(move || {
            cb.wait();
            executor.run();
            tx.send(()).unwrap();
        });

        barrier.wait();
        let r = rx.recv_timeout(Duration::from_secs(1));
        assert!(r.is_err());

        assert!(scheduler.initiate_shutdown());

        rx.recv_timeout(Duration::from_secs(1)).unwrap();
        handle.join().unwrap();

        assert!(scheduler.pop_task().is_none())
    }

    #[test]
    fn test_executor_run_remains_alive_after_task_completion() {
        let scheduler = Arc::new(Scheduler::new());
        let clone = scheduler.clone();
        let executor = Executor::new(clone);
        let future = future::ready(());

        let weak = Arc::downgrade(&scheduler);

        let task = Task::new(future.clone(), Id(1), weak.clone());
        let arc_task1 = Arc::new(task);
        let weak_task1 = Arc::downgrade(&arc_task1);

        let result = scheduler.register_task(arc_task1.clone());
        assert_eq!(result, Ok(()));

        let waker1 = TaskWaker::create_waker(&arc_task1);
        waker1.wake_by_ref();

        drop(arc_task1);

        let (tx, rx) = mpsc::channel::<()>();

        let barrier = Arc::new(Barrier::new(2));
        let cb = barrier.clone();
        let handle = thread::spawn(move || {
            cb.wait();
            executor.run();
            tx.send(()).unwrap();
        });
        barrier.wait();

        let start = Instant::now();

        while weak_task1.upgrade().is_some() {
            assert!(
                start.elapsed() < Duration::from_secs(1),
                "Task was not released within the timeout"
            );

            thread::sleep(Duration::from_millis(1));
        }

        assert!(rx.recv_timeout(Duration::from_secs(1)).is_err());
        assert!(scheduler.initiate_shutdown());
        rx.recv_timeout(Duration::from_secs(1)).unwrap();
        handle.join().unwrap();

        assert!(scheduler.pop_task().is_none());
    }
}
