use std::sync::{Arc, Weak};

use crate::task::task::Task;

/// A non-owning scheduling capability for a particular task allocation.
///
/// Wakers may outlive the future or its scheduler. Keeping only a `Weak<Task>`
/// prevents a stored waker from creating a strong reference cycle and does
/// not prolong the lifetime of the task's future.
pub(crate) struct ScheduleHandle {
    task: Weak<Task>,
}

impl ScheduleHandle {
    /// Captures the identity of the task without increasing its strong count.
    pub(crate) fn new(task: &Arc<Task>) -> Self {
        let weak = Arc::downgrade(task);
        Self { task: weak }
    }

    /// Attempts to notify the task through its scheduler.
    ///
    /// Returns `true` only if a new ready entry was inserted. `false` includes
    /// stale handles, destroyed schedulers, rejected tasks, coalesced wakes,
    /// and wakes recorded while a poll is active.
    ///
    /// Upgrading the weak pointer temporarily keeps the task alive during
    /// this request. Registration and allocation identity are validated by
    /// the scheduler, not by the handle.
    pub(crate) fn schedule(&self) -> bool {
        let opt_task = self.task.upgrade();
        let task = match opt_task {
            Some(x) => x,
            None => return false,
        };
        task.request_schedule()
    }
}

#[cfg(test)]
mod tests {
    use crate::{
        scheduler::{schedule_handle::ScheduleHandle, scheduler::Scheduler},
        task::{id::Id, poll::TaskPollResult, scheduling_state::ScheduleState, task::Task},
    };
    use std::{
        future::poll_fn,
        sync::{Arc, Barrier},
        task::{Context, Poll, Waker},
        thread,
    };

    async fn foo() {}

    fn create_task(task_id: u64, scheduler: &Arc<Scheduler>) -> Task {
        let x = foo();
        let id = Id(task_id);
        let weak_scheduler = Arc::downgrade(scheduler);

        Task::new(x, id, weak_scheduler)
    }

    #[test]
    fn test_schedule_handle_constructor() {
        let scheduler = Arc::new(Scheduler::new());
        let task = create_task(1, &scheduler);
        let arc_task = Arc::new(task);

        assert_eq!(Arc::strong_count(&arc_task), 1);
        assert_eq!(Arc::weak_count(&arc_task), 0);

        let schedule_handle = ScheduleHandle::new(&arc_task);
        assert_eq!(Arc::strong_count(&arc_task), 1);
        assert_eq!(Arc::weak_count(&arc_task), 1);
        assert!(schedule_handle.task.upgrade().is_some());

        let t = schedule_handle.task.upgrade().unwrap();
        assert!(Arc::ptr_eq(&t, &arc_task));

        assert_eq!(t.state(), ScheduleState::Waiting);

        drop(t);
        drop(schedule_handle);
        assert_eq!(Arc::strong_count(&arc_task), 1);
        assert_eq!(Arc::weak_count(&arc_task), 0);
    }

    #[test]
    fn test_schedule_waiting_task() {
        let scheduler = Arc::new(Scheduler::new());
        let task = create_task(1, &scheduler);
        let arc_task = Arc::new(task);

        let result = scheduler.register_task(arc_task.clone());
        assert_eq!(result, Ok(()));

        let schedule_handle = ScheduleHandle::new(&arc_task);
        assert!(schedule_handle.task.upgrade().is_some());

        let t = schedule_handle.task.upgrade().unwrap();
        assert!(Arc::ptr_eq(&t, &arc_task));

        assert_eq!(t.state(), ScheduleState::Waiting);

        let b = schedule_handle.schedule();
        assert!(b);

        assert_eq!(t.state(), ScheduleState::Queued);

        let a = scheduler.pop_task().unwrap();
        assert!(Arc::ptr_eq(&a, &arc_task));
        assert!(scheduler.pop_task().is_none())
    }

    #[test]
    fn test_schedule_handle_repeated_scheduling() {
        let scheduler = Arc::new(Scheduler::new());
        let task = create_task(1, &scheduler);
        let arc_task = Arc::new(task);

        let result = scheduler.register_task(arc_task.clone());
        assert_eq!(result, Ok(()));

        let schedule_handle = ScheduleHandle::new(&arc_task);
        assert!(schedule_handle.task.upgrade().is_some());

        let t = schedule_handle.task.upgrade().unwrap();
        assert!(Arc::ptr_eq(&t, &arc_task));

        assert_eq!(t.state(), ScheduleState::Waiting);

        let b = schedule_handle.schedule();
        assert!(b);
        assert_eq!(arc_task.state(), ScheduleState::Queued);

        let b = schedule_handle.schedule();
        assert!(!b);
        assert_eq!(arc_task.state(), ScheduleState::Queued);

        let b = schedule_handle.schedule();
        assert!(!b);
        assert_eq!(arc_task.state(), ScheduleState::Queued);

        let a = scheduler.pop_task().unwrap();
        assert!(Arc::ptr_eq(&a, &arc_task));
        assert!(scheduler.pop_task().is_none())
    }

    #[test]
    fn test_schedule_dropped_task() {
        let scheduler = Arc::new(Scheduler::new());
        let task = create_task(1, &scheduler);
        let arc_task = Arc::new(task);

        let schedule_handle = ScheduleHandle::new(&arc_task);
        assert!(schedule_handle.task.upgrade().is_some());
        assert_eq!(Arc::strong_count(&arc_task), 1);

        drop(arc_task);
        assert!(schedule_handle.task.upgrade().is_none());
        let b = schedule_handle.schedule();
        assert!(!b);
        assert!(scheduler.pop_task().is_none())
    }

    #[test]
    fn test_schedule_after_scheduler_destruction() {
        let scheduler = Arc::new(Scheduler::new());
        let task = create_task(1, &scheduler);
        let arc_task = Arc::new(task);

        let result = scheduler.register_task(arc_task.clone());
        assert_eq!(result, Ok(()));

        assert_eq!(Arc::strong_count(&scheduler), 1);
        assert_eq!(Arc::strong_count(&arc_task), 2);

        let schedule_handle = ScheduleHandle::new(&arc_task);
        assert!(schedule_handle.task.upgrade().is_some());
        assert_eq!(arc_task.state(), ScheduleState::Waiting);

        drop(scheduler);
        assert_eq!(Arc::strong_count(&arc_task), 1);
        let x = schedule_handle.schedule();
        assert!(!x);

        assert_eq!(arc_task.state(), ScheduleState::Waiting);
    }

    #[test]
    fn test_schedule_handle_during_polling() {
        let enter_barrier = Arc::new(Barrier::new(2));
        let release_barrier = Arc::new(Barrier::new(2));

        let clone_enter = enter_barrier.clone();
        let clone_release = release_barrier.clone();

        let result = poll_fn(move |_cx| {
            clone_enter.wait();
            clone_release.wait();
            Poll::Pending
        });

        let scheduler = Arc::new(Scheduler::new());
        let weak = Arc::downgrade(&scheduler);

        let task = Task::new(result, Id(1), weak.clone());
        let arc_task1 = Arc::new(task);

        let result = scheduler.register_task(arc_task1.clone());
        assert_eq!(result, Ok(()));

        let schedule_handle = ScheduleHandle::new(&arc_task1);
        assert!(schedule_handle.task.upgrade().is_some());
        assert_eq!(arc_task1.state(), ScheduleState::Waiting);

        let x = schedule_handle.schedule();
        assert!(x);

        let t = scheduler.pop_task().unwrap();
        assert!(Arc::ptr_eq(&t, &arc_task1));

        let clone_task = arc_task1.clone();
        let handle = thread::spawn(move || {
            let waker = Waker::noop();
            let mut cx = Context::from_waker(waker);
            clone_task.poll_future(&mut cx)
        });

        enter_barrier.wait();
        assert!(!schedule_handle.schedule());

        assert_eq!(arc_task1.state(), ScheduleState::Notified);
        release_barrier.wait();

        let r = handle.join().unwrap();
        assert_eq!(r, TaskPollResult::Requeue);

        assert!(scheduler.pop_task().is_none());

        assert!(scheduler.requeue_task(arc_task1.clone()));

        let t = scheduler.pop_task().unwrap();
        assert!(Arc::ptr_eq(&t, &arc_task1));

        let y = scheduler.pop_task();
        assert!(y.is_none())
    }
}
