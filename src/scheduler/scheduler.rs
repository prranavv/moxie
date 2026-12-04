use std::{
    collections::{HashMap, VecDeque, hash_map::Entry},
    sync::{Arc, Condvar, Mutex},
};

use crate::{
    scheduler::{
        active_task_registry::ActiveTaskRegistry, error::RegisterTaskError,
        lifecycle::SchedulerLifecycle,
    },
    task::{scheduling_state::ScheduleState, task::Task},
};

/// Shared scheduling data guarded by a single scheduler mutex.
///
/// In normal operation every ready entry refers to the same allocation
/// recorded in the active registry. The registry also owns tasks that are
/// waiting, being polled, or awaiting removal after completion.
///
/// Each task has at most one outstanding ready entry under the scheduling
/// protocol. A `Queued` task can temporarily have no entry in the queue:
/// a worker may have dequeued it, or an enqueue/requeue may be pending.
///
/// Lifecycle transitions and registry admission use the same mutex so
/// shutdown cannot race past a successful registration.
struct SchedulerState {
    // FIFO order of insertion/dequeue, not a guarantee of poll or completion
    // order across multiple workers.
    ready_queue: VecDeque<Arc<Task>>,
    // Keeps accepted tasks alive even when they are absent from the queue.
    active_task_registry: ActiveTaskRegistry,
    // Running -> ShuttingDown -> Stopped, or Running -> Stopped directly
    // when no registered tasks remain. Stopped is terminal.
    lifecycle: SchedulerLifecycle,
}

/// Coordinates task ownership, ready work and graceful worker shutdown.
///
/// # Lock ordering
///
/// When both locks are required, acquire the scheduler state mutex before
/// the task's scheduling state mutex. Task code must release its locks
/// before requesting scheduling or calling back into the scheduler.
///
/// The scheduler does not poll futures. Workers release the scheduler lock
/// before polling, so arbitrary future code can wake tasks or submit work.
///
/// # Worker notification protocol
///
/// The condition variable is paired with the scheduler state mutex.
/// Workers wait only while the queue is empty and the lifecycle is not
/// `Stopped`. Queue publication wakes one waiter; terminal shutdown wakes
/// all waiters. Workers recheck the predicate after each wake.
///
/// # Shutdown invariants
///
/// Admission closes at the transition out of `Running`. Registered tasks
/// may still be scheduled during `ShuttingDown`; an empty queue alone does
/// not imply that all registered tasks have completed. `Stopped` requires
/// an empty registry (and, under the queue protocol, an empty ready queue).
/// A never-completing or panicked task can prevent graceful shutdown.
pub(crate) struct Scheduler {
    state: Mutex<SchedulerState>,
    task_available: Condvar,
}

impl Scheduler {
    /// Creates an empty scheduler accepting new registrations.
    pub(crate) fn new() -> Self {
        let scheduler_state = SchedulerState {
            ready_queue: VecDeque::new(),
            active_task_registry: HashMap::new(),
            lifecycle: SchedulerLifecycle::Running,
        };
        Scheduler {
            state: Mutex::new(scheduler_state),
            task_available: Condvar::new(),
        }
    }

    /// Registers a task without scheduling its first poll.
    ///
    /// The caller must supply a fresh task associated with this scheduler
    /// and arrange initial scheduling after successful registration.
    /// Lifecycle checking and insertion are serialized with shutdown.
    /// An occupied ID is rejected without replacing the registered task.
    pub(crate) fn register_task(&self, task: Arc<Task>) -> Result<(), RegisterTaskError> {
        let mut scheduler_state_mutex = self.state.lock().unwrap();
        let task_id = task.id();
        if scheduler_state_mutex.lifecycle != SchedulerLifecycle::Running {
            return Err(RegisterTaskError::SchedulerNotRunning);
        }
        let entry = scheduler_state_mutex.active_task_registry.entry(task_id);
        match entry {
            Entry::Vacant(entry) => {
                entry.insert(task);
                Ok(())
            }
            Entry::Occupied(_) => Err(RegisterTaskError::DuplicateTaskId),
        }
    }

    /// Records a wake for the registered task and enqueues it if necessary.
    ///
    /// Checks both the task ID and the `Arc` allocation identity before
    /// modifying task state. Holding the scheduler lock across `notify`
    /// and queue insertion coordinates concurrent scheduling requests.
    ///
    /// Returns `true` only if this call publishes a new queue entry.
    /// A wake during polling can return `false` while still recording a
    /// notification. Existing registered tasks remain schedulable during
    /// graceful shutdown.
    pub(crate) fn schedule_task(&self, task: Arc<Task>) -> bool {
        let mut state = self.state.lock().unwrap();

        let registered_task = match state.active_task_registry.get(&task.id()) {
            Some(r) => r,
            None => return false,
        };

        if !Arc::ptr_eq(registered_task, &task) {
            return false;
        }
        // Lock order: scheduler state -> task scheduling state. The wake
        // transition grants at most one initial enqueue obligation.
        let enqueue = task.notify();
        if !enqueue {
            return false;
        }
        state.ready_queue.push_back(task);
        drop(state);
        // Publish the queue entry before notifying; waiters inspect the
        // same predicate under the scheduler mutex.
        self.task_available.notify_one();
        true
    }

    #[cfg(test)]
    /// Nonblocking test helper that removes the oldest ready entry.
    ///
    /// Dequeuing does not itself claim the task's polling state.
    pub(crate) fn pop_task(&self) -> Option<Arc<Task>> {
        let mut state = self.state.lock().unwrap();
        state.ready_queue.pop_front()
    }

    /// Removes a completed task from the registry after a successful poll.
    ///
    /// Rejects missing tasks, mismatched allocations and tasks that are
    /// not completed. The caller must have consumed the ready entry.
    ///
    /// During shutdown, removing the last registered task transitions the
    /// scheduler to `Stopped` and wakes all waiting workers.
    pub(crate) fn remove_completed_task(&self, task: &Arc<Task>) -> bool {
        let mut state = self.state.lock().unwrap();

        let t = match state.active_task_registry.get(&task.id()) {
            Some(val) => val,
            None => return false,
        };
        if !Arc::ptr_eq(t, task) {
            return false;
        };
        if t.state() != ScheduleState::Completed {
            return false;
        };
        // The executor retains a strong reference through `task`, and the
        // completed future has already been dropped outside scheduler locks.
        state.active_task_registry.remove(&task.id());

        if state.lifecycle == SchedulerLifecycle::ShuttingDown
            && state.active_task_registry.is_empty()
        {
            state.lifecycle = SchedulerLifecycle::Stopped;
            drop(state);
            self.task_available.notify_all();
        }
        true
    }

    /// Reinserts a task after polling returns TaskPollResult::Requeue
    /// The caller must invoke this exactly once per Requeue result
    ///
    /// The polling worker has already transitioned the task to `Queued`.
    /// Calling `notify` again would coalesce the wake without inserting it.
    /// This method validates the registered allocation and queued state,
    /// but does not deduplicate entries: repeated calls for the same
    /// polling result violate the caller contract.
    ///
    /// Returns `true` if a replacement entry is published. A valid
    /// requeue remains permitted while the scheduler is shutting down.
    pub(crate) fn requeue_task(&self, task: Arc<Task>) -> bool {
        let mut state = self.state.lock().unwrap();

        let registered_task = match state.active_task_registry.get(&task.id()) {
            Some(r) => r,
            None => return false,
        };

        if !Arc::ptr_eq(registered_task, &task) {
            return false;
        };

        if task.state() != ScheduleState::Queued {
            return false;
        };

        state.ready_queue.push_back(task);
        drop(state);
        // Publish the queue entry before notifying; waiters inspect the
        // same predicate under the scheduler mutex.
        self.task_available.notify_one();
        true
    }

    /// Waits for ready work or terminal shutdown and dequeues one task.
    ///
    /// The condition variable releases the mutex while sleeping and
    /// rechecks the predicate after notifications or spurious wakeups.
    /// During `ShuttingDown`, an empty queue is not enough to exit:
    /// registered futures may still wake or complete.
    ///
    /// Returns `None` only when the scheduler is `Stopped`. The caller
    /// must poll outside the scheduler lock and handle the result.
    pub(crate) fn wait_for_task(&self) -> Option<Arc<Task>> {
        let mutex = self.state.lock().unwrap();
        let mut mutex = self
            .task_available
            .wait_while(mutex, |x| {
                x.ready_queue.is_empty() && x.lifecycle != SchedulerLifecycle::Stopped
            })
            .unwrap();
        if mutex.lifecycle == SchedulerLifecycle::Stopped {
            return None;
        }
        // If the wait predicate is false and we are not stopped, the queue
        // must be nonempty while this mutex guard remains held.
        let task = mutex.ready_queue.pop_front().unwrap();
        drop(mutex);
        Some(task)
    }

    /// Closes admission and begins graceful shutdown.
    ///
    /// Returns `true` for the first transition from `Running`, and `false`
    /// when shutdown has already begun or finished. An empty registry allows
    /// immediate transition to `Stopped`; otherwise existing tasks drain in
    /// `ShuttingDown` until the last completed task is removed.
    ///
    /// Wakes workers to recheck the lifecycle; does not join threads or
    /// cancel futures.
    pub(crate) fn initiate_shutdown(&self) -> bool {
        let mut mutex = self.state.lock().unwrap();
        let lifecycle = mutex.lifecycle;
        if lifecycle != SchedulerLifecycle::Running {
            return false;
        };

        if mutex.active_task_registry.is_empty() {
            mutex.lifecycle = SchedulerLifecycle::Stopped;
        } else {
            mutex.lifecycle = SchedulerLifecycle::ShuttingDown;
        };
        drop(mutex);

        self.task_available.notify_all();
        true
    }
}

#[cfg(test)]
mod tests {
    use crate::{
        scheduler::{
            error::RegisterTaskError, lifecycle::SchedulerLifecycle, scheduler::Scheduler,
        },
        task::{
            id::Id,
            poll::TaskPollResult,
            scheduling_state::ScheduleState::{self, Queued},
            task::Task,
        },
        waker::task_waker::TaskWaker,
    };
    use std::{
        future::{self, poll_fn},
        sync::{
            Arc, Barrier, Mutex, Weak,
            mpsc::{self},
        },
        task::{Context, Poll, Wake, Waker},
        thread,
        time::Duration,
        vec,
    };

    async fn foo() {}

    fn create_task(task_id: u64, scheduler: &Arc<Scheduler>) -> Task {
        let x = foo();
        let id = Id(task_id);
        let weak_scheduler = Arc::downgrade(scheduler);

        Task::new(x, id, weak_scheduler)
    }

    #[test]
    fn test_register_single_task() {
        let scheduler = Arc::new(Scheduler::new());
        let task = create_task(1, &scheduler);
        let arc_task = Arc::new(task);
        let result = scheduler.register_task(arc_task.clone());
        assert_eq!(result, Ok(()));

        let state = scheduler.state.lock().unwrap();
        let registered_task = state.active_task_registry.get(&Id(1)).unwrap();

        assert!(Arc::ptr_eq(registered_task, &arc_task));
        assert_eq!(state.active_task_registry.len(), 1);
        assert_eq!(state.ready_queue.len(), 0);
        assert_eq!(registered_task.state(), ScheduleState::Waiting)
    }

    #[test]
    fn test_register_duplicate_task() {
        let scheduler = Arc::new(Scheduler::new());

        let task = create_task(1, &scheduler);
        let arc_task = Arc::new(task);

        let result = scheduler.register_task(arc_task.clone());
        assert_eq!(result, Ok(()));

        let state = scheduler.state.lock().unwrap();
        let registered_task = state.active_task_registry.get(&Id(1)).unwrap();
        assert_eq!(state.active_task_registry.len(), 1);
        assert!(state.ready_queue.is_empty());
        assert_eq!(registered_task.state(), ScheduleState::Waiting);
        assert!(Arc::ptr_eq(registered_task, &arc_task));

        drop(state);

        let task_2 = create_task(1, &scheduler);
        let arc_task_2 = Arc::new(task_2);
        let result = scheduler.register_task(arc_task_2.clone());
        assert_eq!(result, Err(RegisterTaskError::DuplicateTaskId));

        let state = scheduler.state.lock().unwrap();
        let registered_task = state.active_task_registry.get(&Id(1)).unwrap();

        assert_eq!(state.active_task_registry.len(), 1);
        assert!(state.ready_queue.is_empty());
        assert_eq!(registered_task.state(), ScheduleState::Waiting);
        assert!(Arc::ptr_eq(registered_task, &arc_task));
    }

    #[test]
    fn test_register_multiple_tasks() {
        let scheduler = Arc::new(Scheduler::new());

        let task1 = create_task(1, &scheduler);
        let arc_task1 = Arc::new(task1);

        let task2 = create_task(2, &scheduler);
        let arc_task2 = Arc::new(task2);

        let task3 = create_task(3, &scheduler);
        let arc_task3 = Arc::new(task3);

        let result = scheduler.register_task(arc_task1.clone());
        assert_eq!(result, Ok(()));

        let result = scheduler.register_task(arc_task2.clone());
        assert_eq!(result, Ok(()));

        let result = scheduler.register_task(arc_task3.clone());
        assert_eq!(result, Ok(()));

        let state = scheduler.state.lock().unwrap();
        assert_eq!(state.active_task_registry.len(), 3);
        assert!(state.ready_queue.is_empty());

        let registered_task1 = state.active_task_registry.get(&Id(1)).unwrap();
        let registered_task2 = state.active_task_registry.get(&Id(2)).unwrap();
        let registered_task3 = state.active_task_registry.get(&Id(3)).unwrap();

        assert!(Arc::ptr_eq(registered_task1, &arc_task1));
        assert!(Arc::ptr_eq(registered_task2, &arc_task2));
        assert!(Arc::ptr_eq(registered_task3, &arc_task3));

        assert_eq!(registered_task1.state(), ScheduleState::Waiting);
        assert_eq!(registered_task2.state(), ScheduleState::Waiting);
        assert_eq!(registered_task3.state(), ScheduleState::Waiting);
    }

    #[test]
    fn test_registry_ownership() {
        let scheduler = Arc::new(Scheduler::new());

        let task1 = create_task(1, &scheduler);
        let arc_task1 = Arc::new(task1);
        let weak_task = Arc::downgrade(&arc_task1);

        let result = scheduler.register_task(arc_task1.clone());
        assert_eq!(result, Ok(()));

        drop(arc_task1);
        assert!(weak_task.upgrade().is_some());

        drop(scheduler);
        assert!(weak_task.upgrade().is_none())
    }

    #[test]
    fn test_concurrent_registration_same_id() {
        let scheduler = Arc::new(Scheduler::new());

        let scheduler1 = scheduler.clone();
        let scheduler2 = scheduler.clone();

        let task1 = create_task(1, &scheduler);
        let arc_task1 = Arc::new(task1);
        let cloned_arc_task1 = arc_task1.clone();

        let task2 = create_task(1, &scheduler);
        let arc_task2 = Arc::new(task2);
        let cloned_arc_task2 = arc_task2.clone();
        let arc_barrier = Arc::new(Barrier::new(2));

        let b1 = arc_barrier.clone();
        let b2 = arc_barrier.clone();

        let handle1 = thread::spawn(move || {
            b1.wait();
            scheduler1.register_task(cloned_arc_task1)
        });

        let handle2 = thread::spawn(move || {
            b2.wait();
            scheduler2.register_task(cloned_arc_task2)
        });

        let mut results = Vec::new();

        let r1 = handle1.join().unwrap();
        let r2 = handle2.join().unwrap();

        results.push(r1);
        results.push(r2);

        let ok = results.iter().filter(|x| x.is_ok()).count();
        assert_eq!(ok, 1);
        let err = results.iter().filter(|x| x.is_err()).count();
        assert_eq!(err, 1);

        let state = scheduler.state.lock().unwrap();

        assert_eq!(state.active_task_registry.len(), 1);
        assert!(state.ready_queue.is_empty());

        assert_eq!(arc_task1.state(), ScheduleState::Waiting);
        assert_eq!(arc_task2.state(), ScheduleState::Waiting);

        let registerd_task = state.active_task_registry.get(&Id(1)).unwrap();
        if r1.is_ok() {
            assert!(Arc::ptr_eq(registerd_task, &arc_task1));
        }
        if r2.is_ok() {
            assert!(Arc::ptr_eq(registerd_task, &arc_task2));
        }
    }

    #[test]
    fn test_concurrent_registration_diff_ids() {
        let scheduler = Arc::new(Scheduler::new());

        let scheduler1 = scheduler.clone();
        let scheduler2 = scheduler.clone();

        let task1 = create_task(1, &scheduler);
        let arc_task1 = Arc::new(task1);
        let cloned_arc_task1 = arc_task1.clone();

        let task2 = create_task(2, &scheduler);
        let arc_task2 = Arc::new(task2);
        let cloned_arc_task2 = arc_task2.clone();
        let arc_barrier = Arc::new(Barrier::new(2));

        let b1 = arc_barrier.clone();
        let b2 = arc_barrier.clone();

        let handle1 = thread::spawn(move || {
            b1.wait();
            scheduler1.register_task(cloned_arc_task1)
        });

        let handle2 = thread::spawn(move || {
            b2.wait();
            scheduler2.register_task(cloned_arc_task2)
        });

        let mut results = Vec::new();

        let r1 = handle1.join().unwrap();
        let r2 = handle2.join().unwrap();

        results.push(r1);
        results.push(r2);

        let ok = results.iter().filter(|x| x.is_ok()).count();
        assert_eq!(ok, 2);
        let err = results.iter().filter(|x| x.is_err()).count();
        assert_eq!(err, 0);

        let state = scheduler.state.lock().unwrap();

        assert_eq!(state.active_task_registry.len(), 2);
        assert!(state.ready_queue.is_empty());

        assert_eq!(arc_task1.state(), ScheduleState::Waiting);
        assert_eq!(arc_task2.state(), ScheduleState::Waiting);

        let registerd_task1 = state.active_task_registry.get(&Id(1)).unwrap();
        assert!(Arc::ptr_eq(registerd_task1, &arc_task1));

        let registerd_task2 = state.active_task_registry.get(&Id(2)).unwrap();
        assert!(Arc::ptr_eq(registerd_task2, &arc_task2));
    }

    #[test]
    fn test_schedule_registered_task() {
        let scheduler = Arc::new(Scheduler::new());

        let task = create_task(1, &scheduler);
        let arc_task = Arc::new(task);
        assert_eq!(arc_task.state(), ScheduleState::Waiting);

        let result = scheduler.register_task(arc_task.clone());
        assert_eq!(result, Ok(()));

        let result = scheduler.schedule_task(arc_task.clone());
        assert!(result);
        assert_eq!(arc_task.state(), ScheduleState::Queued);

        let state = scheduler.state.lock().unwrap();

        let ready_queue_count = state.ready_queue.len();
        assert_eq!(ready_queue_count, 1);

        let registry_count = state.active_task_registry.len();
        assert_eq!(registry_count, 1);

        let queued_task = &state.ready_queue.front().unwrap();
        assert!(Arc::ptr_eq(queued_task, &arc_task));

        let registry_task = state.active_task_registry.get(&arc_task.id()).unwrap();
        assert!(Arc::ptr_eq(registry_task, &arc_task));
    }

    #[test]
    fn test_schedule_unregistered_task() {
        let scheduler = Arc::new(Scheduler::new());

        let task = create_task(1, &scheduler);
        let arc_task = Arc::new(task);
        assert_eq!(arc_task.state(), ScheduleState::Waiting);

        let result = scheduler.schedule_task(arc_task.clone());
        assert!(!result);

        let state = scheduler.state.lock().unwrap();

        let ready_queue_length = state.ready_queue.len();
        assert_eq!(ready_queue_length, 0);

        let registry_length = state.active_task_registry.len();
        assert_eq!(registry_length, 0);

        assert_eq!(arc_task.state(), ScheduleState::Waiting);
    }

    #[test]
    fn test_schedule_different_allocation_same_id() {
        let scheduler = Arc::new(Scheduler::new());
        let task1 = create_task(1, &scheduler);
        let arc_task1 = Arc::new(task1);

        let task2 = create_task(1, &scheduler);
        let arc_task2 = Arc::new(task2);

        assert_eq!(arc_task1.id(), arc_task2.id());

        assert!(!Arc::ptr_eq(&arc_task1, &arc_task2));

        let result = scheduler.register_task(arc_task1.clone());
        assert_eq!(result, Ok(()));

        let result = scheduler.schedule_task(arc_task2.clone());
        assert!(!result);

        let state = scheduler.state.lock().unwrap();

        assert!(state.ready_queue.is_empty());

        let registry_length = state.active_task_registry.len();
        assert_eq!(registry_length, 1);

        assert_eq!(arc_task1.state(), ScheduleState::Waiting);
        assert_eq!(arc_task2.state(), ScheduleState::Waiting);

        let registered_task = state.active_task_registry.get(&Id(1)).unwrap();
        assert!(Arc::ptr_eq(registered_task, &arc_task1))
    }

    #[test]
    fn test_schedule_same_task_multiple_times() {
        let scheduler = Arc::new(Scheduler::new());

        let task = create_task(1, &scheduler);
        let arc_task = Arc::new(task);
        assert_eq!(arc_task.state(), ScheduleState::Waiting);

        let result = scheduler.register_task(arc_task.clone());
        assert_eq!(result, Ok(()));

        let result = scheduler.schedule_task(arc_task.clone());
        assert!(result);

        let result = scheduler.schedule_task(arc_task.clone());
        assert!(!result);

        let result = scheduler.schedule_task(arc_task.clone());
        assert!(!result);

        assert_eq!(arc_task.state(), ScheduleState::Queued);

        let state = scheduler.state.lock().unwrap();

        let ready_queue_length = state.ready_queue.len();
        assert_eq!(ready_queue_length, 1);

        let registry_length = state.active_task_registry.len();
        assert_eq!(registry_length, 1);

        let queued_task = state.ready_queue.front().unwrap();

        assert!(Arc::ptr_eq(queued_task, &arc_task));

        let registered_task = state.active_task_registry.get(&Id(1)).unwrap();
        assert!(Arc::ptr_eq(registered_task, &arc_task))
    }

    #[test]
    fn test_schedule_multiple_tasks_fifo() {
        let scheduler = Arc::new(Scheduler::new());

        let task1 = create_task(1, &scheduler);
        let arc_task1 = Arc::new(task1);

        let task2 = create_task(2, &scheduler);
        let arc_task2 = Arc::new(task2);

        let task3 = create_task(3, &scheduler);
        let arc_task3 = Arc::new(task3);

        let result = scheduler.register_task(arc_task1.clone());
        assert_eq!(result, Ok(()));

        let result = scheduler.register_task(arc_task2.clone());
        assert_eq!(result, Ok(()));

        let result = scheduler.register_task(arc_task3.clone());
        assert_eq!(result, Ok(()));

        let result = scheduler.schedule_task(arc_task3.clone());
        assert!(result);

        let result = scheduler.schedule_task(arc_task1.clone());
        assert!(result);

        let result = scheduler.schedule_task(arc_task2.clone());
        assert!(result);

        assert_eq!(arc_task1.state(), ScheduleState::Queued);
        assert_eq!(arc_task2.state(), ScheduleState::Queued);
        assert_eq!(arc_task3.state(), ScheduleState::Queued);

        let state = scheduler.state.lock().unwrap();

        let ready_queue_length = state.ready_queue.len();
        assert_eq!(ready_queue_length, 3);

        let registry_length = state.active_task_registry.len();
        assert_eq!(registry_length, 3);

        let index_0 = &state.ready_queue[0];
        let index_1 = &state.ready_queue[1];
        let index_2 = &state.ready_queue[2];

        assert!(Arc::ptr_eq(index_0, &arc_task3));
        assert!(Arc::ptr_eq(index_1, &arc_task1));
        assert!(Arc::ptr_eq(index_2, &arc_task2));

        let registered_task1 = state.active_task_registry.get(&Id(1)).unwrap();
        assert!(Arc::ptr_eq(registered_task1, &arc_task1));

        let registered_task2 = state.active_task_registry.get(&Id(2)).unwrap();
        assert!(Arc::ptr_eq(registered_task2, &arc_task2));

        let registered_task3 = state.active_task_registry.get(&Id(3)).unwrap();
        assert!(Arc::ptr_eq(registered_task3, &arc_task3))
    }

    #[test]
    fn test_schedule_completed_task() {
        let scheduler = Arc::new(Scheduler::new());

        let task1 = create_task(1, &scheduler);
        let arc_task1 = Arc::new(task1);

        let result = scheduler.register_task(arc_task1.clone());
        assert_eq!(result, Ok(()));

        let result = scheduler.schedule_task(arc_task1.clone());
        assert!(result);

        let mut state = scheduler.state.lock().unwrap();
        let popped = state.ready_queue.pop_front().unwrap();
        assert!(Arc::ptr_eq(&popped, &arc_task1));

        drop(state);

        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);

        let result = arc_task1.poll_future(&mut cx);
        assert_eq!(result, TaskPollResult::Completed);

        assert_eq!(arc_task1.state(), ScheduleState::Completed);

        let result = scheduler.schedule_task(arc_task1.clone());
        assert!(!result);
        assert_eq!(arc_task1.state(), ScheduleState::Completed);

        let state = scheduler.state.lock().unwrap();

        assert!(state.ready_queue.is_empty());
        assert_eq!(state.active_task_registry.len(), 1);

        let registered_task1 = state.active_task_registry.get(&Id(1)).unwrap();
        assert!(Arc::ptr_eq(registered_task1, &arc_task1));
    }

    fn bar(cx: &mut Context<'_>) -> Poll<()> {
        cx.waker().wake_by_ref();
        Poll::Pending
    }

    struct TestSchedulerWaker {
        scheduler: Weak<Scheduler>,
        task: Weak<Task>,
    }

    impl Wake for TestSchedulerWaker {
        fn wake(self: Arc<Self>) {
            let task = self.task.upgrade().unwrap();
            assert_eq!(task.state(), ScheduleState::BeingPolled);
            let scheduler = self.scheduler.upgrade().unwrap();
            let result = scheduler.schedule_task(task.clone());
            assert!(!result);
            assert_eq!(task.state(), ScheduleState::Notified);

            let state = scheduler.state.lock().unwrap();
            assert!(state.ready_queue.is_empty())
        }
    }

    #[test]
    fn test_schedule_task_during_polling() {
        let result = poll_fn(bar);

        let scheduler = Arc::new(Scheduler::new());
        let weak = Arc::downgrade(&scheduler);

        let task = Task::new(result, Id(1), weak.clone());
        let arc_task1 = Arc::new(task);
        let weak_arc_task1 = Arc::downgrade(&arc_task1);

        let result = scheduler.register_task(arc_task1.clone());
        assert_eq!(result, Ok(()));

        let result = scheduler.schedule_task(arc_task1.clone());
        assert!(result);

        let mut state = scheduler.state.lock().unwrap();
        let popped = state.ready_queue.pop_front().unwrap();
        assert!(Arc::ptr_eq(&popped, &arc_task1));

        drop(state);

        let tsw = TestSchedulerWaker {
            scheduler: weak,
            task: weak_arc_task1,
        };

        let waker = Waker::from(Arc::new(tsw));

        let mut cx = Context::from_waker(&waker);

        let result = arc_task1.poll_future(&mut cx);
        assert_eq!(result, TaskPollResult::Requeue);

        assert_eq!(arc_task1.state(), ScheduleState::Queued);

        let state = scheduler.state.lock().unwrap();

        assert!(state.ready_queue.is_empty());
        assert_eq!(state.active_task_registry.len(), 1);

        let registered_task1 = state.active_task_registry.get(&Id(1)).unwrap();
        assert!(Arc::ptr_eq(registered_task1, &arc_task1));
    }

    #[test]
    fn test_concurrent_schedule_same_task() {
        let scheduler = Arc::new(Scheduler::new());

        let task1 = create_task(1, &scheduler);
        let arc_task1 = Arc::new(task1);

        let result = scheduler.register_task(arc_task1.clone());
        assert_eq!(result, Ok(()));

        let barrier = Arc::new(Barrier::new(8));

        let mut handles = Vec::new();

        for _ in 0..8 {
            let clone_scheduler = scheduler.clone();
            let clone_task = arc_task1.clone();
            let clone_barrier = barrier.clone();
            let handle = thread::spawn(move || {
                clone_barrier.wait();
                clone_scheduler.schedule_task(clone_task)
            });
            handles.push(handle);
        }
        let mut results = Vec::new();

        for h in handles {
            let r = h.join().unwrap();
            results.push(r);
        }

        let count = results.iter().filter(|&&x| x).count();
        assert_eq!(count, 1);

        let state = scheduler.state.lock().unwrap();

        assert_eq!(state.ready_queue.len(), 1);
        assert_eq!(state.active_task_registry.len(), 1);

        let registered_task1 = state.active_task_registry.get(&Id(1)).unwrap();
        assert!(Arc::ptr_eq(registered_task1, &arc_task1));

        assert_eq!(arc_task1.state(), ScheduleState::Queued);

        let first_element = &state.ready_queue[0];
        assert!(Arc::ptr_eq(first_element, &arc_task1));
    }

    #[test]
    fn test_concurrent_schedule_distinct_tasks() {
        let scheduler = Arc::new(Scheduler::new());
        let mut tasks = Vec::new();
        for i in 1..9 {
            let clone_scheduler = scheduler.clone();
            let task1 = create_task(i, &clone_scheduler);
            let arc_task1 = Arc::new(task1);
            let result = clone_scheduler.register_task(arc_task1.clone());
            assert_eq!(result, Ok(()));
            tasks.push(arc_task1);
        }

        let tasks2 = tasks.clone();
        let barrier = Arc::new(Barrier::new(8));

        let mut handles = vec![];
        for task in tasks {
            let clone_scheduler = scheduler.clone();
            let clone_barrier = barrier.clone();
            let handle = thread::spawn(move || {
                clone_barrier.wait();
                clone_scheduler.schedule_task(task.clone())
            });
            handles.push(handle);
        }

        let mut results = vec![];
        for h in handles {
            results.push(h.join().unwrap())
        }

        let count = results.iter().filter(|&&x| x).count();
        assert_eq!(count, 8);

        let state = scheduler.state.lock().unwrap();

        assert_eq!(state.ready_queue.len(), 8);
        assert_eq!(state.active_task_registry.len(), 8);

        for task in tasks2 {
            let id = task.id();
            let registered_task = state.active_task_registry.get(&id).unwrap();
            assert_eq!(
                state
                    .ready_queue
                    .iter()
                    .filter(|&x| Arc::ptr_eq(x, &task))
                    .count(),
                1
            );
            assert!(Arc::ptr_eq(&task, registered_task));
            assert_eq!(task.state(), ScheduleState::Queued);
        }
    }

    #[test]
    fn test_concurrent_schedule_valid_and_invalid_allocations() {
        let scheduler = Arc::new(Scheduler::new());

        let task1 = create_task(1, &scheduler);
        let arc_task1 = Arc::new(task1);

        let task2 = create_task(1, &scheduler);
        let arc_task2 = Arc::new(task2);

        assert_eq!(arc_task1.id(), arc_task2.id());
        assert!(!Arc::ptr_eq(&arc_task1, &arc_task2));

        let result = scheduler.register_task(arc_task1.clone());
        assert_eq!(result, Ok(()));

        let barrier = Arc::new(Barrier::new(8));

        let mut handles1 = vec![];
        let mut handles2 = vec![];

        for _ in 0..4 {
            let clone_barrier = barrier.clone();
            let clone_arc_task1 = arc_task1.clone();
            let clone_scheduler = scheduler.clone();
            let handle = thread::spawn(move || {
                clone_barrier.wait();
                clone_scheduler.schedule_task(clone_arc_task1)
            });
            handles1.push(handle);
        }

        for _ in 0..4 {
            let clone_barrier = barrier.clone();
            let clone_arc_task2 = arc_task2.clone();
            let clone_scheduler = scheduler.clone();
            let handle = thread::spawn(move || {
                clone_barrier.wait();
                clone_scheduler.schedule_task(clone_arc_task2)
            });
            handles2.push(handle);
        }

        let mut results1 = vec![];
        let mut results2 = vec![];

        for h in handles1 {
            results1.push(h.join().unwrap())
        }

        for h in handles2 {
            results2.push(h.join().unwrap())
        }

        let true_1 = results1.iter().filter(|&&x| x).count();
        assert_eq!(true_1, 1);

        let false_3 = results1.iter().filter(|&&x| !x).count();
        assert_eq!(false_3, 3);

        let false_4 = results2.iter().filter(|&&x| !x).count();
        assert_eq!(false_4, 4);

        assert_eq!(arc_task1.state(), ScheduleState::Queued);
        assert_eq!(arc_task2.state(), ScheduleState::Waiting);

        let state = scheduler.state.lock().unwrap();

        assert_eq!(state.ready_queue.len(), 1);
        assert_eq!(state.active_task_registry.len(), 1);

        let registered_task1 = state.active_task_registry.get(&Id(1)).unwrap();
        assert!(Arc::ptr_eq(registered_task1, &arc_task1));

        let index_0 = &state.ready_queue[0];
        assert!(Arc::ptr_eq(index_0, &arc_task1));
    }

    #[test]
    fn test_pop_empty_queue() {
        let scheduler = Arc::new(Scheduler::new());
        let task = scheduler.pop_task();
        assert!(task.is_none());

        let state = scheduler.state.lock().unwrap();
        assert!(state.ready_queue.is_empty());
        assert!(state.active_task_registry.is_empty());
    }

    #[test]
    fn test_pop_single_task() {
        let scheduler = Arc::new(Scheduler::new());
        let task1 = create_task(1, &scheduler);
        let arc_task1 = Arc::new(task1);

        let result = scheduler.register_task(arc_task1.clone());
        assert_eq!(result, Ok(()));

        let result = scheduler.schedule_task(arc_task1.clone());
        assert!(result);

        let opt = scheduler.pop_task();
        assert!(opt.is_some());

        let task = opt.unwrap();
        assert_eq!(task.state(), ScheduleState::Queued);
        assert!(Arc::ptr_eq(&task, &arc_task1));

        let state = scheduler.state.lock().unwrap();
        assert!(state.ready_queue.is_empty());
        assert_eq!(state.active_task_registry.len(), 1);

        let registered = state.active_task_registry.get(&task.id()).unwrap();
        assert!(Arc::ptr_eq(registered, &arc_task1));
    }

    #[test]
    fn test_pop_multiple_tasks_fifo() {
        let scheduler = Arc::new(Scheduler::new());
        let task1 = create_task(1, &scheduler);
        let arc_task1 = Arc::new(task1);

        let task2 = create_task(2, &scheduler);
        let arc_task2 = Arc::new(task2);

        let task3 = create_task(3, &scheduler);
        let arc_task3 = Arc::new(task3);

        let result = scheduler.register_task(arc_task1.clone());
        assert_eq!(result, Ok(()));

        let result = scheduler.register_task(arc_task2.clone());
        assert_eq!(result, Ok(()));

        let result = scheduler.register_task(arc_task3.clone());
        assert_eq!(result, Ok(()));

        let result = scheduler.schedule_task(arc_task3.clone());
        assert!(result);

        let result = scheduler.schedule_task(arc_task1.clone());
        assert!(result);

        let result = scheduler.schedule_task(arc_task2.clone());
        assert!(result);

        assert_eq!(arc_task1.state(), ScheduleState::Queued);
        assert_eq!(arc_task2.state(), ScheduleState::Queued);
        assert_eq!(arc_task3.state(), ScheduleState::Queued);

        let t3 = scheduler.pop_task().unwrap();
        let t1 = scheduler.pop_task().unwrap();
        let t2 = scheduler.pop_task().unwrap();

        assert!(Arc::ptr_eq(&t3, &arc_task3));
        assert!(Arc::ptr_eq(&t1, &arc_task1));
        assert!(Arc::ptr_eq(&t2, &arc_task2));

        let state = scheduler.state.lock().unwrap();
        assert!(state.ready_queue.is_empty());
        assert_eq!(state.active_task_registry.len(), 3);

        let registered_task1 = state.active_task_registry.get(&Id(1)).unwrap();
        assert!(Arc::ptr_eq(registered_task1, &arc_task1));

        let registered_task2 = state.active_task_registry.get(&Id(2)).unwrap();
        assert!(Arc::ptr_eq(registered_task2, &arc_task2));

        let registered_task3 = state.active_task_registry.get(&Id(3)).unwrap();
        assert!(Arc::ptr_eq(registered_task3, &arc_task3));

        assert_eq!(arc_task1.state(), ScheduleState::Queued);
        assert_eq!(arc_task2.state(), ScheduleState::Queued);
        assert_eq!(arc_task3.state(), ScheduleState::Queued);
    }

    #[test]
    fn test_pop_until_empty() {
        let scheduler = Arc::new(Scheduler::new());
        let task1 = create_task(1, &scheduler);
        let arc_task1 = Arc::new(task1);

        let task2 = create_task(2, &scheduler);
        let arc_task2 = Arc::new(task2);

        let result = scheduler.register_task(arc_task1.clone());
        assert_eq!(result, Ok(()));

        let result = scheduler.register_task(arc_task2.clone());
        assert_eq!(result, Ok(()));

        let result = scheduler.schedule_task(arc_task1.clone());
        assert!(result);

        let result = scheduler.schedule_task(arc_task2.clone());
        assert!(result);

        assert_eq!(arc_task1.state(), ScheduleState::Queued);
        assert_eq!(arc_task2.state(), ScheduleState::Queued);

        let t1 = scheduler.pop_task().unwrap();
        let t2 = scheduler.pop_task().unwrap();

        assert!(Arc::ptr_eq(&t1, &arc_task1));
        assert!(Arc::ptr_eq(&t2, &arc_task2));

        assert_eq!(t1.state(), ScheduleState::Queued);
        assert_eq!(t2.state(), ScheduleState::Queued);

        let n1 = scheduler.pop_task();
        assert!(n1.is_none());

        let n2 = scheduler.pop_task();
        assert!(n2.is_none());

        let n3 = scheduler.pop_task();
        assert!(n3.is_none());

        assert_eq!(t1.state(), ScheduleState::Queued);
        assert_eq!(t2.state(), ScheduleState::Queued);

        let state = scheduler.state.lock().unwrap();
        assert!(state.ready_queue.is_empty());
        assert_eq!(state.active_task_registry.len(), 2);

        let registered_task1 = state.active_task_registry.get(&Id(1)).unwrap();
        assert!(Arc::ptr_eq(registered_task1, &arc_task1));

        let registered_task2 = state.active_task_registry.get(&Id(2)).unwrap();
        assert!(Arc::ptr_eq(registered_task2, &arc_task2));
    }

    #[test]
    fn test_pop_preserves_registry() {
        let scheduler = Arc::new(Scheduler::new());
        let task1 = create_task(1, &scheduler);
        let arc_task1 = Arc::new(task1);

        let task2 = create_task(2, &scheduler);
        let arc_task2 = Arc::new(task2);

        let task3 = create_task(3, &scheduler);
        let arc_task3 = Arc::new(task3);

        let task4 = create_task(4, &scheduler);
        let arc_task4 = Arc::new(task4);

        let result = scheduler.register_task(arc_task1.clone());
        assert_eq!(result, Ok(()));

        let result = scheduler.register_task(arc_task2.clone());
        assert_eq!(result, Ok(()));

        let result = scheduler.register_task(arc_task3.clone());
        assert_eq!(result, Ok(()));

        let result = scheduler.register_task(arc_task4.clone());
        assert_eq!(result, Ok(()));

        let result = scheduler.schedule_task(arc_task2.clone());
        assert!(result);

        let result = scheduler.schedule_task(arc_task4.clone());
        assert!(result);

        let t2 = scheduler.pop_task().unwrap();
        let t4 = scheduler.pop_task().unwrap();

        assert!(Arc::ptr_eq(&t2, &arc_task2));
        assert!(Arc::ptr_eq(&t4, &arc_task4));

        assert_eq!(t2.state(), ScheduleState::Queued);
        assert_eq!(t4.state(), ScheduleState::Queued);

        let n1 = scheduler.pop_task();
        assert!(n1.is_none());

        let state = scheduler.state.lock().unwrap();
        assert!(state.ready_queue.is_empty());
        assert_eq!(state.active_task_registry.len(), 4);

        assert_eq!(t2.state(), ScheduleState::Queued);
        assert_eq!(t4.state(), ScheduleState::Queued);
        assert_eq!(arc_task1.state(), ScheduleState::Waiting);
        assert_eq!(arc_task3.state(), ScheduleState::Waiting);

        let registered_task1 = state.active_task_registry.get(&Id(1)).unwrap();
        assert!(Arc::ptr_eq(registered_task1, &arc_task1));

        let registered_task2 = state.active_task_registry.get(&Id(2)).unwrap();
        assert!(Arc::ptr_eq(registered_task2, &arc_task2));

        let registered_task3 = state.active_task_registry.get(&Id(3)).unwrap();
        assert!(Arc::ptr_eq(registered_task3, &arc_task3));

        let registered_task4 = state.active_task_registry.get(&Id(4)).unwrap();
        assert!(Arc::ptr_eq(registered_task4, &arc_task4));
    }

    #[test]
    fn test_concurrent_pop_tasks() {
        let scheduler = Arc::new(Scheduler::new());
        let task1 = create_task(1, &scheduler);
        let arc_task1 = Arc::new(task1);

        let task2 = create_task(2, &scheduler);
        let arc_task2 = Arc::new(task2);

        let task3 = create_task(3, &scheduler);
        let arc_task3 = Arc::new(task3);

        let task4 = create_task(4, &scheduler);
        let arc_task4 = Arc::new(task4);

        let result = scheduler.register_task(arc_task1.clone());
        assert_eq!(result, Ok(()));

        let result = scheduler.register_task(arc_task2.clone());
        assert_eq!(result, Ok(()));

        let result = scheduler.register_task(arc_task3.clone());
        assert_eq!(result, Ok(()));

        let result = scheduler.register_task(arc_task4.clone());
        assert_eq!(result, Ok(()));

        let result = scheduler.schedule_task(arc_task1.clone());
        assert!(result);

        let result = scheduler.schedule_task(arc_task2.clone());
        assert!(result);

        let result = scheduler.schedule_task(arc_task3.clone());
        assert!(result);

        let result = scheduler.schedule_task(arc_task4.clone());
        assert!(result);

        let barrier = Arc::new(Barrier::new(8));

        let mut handles = Vec::new();
        for _ in 0..8 {
            let clone_barrier = barrier.clone();
            let clone_scheduler = scheduler.clone();
            let handle = thread::spawn(move || {
                clone_barrier.wait();
                clone_scheduler.pop_task()
            });
            handles.push(handle);
        }

        let mut results = Vec::new();
        for h in handles {
            let r = h.join().unwrap();
            results.push(r)
        }

        let no_of_some = results.iter().filter(|&x| x.is_some()).count();
        let no_of_none = results.iter().filter(|&x| x.is_none()).count();

        assert_eq!(no_of_none, 4);
        assert_eq!(no_of_some, 4);

        let state = scheduler.state.lock().unwrap();
        assert!(state.ready_queue.is_empty());
        assert_eq!(state.active_task_registry.len(), 4);

        assert_eq!(arc_task1.state(), ScheduleState::Queued);
        assert_eq!(arc_task2.state(), ScheduleState::Queued);
        assert_eq!(arc_task3.state(), ScheduleState::Queued);
        assert_eq!(arc_task4.state(), ScheduleState::Queued);

        let registered_task1 = state.active_task_registry.get(&Id(1)).unwrap();
        assert!(Arc::ptr_eq(registered_task1, &arc_task1));

        let registered_task2 = state.active_task_registry.get(&Id(2)).unwrap();
        assert!(Arc::ptr_eq(registered_task2, &arc_task2));

        let registered_task3 = state.active_task_registry.get(&Id(3)).unwrap();
        assert!(Arc::ptr_eq(registered_task3, &arc_task3));

        let registered_task4 = state.active_task_registry.get(&Id(4)).unwrap();
        assert!(Arc::ptr_eq(registered_task4, &arc_task4));

        let tasks = [&arc_task1, &arc_task2, &arc_task3, &arc_task4];

        for task in tasks {
            let iter = results.iter().flatten();
            let x = iter.filter(|&x| Arc::ptr_eq(x, task)).count();
            assert_eq!(x, 1);
        }
    }

    #[test]
    fn test_concurrent_schedule_and_pop_tasks() {
        let scheduler = Arc::new(Scheduler::new());
        let task1 = create_task(1, &scheduler);
        let arc_task1 = Arc::new(task1);

        let task2 = create_task(2, &scheduler);
        let arc_task2 = Arc::new(task2);

        let task3 = create_task(3, &scheduler);
        let arc_task3 = Arc::new(task3);

        let task4 = create_task(4, &scheduler);
        let arc_task4 = Arc::new(task4);

        let result = scheduler.register_task(arc_task1.clone());
        assert_eq!(result, Ok(()));

        let result = scheduler.register_task(arc_task2.clone());
        assert_eq!(result, Ok(()));

        let result = scheduler.register_task(arc_task3.clone());
        assert_eq!(result, Ok(()));

        let result = scheduler.register_task(arc_task4.clone());
        assert_eq!(result, Ok(()));

        let barrier = Arc::new(Barrier::new(8));

        let tasks = vec![
            arc_task1.clone(),
            arc_task2.clone(),
            arc_task3.clone(),
            arc_task4.clone(),
        ];

        let mut handles1 = vec![];
        let mut handles2 = vec![];

        for task in &tasks {
            let cloned_barrier = barrier.clone();
            let cloned_scheduler = scheduler.clone();
            let cloned_task = task.clone();
            let handle = thread::spawn(move || {
                cloned_barrier.wait();
                cloned_scheduler.schedule_task(cloned_task)
            });
            handles1.push(handle);
        }

        for _ in 0..tasks.len() {
            let cloned_barrier = barrier.clone();
            let cloned_scheduler = scheduler.clone();
            let handle = thread::spawn(move || {
                cloned_barrier.wait();
                cloned_scheduler.pop_task()
            });
            handles2.push(handle);
        }

        let mut results1 = vec![];
        let mut results2 = vec![];

        for h in handles1 {
            results1.push(h.join().unwrap())
        }

        for h in handles2 {
            results2.push(h.join().unwrap())
        }

        let c1 = results1.iter().filter(|&&x| x).count();
        assert_eq!(c1, 4);

        let mut results3 = vec![];
        while let Some(x) = scheduler.pop_task() {
            results3.push(x);
        }

        let state = scheduler.state.lock().unwrap();

        assert!(state.ready_queue.is_empty());
        assert_eq!(state.active_task_registry.len(), 4);

        assert_eq!(arc_task1.state(), ScheduleState::Queued);
        assert_eq!(arc_task2.state(), ScheduleState::Queued);
        assert_eq!(arc_task3.state(), ScheduleState::Queued);
        assert_eq!(arc_task4.state(), ScheduleState::Queued);

        let registered_task1 = state.active_task_registry.get(&Id(1)).unwrap();
        assert!(Arc::ptr_eq(registered_task1, &arc_task1));

        let registered_task2 = state.active_task_registry.get(&Id(2)).unwrap();
        assert!(Arc::ptr_eq(registered_task2, &arc_task2));

        let registered_task3 = state.active_task_registry.get(&Id(3)).unwrap();
        assert!(Arc::ptr_eq(registered_task3, &arc_task3));

        let registered_task4 = state.active_task_registry.get(&Id(4)).unwrap();
        assert!(Arc::ptr_eq(registered_task4, &arc_task4));

        let tasks = [&arc_task1, &arc_task2, &arc_task3, &arc_task4];

        for task in tasks {
            let iter = results2.iter().flatten().chain(results3.iter());
            assert_eq!(iter.clone().count(), 4);
            let x = iter.filter(|&x| Arc::ptr_eq(x, task)).count();
            assert_eq!(x, 1);
        }
    }

    #[test]
    fn test_remove_completed_task() {
        let scheduler = Arc::new(Scheduler::new());
        let task1 = create_task(1, &scheduler);
        let arc_task1 = Arc::new(task1);

        let result = scheduler.register_task(arc_task1.clone());
        assert_eq!(result, Ok(()));

        let result = scheduler.schedule_task(arc_task1.clone());
        assert!(result);

        let t = scheduler.pop_task().unwrap();
        assert!(Arc::ptr_eq(&t, &arc_task1));

        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);

        let result = t.poll_future(&mut cx);
        assert_eq!(result, TaskPollResult::Completed);

        assert_eq!(arc_task1.state(), ScheduleState::Completed);
        assert!(scheduler.remove_completed_task(&arc_task1));
        assert_eq!(arc_task1.state(), ScheduleState::Completed);

        let state = scheduler.state.lock().unwrap();
        assert!(!state.active_task_registry.contains_key(&arc_task1.id()));
        assert!(state.ready_queue.is_empty());
        assert!(state.active_task_registry.is_empty());
    }

    #[test]
    fn test_remove_unregistered_completed_task() {
        let scheduler = Arc::new(Scheduler::new());
        let task1 = create_task(1, &scheduler);
        let arc_task1 = Arc::new(task1);

        assert!(arc_task1.notify());

        assert_eq!(arc_task1.state(), ScheduleState::Queued);

        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);
        let result = arc_task1.poll_future(&mut cx);

        assert_eq!(arc_task1.state(), ScheduleState::Completed);
        assert_eq!(result, TaskPollResult::Completed);

        assert!(!scheduler.remove_completed_task(&arc_task1));
        assert_eq!(arc_task1.state(), ScheduleState::Completed);

        let state = scheduler.state.lock().unwrap();
        assert!(state.ready_queue.is_empty());
        assert!(state.active_task_registry.is_empty());
    }

    #[test]
    fn test_remove_waiting_task() {
        let scheduler = Arc::new(Scheduler::new());
        let task1 = create_task(1, &scheduler);
        let arc_task1 = Arc::new(task1);

        let result = scheduler.register_task(arc_task1.clone());
        assert_eq!(result, Ok(()));

        assert_eq!(arc_task1.state(), ScheduleState::Waiting);
        assert!(!scheduler.remove_completed_task(&arc_task1));
        assert_eq!(arc_task1.state(), ScheduleState::Waiting);

        let state = scheduler.state.lock().unwrap();
        assert!(state.ready_queue.is_empty());
        assert_eq!(state.active_task_registry.len(), 1);

        let registered_task1 = state.active_task_registry.get(&Id(1)).unwrap();
        assert!(Arc::ptr_eq(registered_task1, &arc_task1));
    }

    #[test]
    fn test_remove_queued_task() {
        let scheduler = Arc::new(Scheduler::new());
        let task1 = create_task(1, &scheduler);
        let arc_task1 = Arc::new(task1);

        let result = scheduler.register_task(arc_task1.clone());
        assert_eq!(result, Ok(()));

        let result = scheduler.schedule_task(arc_task1.clone());
        assert!(result);

        assert_eq!(arc_task1.state(), ScheduleState::Queued);
        assert!(!scheduler.remove_completed_task(&arc_task1));
        assert_eq!(arc_task1.state(), ScheduleState::Queued);

        let state = scheduler.state.lock().unwrap();
        assert_eq!(state.ready_queue.len(), 1);
        assert_eq!(state.active_task_registry.len(), 1);

        let registered_task1 = state.active_task_registry.get(&Id(1)).unwrap();
        assert!(Arc::ptr_eq(registered_task1, &arc_task1));

        let queue_task = state.ready_queue.front().unwrap();
        assert!(Arc::ptr_eq(queue_task, &arc_task1));
    }

    #[test]
    fn test_remove_task_during_polling() {
        let enter_barrier = Arc::new(Barrier::new(2));
        let release_barrier = Arc::new(Barrier::new(2));

        let clone_enter = enter_barrier.clone();
        let clone_release = release_barrier.clone();

        let result = poll_fn(move |_cx| {
            clone_enter.wait();
            clone_release.wait();
            Poll::Ready(())
        });

        let scheduler = Arc::new(Scheduler::new());
        let weak = Arc::downgrade(&scheduler);

        let task = Task::new(result, Id(1), weak.clone());
        let arc_task1 = Arc::new(task);

        let result = scheduler.register_task(arc_task1.clone());
        assert_eq!(result, Ok(()));

        let result = scheduler.schedule_task(arc_task1.clone());
        assert!(result);

        let t = scheduler.pop_task().unwrap();
        assert!(Arc::ptr_eq(&t, &arc_task1));

        let clone_task = arc_task1.clone();

        let handle = thread::spawn(move || {
            let waker = Waker::noop();
            let mut cx = Context::from_waker(waker);
            clone_task.poll_future(&mut cx)
        });

        enter_barrier.wait();

        let before = arc_task1.state();
        let removed = scheduler.remove_completed_task(&arc_task1);
        let after = arc_task1.state();

        assert_eq!(before, ScheduleState::BeingPolled);
        assert!(!removed);
        assert_eq!(after, ScheduleState::BeingPolled);

        let (queue_len, registry_len, same_allocation) = {
            let state = scheduler.state.lock().unwrap();
            let x = state
                .active_task_registry
                .get(&arc_task1.id())
                .is_some_and(|x| Arc::ptr_eq(x, &arc_task1));
            let y = state.ready_queue.len();
            let z = state.active_task_registry.len();
            (y, z, x)
        };

        release_barrier.wait();

        let r = handle.join().unwrap();
        assert_eq!(r, TaskPollResult::Completed);
        assert_eq!(arc_task1.state(), ScheduleState::Completed);

        let state = scheduler.state.lock().unwrap();
        assert!(state.ready_queue.is_empty());
        assert_eq!(state.active_task_registry.len(), 1);

        assert!(same_allocation);
        assert_eq!(queue_len, 0);
        assert_eq!(registry_len, 1);
    }

    #[test]
    fn test_remove_notified_task() {
        let enter_barrier = Arc::new(Barrier::new(2));
        let release_barrier = Arc::new(Barrier::new(2));

        let clone_enter = enter_barrier.clone();
        let clone_release = release_barrier.clone();

        let result = poll_fn(move |_cx| {
            clone_enter.wait();
            clone_release.wait();
            Poll::Ready(())
        });

        let scheduler = Arc::new(Scheduler::new());
        let weak = Arc::downgrade(&scheduler);

        let task = Task::new(result, Id(1), weak.clone());
        let arc_task1 = Arc::new(task);

        let result = scheduler.register_task(arc_task1.clone());
        assert_eq!(result, Ok(()));

        let result = scheduler.schedule_task(arc_task1.clone());
        assert!(result);

        let t = scheduler.pop_task().unwrap();
        assert!(Arc::ptr_eq(&t, &arc_task1));

        let clone_task = arc_task1.clone();

        let handle = thread::spawn(move || {
            let waker = Waker::noop();
            let mut cx = Context::from_waker(waker);
            clone_task.poll_future(&mut cx)
        });

        enter_barrier.wait();

        let result = scheduler.schedule_task(arc_task1.clone());
        assert!(!result);

        assert_eq!(arc_task1.state(), ScheduleState::Notified);

        let before = arc_task1.state();
        let removed = scheduler.remove_completed_task(&arc_task1);
        let after = arc_task1.state();

        assert_eq!(before, ScheduleState::Notified);
        assert!(!removed);
        assert_eq!(after, ScheduleState::Notified);

        let (queue_len, registry_len, same_allocation) = {
            let state = scheduler.state.lock().unwrap();
            let x = state
                .active_task_registry
                .get(&arc_task1.id())
                .is_some_and(|x| Arc::ptr_eq(x, &arc_task1));
            let y = state.ready_queue.len();
            let z = state.active_task_registry.len();
            (y, z, x)
        };

        release_barrier.wait();

        let r = handle.join().unwrap();
        assert_eq!(r, TaskPollResult::Completed);
        assert_eq!(arc_task1.state(), ScheduleState::Completed);

        let state = scheduler.state.lock().unwrap();
        assert!(state.ready_queue.is_empty());
        assert_eq!(state.active_task_registry.len(), 1);

        assert!(same_allocation);
        assert_eq!(queue_len, 0);
        assert_eq!(registry_len, 1);
    }

    #[test]
    fn test_remove_different_allocation_same_id() {
        let scheduler = Arc::new(Scheduler::new());
        let task1 = create_task(1, &scheduler);
        let arc_task1 = Arc::new(task1);

        let task2 = create_task(1, &scheduler);
        let arc_task2 = Arc::new(task2);

        let result = scheduler.register_task(arc_task1.clone());
        assert_eq!(result, Ok(()));

        let result = scheduler.schedule_task(arc_task1.clone());
        assert!(result);

        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);

        let x = scheduler.pop_task().unwrap();
        assert!(Arc::ptr_eq(&x, &arc_task1));

        let result = arc_task1.poll_future(&mut cx);
        assert_eq!(result, TaskPollResult::Completed);

        let r1 = arc_task2.notify();
        assert!(r1);

        let r2 = arc_task2.poll_future(&mut cx);
        assert_eq!(r2, TaskPollResult::Completed);

        let x1 = scheduler.remove_completed_task(&arc_task2);
        assert!(!x1);

        assert_eq!(arc_task1.state(), ScheduleState::Completed);
        assert_eq!(arc_task2.state(), ScheduleState::Completed);

        let state = scheduler.state.lock().unwrap();
        let registered_task1 = state.active_task_registry.get(&Id(1)).unwrap();
        assert!(Arc::ptr_eq(registered_task1, &arc_task1));
        assert!(!Arc::ptr_eq(registered_task1, &arc_task2));

        assert!(state.ready_queue.is_empty());
        assert_eq!(state.active_task_registry.len(), 1);
        drop(state);
        let x1 = scheduler.remove_completed_task(&arc_task1);
        let state = scheduler.state.lock().unwrap();
        assert!(x1);
        assert!(state.active_task_registry.is_empty());
    }

    #[test]
    fn test_remove_completed_task_repeatedly() {
        let scheduler = Arc::new(Scheduler::new());
        let task1 = create_task(1, &scheduler);
        let arc_task1 = Arc::new(task1);

        let result = scheduler.register_task(arc_task1.clone());
        assert_eq!(result, Ok(()));

        let result = scheduler.schedule_task(arc_task1.clone());
        assert!(result);

        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);

        let x = scheduler.pop_task().unwrap();
        assert!(Arc::ptr_eq(&x, &arc_task1));

        let result = arc_task1.poll_future(&mut cx);
        assert_eq!(result, TaskPollResult::Completed);

        let x1 = scheduler.remove_completed_task(&arc_task1);
        assert!(x1);

        let x1 = scheduler.remove_completed_task(&arc_task1);
        assert!(!x1);

        let x1 = scheduler.remove_completed_task(&arc_task1);
        assert!(!x1);

        let state = scheduler.state.lock().unwrap();
        assert!(state.ready_queue.is_empty());
        assert!(state.active_task_registry.is_empty());

        assert_eq!(arc_task1.state(), ScheduleState::Completed)
    }

    #[test]
    fn test_remove_preserves_other_tasks() {
        let scheduler = Arc::new(Scheduler::new());
        let task1 = create_task(1, &scheduler);
        let arc_task1 = Arc::new(task1);

        let task2 = create_task(2, &scheduler);
        let arc_task2 = Arc::new(task2);

        let task3 = create_task(3, &scheduler);
        let arc_task3 = Arc::new(task3);

        let result = scheduler.register_task(arc_task1.clone());
        assert_eq!(result, Ok(()));

        let result = scheduler.register_task(arc_task2.clone());
        assert_eq!(result, Ok(()));

        let result = scheduler.register_task(arc_task3.clone());
        assert_eq!(result, Ok(()));

        let result = scheduler.schedule_task(arc_task1.clone());
        assert!(result);

        let result = scheduler.schedule_task(arc_task3.clone());
        assert!(result);

        let t = scheduler.pop_task().unwrap();
        assert!(Arc::ptr_eq(&t, &arc_task1));

        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);

        let result = arc_task1.poll_future(&mut cx);
        assert_eq!(result, TaskPollResult::Completed);

        let x1 = scheduler.remove_completed_task(&arc_task1);
        assert!(x1);

        assert_eq!(arc_task1.state(), ScheduleState::Completed);
        assert_eq!(arc_task2.state(), ScheduleState::Waiting);
        assert_eq!(arc_task3.state(), ScheduleState::Queued);

        let state = scheduler.state.lock().unwrap();
        assert_eq!(state.ready_queue.len(), 1);
        assert_eq!(state.active_task_registry.len(), 2);

        let front = state.ready_queue.front().unwrap();
        assert!(Arc::ptr_eq(front, &arc_task3));

        let registered_task1 = state.active_task_registry.get(&Id(1));
        assert!(registered_task1.is_none());

        let registered_task2 = state.active_task_registry.get(&Id(2)).unwrap();
        assert!(Arc::ptr_eq(registered_task2, &arc_task2));

        let registered_task3 = state.active_task_registry.get(&Id(3)).unwrap();
        assert!(Arc::ptr_eq(registered_task3, &arc_task3));
    }

    #[test]
    fn test_stale_removal_after_id_reuse() {
        let scheduler = Arc::new(Scheduler::new());
        let task1 = create_task(1, &scheduler);
        let arc_task1 = Arc::new(task1);

        let result = scheduler.register_task(arc_task1.clone());
        assert_eq!(result, Ok(()));

        let result = scheduler.schedule_task(arc_task1.clone());
        assert!(result);

        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);

        let x = scheduler.pop_task().unwrap();
        assert!(Arc::ptr_eq(&x, &arc_task1));

        let result = arc_task1.poll_future(&mut cx);
        assert_eq!(result, TaskPollResult::Completed);

        let x1 = scheduler.remove_completed_task(&arc_task1);
        assert!(x1);

        let x1 = scheduler.remove_completed_task(&arc_task1);
        assert!(!x1);

        let state = scheduler.state.lock().unwrap();
        assert!(state.ready_queue.is_empty());
        assert!(state.active_task_registry.is_empty());

        assert_eq!(arc_task1.state(), ScheduleState::Completed);

        drop(state);

        let task2 = create_task(1, &scheduler);
        let arc_task2 = Arc::new(task2);

        let result = scheduler.register_task(arc_task2.clone());
        assert_eq!(result, Ok(()));

        let result = scheduler.schedule_task(arc_task2.clone());
        assert!(result);

        let x = scheduler.pop_task().unwrap();
        assert!(Arc::ptr_eq(&x, &arc_task2));

        let result = arc_task2.poll_future(&mut cx);
        assert_eq!(result, TaskPollResult::Completed);

        let x1 = scheduler.remove_completed_task(&arc_task1);
        assert!(!x1);

        let state = scheduler.state.lock().unwrap();
        let registered_task2 = state.active_task_registry.get(&Id(1)).unwrap();
        assert!(Arc::ptr_eq(registered_task2, &arc_task2));

        drop(state);

        let x1 = scheduler.remove_completed_task(&arc_task2);
        assert!(x1);

        assert_eq!(arc_task1.state(), ScheduleState::Completed);

        let state = scheduler.state.lock().unwrap();
        assert!(state.ready_queue.is_empty());
        assert!(state.active_task_registry.is_empty());
    }

    #[test]
    fn test_registry_retains_completed_task() {
        let scheduler = Arc::new(Scheduler::new());
        let task1 = create_task(1, &scheduler);
        let arc_task1 = Arc::new(task1);

        let weak = Arc::downgrade(&arc_task1);

        let result = scheduler.register_task(arc_task1.clone());
        assert_eq!(result, Ok(()));

        let result = scheduler.schedule_task(arc_task1.clone());
        assert!(result);

        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);

        let x = scheduler.pop_task().unwrap();
        assert!(Arc::ptr_eq(&x, &arc_task1));

        let result = arc_task1.poll_future(&mut cx);
        assert_eq!(result, TaskPollResult::Completed);

        drop(x);

        drop(arc_task1);

        assert!(weak.upgrade().is_some());

        drop(scheduler);

        assert!(weak.upgrade().is_none())
    }

    #[test]
    fn test_removal_releases_scheduler_ownership() {
        let scheduler = Arc::new(Scheduler::new());
        let task1 = create_task(1, &scheduler);
        let arc_task1 = Arc::new(task1);

        let weak = Arc::downgrade(&arc_task1);

        let result = scheduler.register_task(arc_task1.clone());
        assert_eq!(result, Ok(()));

        let result = scheduler.schedule_task(arc_task1.clone());
        assert!(result);

        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);

        let x = scheduler.pop_task().unwrap();
        assert!(Arc::ptr_eq(&x, &arc_task1));

        let result = arc_task1.poll_future(&mut cx);
        assert_eq!(result, TaskPollResult::Completed);

        drop(x);
        assert!(weak.upgrade().is_some());
        let x = scheduler.remove_completed_task(&arc_task1);
        assert!(x);

        drop(arc_task1);

        assert!(weak.upgrade().is_none());

        let state = scheduler.state.lock().unwrap();
        assert!(state.ready_queue.is_empty());
        assert!(state.active_task_registry.is_empty());
    }

    #[test]
    fn test_external_ownership_survives_removal() {
        let scheduler = Arc::new(Scheduler::new());
        let task1 = create_task(1, &scheduler);
        let arc_task1 = Arc::new(task1);

        let weak = Arc::downgrade(&arc_task1);

        let result = scheduler.register_task(arc_task1.clone());
        assert_eq!(result, Ok(()));

        let result = scheduler.schedule_task(arc_task1.clone());
        assert!(result);

        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);

        let x = scheduler.pop_task().unwrap();
        assert!(Arc::ptr_eq(&x, &arc_task1));

        let result = arc_task1.poll_future(&mut cx);
        assert_eq!(result, TaskPollResult::Completed);

        drop(x);

        let external_task = arc_task1.clone();
        assert!(weak.upgrade().is_some());

        assert_eq!(external_task.state(), ScheduleState::Completed);
        let x = scheduler.remove_completed_task(&arc_task1);
        assert!(x);

        drop(arc_task1);

        assert!(weak.upgrade().is_some());
        assert_eq!(external_task.state(), ScheduleState::Completed);
        drop(external_task);
        assert!(weak.upgrade().is_none());

        let state = scheduler.state.lock().unwrap();
        assert!(state.ready_queue.is_empty());
        assert!(state.active_task_registry.is_empty());
    }

    #[test]
    fn test_concurrent_removal_same_task() {
        let scheduler = Arc::new(Scheduler::new());
        let task1 = create_task(1, &scheduler);
        let arc_task1 = Arc::new(task1);

        let result = scheduler.register_task(arc_task1.clone());
        assert_eq!(result, Ok(()));

        let result = scheduler.schedule_task(arc_task1.clone());
        assert!(result);

        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);

        let x = scheduler.pop_task().unwrap();
        assert!(Arc::ptr_eq(&x, &arc_task1));

        let result = arc_task1.poll_future(&mut cx);
        assert_eq!(result, TaskPollResult::Completed);

        drop(x);

        let mut handles = Vec::new();
        let barrier = Arc::new(Barrier::new(2));
        for _ in 0..2 {
            let cloned_scheduler = scheduler.clone();
            let cloned_task = arc_task1.clone();
            let cloned_barrier = barrier.clone();
            let handle = thread::spawn(move || {
                cloned_barrier.wait();
                cloned_scheduler.remove_completed_task(&cloned_task)
            });
            handles.push(handle);
        }

        let mut results = vec![];
        for h in handles {
            results.push(h.join().unwrap())
        }

        let c1 = results.iter().filter(|&&x| x).count();
        assert_eq!(c1, 1);
        let c2 = results.iter().filter(|&&x| !x).count();
        assert_eq!(c2, 1);

        assert_eq!(arc_task1.state(), ScheduleState::Completed);
        let state = scheduler.state.lock().unwrap();
        assert!(state.ready_queue.is_empty());
        assert!(state.active_task_registry.is_empty());
    }

    #[test]
    fn test_concurrent_removal_different_tasks() {
        let scheduler = Arc::new(Scheduler::new());
        let task1 = create_task(1, &scheduler);
        let arc_task1 = Arc::new(task1);

        let task2 = create_task(2, &scheduler);
        let arc_task2 = Arc::new(task2);

        let task3 = create_task(3, &scheduler);
        let arc_task3 = Arc::new(task3);

        let task4 = create_task(4, &scheduler);
        let arc_task4 = Arc::new(task4);

        let result = scheduler.register_task(arc_task1.clone());
        assert_eq!(result, Ok(()));

        let result = scheduler.register_task(arc_task2.clone());
        assert_eq!(result, Ok(()));

        let result = scheduler.register_task(arc_task3.clone());
        assert_eq!(result, Ok(()));

        let result = scheduler.register_task(arc_task4.clone());
        assert_eq!(result, Ok(()));

        let result = scheduler.schedule_task(arc_task1.clone());
        assert!(result);

        let result = scheduler.schedule_task(arc_task2.clone());
        assert!(result);

        let result = scheduler.schedule_task(arc_task3.clone());
        assert!(result);

        let result = scheduler.schedule_task(arc_task4.clone());
        assert!(result);

        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);

        let x1 = scheduler.pop_task().unwrap();
        assert!(Arc::ptr_eq(&x1, &arc_task1));

        let x2 = scheduler.pop_task().unwrap();
        assert!(Arc::ptr_eq(&x2, &arc_task2));

        let x3 = scheduler.pop_task().unwrap();
        assert!(Arc::ptr_eq(&x3, &arc_task3));

        let x4 = scheduler.pop_task().unwrap();
        assert!(Arc::ptr_eq(&x4, &arc_task4));

        let result = arc_task1.poll_future(&mut cx);
        assert_eq!(result, TaskPollResult::Completed);

        let result = arc_task2.poll_future(&mut cx);
        assert_eq!(result, TaskPollResult::Completed);

        let result = arc_task3.poll_future(&mut cx);
        assert_eq!(result, TaskPollResult::Completed);

        let result = arc_task4.poll_future(&mut cx);
        assert_eq!(result, TaskPollResult::Completed);

        let barrier = Arc::new(Barrier::new(4));

        let tasks = [&arc_task1, &arc_task2, &arc_task3, &arc_task4];
        let mut handles = vec![];

        for task in tasks {
            let ct = task.clone();
            let clone_barrier = barrier.clone();
            let clone_scheduler = scheduler.clone();
            let handle = thread::spawn(move || {
                clone_barrier.wait();
                clone_scheduler.remove_completed_task(&ct)
            });
            handles.push(handle);
        }

        let mut results = vec![];
        for h in handles {
            results.push(h.join().unwrap());
        }

        let c = results.iter().filter(|&&x| x).count();
        assert_eq!(c, 4);

        assert_eq!(arc_task1.state(), ScheduleState::Completed);
        assert_eq!(arc_task2.state(), ScheduleState::Completed);
        assert_eq!(arc_task3.state(), ScheduleState::Completed);
        assert_eq!(arc_task4.state(), ScheduleState::Completed);

        let state = scheduler.state.lock().unwrap();
        assert!(state.ready_queue.is_empty());
        assert!(state.active_task_registry.is_empty());
    }

    #[test]
    fn test_concurrent_valid_and_invalid_removal() {
        let scheduler = Arc::new(Scheduler::new());
        let task1 = create_task(1, &scheduler);
        let arc_task1 = Arc::new(task1);

        let result = scheduler.register_task(arc_task1.clone());
        assert_eq!(result, Ok(()));

        let result = scheduler.schedule_task(arc_task1.clone());
        assert!(result);

        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);

        let x = scheduler.pop_task().unwrap();
        assert!(Arc::ptr_eq(&x, &arc_task1));

        let result = arc_task1.poll_future(&mut cx);
        assert_eq!(result, TaskPollResult::Completed);

        let task2 = create_task(1, &scheduler);
        let arc_task2 = Arc::new(task2);

        let r1 = arc_task2.notify();
        assert!(r1);

        let r2 = arc_task2.poll_future(&mut cx);
        assert_eq!(r2, TaskPollResult::Completed);

        let barrier = Arc::new(Barrier::new(2));
        let ct = arc_task1.clone();
        let clone_barrier = barrier.clone();
        let clone_scheduler = scheduler.clone();
        let h1 = thread::spawn(move || {
            clone_barrier.wait();
            clone_scheduler.remove_completed_task(&ct)
        });

        let ct2 = arc_task2.clone();
        let clone_scheduler2 = scheduler.clone();
        let h2 = thread::spawn(move || {
            barrier.wait();
            clone_scheduler2.remove_completed_task(&ct2)
        });

        assert!(h1.join().unwrap());
        assert!(!h2.join().unwrap());

        assert_eq!(arc_task1.state(), ScheduleState::Completed);
        assert_eq!(arc_task2.state(), ScheduleState::Completed);

        let state = scheduler.state.lock().unwrap();
        assert!(state.ready_queue.is_empty());
        assert!(state.active_task_registry.is_empty());
    }

    #[test]
    fn test_concurrent_scheduling_and_removal() {
        let scheduler = Arc::new(Scheduler::new());
        let task1 = create_task(1, &scheduler);
        let arc_task1 = Arc::new(task1);

        let result = scheduler.register_task(arc_task1.clone());
        assert_eq!(result, Ok(()));

        let result = scheduler.schedule_task(arc_task1.clone());
        assert!(result);

        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);

        let x = scheduler.pop_task().unwrap();
        assert!(Arc::ptr_eq(&x, &arc_task1));

        let result = arc_task1.poll_future(&mut cx);
        assert_eq!(result, TaskPollResult::Completed);

        let barrier = Arc::new(Barrier::new(2));
        let ct = arc_task1.clone();
        let clone_barrier = barrier.clone();
        let clone_scheduler = scheduler.clone();
        let h1 = thread::spawn(move || {
            clone_barrier.wait();
            clone_scheduler.schedule_task(ct)
        });

        let ct2 = arc_task1.clone();
        let clone_scheduler2 = scheduler.clone();
        let h2 = thread::spawn(move || {
            barrier.wait();
            clone_scheduler2.remove_completed_task(&ct2)
        });

        let r1 = h1.join().unwrap();
        let r2 = h2.join().unwrap();

        assert!(!r1);
        assert!(r2);

        let state = scheduler.state.lock().unwrap();
        assert!(state.ready_queue.is_empty());
        assert!(state.active_task_registry.is_empty());

        assert_eq!(arc_task1.state(), ScheduleState::Completed);
    }

    #[test]
    fn test_requeue_valid_task() {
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

        let result = scheduler.schedule_task(arc_task1.clone());
        assert!(result);

        let t = scheduler.pop_task().unwrap();
        assert!(Arc::ptr_eq(&t, &arc_task1));

        let clone_task = arc_task1.clone();

        let handle = thread::spawn(move || {
            let waker = Waker::noop();
            let mut cx = Context::from_waker(waker);
            clone_task.poll_future(&mut cx)
        });

        enter_barrier.wait();

        assert_eq!(arc_task1.state(), ScheduleState::BeingPolled);

        let result = scheduler.schedule_task(arc_task1.clone());
        assert!(!result);

        assert_eq!(arc_task1.state(), ScheduleState::Notified);
        release_barrier.wait();

        let r = handle.join().unwrap();
        assert_eq!(r, TaskPollResult::Requeue);

        let state = scheduler.state.lock().unwrap();
        assert!(state.ready_queue.is_empty());

        drop(state);

        assert_eq!(arc_task1.state(), ScheduleState::Queued);
        let requeue = scheduler.requeue_task(arc_task1.clone());
        assert_eq!(arc_task1.state(), ScheduleState::Queued);
        assert!(requeue);

        let state = scheduler.state.lock().unwrap();
        assert_eq!(state.ready_queue.len(), 1);

        let f = state.ready_queue.front().unwrap();
        assert!(Arc::ptr_eq(f, &arc_task1));

        assert_eq!(state.active_task_registry.len(), 1);

        let registered_task2 = state.active_task_registry.get(&Id(1)).unwrap();
        assert!(Arc::ptr_eq(registered_task2, &arc_task1));
    }

    #[test]
    fn test_requeue_unregistered_task() {
        let scheduler = Arc::new(Scheduler::new());
        let task1 = create_task(1, &scheduler);
        let arc_task1 = Arc::new(task1);

        let r = arc_task1.notify();
        assert!(r);

        assert_eq!(arc_task1.state(), ScheduleState::Queued);

        let r = scheduler.requeue_task(arc_task1.clone());
        assert!(!r);

        assert_eq!(arc_task1.state(), ScheduleState::Queued);

        let state = scheduler.state.lock().unwrap();
        assert!(state.ready_queue.is_empty());
        assert!(state.active_task_registry.is_empty());
    }

    #[test]
    fn test_requeue_different_allocation_same_id() {
        let scheduler = Arc::new(Scheduler::new());
        let task1 = create_task(1, &scheduler);
        let arc_task1 = Arc::new(task1);

        let task2 = create_task(1, &scheduler);
        let arc_task2 = Arc::new(task2);

        let result = scheduler.register_task(arc_task1.clone());
        assert_eq!(result, Ok(()));

        let r = arc_task1.notify();
        assert!(r);

        let r = arc_task2.notify();
        assert!(r);
        assert_eq!(arc_task1.state(), ScheduleState::Queued);
        assert_eq!(arc_task2.state(), ScheduleState::Queued);

        let r = scheduler.requeue_task(arc_task2.clone());
        assert!(!r);

        assert_eq!(arc_task1.state(), ScheduleState::Queued);
        assert_eq!(arc_task2.state(), ScheduleState::Queued);

        let state = scheduler.state.lock().unwrap();
        assert!(state.ready_queue.is_empty());

        let registered_task2 = state.active_task_registry.get(&Id(1)).unwrap();
        assert!(Arc::ptr_eq(registered_task2, &arc_task1));
        assert_eq!(state.active_task_registry.len(), 1)
    }

    #[test]
    fn test_requeue_waiting_task() {
        let scheduler = Arc::new(Scheduler::new());
        let task1 = create_task(1, &scheduler);
        let arc_task1 = Arc::new(task1);

        let result = scheduler.register_task(arc_task1.clone());
        assert_eq!(result, Ok(()));

        assert_eq!(arc_task1.state(), ScheduleState::Waiting);
        let r = scheduler.requeue_task(arc_task1.clone());
        assert!(!r);

        assert_eq!(arc_task1.state(), ScheduleState::Waiting);

        let state = scheduler.state.lock().unwrap();
        assert!(state.ready_queue.is_empty());
        assert_eq!(state.active_task_registry.len(), 1);

        let registered_task2 = state.active_task_registry.get(&Id(1)).unwrap();
        assert!(Arc::ptr_eq(registered_task2, &arc_task1));
    }

    #[test]
    fn test_requeue_actively_polled_task() {
        let enter_barrier = Arc::new(Barrier::new(2));
        let release_barrier = Arc::new(Barrier::new(2));

        let clone_enter = enter_barrier.clone();
        let clone_release = release_barrier.clone();

        let result = poll_fn(move |_cx| {
            clone_enter.wait();
            clone_release.wait();
            Poll::Ready(())
        });

        let scheduler = Arc::new(Scheduler::new());
        let weak = Arc::downgrade(&scheduler);

        let task = Task::new(result, Id(1), weak.clone());
        let arc_task1 = Arc::new(task);

        let result = scheduler.register_task(arc_task1.clone());
        assert_eq!(result, Ok(()));

        let result = scheduler.schedule_task(arc_task1.clone());
        assert!(result);

        let t = scheduler.pop_task().unwrap();
        assert!(Arc::ptr_eq(&t, &arc_task1));

        let clone_task = arc_task1.clone();

        let handle = thread::spawn(move || {
            let waker = Waker::noop();
            let mut cx = Context::from_waker(waker);
            clone_task.poll_future(&mut cx)
        });

        enter_barrier.wait();

        assert_eq!(arc_task1.state(), ScheduleState::BeingPolled);

        let result = scheduler.requeue_task(arc_task1.clone());
        assert!(!result);

        assert_eq!(arc_task1.state(), ScheduleState::BeingPolled);
        release_barrier.wait();

        let r = handle.join().unwrap();
        assert_eq!(r, TaskPollResult::Completed);

        let state = scheduler.state.lock().unwrap();
        assert!(state.ready_queue.is_empty());

        drop(state);

        let state = scheduler.state.lock().unwrap();

        assert_eq!(state.active_task_registry.len(), 1);

        let registered_task2 = state.active_task_registry.get(&Id(1)).unwrap();
        assert!(Arc::ptr_eq(registered_task2, &arc_task1));
        assert_eq!(arc_task1.state(), ScheduleState::Completed);
    }

    #[test]
    fn test_requeue_notified_task() {
        let enter_barrier = Arc::new(Barrier::new(2));
        let release_barrier = Arc::new(Barrier::new(2));

        let clone_enter = enter_barrier.clone();
        let clone_release = release_barrier.clone();

        let result = poll_fn(move |_cx| {
            clone_enter.wait();
            clone_release.wait();
            Poll::Ready(())
        });

        let scheduler = Arc::new(Scheduler::new());
        let weak = Arc::downgrade(&scheduler);

        let task = Task::new(result, Id(1), weak.clone());
        let arc_task1 = Arc::new(task);

        let result = scheduler.register_task(arc_task1.clone());
        assert_eq!(result, Ok(()));

        let result = scheduler.schedule_task(arc_task1.clone());
        assert!(result);

        let t = scheduler.pop_task().unwrap();
        assert!(Arc::ptr_eq(&t, &arc_task1));

        let clone_task = arc_task1.clone();

        let handle = thread::spawn(move || {
            let waker = Waker::noop();
            let mut cx = Context::from_waker(waker);
            clone_task.poll_future(&mut cx)
        });

        enter_barrier.wait();

        assert_eq!(arc_task1.state(), ScheduleState::BeingPolled);
        let result = scheduler.schedule_task(arc_task1.clone());
        assert!(!result);

        assert_eq!(arc_task1.state(), ScheduleState::Notified);

        let result = scheduler.requeue_task(arc_task1.clone());
        assert!(!result);

        assert_eq!(arc_task1.state(), ScheduleState::Notified);
        release_barrier.wait();

        let r = handle.join().unwrap();
        assert_eq!(r, TaskPollResult::Completed);

        let state = scheduler.state.lock().unwrap();
        assert!(state.ready_queue.is_empty());

        drop(state);

        let state = scheduler.state.lock().unwrap();

        assert_eq!(state.active_task_registry.len(), 1);

        let registered_task2 = state.active_task_registry.get(&Id(1)).unwrap();
        assert!(Arc::ptr_eq(registered_task2, &arc_task1));
        assert_eq!(arc_task1.state(), ScheduleState::Completed);
    }

    #[test]
    fn test_requeue_completed_task() {
        let scheduler = Arc::new(Scheduler::new());
        let task1 = create_task(1, &scheduler);
        let arc_task1 = Arc::new(task1);

        let result = scheduler.register_task(arc_task1.clone());
        assert_eq!(result, Ok(()));

        let r = scheduler.schedule_task(arc_task1.clone());
        assert!(r);
        let t = scheduler.pop_task().unwrap();
        assert!(Arc::ptr_eq(&t, &arc_task1));

        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);

        let k = arc_task1.poll_future(&mut cx);
        assert_eq!(k, TaskPollResult::Completed);

        let result = scheduler.requeue_task(arc_task1.clone());
        assert!(!result);
        let state = scheduler.state.lock().unwrap();

        assert!(state.ready_queue.is_empty());
        assert_eq!(state.active_task_registry.len(), 1);

        let registered_task2 = state.active_task_registry.get(&Id(1)).unwrap();
        assert!(Arc::ptr_eq(registered_task2, &arc_task1));
        assert_eq!(arc_task1.state(), ScheduleState::Completed);
    }

    #[test]
    fn test_requeue_preserves_fifo_order() {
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

        let task2 = create_task(2, &scheduler);
        let arc_task2 = Arc::new(task2);

        let task3 = create_task(3, &scheduler);
        let arc_task3 = Arc::new(task3);

        let result = scheduler.register_task(arc_task1.clone());
        assert_eq!(result, Ok(()));

        let result = scheduler.register_task(arc_task2.clone());
        assert_eq!(result, Ok(()));

        let result = scheduler.register_task(arc_task3.clone());
        assert_eq!(result, Ok(()));

        let result = scheduler.schedule_task(arc_task1.clone());
        assert!(result);

        let result = scheduler.schedule_task(arc_task2.clone());
        assert!(result);

        let result = scheduler.schedule_task(arc_task3.clone());
        assert!(result);

        let state = scheduler.state.lock().unwrap();
        assert_eq!(state.ready_queue.len(), 3);

        let index_0 = &state.ready_queue[0];
        let index_1 = &state.ready_queue[1];
        let index_2 = &state.ready_queue[2];

        assert!(Arc::ptr_eq(index_0, &arc_task1));
        assert!(Arc::ptr_eq(index_1, &arc_task2));
        assert!(Arc::ptr_eq(index_2, &arc_task3));

        drop(state);

        let t = scheduler.pop_task().unwrap();
        assert!(Arc::ptr_eq(&t, &arc_task1));

        let clone_task = arc_task1.clone();

        let handle = thread::spawn(move || {
            let waker = Waker::noop();
            let mut cx = Context::from_waker(waker);
            clone_task.poll_future(&mut cx)
        });

        enter_barrier.wait();

        assert_eq!(arc_task1.state(), ScheduleState::BeingPolled);

        let x = arc_task1.notify();
        assert!(!x);

        assert_eq!(arc_task1.state(), ScheduleState::Notified);
        release_barrier.wait();

        let r = handle.join().unwrap();
        assert_eq!(r, TaskPollResult::Requeue);

        let state = scheduler.state.lock().unwrap();
        assert_eq!(state.ready_queue.len(), 2);

        drop(state);

        assert_eq!(arc_task1.state(), ScheduleState::Queued);
        let requeue = scheduler.requeue_task(arc_task1.clone());

        assert_eq!(arc_task1.state(), ScheduleState::Queued);
        assert!(requeue);

        let state = scheduler.state.lock().unwrap();
        assert_eq!(state.ready_queue.len(), 3);

        let f = state.ready_queue.front().unwrap();
        assert!(Arc::ptr_eq(f, &arc_task2));

        assert_eq!(state.active_task_registry.len(), 3);

        let index_0 = &state.ready_queue[0];
        let index_1 = &state.ready_queue[1];
        let index_2 = &state.ready_queue[2];

        assert!(Arc::ptr_eq(index_0, &arc_task2));
        assert!(Arc::ptr_eq(index_1, &arc_task3));
        assert!(Arc::ptr_eq(index_2, &arc_task1));

        let registered_task1 = state.active_task_registry.get(&Id(1)).unwrap();
        assert!(Arc::ptr_eq(registered_task1, &arc_task1));

        let registered_task2 = state.active_task_registry.get(&Id(2)).unwrap();
        assert!(Arc::ptr_eq(registered_task2, &arc_task2));

        let registered_task3 = state.active_task_registry.get(&Id(3)).unwrap();
        assert!(Arc::ptr_eq(registered_task3, &arc_task3));

        assert_eq!(arc_task2.state(), Queued);
        assert_eq!(arc_task3.state(), Queued);
    }

    #[test]
    fn test_requeue_and_complete() {
        let enter_barrier = Arc::new(Barrier::new(2));
        let release_barrier = Arc::new(Barrier::new(2));

        let clone_enter = enter_barrier.clone();
        let clone_release = release_barrier.clone();

        let mut poll_count = 0;

        let result = poll_fn(move |_cx| {
            clone_enter.wait();
            clone_release.wait();
            if poll_count == 1 {
                return Poll::Ready(());
            }
            poll_count += 1;
            Poll::Pending
        });

        let scheduler = Arc::new(Scheduler::new());
        let weak = Arc::downgrade(&scheduler);

        let task = Task::new(result, Id(1), weak.clone());
        let arc_task1 = Arc::new(task);

        let result = scheduler.register_task(arc_task1.clone());
        assert_eq!(result, Ok(()));

        let result = scheduler.schedule_task(arc_task1.clone());
        assert!(result);

        let t = scheduler.pop_task().unwrap();
        assert!(Arc::ptr_eq(&t, &arc_task1));

        let handle = thread::spawn(move || {
            let waker = Waker::noop();
            let mut cx = Context::from_waker(waker);
            t.poll_future(&mut cx)
        });

        enter_barrier.wait();
        assert_eq!(arc_task1.state(), ScheduleState::BeingPolled);
        let x = scheduler.schedule_task(arc_task1.clone());
        assert!(!x);

        release_barrier.wait();

        let x = handle.join().unwrap();
        assert_eq!(arc_task1.state(), ScheduleState::Queued);
        assert_eq!(x, TaskPollResult::Requeue);

        let x = scheduler.requeue_task(arc_task1.clone());
        assert!(x);

        let y = scheduler.pop_task().unwrap();
        assert!(Arc::ptr_eq(&y, &arc_task1));
        let handle = thread::spawn(move || {
            let waker = Waker::noop();
            let mut cx = Context::from_waker(waker);
            y.poll_future(&mut cx)
        });

        enter_barrier.wait();
        release_barrier.wait();

        let rt = handle.join().unwrap();
        assert_eq!(rt, TaskPollResult::Completed);
        assert_eq!(arc_task1.state(), ScheduleState::Completed);

        let h = scheduler.remove_completed_task(&arc_task1);
        assert!(h);
        let state = scheduler.state.lock().unwrap();
        assert!(state.ready_queue.is_empty());
        assert!(state.active_task_registry.is_empty());
    }

    #[test]
    fn test_requeue_and_wait() {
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

        let result = scheduler.schedule_task(arc_task1.clone());
        assert!(result);

        let t = scheduler.pop_task().unwrap();
        assert!(Arc::ptr_eq(&t, &arc_task1));

        let handle = thread::spawn(move || {
            let waker = Waker::noop();
            let mut cx = Context::from_waker(waker);
            t.poll_future(&mut cx)
        });

        enter_barrier.wait();
        assert_eq!(arc_task1.state(), ScheduleState::BeingPolled);
        let x = scheduler.schedule_task(arc_task1.clone());
        assert!(!x);

        release_barrier.wait();

        let x = handle.join().unwrap();
        assert_eq!(arc_task1.state(), ScheduleState::Queued);
        assert_eq!(x, TaskPollResult::Requeue);

        let x = scheduler.requeue_task(arc_task1.clone());
        assert!(x);

        let y = scheduler.pop_task().unwrap();
        assert!(Arc::ptr_eq(&y, &arc_task1));
        let handle = thread::spawn(move || {
            let waker = Waker::noop();
            let mut cx = Context::from_waker(waker);
            y.poll_future(&mut cx)
        });

        enter_barrier.wait();
        release_barrier.wait();

        let rt = handle.join().unwrap();
        assert_eq!(rt, TaskPollResult::Waiting);
        assert_eq!(arc_task1.state(), ScheduleState::Waiting);

        let h = scheduler.remove_completed_task(&arc_task1);
        assert!(!h);
        let state = scheduler.state.lock().unwrap();
        assert!(state.ready_queue.is_empty());
        assert_eq!(state.active_task_registry.len(), 1);
    }

    #[test]
    fn test_repeated_requeueing() {
        let enter_barrier = Arc::new(Barrier::new(2));
        let release_barrier = Arc::new(Barrier::new(2));

        let clone_enter = enter_barrier.clone();
        let clone_release = release_barrier.clone();

        let mut poll_count = 0;

        let result = poll_fn(move |_cx| {
            if poll_count == 3 {
                return Poll::Ready(());
            }
            clone_enter.wait();
            clone_release.wait();
            poll_count += 1;
            Poll::Pending
        });

        let scheduler = Arc::new(Scheduler::new());
        let weak = Arc::downgrade(&scheduler);

        let task = Task::new(result, Id(1), weak.clone());
        let arc_task1 = Arc::new(task);

        let result = scheduler.register_task(arc_task1.clone());
        assert_eq!(result, Ok(()));

        let result = scheduler.schedule_task(arc_task1.clone());
        assert!(result);

        for _ in 0..3 {
            let t = scheduler.pop_task().unwrap();
            assert!(Arc::ptr_eq(&t, &arc_task1));

            let handle = thread::spawn(move || {
                let waker = Waker::noop();
                let mut cx = Context::from_waker(waker);
                t.poll_future(&mut cx)
            });
            enter_barrier.wait();
            assert_eq!(arc_task1.state(), ScheduleState::BeingPolled);
            let x = scheduler.schedule_task(arc_task1.clone());
            assert!(!x);

            release_barrier.wait();

            let x = handle.join().unwrap();
            assert_eq!(arc_task1.state(), ScheduleState::Queued);
            assert_eq!(x, TaskPollResult::Requeue);
            let x = scheduler.requeue_task(arc_task1.clone());
            assert!(x);

            let state = scheduler.state.lock().unwrap();
            assert_eq!(state.ready_queue.len(), 1);
            assert_eq!(state.active_task_registry.len(), 1);
        }
        let t = scheduler.pop_task().unwrap();
        assert!(Arc::ptr_eq(&t, &arc_task1));

        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);
        let y = t.poll_future(&mut cx);

        let x = y;
        assert_eq!(arc_task1.state(), ScheduleState::Completed);
        assert_eq!(x, TaskPollResult::Completed);
        let x = scheduler.remove_completed_task(&arc_task1);
        assert!(x);

        let state = scheduler.state.lock().unwrap();
        assert!(state.ready_queue.is_empty());
        assert!(state.active_task_registry.is_empty());
    }

    #[test]
    fn test_concurrent_notification_and_requeue() {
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

        let result = scheduler.schedule_task(arc_task1.clone());
        assert!(result);

        let t = scheduler.pop_task().unwrap();
        assert!(Arc::ptr_eq(&t, &arc_task1));

        let handle = thread::spawn(move || {
            let waker = Waker::noop();
            let mut cx = Context::from_waker(waker);
            t.poll_future(&mut cx)
        });

        enter_barrier.wait();

        let t1 = scheduler.schedule_task(arc_task1.clone());
        assert!(!t1);

        release_barrier.wait();

        let x = handle.join().unwrap();
        assert_eq!(x, TaskPollResult::Requeue);
        assert_eq!(arc_task1.state(), ScheduleState::Queued);

        let state = scheduler.state.lock().unwrap();
        assert!(state.ready_queue.is_empty());
        drop(state);

        let race_barrier = Arc::new(Barrier::new(2));
        let cr1 = race_barrier.clone();
        let cr2 = race_barrier.clone();
        let clone_scheduler = scheduler.clone();
        let c1 = arc_task1.clone();
        let h1 = thread::spawn(move || {
            cr1.wait();
            clone_scheduler.requeue_task(c1)
        });

        let clone_scheduler2 = scheduler.clone();
        let c2 = arc_task1.clone();
        let h2 = thread::spawn(move || {
            cr2.wait();
            clone_scheduler2.schedule_task(c2)
        });

        let r1 = h1.join().unwrap();
        let r2 = h2.join().unwrap();

        assert!(r1);
        assert!(!r2);

        assert_eq!(arc_task1.state(), ScheduleState::Queued);

        let state = scheduler.state.lock().unwrap();
        assert_eq!(state.ready_queue.len(), 1);
        assert_eq!(state.active_task_registry.len(), 1);

        let registered_task1 = state.active_task_registry.get(&Id(1)).unwrap();
        assert!(Arc::ptr_eq(registered_task1, &arc_task1));

        let index0 = &state.ready_queue[0];
        assert!(Arc::ptr_eq(index0, &arc_task1));
    }

    #[test]
    fn test_wait_for_task_immediate_retrieval() {
        let scheduler = Arc::new(Scheduler::new());
        let task1 = create_task(1, &scheduler);
        let arc_task1 = Arc::new(task1);

        let result = scheduler.register_task(arc_task1.clone());
        assert_eq!(result, Ok(()));
        assert_eq!(arc_task1.state(), ScheduleState::Waiting);

        let x = scheduler.schedule_task(arc_task1.clone());
        assert!(x);

        assert_eq!(arc_task1.state(), ScheduleState::Queued);
        let t = scheduler.wait_for_task().unwrap();
        assert_eq!(arc_task1.state(), ScheduleState::Queued);
        assert!(Arc::ptr_eq(&t, &arc_task1));
        assert!(scheduler.pop_task().is_none())
    }

    #[test]
    fn test_wait_for_task_scheduling_notification() {
        let scheduler = Arc::new(Scheduler::new());
        let task1 = create_task(1, &scheduler);
        let arc_task1 = Arc::new(task1);

        let result = scheduler.register_task(arc_task1.clone());
        assert_eq!(result, Ok(()));

        let (tx, rx) = mpsc::channel::<Arc<Task>>();
        let barrier = Arc::new(Barrier::new(2));
        let cloned_barrier = barrier.clone();
        let cloned_scheduler = scheduler.clone();
        let handle = thread::spawn(move || {
            cloned_barrier.wait();
            let t = cloned_scheduler.wait_for_task().unwrap();
            tx.send(t).unwrap()
        });
        barrier.wait();
        let x = rx.recv_timeout(Duration::from_millis(100));
        assert!(x.is_err());
        let x = scheduler.schedule_task(arc_task1.clone());
        assert!(x);

        let recieved = rx.recv_timeout(Duration::new(4, 0)).unwrap();
        handle.join().unwrap();

        assert!(Arc::ptr_eq(&recieved, &arc_task1));
        assert_eq!(arc_task1.state(), ScheduleState::Queued);

        let state = scheduler.state.lock().unwrap();
        assert!(state.ready_queue.is_empty())
    }

    #[test]
    fn test_wait_for_task_requeue_notification() {
        let mut poll_count = 0;
        let result = poll_fn(move |cx| {
            if poll_count == 1 {
                return Poll::Ready(());
            }
            cx.waker().wake_by_ref();
            poll_count += 1;
            Poll::Pending
        });

        let scheduler = Arc::new(Scheduler::new());
        let weak = Arc::downgrade(&scheduler);

        let task = Task::new(result, Id(1), weak.clone());
        let arc_task1 = Arc::new(task);

        let result = scheduler.register_task(arc_task1.clone());
        assert_eq!(result, Ok(()));

        let waker = TaskWaker::create_waker(&arc_task1);
        waker.wake_by_ref();

        let t = scheduler.pop_task().unwrap();
        assert!(Arc::ptr_eq(&t, &arc_task1));

        let mut cx = Context::from_waker(&waker);
        let r = t.poll_future(&mut cx);
        assert_eq!(r, TaskPollResult::Requeue);

        let (tx, rx) = mpsc::channel::<Arc<Task>>();
        let barrier = Arc::new(Barrier::new(2));
        let cloned_barrier = barrier.clone();
        let cloned_scheduler = scheduler.clone();
        let handle = thread::spawn(move || {
            cloned_barrier.wait();
            let t = cloned_scheduler.wait_for_task().unwrap();
            tx.send(t).unwrap()
        });
        barrier.wait();

        let x = rx.recv_timeout(Duration::from_millis(100));
        assert!(x.is_err());

        let y = scheduler.requeue_task(arc_task1.clone());
        assert!(y);

        let recieved = rx.recv_timeout(Duration::new(4, 0)).unwrap();
        handle.join().unwrap();

        assert!(Arc::ptr_eq(&recieved, &arc_task1));
        assert_eq!(arc_task1.state(), ScheduleState::Queued);

        let state = scheduler.state.lock().unwrap();
        assert!(state.ready_queue.is_empty())
    }

    #[test]
    fn test_wait_for_task_notification_without_work() {
        let scheduler = Arc::new(Scheduler::new());
        let task1 = create_task(1, &scheduler);
        let arc_task1 = Arc::new(task1);

        let result = scheduler.register_task(arc_task1.clone());
        assert_eq!(result, Ok(()));

        let (tx, rx) = mpsc::channel::<Arc<Task>>();
        let barrier = Arc::new(Barrier::new(2));
        let cloned_barrier = barrier.clone();
        let cloned_scheduler = scheduler.clone();
        let handle = thread::spawn(move || {
            cloned_barrier.wait();
            let t = cloned_scheduler.wait_for_task().unwrap();
            tx.send(t).unwrap()
        });
        barrier.wait();

        let x = rx.recv_timeout(Duration::from_millis(100));
        assert!(x.is_err());

        scheduler.task_available.notify_one();

        let x = rx.recv_timeout(Duration::from_millis(100));
        assert!(x.is_err());

        let x = scheduler.schedule_task(arc_task1.clone());
        assert!(x);

        let recieved = rx.recv_timeout(Duration::new(4, 0)).unwrap();
        handle.join().unwrap();

        assert!(Arc::ptr_eq(&recieved, &arc_task1));
        assert_eq!(arc_task1.state(), ScheduleState::Queued);

        let state = scheduler.state.lock().unwrap();
        assert!(state.ready_queue.is_empty())
    }

    #[test]
    fn test_wait_for_task_fifo_ordering() {
        let scheduler = Arc::new(Scheduler::new());

        let task1 = create_task(1, &scheduler);
        let arc_task1 = Arc::new(task1);

        let task2 = create_task(2, &scheduler);
        let arc_task2 = Arc::new(task2);

        let task3 = create_task(3, &scheduler);
        let arc_task3 = Arc::new(task3);

        let result = scheduler.register_task(arc_task1.clone());
        assert_eq!(result, Ok(()));

        let result = scheduler.register_task(arc_task2.clone());
        assert_eq!(result, Ok(()));

        let result = scheduler.register_task(arc_task3.clone());
        assert_eq!(result, Ok(()));

        let result = scheduler.schedule_task(arc_task3.clone());
        assert!(result);

        let result = scheduler.schedule_task(arc_task1.clone());
        assert!(result);

        let result = scheduler.schedule_task(arc_task2.clone());
        assert!(result);

        let t3 = scheduler.wait_for_task().unwrap();
        let t1 = scheduler.wait_for_task().unwrap();
        let t2 = scheduler.wait_for_task().unwrap();

        assert!(Arc::ptr_eq(&t3, &arc_task3));
        assert!(Arc::ptr_eq(&t1, &arc_task1));
        assert!(Arc::ptr_eq(&t2, &arc_task2));

        assert_eq!(arc_task1.state(), ScheduleState::Queued);
        assert_eq!(arc_task2.state(), ScheduleState::Queued);
        assert_eq!(arc_task3.state(), ScheduleState::Queued);

        let state = scheduler.state.lock().unwrap();
        assert!(state.ready_queue.is_empty());
    }

    struct Event {
        ready: bool,
        waker: Option<Waker>,
    }

    #[test]
    fn test_scheduler_multiple_task_lifecycles() {
        let mut poll_count = 0;
        let future1 = poll_fn(move |cx| {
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
        let future2 = poll_fn(move |cx| {
            let mut state = shared1.lock().unwrap();
            if state.ready {
                return Poll::Ready(());
            }
            state.waker = Some(cx.waker().clone());
            Poll::Pending
        });

        let future3 = poll_fn(move |_cx| Poll::Ready(()));

        let scheduler = Arc::new(Scheduler::new());
        let weak = Arc::downgrade(&scheduler);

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

        let t = scheduler.pop_task().unwrap();
        assert!(Arc::ptr_eq(&t, &arc_task1));

        let mut cx1 = Context::from_waker(&waker1);
        let r = t.poll_future(&mut cx1);
        assert_eq!(r, TaskPollResult::Requeue);
        assert!(scheduler.requeue_task(arc_task1.clone()));

        let t = scheduler.pop_task().unwrap();
        assert!(Arc::ptr_eq(&t, &arc_task2));
        let mut cx2 = Context::from_waker(&waker2);
        let r = t.poll_future(&mut cx2);
        assert_eq!(r, TaskPollResult::Waiting);

        let t = scheduler.pop_task().unwrap();
        assert!(Arc::ptr_eq(&t, &arc_task3));
        let mut cx3 = Context::from_waker(&waker3);
        let r = t.poll_future(&mut cx3);
        assert_eq!(r, TaskPollResult::Completed);

        assert!(scheduler.remove_completed_task(&arc_task3));

        let t = scheduler.pop_task().unwrap();
        assert!(Arc::ptr_eq(&t, &arc_task1));
        let r = t.poll_future(&mut cx1);
        assert_eq!(r, TaskPollResult::Completed);
        assert!(scheduler.remove_completed_task(&arc_task1));

        assert_eq!(arc_task2.state(), ScheduleState::Waiting);

        {
            let state = scheduler.state.lock().unwrap();
            assert!(state.ready_queue.is_empty());
            assert_eq!(state.active_task_registry.len(), 1);
        }

        let mut state = shared.lock().unwrap();
        state.ready = true;
        let w = state.waker.take().unwrap();

        drop(state);

        w.wake();

        let t = scheduler.pop_task().unwrap();
        assert!(Arc::ptr_eq(&t, &arc_task2));
        let r = t.poll_future(&mut cx2);
        assert_eq!(r, TaskPollResult::Completed);
        assert!(scheduler.remove_completed_task(&arc_task2));

        assert_eq!(arc_task1.state(), ScheduleState::Completed);
        assert_eq!(arc_task2.state(), ScheduleState::Completed);
        assert_eq!(arc_task3.state(), ScheduleState::Completed);

        let state = scheduler.state.lock().unwrap();
        assert!(state.ready_queue.is_empty());
        assert!(state.active_task_registry.is_empty());
    }

    #[test]
    fn test_scheduler_worker_external_event_integration() {
        let event = Event {
            ready: false,
            waker: None,
        };
        let shared = Arc::new(Mutex::new(event));
        let shared1 = shared.clone();
        let future1 = poll_fn(move |cx| {
            let mut state = shared1.lock().unwrap();
            if state.ready {
                return Poll::Ready(());
            }
            state.waker = Some(cx.waker().clone());
            Poll::Pending
        });

        let scheduler = Arc::new(Scheduler::new());
        let weak = Arc::downgrade(&scheduler);

        let task = Task::new(future1, Id(1), weak.clone());
        let arc_task1 = Arc::new(task);

        let result = scheduler.register_task(arc_task1.clone());
        assert_eq!(result, Ok(()));

        let waker1 = TaskWaker::create_waker(&arc_task1);
        waker1.wake_by_ref();

        let cloned_task = arc_task1.clone();

        let (tx, rx) = mpsc::channel();
        let cloned_scheduler = scheduler.clone();
        let handle = thread::spawn(move || {
            let t = cloned_scheduler.wait_for_task().unwrap();
            assert!(Arc::ptr_eq(&t, &cloned_task));
            let w = TaskWaker::create_waker(&t);
            let mut cx = Context::from_waker(&w);
            let r = t.poll_future(&mut cx);
            assert_eq!(r, TaskPollResult::Waiting);
            tx.send(r).unwrap();
            let t = cloned_scheduler.wait_for_task().unwrap();
            assert!(Arc::ptr_eq(&t, &cloned_task));
            let r = t.poll_future(&mut cx);
            assert_eq!(r, TaskPollResult::Completed);
            assert!(cloned_scheduler.remove_completed_task(&t));
            tx.send(r).unwrap();
        });

        // assert_eq!(arc_task1.state(),ScheduleState::Waiting);

        let x = rx.recv_timeout(Duration::from_secs(4)).unwrap();
        assert_eq!(x, TaskPollResult::Waiting);

        let mut state = shared.lock().unwrap();
        state.ready = true;
        let w = state.waker.take().unwrap();

        drop(state);

        w.wake();

        let x = rx.recv_timeout(Duration::from_secs(4)).unwrap();
        assert_eq!(x, TaskPollResult::Completed);

        handle.join().unwrap();

        assert_eq!(arc_task1.state(), ScheduleState::Completed);
        let state = scheduler.state.lock().unwrap();
        assert!(state.ready_queue.is_empty());
        assert!(state.active_task_registry.is_empty());
    }

    #[test]
    fn test_scheduler_initial_lifecycle() {
        let scheduler = Arc::new(Scheduler::new());

        let mutex = scheduler.state.lock().unwrap();
        assert_eq!(mutex.lifecycle, SchedulerLifecycle::Running);
        assert!(mutex.ready_queue.is_empty());
        assert!(mutex.active_task_registry.is_empty());
    }

    #[test]
    fn test_shutdown_empty_registry() {
        let scheduler = Arc::new(Scheduler::new());
        assert!(scheduler.initiate_shutdown());

        let mutex = scheduler.state.lock().unwrap();
        assert_eq!(mutex.lifecycle, SchedulerLifecycle::Stopped);
        assert!(mutex.ready_queue.is_empty());
        assert!(mutex.active_task_registry.is_empty());
    }

    #[test]
    fn test_shutdown_with_active_tasks() {
        let scheduler = Arc::new(Scheduler::new());

        let task1 = create_task(1, &scheduler);
        let arc_task1 = Arc::new(task1);

        let task2 = create_task(3, &scheduler);
        let arc_task2 = Arc::new(task2);

        let result = scheduler.register_task(arc_task1.clone());
        assert_eq!(result, Ok(()));

        let result = scheduler.register_task(arc_task2.clone());
        assert_eq!(result, Ok(()));

        assert!(scheduler.initiate_shutdown());

        let mutex = scheduler.state.lock().unwrap();
        assert_eq!(mutex.lifecycle, SchedulerLifecycle::ShuttingDown);
        assert!(mutex.ready_queue.is_empty());
        assert_eq!(mutex.active_task_registry.len(), 2);
    }

    #[test]
    fn test_repeated_shutdown_while_shutting_down() {
        let scheduler = Arc::new(Scheduler::new());

        let task1 = create_task(1, &scheduler);
        let arc_task1 = Arc::new(task1);

        let result = scheduler.register_task(arc_task1.clone());
        assert_eq!(result, Ok(()));

        assert!(scheduler.initiate_shutdown());
        assert!(!scheduler.initiate_shutdown());

        let mutex = scheduler.state.lock().unwrap();
        assert_eq!(mutex.lifecycle, SchedulerLifecycle::ShuttingDown);
        assert!(mutex.ready_queue.is_empty());
        assert_eq!(mutex.active_task_registry.len(), 1);
    }

    #[test]
    fn test_repeated_shutdown_after_stopping() {
        let scheduler = Arc::new(Scheduler::new());
        assert!(scheduler.initiate_shutdown());
        assert!(!scheduler.initiate_shutdown());
        assert!(!scheduler.initiate_shutdown());

        let mutex = scheduler.state.lock().unwrap();
        assert_eq!(mutex.lifecycle, SchedulerLifecycle::Stopped);
        assert!(mutex.ready_queue.is_empty());
        assert!(mutex.active_task_registry.is_empty());
    }

    #[test]
    fn test_register_task_while_shutting_down() {
        let scheduler = Arc::new(Scheduler::new());

        let task1 = create_task(1, &scheduler);
        let arc_task1 = Arc::new(task1);

        let result = scheduler.register_task(arc_task1.clone());
        assert_eq!(result, Ok(()));

        assert!(scheduler.initiate_shutdown());

        let task2 = create_task(3, &scheduler);
        let arc_task2 = Arc::new(task2);

        let result = scheduler.register_task(arc_task2.clone());
        assert_eq!(result, Err(RegisterTaskError::SchedulerNotRunning));

        let mutex = scheduler.state.lock().unwrap();
        assert_eq!(mutex.lifecycle, SchedulerLifecycle::ShuttingDown);
        assert!(mutex.ready_queue.is_empty());
        assert_eq!(mutex.active_task_registry.len(), 1);
        assert!(mutex.active_task_registry.contains_key(&Id(1)));
        assert!(!mutex.active_task_registry.contains_key(&Id(3)))
    }

    #[test]
    fn test_register_task_after_stopping() {
        let scheduler = Arc::new(Scheduler::new());

        assert!(scheduler.initiate_shutdown());

        let task2 = create_task(3, &scheduler);
        let arc_task2 = Arc::new(task2);

        let result = scheduler.register_task(arc_task2.clone());
        assert_eq!(result, Err(RegisterTaskError::SchedulerNotRunning));
        let mutex = scheduler.state.lock().unwrap();
        assert_eq!(mutex.lifecycle, SchedulerLifecycle::Stopped);
        assert!(mutex.ready_queue.is_empty());
        assert!(mutex.active_task_registry.is_empty());
    }

    #[test]
    fn test_register_duplicate_task_while_shutting_down() {
        let scheduler = Arc::new(Scheduler::new());

        let task1 = create_task(1, &scheduler);
        let arc_task1 = Arc::new(task1);

        let task2 = create_task(1, &scheduler);
        let arc_task2 = Arc::new(task2);

        let result = scheduler.register_task(arc_task1.clone());
        assert_eq!(result, Ok(()));

        assert!(scheduler.initiate_shutdown());

        let result = scheduler.register_task(arc_task2.clone());
        assert_eq!(result, Err(RegisterTaskError::SchedulerNotRunning));

        let mutex = scheduler.state.lock().unwrap();
        assert_eq!(mutex.lifecycle, SchedulerLifecycle::ShuttingDown);
        assert!(mutex.ready_queue.is_empty());

        let x = mutex.active_task_registry.get(&Id(1)).unwrap();
        assert!(Arc::ptr_eq(x, &arc_task1));
        assert_eq!(mutex.lifecycle, SchedulerLifecycle::ShuttingDown);
        assert_eq!(mutex.active_task_registry.len(), 1);
    }

    #[test]
    fn test_schedule_existing_task_during_shutdown() {
        let scheduler = Arc::new(Scheduler::new());

        let task1 = create_task(1, &scheduler);
        let arc_task1 = Arc::new(task1);

        let result = scheduler.register_task(arc_task1.clone());
        assert_eq!(result, Ok(()));

        assert!(scheduler.initiate_shutdown());

        assert!(scheduler.schedule_task(arc_task1.clone()));

        assert_eq!(arc_task1.state(), ScheduleState::Queued);

        let mutex = scheduler.state.lock().unwrap();
        assert_eq!(mutex.lifecycle, SchedulerLifecycle::ShuttingDown);
        assert_eq!(mutex.active_task_registry.len(), 1);
        assert_eq!(mutex.ready_queue.len(), 1);

        let x = mutex.ready_queue.front().unwrap();
        assert!(Arc::ptr_eq(x, &arc_task1));
        assert_eq!(mutex.lifecycle, SchedulerLifecycle::ShuttingDown);
    }

    #[test]
    fn test_requeue_task_during_shutdown() {
        let mut poll_count = 0;
        let future1 = poll_fn(move |cx| {
            if poll_count == 1 {
                return Poll::Ready(());
            }
            cx.waker().wake_by_ref();
            poll_count += 1;
            Poll::Pending
        });

        let scheduler = Arc::new(Scheduler::new());
        let weak = Arc::downgrade(&scheduler);

        let task = Task::new(future1, Id(1), weak.clone());
        let arc_task1 = Arc::new(task);

        let result = scheduler.register_task(arc_task1.clone());
        assert_eq!(result, Ok(()));

        let waker = TaskWaker::create_waker(&arc_task1);
        waker.wake_by_ref();

        assert!(scheduler.initiate_shutdown());

        let t = scheduler.pop_task().unwrap();
        assert!(Arc::ptr_eq(&t, &arc_task1));

        let mut cx = Context::from_waker(&waker);
        let r = t.poll_future(&mut cx);
        assert_eq!(r, TaskPollResult::Requeue);

        let r = scheduler.requeue_task(arc_task1.clone());
        assert!(r);

        assert_eq!(arc_task1.state(), ScheduleState::Queued);

        let mutex = scheduler.state.lock().unwrap();
        assert_eq!(mutex.lifecycle, SchedulerLifecycle::ShuttingDown);
        assert_eq!(mutex.active_task_registry.len(), 1);
        assert_eq!(mutex.ready_queue.len(), 1);

        let x = mutex.ready_queue.front().unwrap();
        assert!(Arc::ptr_eq(x, &arc_task1));
    }

    #[test]
    fn test_partial_task_completion_during_shutdown() {
        let scheduler = Arc::new(Scheduler::new());
        let future = future::ready(());

        let weak = Arc::downgrade(&scheduler);

        let task1 = Task::new(future.clone(), Id(1), weak.clone());
        let arc_task1 = Arc::new(task1);

        let task2 = Task::new(future, Id(2), weak.clone());
        let arc_task2 = Arc::new(task2);

        let result = scheduler.register_task(arc_task1.clone());
        assert_eq!(result, Ok(()));

        let result = scheduler.register_task(arc_task2.clone());
        assert_eq!(result, Ok(()));

        let waker = TaskWaker::create_waker(&arc_task1);
        waker.wake_by_ref();

        assert!(scheduler.initiate_shutdown());

        let t = scheduler.pop_task().unwrap();
        assert!(Arc::ptr_eq(&t, &arc_task1));

        let mut cx = Context::from_waker(&waker);
        let r = t.poll_future(&mut cx);
        assert_eq!(r, TaskPollResult::Completed);

        assert!(scheduler.remove_completed_task(&arc_task1));
        let mutex = scheduler.state.lock().unwrap();
        assert_eq!(mutex.lifecycle, SchedulerLifecycle::ShuttingDown);
        assert_eq!(mutex.active_task_registry.len(), 1);
        assert!(mutex.ready_queue.is_empty());
        assert!(!mutex.active_task_registry.contains_key(&Id(1)));
        assert!(mutex.active_task_registry.contains_key(&Id(2)));

        assert_eq!(arc_task2.state(), ScheduleState::Waiting)
    }

    #[test]
    fn test_final_task_completion_during_shutdown() {
        let scheduler = Arc::new(Scheduler::new());
        let future = future::ready(());

        let weak = Arc::downgrade(&scheduler);

        let task1 = Task::new(future.clone(), Id(1), weak.clone());
        let arc_task1 = Arc::new(task1);

        let result = scheduler.register_task(arc_task1.clone());
        assert_eq!(result, Ok(()));

        let waker = TaskWaker::create_waker(&arc_task1);
        waker.wake_by_ref();

        assert!(scheduler.initiate_shutdown());

        let t = scheduler.pop_task().unwrap();
        assert!(Arc::ptr_eq(&t, &arc_task1));

        let mut cx = Context::from_waker(&waker);
        let r = t.poll_future(&mut cx);
        assert_eq!(r, TaskPollResult::Completed);

        let mutex = scheduler.state.lock().unwrap();
        assert_eq!(mutex.lifecycle, SchedulerLifecycle::ShuttingDown);
        drop(mutex);
        assert!(scheduler.remove_completed_task(&arc_task1));

        let mutex = scheduler.state.lock().unwrap();
        assert_eq!(mutex.lifecycle, SchedulerLifecycle::Stopped);
        assert!(mutex.ready_queue.is_empty());
        assert!(mutex.active_task_registry.is_empty());
    }

    #[test]
    fn test_wait_for_task_after_stopping() {
        let scheduler = Arc::new(Scheduler::new());

        assert!(scheduler.initiate_shutdown());
        assert!(scheduler.wait_for_task().is_none());

        let mutex = scheduler.state.lock().unwrap();
        assert_eq!(mutex.lifecycle, SchedulerLifecycle::Stopped);
        assert!(mutex.ready_queue.is_empty());
        assert!(mutex.active_task_registry.is_empty());
    }

    #[test]
    fn test_wait_for_task_during_shutdown() {
        let scheduler = Arc::new(Scheduler::new());

        let task1 = create_task(1, &scheduler);
        let arc_task1 = Arc::new(task1);

        let result = scheduler.register_task(arc_task1.clone());
        assert_eq!(result, Ok(()));

        let waker = TaskWaker::create_waker(&arc_task1);
        waker.wake_by_ref();

        assert!(scheduler.initiate_shutdown());

        let x = scheduler.wait_for_task().unwrap();

        assert!(Arc::ptr_eq(&x, &arc_task1));

        assert_eq!(arc_task1.state(), ScheduleState::Queued);

        let mutex = scheduler.state.lock().unwrap();
        assert_eq!(mutex.lifecycle, SchedulerLifecycle::ShuttingDown);
        assert!(mutex.ready_queue.is_empty());
        assert_eq!(mutex.active_task_registry.len(), 1);
    }

    #[test]
    fn test_wait_for_task_blocks_during_shutdown() {
        let scheduler = Arc::new(Scheduler::new());

        let task1 = create_task(1, &scheduler);
        let arc_task1 = Arc::new(task1);

        let result = scheduler.register_task(arc_task1.clone());
        assert_eq!(result, Ok(()));

        assert!(scheduler.initiate_shutdown());

        let (tx, rx) = mpsc::channel::<Option<Arc<Task>>>();
        let cloned_scheduler = scheduler.clone();
        let handle = thread::spawn(move || {
            let x = cloned_scheduler.wait_for_task();
            tx.send(x).unwrap()
        });

        let y = rx.recv_timeout(Duration::from_secs(1));
        assert!(y.is_err());

        let waker = TaskWaker::create_waker(&arc_task1);
        waker.wake_by_ref();

        let y = rx.recv_timeout(Duration::from_secs(1)).unwrap().unwrap();
        assert!(Arc::ptr_eq(&y, &arc_task1));

        handle.join().unwrap();

        let mutex = scheduler.state.lock().unwrap();
        assert_eq!(mutex.lifecycle, SchedulerLifecycle::ShuttingDown);
        assert!(mutex.ready_queue.is_empty());
        assert_eq!(mutex.active_task_registry.len(), 1);
    }

    #[test]
    fn test_wait_for_task_after_final_task_removal() {
        let scheduler = Arc::new(Scheduler::new());
        let future = future::ready(());

        let weak = Arc::downgrade(&scheduler);

        let task1 = Task::new(future.clone(), Id(1), weak.clone());
        let arc_task1 = Arc::new(task1);

        let result = scheduler.register_task(arc_task1.clone());
        assert_eq!(result, Ok(()));

        let waker = TaskWaker::create_waker(&arc_task1);
        waker.wake_by_ref();

        assert!(scheduler.initiate_shutdown());

        let t = scheduler.wait_for_task().unwrap();

        let mut cx = Context::from_waker(&waker);
        let x = t.poll_future(&mut cx);
        assert_eq!(x, TaskPollResult::Completed);

        assert!(scheduler.remove_completed_task(&t));

        let x = scheduler.wait_for_task();
        assert!(x.is_none());

        let mutex = scheduler.state.lock().unwrap();
        assert_eq!(mutex.lifecycle, SchedulerLifecycle::Stopped);
        assert!(mutex.ready_queue.is_empty());
        assert!(mutex.active_task_registry.is_empty());
    }

    #[test]
    fn test_shutdown_unblocks_waiting_workers() {
        let scheduler = Arc::new(Scheduler::new());
        let barrier = Arc::new(Barrier::new(4));
        let (tx, rx) = mpsc::channel::<Option<Arc<Task>>>();

        let mut handles = vec![];
        for _ in 0..3 {
            let cloned_scheduler = scheduler.clone();
            let tx1 = tx.clone();
            let c = barrier.clone();
            let h = thread::spawn(move || {
                c.wait();
                let x = cloned_scheduler.wait_for_task();
                tx1.send(x).unwrap();
            });
            handles.push(h);
        }
        barrier.wait();
        let r = rx.recv_timeout(Duration::from_secs(1));
        assert!(r.is_err());

        assert!(scheduler.initiate_shutdown());

        let r = rx.recv_timeout(Duration::from_secs(1)).unwrap();
        assert!(r.is_none());

        let r = rx.recv_timeout(Duration::from_secs(1)).unwrap();
        assert!(r.is_none());

        let r = rx.recv_timeout(Duration::from_secs(1)).unwrap();
        assert!(r.is_none());

        for h in handles {
            h.join().unwrap();
        }

        let mutex = scheduler.state.lock().unwrap();
        assert_eq!(mutex.lifecycle, SchedulerLifecycle::Stopped);
        assert!(mutex.ready_queue.is_empty());
        assert!(mutex.active_task_registry.is_empty());
    }

    #[test]
    fn test_final_task_removal_unblocks_waiting_workers() {
        let scheduler = Arc::new(Scheduler::new());
        let future = future::ready(());

        let weak = Arc::downgrade(&scheduler);

        let task1 = Task::new(future.clone(), Id(1), weak.clone());
        let arc_task1 = Arc::new(task1);

        let result = scheduler.register_task(arc_task1.clone());
        assert_eq!(result, Ok(()));

        let waker = TaskWaker::create_waker(&arc_task1);
        waker.wake_by_ref();

        assert!(scheduler.initiate_shutdown());

        let t = scheduler.pop_task().unwrap();
        let mut cx = Context::from_waker(&waker);
        let x = t.poll_future(&mut cx);
        assert_eq!(x, TaskPollResult::Completed);

        let barrier = Arc::new(Barrier::new(4));
        let (tx, rx) = mpsc::channel::<Option<Arc<Task>>>();

        let mut handles = vec![];
        for _ in 0..3 {
            let cloned_scheduler = scheduler.clone();
            let tx1 = tx.clone();
            let c = barrier.clone();
            let h = thread::spawn(move || {
                c.wait();
                let x = cloned_scheduler.wait_for_task();
                tx1.send(x).unwrap();
            });
            handles.push(h);
        }
        barrier.wait();

        assert!(scheduler.remove_completed_task(&arc_task1));

        let r = rx.recv_timeout(Duration::from_secs(1)).unwrap();
        assert!(r.is_none());

        let r = rx.recv_timeout(Duration::from_secs(1)).unwrap();
        assert!(r.is_none());

        let r = rx.recv_timeout(Duration::from_secs(1)).unwrap();
        assert!(r.is_none());

        for h in handles {
            h.join().unwrap();
        }

        let mutex = scheduler.state.lock().unwrap();
        assert_eq!(mutex.lifecycle, SchedulerLifecycle::Stopped);
        assert!(mutex.ready_queue.is_empty());
        assert!(mutex.active_task_registry.is_empty());
    }

    #[test]
    fn test_concurrent_shutdown_requests() {
        let scheduler = Arc::new(Scheduler::new());
        let barrier = Arc::new(Barrier::new(4));

        let mut handles = vec![];
        for _ in 0..3 {
            let cloned_scheduler = scheduler.clone();
            let c = barrier.clone();
            let h = thread::spawn(move || {
                c.wait();

                cloned_scheduler.initiate_shutdown()
            });
            handles.push(h);
        }
        barrier.wait();

        let mut results = vec![];

        for h in handles {
            results.push(h.join().unwrap());
        }

        assert_eq!(results.iter().filter(|&&x| x).count(), 1);
        assert_eq!(results.iter().filter(|&&x| !x).count(), 2);
        let mutex = scheduler.state.lock().unwrap();
        assert_eq!(mutex.lifecycle, SchedulerLifecycle::Stopped);
        assert!(mutex.ready_queue.is_empty());
        assert!(mutex.active_task_registry.is_empty());
    }

    #[test]
    fn test_concurrent_registration_and_shutdown() {
        let scheduler = Arc::new(Scheduler::new());

        let task1 = create_task(1, &scheduler);
        let arc_task1 = Arc::new(task1);

        let barrier = Arc::new(Barrier::new(3));
        let cb = barrier.clone();
        let cb2 = barrier.clone();
        let cs = scheduler.clone();
        let cs2 = scheduler.clone();
        let ct = arc_task1.clone();
        let handle1 = thread::spawn(move || {
            cb.wait();
            cs.register_task(ct)
        });
        let handle2 = thread::spawn(move || {
            cb2.wait();
            cs2.initiate_shutdown()
        });
        barrier.wait();

        let r1 = handle1.join().unwrap();
        let r2 = handle2.join().unwrap();

        assert!(r2);

        let state = scheduler.state.lock().unwrap();

        match r1 {
            Ok(_x) => {
                assert_eq!(state.lifecycle, SchedulerLifecycle::ShuttingDown);
                assert_eq!(state.active_task_registry.len(), 1);
                assert!(state.ready_queue.is_empty());
            }
            Err(e) => {
                assert_eq!(e, RegisterTaskError::SchedulerNotRunning);
                assert_eq!(state.lifecycle, SchedulerLifecycle::Stopped);
                assert!(state.active_task_registry.is_empty());
                assert!(state.ready_queue.is_empty());
            }
        }
    }
}
