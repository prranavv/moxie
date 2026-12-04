use std::pin::Pin;
use std::sync::{Arc, Mutex, Weak};
use std::task::{Context, Poll};

use crate::task::poll::TaskPollResult;
use crate::{
    scheduler::scheduler::Scheduler,
    task::{id::Id, scheduling_state::ScheduleState},
};

/// Type-erased, pinned future owned by a spawned task.
///
/// The allocation remains pinned even when the owning pointer moves between
/// the task's storage slot and the worker currently polling it.
type BoxFuture = Pin<Box<dyn Future<Output = ()> + Send + 'static>>;

/// A scheduled unit of asynchronous work.
///
/// # Ownership and polling invariants
///
/// The scheduler owns registered tasks through `Arc`; the task's weak
/// scheduler reference avoids a strong reference cycle. The ID is immutable.
///
/// The state mutex grants exclusive permission to poll. Only the transition
/// from `Queued` to `BeingPolled` grants that permission. The future mutex
/// protects the storage slot, not the execution of user code.
///
/// On the normal polling path, the slot is empty while the polling worker
/// owns the pinned future. A pending future is restored before the state
/// permits another poll; a completed future is dropped before publishing
/// `Completed`. These updates are not a single atomic snapshot.
///
/// Neither task mutex is held while polling or dropping the local future.
/// Wakers may therefore acquire the scheduler and task state locks during
/// user code without recursively acquiring a lock held by the polling worker.
///
/// Panics from a future or its destructor are not isolated yet. Unwinding
/// can leave an empty slot and a task in `BeingPolled` or `Notified`;
/// the normal completion invariants do not hold on that failure path.
pub(crate) struct Task {
    future: Mutex<Option<BoxFuture>>,
    id: Id,
    state: Mutex<ScheduleState>,
    scheduler: Weak<Scheduler>,
}

impl Task {
    /// Pins a future and creates an unregistered task in `Waiting`.
    ///
    /// The caller supplies an ID unique within its scheduler and must
    /// register the task before requesting its initial scheduling.
    pub(crate) fn new<F>(f: F, id: Id, scheduler: Weak<Scheduler>) -> Self
    where
        F: Future<Output = ()> + Send + 'static,
    {
        Self {
            future: Mutex::new(Some(Box::pin(f))),
            id,
            state: Mutex::new(ScheduleState::Waiting),
            scheduler,
        }
    }

    /// Returns the immutable identifier used by the active task registry.
    pub(crate) fn id(&self) -> Id {
        self.id
    }

    /// Returns a snapshot of the scheduling state, not a polling claim.
    ///
    /// The state may change as soon as the mutex is released.
    pub(crate) fn state(&self) -> ScheduleState {
        *self.state.lock().unwrap()
    }

    /// Claims the task and polls its future once, using the supplied context.
    ///
    /// The executor must own a dequeued scheduling entry before calling this
    /// in normal operation. A rejected claim leaves the future untouched.
    /// `Requeue` transfers responsibility for one new queue entry to the
    /// caller; `Completed` requires removal from the active registry.
    ///
    /// A wake received during polling is recorded as `Notified`, rather than
    /// allowing another worker to poll the same future concurrently.
    pub(crate) fn poll_future(&self, cx: &mut Context<'_>) -> TaskPollResult {
        let should_poll = self.begin_poll();
        if !should_poll {
            return TaskPollResult::Rejected;
        }
        // The state claim is exclusive. Move the pinned pointer out of the
        // slot and release its mutex before invoking arbitrary future code.
        let taken = {
            let mut lock = self.future.lock().unwrap();
            lock.take()
        };
        // An empty slot after a successful claim violates the normal
        // scheduling protocol: the future must have been restored first.
        let mut future = taken.expect("A successfully claimed task contains a future");
        let mut_fut = future.as_mut();

        match mut_fut.poll(cx) {
            Poll::Ready(_) => {
                // Run the destructor outside task/scheduler locks, before
                // publishing completion. A wake here is harmless: Ready
                // takes precedence over any recorded notification.
                drop(future);
                let _result = self.finish_poll(Poll::Ready(()));
                TaskPollResult::Completed
            }
            Poll::Pending => {
                {
                    let mut lock = self.future.lock().unwrap();
                    if lock.is_some() {
                        unreachable!("The lock should always be None")
                    }
                    // Restore the future before finish_poll makes the task
                    // eligible for a new claim on another worker.
                    lock.replace(future);
                }
                let result = self.finish_poll(Poll::Pending);
                match result {
                    true => TaskPollResult::Requeue,
                    false => TaskPollResult::Waiting,
                }
            }
        }
    }

    /// Records a wake and returns whether a new ready entry is required.
    ///
    /// `true` means this call performed `Waiting -> Queued`; the scheduler
    /// must publish exactly one ready entry. `false` can mean a wake was
    /// coalesced, recorded during polling, or ignored after completion.
    ///
    /// Production callers use this through the scheduler while holding its
    /// state mutex so the initial enqueue is coordinated with queue access.
    pub(crate) fn notify(&self) -> bool {
        let mut state = self.state.lock().unwrap();
        let (next_state, enqueue) = match *state {
            ScheduleState::Waiting => (ScheduleState::Queued, true),
            ScheduleState::Queued => (ScheduleState::Queued, false),
            ScheduleState::BeingPolled => (ScheduleState::Notified, false),
            ScheduleState::Notified => (ScheduleState::Notified, false),
            ScheduleState::Completed => (ScheduleState::Completed, false),
        };
        *state = next_state;
        enqueue
    }

    /// Atomically claims the right to poll by changing `Queued` to
    /// `BeingPolled`. Other states cannot grant a second polling claim.
    fn begin_poll(&self) -> bool {
        let mut state = self.state.lock().unwrap();
        let (next_state, should_poll) = match *state {
            ScheduleState::Waiting => (ScheduleState::Waiting, false),
            ScheduleState::Queued => (ScheduleState::BeingPolled, true),
            ScheduleState::BeingPolled => (ScheduleState::BeingPolled, false),
            ScheduleState::Notified => (ScheduleState::Notified, false),
            ScheduleState::Completed => (ScheduleState::Completed, false),
        };
        *state = next_state;
        should_poll
    }

    /// Releases the polling claim and resolves any wake recorded during it.
    ///
    /// Called once by the successful poller, after restoring a pending future
    /// or dropping a completed one. The state must be `BeingPolled` or
    /// `Notified`.
    ///
    /// Pending without a notification returns to `Waiting`. Pending with a
    /// notification transitions to `Queued` and returns `true` so the caller
    /// can reinsert the task. Ready always transitions to `Completed`.
    ///
    /// Serializing this decision with `notify` prevents a wake racing with
    /// the end of a poll from being lost.
    fn finish_poll(&self, result: Poll<()>) -> bool {
        let mut state = self.state.lock().unwrap();
        match (*state, result) {
            (ScheduleState::BeingPolled, Poll::Ready(_)) => {
                *state = ScheduleState::Completed;
                false
            }
            (ScheduleState::BeingPolled, Poll::Pending) => {
                *state = ScheduleState::Waiting;
                false
            }
            (ScheduleState::Notified, Poll::Ready(_)) => {
                *state = ScheduleState::Completed;
                false
            }
            (ScheduleState::Notified, Poll::Pending) => {
                *state = ScheduleState::Queued;
                true
            }
            (ScheduleState::Waiting, _) => {
                unreachable!("Invalid transition state")
            }
            (ScheduleState::Queued, _) => {
                unreachable!("Invalid transition state")
            }
            (ScheduleState::Completed, _) => {
                unreachable!("Invalid transition state")
            }
        }
    }

    /// Requests scheduling through the owning scheduler, if it is still alive.
    ///
    /// Returns `true` only when a new queue entry is inserted, not for every
    /// successfully recorded wake. No task lock may be held when entering
    /// the scheduler, which acquires its own lock before task state.
    pub(crate) fn request_schedule(self: &Arc<Self>) -> bool {
        let weak_scheduler = self.scheduler.upgrade();
        let scheduler = match weak_scheduler {
            Some(x) => x,
            None => return false,
        };
        let reference = self.clone();
        scheduler.schedule_task(reference)
    }
}

#[cfg(test)]
mod tests {

    struct ConcurrentPollFuture {
        poll_count: Arc<AtomicUsize>,
        entered: Arc<Barrier>,
        release: Arc<Barrier>,
        poll_result: Poll<()>,
    }

    impl Future for ConcurrentPollFuture {
        type Output = ();

        fn poll(self: std::pin::Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
            self.poll_count.fetch_add(1, Ordering::SeqCst);
            self.entered.wait();
            self.release.wait();
            self.poll_result
        }
    }

    struct SelfWakingFuture {
        shared_state: Arc<Mutex<SelfWakingEvent>>,
    }

    impl SelfWakingFuture {
        fn new() -> Self {
            let e = SelfWakingEvent { ready: false };
            Self {
                shared_state: Arc::new(Mutex::new(e)),
            }
        }
    }

    struct CounterFuture {
        shared_state: Arc<Mutex<Event>>,
    }

    impl CounterFuture {
        fn new() -> Self {
            let event = Event {
                counter: 0,
                waker: None,
            };
            let x = Arc::new(Mutex::new(event));
            Self { shared_state: x }
        }
    }

    struct WakeAndCompleteFuture;

    impl Future for WakeAndCompleteFuture {
        type Output = ();

        fn poll(self: std::pin::Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
            cx.waker().wake_by_ref();
            Poll::Ready(())
        }
    }

    #[derive(Debug)]
    struct SelfWakingEvent {
        ready: bool,
    }

    #[derive(Debug)]
    struct Event {
        counter: u64,
        waker: Option<Waker>,
    }

    impl Future for CounterFuture {
        type Output = ();

        fn poll(
            self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Self::Output> {
            println!("Invoked poll");
            let mut shared_state = self.shared_state.lock().unwrap();
            if shared_state.counter == 2 {
                std::task::Poll::Ready(())
            } else {
                let waker = cx.waker().clone();
                shared_state.waker = Some(waker);
                shared_state.counter += 1;
                println!("Before Returning Pending");
                std::task::Poll::Pending
            }
        }
    }

    impl Future for SelfWakingFuture {
        type Output = ();

        fn poll(
            self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Self::Output> {
            println!("Invoked poll");
            let mut shared_state = self.shared_state.lock().unwrap();
            if shared_state.ready {
                std::task::Poll::Ready(())
            } else {
                shared_state.ready = true;
                cx.waker().wake_by_ref();
                println!("Before Returning Pending");
                std::task::Poll::Pending
            }
        }
    }

    struct TestTaskWaker {
        task: Weak<Task>,
    }

    impl Wake for TestTaskWaker {
        fn wake(self: Arc<Self>) {
            self.task.upgrade().unwrap().notify();
        }
    }

    use std::{
        sync::{
            Arc, Barrier, Mutex, Weak,
            atomic::{AtomicUsize, Ordering},
        },
        task::{Context, Poll, Wake, Waker},
        thread,
    };

    use crate::{
        scheduler::scheduler::Scheduler,
        task::{id::Id, poll::TaskPollResult, scheduling_state::ScheduleState, task::Task},
        waker::waker::ThreadWaker,
    };

    async fn foo() {
        println!("hi");
    }

    fn create_task(task_id: u64) -> (Task, Arc<Scheduler>) {
        let x = foo();
        let id = Id(task_id);
        let scheduler = Arc::new(Scheduler::new());
        let weak_scheduler = Arc::downgrade(&scheduler);
        let task = Task::new(x, id, weak_scheduler);
        (task, scheduler)
    }
    #[test]
    fn test_task_creation() {
        let (task, _scheduler) = create_task(1);
        assert_eq!(task.id, Id(1));

        let future = task.future.lock().unwrap().is_some();
        assert!(future);

        let state = task.state.into_inner().unwrap();
        assert_eq!(state, ScheduleState::Waiting);
    }

    #[test]
    fn test_task_poll_waiting() {
        let (task, _scheduler) = create_task(1);

        let thread_waker = Arc::new(ThreadWaker::new());
        let rawwaker = thread_waker.create_raw_waker();
        let waker = unsafe { Waker::from_raw(rawwaker) };
        let mut cx = Context::from_waker(&waker);

        let result = task.poll_future(&mut cx);
        assert_eq!(result, TaskPollResult::Rejected);

        let future = task.future.lock().unwrap().is_none();
        assert!(!future);

        assert_eq!(*task.state.lock().unwrap(), ScheduleState::Waiting)
    }

    #[test]
    fn test_task_poll_queue() {
        let (task, _scheduler) = create_task(1);

        let thread_waker = Arc::new(ThreadWaker::new());
        let rawwaker = thread_waker.create_raw_waker();
        let waker = unsafe { Waker::from_raw(rawwaker) };
        let mut cx = Context::from_waker(&waker);

        task.notify();

        let result = task.poll_future(&mut cx);
        assert_eq!(result, TaskPollResult::Completed);

        let future = task.future.lock().unwrap().is_none();
        assert!(future);

        assert_eq!(*task.state.lock().unwrap(), ScheduleState::Completed)
    }

    #[test]
    fn test_pending_task() {
        let counter_future = CounterFuture::new();
        let id = Id(1);
        let scheduler = Arc::new(Scheduler::new());
        let weak_scheduler = Arc::downgrade(&scheduler);
        let task = Task::new(counter_future, id, weak_scheduler);

        let thread_waker = Arc::new(ThreadWaker::new());
        let rawwaker = thread_waker.create_raw_waker();
        let waker = unsafe { Waker::from_raw(rawwaker) };
        let mut cx = Context::from_waker(&waker);

        task.notify();

        let result = task.poll_future(&mut cx);
        assert_eq!(result, TaskPollResult::Waiting);

        let future = task.future.lock().unwrap().is_some();
        assert!(future);

        assert_eq!(*task.state.lock().unwrap(), ScheduleState::Waiting)
    }

    #[test]
    fn test_multiple_poll_attempts() {
        let counter_future = CounterFuture::new();
        let id = Id(1);
        let scheduler = Arc::new(Scheduler::new());
        let weak_scheduler = Arc::downgrade(&scheduler);
        let task = Task::new(counter_future, id, weak_scheduler);

        let thread_waker = Arc::new(ThreadWaker::new());
        let rawwaker = thread_waker.create_raw_waker();
        let waker = unsafe { Waker::from_raw(rawwaker) };
        let mut cx = Context::from_waker(&waker);

        task.notify();

        let result = task.poll_future(&mut cx);
        assert_eq!(result, TaskPollResult::Waiting);

        let future = task.future.lock().unwrap().is_some();
        assert!(future);

        assert_eq!(*task.state.lock().unwrap(), ScheduleState::Waiting);

        let result = task.poll_future(&mut cx);
        assert_eq!(result, TaskPollResult::Rejected);

        task.notify();

        let result = task.poll_future(&mut cx);
        assert_eq!(result, TaskPollResult::Waiting);

        let future = task.future.lock().unwrap().is_some();
        assert!(future);

        assert_eq!(*task.state.lock().unwrap(), ScheduleState::Waiting);

        task.notify();

        let result = task.poll_future(&mut cx);
        assert_eq!(result, TaskPollResult::Completed);

        let future = task.future.lock().unwrap().is_some();
        assert!(!future);

        assert_eq!(*task.state.lock().unwrap(), ScheduleState::Completed);

        assert!(!task.notify());

        let result = task.poll_future(&mut cx);
        assert_eq!(result, TaskPollResult::Rejected);

        let future = task.future.lock().unwrap().is_some();
        assert!(!future);
    }

    #[test]
    fn test_wake_during_polling() {
        let self_future = SelfWakingFuture::new();
        let id = Id(1);
        let scheduler = Arc::new(Scheduler::new());
        let weak_scheduler = Arc::downgrade(&scheduler);
        let task = Task::new(self_future, id, weak_scheduler);

        let arc_task = Arc::new(task);
        let test_waker = TestTaskWaker {
            task: Arc::downgrade(&arc_task),
        };
        let waker = Waker::from(Arc::new(test_waker));

        let mut cx = Context::from_waker(&waker);

        assert!(arc_task.notify());

        let result = arc_task.poll_future(&mut cx);
        assert_eq!(result, TaskPollResult::Requeue);

        assert_eq!(*arc_task.state.lock().unwrap(), ScheduleState::Queued);
        assert!(arc_task.future.lock().unwrap().is_some());

        let result = arc_task.poll_future(&mut cx);
        assert_eq!(result, TaskPollResult::Completed);

        assert_eq!(*arc_task.state.lock().unwrap(), ScheduleState::Completed);
        assert!(arc_task.future.lock().unwrap().is_none());

        let result = arc_task.poll_future(&mut cx);
        assert_eq!(result, TaskPollResult::Rejected)
    }

    #[test]
    fn test_wake_during_polling_and_complete() {
        let wake_and_complete = WakeAndCompleteFuture {};
        let id = Id(1);
        let scheduler = Arc::new(Scheduler::new());
        let weak_scheduler = Arc::downgrade(&scheduler);
        let task = Task::new(wake_and_complete, id, weak_scheduler);

        let arc_task = Arc::new(task);
        let test_waker = TestTaskWaker {
            task: Arc::downgrade(&arc_task),
        };
        let waker = Waker::from(Arc::new(test_waker));

        let mut cx = Context::from_waker(&waker);

        assert!(arc_task.notify());

        let result = arc_task.poll_future(&mut cx);
        assert_eq!(result, TaskPollResult::Completed);

        assert_eq!(*arc_task.state.lock().unwrap(), ScheduleState::Completed);
        assert!(arc_task.future.lock().unwrap().is_none());
    }

    #[test]
    fn test_notify_waiting_task() {
        let (task, _scheduler) = create_task(1);

        let enqueue = task.notify();
        assert_eq!(*task.state.lock().unwrap(), ScheduleState::Queued);
        assert!(enqueue);

        let enqueue = task.notify();
        assert_eq!(*task.state.lock().unwrap(), ScheduleState::Queued);
        assert!(!enqueue);
    }

    #[test]
    fn test_notify_being_polled_task() {
        let (task, _scheduler) = create_task(1);
        *task.state.lock().unwrap() = ScheduleState::BeingPolled;
        let enqueue = task.notify();
        assert_eq!(*task.state.lock().unwrap(), ScheduleState::Notified);
        assert!(!enqueue);

        let enqueue = task.notify();
        assert_eq!(*task.state.lock().unwrap(), ScheduleState::Notified);
        assert!(!enqueue);
    }

    #[test]
    fn test_notify_completed_task() {
        let (task, _scheduler) = create_task(1);
        *task.state.lock().unwrap() = ScheduleState::Completed;
        let enqueue = task.notify();
        assert_eq!(*task.state.lock().unwrap(), ScheduleState::Completed);
        assert!(!enqueue);
    }

    #[test]
    fn test_concurrent_notify() {
        let (task, _scheduler) = create_task(1);
        let arc_task = Arc::new(task);
        let arc_barrier = Arc::new(Barrier::new(8));

        let mut handles = Vec::new();
        for _ in 0..8 {
            let clone_task = arc_task.clone();
            let clone_arc_barrier = arc_barrier.clone();
            let handler = thread::spawn(move || {
                clone_arc_barrier.wait();

                clone_task.notify()
            });
            handles.push(handler);
        }

        let mut results = Vec::new();
        for h in handles {
            let r = h.join().unwrap();
            results.push(r);
        }

        assert_eq!(*arc_task.state.lock().unwrap(), ScheduleState::Queued);

        let number_of_times_true = results.iter().filter(|&&x| x).count();
        assert_eq!(number_of_times_true, 1);
    }

    #[test]
    fn test_begin_poll_for_waiting_task() {
        let (task, _scheduler) = create_task(1);
        let should_poll = task.begin_poll();

        assert!(!should_poll);
        assert_eq!(*task.state.lock().unwrap(), ScheduleState::Waiting);
    }

    #[test]
    fn test_begin_poll_for_queued_task() {
        let (task, _scheduler) = create_task(1);
        *task.state.lock().unwrap() = ScheduleState::Queued;
        let should_poll = task.begin_poll();

        assert!(should_poll);
        assert_eq!(*task.state.lock().unwrap(), ScheduleState::BeingPolled);
    }

    #[test]
    fn test_begin_poll_for_being_polled_task() {
        let (task, _scheduler) = create_task(1);
        *task.state.lock().unwrap() = ScheduleState::BeingPolled;
        let should_poll = task.begin_poll();

        assert!(!should_poll);
        assert_eq!(*task.state.lock().unwrap(), ScheduleState::BeingPolled);
    }

    #[test]
    fn test_begin_poll_for_notified_task() {
        let (task, _scheduler) = create_task(1);
        *task.state.lock().unwrap() = ScheduleState::Notified;
        let should_poll = task.begin_poll();

        assert!(!should_poll);
        assert_eq!(*task.state.lock().unwrap(), ScheduleState::Notified);
    }

    #[test]
    fn test_begin_poll_for_completed_task() {
        let (task, _scheduler) = create_task(1);
        *task.state.lock().unwrap() = ScheduleState::Completed;
        let should_poll = task.begin_poll();

        assert!(!should_poll);
        assert_eq!(*task.state.lock().unwrap(), ScheduleState::Completed);
    }

    #[test]
    fn test_concurrent_begin_poll() {
        let (task, _scheduler) = create_task(1);
        *task.state.lock().unwrap() = ScheduleState::Queued;
        let arc_task = Arc::new(task);
        let arc_barrier = Arc::new(Barrier::new(8));

        let mut handles = Vec::new();
        for _ in 0..8 {
            let clone_task = arc_task.clone();
            let clone_arc_barrier = arc_barrier.clone();
            let handler = thread::spawn(move || {
                clone_arc_barrier.wait();

                clone_task.begin_poll()
            });
            handles.push(handler);
        }

        let mut results = Vec::new();
        for h in handles {
            let r = h.join().unwrap();
            results.push(r);
        }

        assert_eq!(*arc_task.state.lock().unwrap(), ScheduleState::BeingPolled);

        let number_of_times_true = results.iter().filter(|&&x| x).count();
        assert_eq!(number_of_times_true, 1);
    }

    #[test]
    fn test_finish_poll_being_polled_pending_transition() {
        let (task, _scheduler) = create_task(1);
        assert_eq!(*task.state.lock().unwrap(), ScheduleState::Waiting);
        task.notify();
        assert_eq!(*task.state.lock().unwrap(), ScheduleState::Queued);

        task.begin_poll();
        assert_eq!(*task.state.lock().unwrap(), ScheduleState::BeingPolled);

        let requeue = task.finish_poll(Poll::Pending);
        assert_eq!(*task.state.lock().unwrap(), ScheduleState::Waiting);

        assert!(!requeue)
    }

    #[test]
    fn test_concurrent_poll_future() {
        let poll_count = Arc::new(AtomicUsize::new(0));
        let entered_barrier = Arc::new(Barrier::new(2));
        let release_barrier = Arc::new(Barrier::new(2));
        let concurrent_poll_future = ConcurrentPollFuture {
            poll_count: poll_count.clone(),
            entered: entered_barrier.clone(),
            release: release_barrier.clone(),
            poll_result: Poll::Ready(()),
        };

        let id = Id(1);
        let scheduler = Arc::new(Scheduler::new());
        let weak_scheduler = Arc::downgrade(&scheduler);
        let task = Task::new(concurrent_poll_future, id, weak_scheduler);

        let arc_task = Arc::new(task);
        let test_waker = TestTaskWaker {
            task: Arc::downgrade(&arc_task),
        };
        let waker = Waker::from(Arc::new(test_waker));
        let waker_1 = waker.clone();

        assert!(arc_task.notify());
        let clone_arc_task = arc_task.clone();
        let handle1 = thread::spawn(move || {
            let mut cx = Context::from_waker(&waker_1);
            clone_arc_task.poll_future(&mut cx)
        });
        entered_barrier.wait();
        let mut cx = Context::from_waker(&waker);
        let result = arc_task.poll_future(&mut cx);

        release_barrier.wait();
        assert_eq!(result, TaskPollResult::Rejected);

        let result = handle1.join().unwrap();
        assert_eq!(result, TaskPollResult::Completed);

        assert_eq!(*arc_task.state.lock().unwrap(), ScheduleState::Completed);
        assert!(arc_task.future.lock().unwrap().is_none());

        assert_eq!(poll_count.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn test_cross_thread_wake_up() {
        let poll_count = Arc::new(AtomicUsize::new(0));
        let entered_barrier = Arc::new(Barrier::new(2));
        let release_barrier = Arc::new(Barrier::new(2));
        let concurrent_poll_future = ConcurrentPollFuture {
            poll_count: poll_count.clone(),
            entered: entered_barrier.clone(),
            release: release_barrier.clone(),
            poll_result: Poll::Pending,
        };

        let id = Id(1);
        let scheduler = Arc::new(Scheduler::new());
        let weak_scheduler = Arc::downgrade(&scheduler);
        let task = Task::new(concurrent_poll_future, id, weak_scheduler);

        let arc_task = Arc::new(task);
        let test_waker = TestTaskWaker {
            task: Arc::downgrade(&arc_task),
        };
        let waker = Waker::from(Arc::new(test_waker));
        let waker_1 = waker.clone();

        assert!(arc_task.notify());

        let clone_arc_task = arc_task.clone();
        let handle1 = thread::spawn(move || {
            let mut cx = Context::from_waker(&waker_1);
            clone_arc_task.poll_future(&mut cx)
        });
        entered_barrier.wait();

        waker.wake_by_ref();

        let mut cx = Context::from_waker(&waker);
        let arc_result = arc_task.poll_future(&mut cx);

        release_barrier.wait();

        let result = handle1.join().unwrap();
        assert_eq!(arc_result, TaskPollResult::Rejected);
        assert_eq!(result, TaskPollResult::Requeue);

        assert_eq!(*arc_task.state.lock().unwrap(), ScheduleState::Queued);
        assert!(arc_task.future.lock().unwrap().is_some());

        assert_eq!(poll_count.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn test_finish_poll_being_polled_ready_transition() {
        let (task, _scheduler) = create_task(1);
        assert_eq!(*task.state.lock().unwrap(), ScheduleState::Waiting);

        task.notify();
        assert_eq!(*task.state.lock().unwrap(), ScheduleState::Queued);

        task.begin_poll();
        assert_eq!(*task.state.lock().unwrap(), ScheduleState::BeingPolled);

        let requeue = task.finish_poll(Poll::Ready(()));
        assert_eq!(*task.state.lock().unwrap(), ScheduleState::Completed);

        assert!(!requeue)
    }

    #[test]
    fn test_finish_poll_notify_pending_transition() {
        let (task, _scheduler) = create_task(1);
        assert_eq!(*task.state.lock().unwrap(), ScheduleState::Waiting);

        task.notify();
        assert_eq!(*task.state.lock().unwrap(), ScheduleState::Queued);

        task.begin_poll();
        assert_eq!(*task.state.lock().unwrap(), ScheduleState::BeingPolled);

        task.notify();
        assert_eq!(*task.state.lock().unwrap(), ScheduleState::Notified);

        let requeue = task.finish_poll(Poll::Pending);
        assert_eq!(*task.state.lock().unwrap(), ScheduleState::Queued);

        assert!(requeue)
    }

    #[test]
    fn test_finish_poll_notify_ready_transition() {
        let (task, _scheduler) = create_task(1);
        assert_eq!(*task.state.lock().unwrap(), ScheduleState::Waiting);

        task.notify();
        assert_eq!(*task.state.lock().unwrap(), ScheduleState::Queued);

        task.begin_poll();
        assert_eq!(*task.state.lock().unwrap(), ScheduleState::BeingPolled);

        task.notify();
        assert_eq!(*task.state.lock().unwrap(), ScheduleState::Notified);

        let requeue = task.finish_poll(Poll::Ready(()));
        assert_eq!(*task.state.lock().unwrap(), ScheduleState::Completed);

        assert!(!requeue)
    }

    #[test]
    #[should_panic(expected = "Invalid transition state")]
    fn test_finish_poll_for_waiting_transition() {
        let (task, _scheduler) = create_task(1);
        assert_eq!(*task.state.lock().unwrap(), ScheduleState::Waiting);

        task.finish_poll(Poll::Pending);
    }

    #[test]
    #[should_panic(expected = "Invalid transition state")]
    fn test_finish_poll_for_queued_transition() {
        let (task, _scheduler) = create_task(1);
        assert_eq!(*task.state.lock().unwrap(), ScheduleState::Waiting);

        task.notify();
        assert_eq!(*task.state.lock().unwrap(), ScheduleState::Queued);

        task.finish_poll(Poll::Pending);
    }

    #[test]
    #[should_panic(expected = "Invalid transition state")]
    fn test_finish_poll_for_completed_transition() {
        let (task, _scheduler) = create_task(1);
        assert_eq!(*task.state.lock().unwrap(), ScheduleState::Waiting);

        task.notify();
        assert_eq!(*task.state.lock().unwrap(), ScheduleState::Queued);

        task.begin_poll();
        assert_eq!(*task.state.lock().unwrap(), ScheduleState::BeingPolled);

        task.notify();
        assert_eq!(*task.state.lock().unwrap(), ScheduleState::Notified);

        let requeue = task.finish_poll(Poll::Ready(()));
        assert_eq!(*task.state.lock().unwrap(), ScheduleState::Completed);

        assert!(!requeue);

        task.finish_poll(Poll::Pending);
    }

    #[test]
    fn test_concurrent_notify_and_finish_poll() {
        let (task, _scheduler) = create_task(1);
        assert!(task.notify());
        assert!(task.begin_poll());

        assert_eq!(*task.state.lock().unwrap(), ScheduleState::BeingPolled);

        let arc_task = Arc::new(task);
        let barrier = Arc::new(Barrier::new(2));
        let clone_task = arc_task.clone();
        let clone_barrier = barrier.clone();

        let clone_task_2 = arc_task.clone();
        let clone_barrier_2 = barrier.clone();
        let handle1 = thread::spawn(move || {
            clone_barrier.wait();
            clone_task.notify()
        });

        let handle2 = thread::spawn(move || {
            clone_barrier_2.wait();
            clone_task_2.finish_poll(Poll::Pending)
        });

        let r1 = handle1.join().unwrap();
        let r2 = handle2.join().unwrap();
        let results = [r1, r2];
        let c = results.iter().filter(|&&x| x).count();

        assert_eq!(c, 1);
        assert_eq!(*arc_task.state.lock().unwrap(), ScheduleState::Queued)
    }

    #[test]
    fn test_concurrent_notify_and_finish_poll_ready() {
        let (task, _scheduler) = create_task(1);
        assert!(task.notify());
        assert!(task.begin_poll());

        assert_eq!(*task.state.lock().unwrap(), ScheduleState::BeingPolled);

        let arc_task = Arc::new(task);
        let barrier = Arc::new(Barrier::new(2));
        let clone_task = arc_task.clone();
        let clone_barrier = barrier.clone();

        let clone_task_2 = arc_task.clone();
        let clone_barrier_2 = barrier.clone();
        let handle1 = thread::spawn(move || {
            clone_barrier.wait();
            clone_task.notify()
        });

        let handle2 = thread::spawn(move || {
            clone_barrier_2.wait();
            clone_task_2.finish_poll(Poll::Ready(()))
        });

        let r1 = handle1.join().unwrap();
        let r2 = handle2.join().unwrap();
        let results = [r1, r2];
        let c = results.iter().filter(|&&x| x).count();

        assert_eq!(c, 0);
        assert_eq!(*arc_task.state.lock().unwrap(), ScheduleState::Completed)
    }
}
