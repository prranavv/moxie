//! Raw-waker callbacks for the calling-thread execution path.
//!
//! # Ownership invariant
//!
//! Each live raw-waker instance owns one strong reference to an
//! `Arc<ThreadWaker>` allocation. Its data pointer is obtained from
//! `Arc::into_raw` and erased to `*const ()`, without changing its address.
//! Cloning acquires a new strong reference; consuming wake and drop release
//! exactly one; borrowed wake does not change the reference count.
//!
//! All callbacks must support concurrent use because a `Waker` is `Send`
//! and `Sync`. `Arc` manages the atomic reference counts, and `ThreadWaker`
//! uses a thread-safe notification flag and thread handle.

use std::{
    sync::Arc,
    task::{RawWaker, RawWakerVTable},
};

use crate::waker::waker::ThreadWaker;

/// Vtable paired exclusively with raw pointers to `Arc<ThreadWaker>` data.
///
/// The pointer provenance, lifetime and ownership rules must be preserved
/// by every callback and by every constructor that uses this vtable.
pub(super) static VTABLE: RawWakerVTable =
    RawWakerVTable::new(clone_waker, wake_waker, wake_by_ref_waker, drop_waker);

/// Creates a raw waker with an additional owned strong reference.
///
/// # Safety
///
/// `data` must originate from `Arc::into_raw` for a `ThreadWaker` allocated
/// by `Arc::new`. The input waker's strong reference must remain live for
/// the duration of this call.
unsafe fn clone_waker(data: *const ()) -> RawWaker {
    let ptr = data.cast::<ThreadWaker>();

    unsafe {
        // SAFETY: The input waker keeps the allocation alive. Incrementing
        // the count reserves one independent reference for the returned waker.
        Arc::increment_strong_count(ptr);
    }
    RawWaker::new(data, &VTABLE)
}

/// Notifies the target thread and consumes the input waker's strong reference.
///
/// # Safety
///
/// `data` must point to a live `Arc<ThreadWaker>` allocation as described
/// by the vtable invariant. The caller transfers exactly one owned strong
/// reference to this callback and must not release it a second time.
unsafe fn wake_waker(data: *const ()) {
    let ptr = data.cast::<ThreadWaker>();
    // SAFETY: The transferred strong reference keeps the correctly typed
    // allocation alive throughout the shared borrow and notification.
    let tw = unsafe { &*ptr };
    tw.notify();
    // SAFETY: The shared borrow is no longer used. Release the one strong
    // reference transferred by consuming wake; the pointer is not used again.
    unsafe { Arc::decrement_strong_count(ptr) };
}

/// Notifies the target thread without consuming the input waker.
///
/// # Safety
///
/// `data` must be a valid pointer under the vtable invariant. The input
/// waker's owned strong reference must remain live throughout this call.
unsafe fn wake_by_ref_waker(data: *const ()) {
    let ptr = data.cast::<ThreadWaker>();
    // SAFETY: The borrowed waker retains its strong reference during this
    // call. ThreadWaker supports shared, concurrent notification.
    let tw = unsafe { &*ptr };
    tw.notify();
}

/// Releases the input waker's owned strong reference without notifying.
///
/// # Safety
///
/// `data` must be a valid pointer under the vtable invariant. Exactly one
/// strong reference is transferred to this callback and must be released
/// only once.
unsafe fn drop_waker(data: *const ()) {
    let ptr = data.cast::<ThreadWaker>();

    unsafe {
        // SAFETY: Drop consumes the waker's one owned strong reference.
        // The pointer is not dereferenced or otherwise used afterward.
        Arc::decrement_strong_count(ptr);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Weak};
    use std::task::{RawWaker, Waker};
    use std::thread::spawn;

    fn create_test_waker() -> (Waker, Weak<ThreadWaker>) {
        let arc = Arc::new(ThreadWaker::new());

        let weak = Arc::downgrade(&arc);

        let data = Arc::into_raw(arc).cast::<()>();

        let raw = RawWaker::new(data, &VTABLE);
        let waker = unsafe {
            // SAFETY: Arc::into_raw supplies one owned reference, and VTABLE
            // provides the matching thread-safe reference-counting callbacks.
            Waker::from_raw(raw)
        };

        (waker, weak)
    }

    #[test]
    fn test_clone_and_drop() {
        let (waker, weak) = create_test_waker();
        assert_eq!(weak.strong_count(), 1);

        let cloned = waker.clone();

        assert_eq!(weak.strong_count(), 2);
        drop(cloned);

        assert_eq!(weak.strong_count(), 1);
        drop(waker);

        assert_eq!(weak.strong_count(), 0);
    }

    #[test]
    fn test_wake_consumes_reference() {
        let (waker, weak) = create_test_waker();
        assert_eq!(weak.strong_count(), 1);

        let cloned = waker.clone();
        assert_eq!(weak.strong_count(), 2);

        waker.wake();
        assert_eq!(weak.strong_count(), 1);

        drop(cloned);
        assert_eq!(weak.strong_count(), 0)
    }

    #[test]
    fn test_wake_by_ref() {
        let (waker, weak) = create_test_waker();
        assert_eq!(weak.strong_count(), 1);

        waker.wake_by_ref();
        assert_eq!(weak.strong_count(), 1);

        drop(waker);
        assert_eq!(weak.strong_count(), 0)
    }

    #[test]
    fn test_multiple_clones() {
        let (waker, weak) = create_test_waker();
        assert_eq!(weak.strong_count(), 1);

        let cloned = waker.clone();
        let cloned_2 = waker.clone();

        assert_eq!(weak.strong_count(), 3);

        drop(cloned);

        assert_eq!(weak.strong_count(), 2);

        drop(cloned_2);

        assert_eq!(weak.strong_count(), 1);
        drop(waker);

        assert_eq!(weak.strong_count(), 0)
    }

    #[test]
    fn test_clone_survives_original_wake() {
        let (waker, weak) = create_test_waker();
        assert_eq!(weak.strong_count(), 1);

        let cloned = waker.clone();
        assert_eq!(weak.strong_count(), 2);

        drop(waker);

        assert_eq!(weak.strong_count(), 1);

        let c2 = cloned.clone();
        assert_eq!(weak.strong_count(), 2);
        drop(c2);
        drop(cloned);

        assert_eq!(weak.strong_count(), 0);
    }

    #[test]
    fn test_concurrent_clonning_and_dropping() {
        let (waker, weak) = create_test_waker();
        assert_eq!(weak.strong_count(), 1);

        let mut handles = Vec::new();
        for _ in 0..8 {
            let cloned = waker.clone();
            let handle = spawn(move || {
                for _ in 0..1000 {
                    let another = cloned.clone();
                    drop(another);
                }
                drop(cloned);
            });
            handles.push(handle);
        }

        for h in handles {
            h.join().unwrap()
        }

        assert_eq!(weak.strong_count(), 1);
        drop(waker);

        assert_eq!(weak.strong_count(), 0)
    }

    #[test]
    fn test_allocation_destroyed() {
        let (waker, weak) = create_test_waker();
        assert_eq!(weak.strong_count(), 1);

        // assert!(weak.upqgrade().is_some());
        drop(waker);

        assert!(weak.upgrade().is_none())
    }
}
