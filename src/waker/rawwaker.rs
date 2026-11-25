use std::{sync::Arc, task::{RawWaker, RawWakerVTable}};

use crate::waker::waker::ThreadWaker;

pub(crate) static VTABLE: RawWakerVTable= RawWakerVTable::new(clone_waker, wake_waker, wake_by_ref_waker, drop_waker);

unsafe fn clone_waker(data: *const ())->RawWaker{
    let ptr = data.cast::<ThreadWaker>();
    
    unsafe {
        Arc::increment_strong_count(ptr);
    }
    RawWaker::new(data, &VTABLE)
}

unsafe fn wake_waker(data: *const ()){
    let ptr =data.cast::<ThreadWaker>();
    let tw = unsafe{&*ptr};
    tw.0.unpark();
    unsafe{ Arc::decrement_strong_count(ptr) };
    // OR
    // let tw =unsafe { Arc::from_raw(ptr)};
    // tw.0.unpark(); 

}

unsafe fn wake_by_ref_waker(data: *const ()){
    let ptr = data.cast::<ThreadWaker>();
    let tw=unsafe{&*ptr};
    tw.0.unpark();
}

unsafe fn drop_waker(data: *const ()){
    let ptr = data.cast::<ThreadWaker>();

    unsafe{
        Arc::decrement_strong_count(ptr);
    }
}

#[cfg(test)]
mod tests{
    use super::*;
    use std::sync::{Arc,Weak};
    use std::task::{RawWaker,Waker};
    use std::thread::spawn;

    fn create_test_waker()->(Waker,Weak<ThreadWaker>){
        let arc = Arc::new(ThreadWaker::new());

        let weak = Arc::downgrade(&arc);

        let data = Arc::into_raw(arc).cast::<()>();

        let raw = RawWaker::new(data, &VTABLE);
        let waker = unsafe{
            Waker::from_raw(raw)
        };

        (waker,weak)
    }

    #[test]
    fn test_clone_and_drop(){
        let (waker,weak) =create_test_waker();
        assert_eq!(weak.strong_count(),1);

        let cloned = waker.clone();

        assert_eq!(weak.strong_count(),2);
        drop(cloned);

        assert_eq!(weak.strong_count(),1);
        drop(waker);

        assert_eq!(weak.strong_count(),0);
    }

    #[test]
    fn test_wake_consumes_reference(){
        let (waker,weak) =create_test_waker();
        assert_eq!(weak.strong_count(),1);

        let cloned = waker.clone();
        assert_eq!(weak.strong_count(),2);

        waker.wake();
        assert_eq!(weak.strong_count(),1);

        drop(cloned);
        assert_eq!(weak.strong_count(),0)
    }

    #[test]
    fn test_wake_by_ref(){
        let (waker,weak) =create_test_waker();
        assert_eq!(weak.strong_count(),1);

        waker.wake_by_ref();
        assert_eq!(weak.strong_count(),1);

        drop(waker);
        assert_eq!(weak.strong_count(),0)
    }

    #[test]
    fn test_multiple_clones(){
        let (waker,weak) =create_test_waker();
        assert_eq!(weak.strong_count(),1);

        let cloned = waker.clone();
        let cloned_2 = waker.clone();

        assert_eq!(weak.strong_count(),3);

        drop(cloned);

        assert_eq!(weak.strong_count(),2);

        drop(cloned_2);

        assert_eq!(weak.strong_count(),1);
        drop(waker);

        assert_eq!(weak.strong_count(),0)
    }

    #[test]
    fn test_clone_survives_original_wake(){
        let (waker,weak) =create_test_waker();
        assert_eq!(weak.strong_count(),1);

        let cloned = waker.clone();
        assert_eq!(weak.strong_count(),2);

        drop(waker);

        assert_eq!(weak.strong_count(),1);

        let c2 = cloned.clone();
        assert_eq!(weak.strong_count(),2);
        drop(c2);
        drop(cloned);

        assert_eq!(weak.strong_count(),0);
    }

    #[test]
    fn test_concurrent_clonning_and_dropping(){
        let (waker,weak) =create_test_waker();
        assert_eq!(weak.strong_count(),1);

        let mut handles = Vec::new();
        for _ in 0..8{
            let cloned =waker.clone();
            let handle = spawn(move||{
                for _ in 0..1000{
                    let another = cloned.clone();
                    drop(another);
                }
                drop(cloned);
            });
            handles.push(handle);
        }

        for h in handles{
            h.join().unwrap()
        }

        assert_eq!(weak.strong_count(),1);
        drop(waker);

        assert_eq!(weak.strong_count(),0)
    }

    #[test]
    fn test_allocation_destroyed(){
        let (waker,weak) =create_test_waker();
        assert_eq!(weak.strong_count(),1);

        // assert!(weak.upqgrade().is_some());
        drop(waker);

        assert!(weak.upgrade().is_none())

    }
}