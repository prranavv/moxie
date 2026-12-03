use std::sync::atomic::{AtomicU64, Ordering};

use crate::task::id::Id;

/// Allocates monotonically increasing task IDs within a single runtime.
///
/// A runtime and its handles share this generator. Zero is the initial
/// sentinel; successful allocations range from 1 through u64::MAX.
/// IDs are never recycled by production code, including when task registration
/// later fails. IDs from different runtime instances need not be distinct.
pub(crate) struct TaskIdGenerator{
    last_id: AtomicU64
}

impl TaskIdGenerator {
    /// Initializes a fresh generator with no IDs allocated.
    pub(crate) fn new()->Self{
        let n = AtomicU64::new(0);
        Self { last_id: n }
    }

    /// Atomically reserves the next ID or returns None when exhausted.
    ///
    /// The successful read-modify-write is the allocation's linearization
    /// point. Concurrent calls cannot reserve the same value. Completion
    /// order of callers need not match their numerical ID order.
    ///
    /// Relaxed ordering is sufficient because only the atomic counter's
    /// modification order is needed for uniqueness. Publishing tasks and
    /// synchronizing their state are separate scheduler responsibilities.
    /// Exhaustion is permanent in production: checked_add prevents wrapping.
    pub(crate) fn allocate(&self)->Option<Id>{
        let previous = &self.last_id;
        // The update closure may be retried under contention, so it must
        // have no side effects beyond computing the proposed next value.
        let x=previous.try_update(
            Ordering::Relaxed, 
            Ordering::Relaxed,
             |x|{ x.checked_add(1) });
        match x{
            // try_update returns the previous value on success. The checked
            // increment already succeeded, so adding one here cannot overflow.
            Ok(x)=>Some(Id(x+1)),
            Err(_)=>None
        }
    }
    /// Test-only counter override for exercising the exhaustion boundary.
    /// Must not be used to reset IDs while other allocations or registered
    /// tasks rely on uniqueness. Production code never rewinds this counter.
    #[cfg(test)]
    pub(crate) fn set_last_id(&self, id: u64){
        self.last_id.store(id, Ordering::Relaxed);
    }
}

#[cfg(test)]
mod tests{
    use std::{collections::HashSet, sync::{Arc, Barrier, atomic::Ordering}, thread};

use crate::{runtime::task_id::TaskIdGenerator, task::id::Id};

    #[test]
    fn test_task_id_generator_initial_state(){
        let task_id_generator = TaskIdGenerator::new();
        let last_id = task_id_generator.last_id.load(Ordering::Relaxed);
        assert_eq!(last_id,0)
    }

    #[test]
    fn test_task_id_generator_sequential_allocation(){
        let task_id_generator = TaskIdGenerator::new();
        for i in 0..100{
            let prev =  task_id_generator.allocate();
            assert_eq!(prev,Some(Id(i+1)));
        }
        assert_eq!(task_id_generator.last_id.load(Ordering::Relaxed),100);
    }

    #[test]
    fn test_task_id_generator_overflow(){
        let task_id_generator = TaskIdGenerator::new();
        task_id_generator.last_id.store(u64::MAX-2, Ordering::Relaxed);

        assert_eq!(
            task_id_generator.allocate(),
            Some(Id(u64::MAX - 1))
        );

        assert_eq!(
            task_id_generator.allocate(),
            Some(Id(u64::MAX))
        );

        let n1=task_id_generator.allocate();
        let n2=task_id_generator.allocate();

        assert!(n1.is_none());
        assert!(n2.is_none());

        assert_eq!(task_id_generator.last_id.load(Ordering::Relaxed),u64::MAX);
    }

    #[test]
    fn test_task_id_generator_concurrent_allocation(){
        let task_id_generator = Arc::new(TaskIdGenerator::new());
        let barrier = Arc::new(Barrier::new(8));

        let mut handles = Vec::new();
        for _ in 0..8{
            let cloned_id_generator = task_id_generator.clone();
            let cloned_barrier =  barrier.clone();
            let handle = thread::spawn(move ||{
                cloned_barrier.wait();
                let mut results=vec![];
                for _ in 0..100{
                    let x=cloned_id_generator.allocate();
                    results.push(x);
                }
                results
            });
            handles.push(handle);
        }

        let mut hashset = HashSet::new();
        for h in handles{
            let results=h.join().unwrap();
            for r in results{
                hashset.insert(r.unwrap());
            }
        }

        for i in 1..801{
            assert!(hashset.contains(&Id(i)))
        }

        assert_eq!(hashset.len(), 800);

        assert_eq!(
            task_id_generator.last_id.load(Ordering::Relaxed),
            800
        );

        assert_eq!(Arc::strong_count(&task_id_generator), 1);
    }

    #[test]
    fn test_task_id_generator_concurrent_overflow(){
        let task_id_generator = Arc::new(TaskIdGenerator::new());
        task_id_generator.last_id.store(u64::MAX-4, Ordering::Relaxed);
        let barrier = Arc::new(Barrier::new(8));

        let mut handles = Vec::new();
        for _ in 0..8{
            let cloned_id_generator = task_id_generator.clone();
            let cloned_barrier =  barrier.clone();
            let handle = thread::spawn(move ||{
                cloned_barrier.wait();
                cloned_id_generator.allocate()
            });
            handles.push(handle);
        }

        let mut results =HashSet::new();
        let mut failed_allocations = 0;

        for h in handles {
            match h.join().unwrap() {
                Some(id) => {
                    assert!(results.insert(id), "Duplicate ID allocated");
                }
                None => {
                    failed_allocations += 1;
                }
            }
        }

        assert!(task_id_generator.allocate().is_none());

        assert_eq!(results.len(), 4);
        assert_eq!(failed_allocations, 4);

        assert_eq!(results.len(), 4);

        assert_eq!(
            task_id_generator.last_id.load(Ordering::Relaxed),
            u64::MAX
        );

        assert_eq!(Arc::strong_count(&task_id_generator), 1);

        for i in (u64::MAX - 3)..=u64::MAX {
            assert!(results.contains(&Id(i)));
        }
    }
}