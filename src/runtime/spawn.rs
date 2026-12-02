use std::sync::Arc;

use crate::{runtime::{context::current_handle, error::SpawnError, task_id::TaskIdGenerator}, scheduler::{error::RegisterTaskError, scheduler::Scheduler}, task::task::Task};

pub(crate) fn spawn_task<F>(
    scheduler: &Arc<Scheduler>,
    task_id_generator: &TaskIdGenerator,
    future: F
)->Result<(),SpawnError>
where F: Future<Output = ()> + Send + 'static
{
    let id =task_id_generator.allocate().ok_or(SpawnError::IdExhausted)?;
    
    let weak_scheduler = Arc::downgrade(scheduler);
    
    let task = Arc::new(Task::new(future, id, weak_scheduler));
    
    let register = scheduler.register_task(task.clone());
    match register {
        Ok(()) => {}
        Err(RegisterTaskError::DuplicateTaskId) => {
            panic!("Runtime invariant violated: duplicate task ID");
        }
        Err(RegisterTaskError::SchedulerNotRunning) => {
            return Err(SpawnError::RuntimeNotRunning)
        }
    }

    assert!(
        task.request_schedule(),
        "Runtime invariant violated: initial task scheduling failed"
    );
    Ok(())
}

pub fn spawn<F>(future: F) -> Result<(), SpawnError>
where
    F: Future<Output = ()> + Send + 'static
{
    let handle = current_handle().ok_or(SpawnError::NoRuntimeContext)?;
    handle.spawn(future)
}

#[cfg(test)]
mod tests{
    use std::{sync::{Arc, atomic::{AtomicUsize, Ordering}, mpsc}, time::Duration};

use crate::{SpawnError, runtime::{context::{current_handle, enter}, runtime::Runtime}, spawn};


    #[test]
    fn test_global_spawn_without_runtime_context(){
        assert!(current_handle().is_none());

        let counter = Arc::new(AtomicUsize::new(0));
        let clone = counter.clone();
        let result=spawn(async move{
            clone.fetch_add(1, Ordering::Relaxed);
        });
        assert_eq!(result,Err(SpawnError::NoRuntimeContext));
        assert_eq!(counter.load(Ordering::Relaxed),0)
    }

    #[test]
    fn test_global_spawn_inside_worker(){
        let rt = Runtime::new(4);
        let counter = Arc::new(AtomicUsize::new(0));
        let clone = counter.clone();

        let (tx,rx) = mpsc::channel();

        rt.spawn(async move{
            let result=spawn(async move{
                clone.fetch_add(1, Ordering::Relaxed);
            });
            tx.send(result).unwrap();
        }).unwrap();

        let result =rx.recv_timeout(Duration::from_secs(5)).unwrap();
        assert_eq!(result, Ok(()));

        rt.shutdown().unwrap();

        assert_eq!(counter.load(Ordering::Relaxed),1);
    }

    #[test]
    fn test_global_spawn_multiple_tasks(){
        let rt = Runtime::new(4);
        let counter = Arc::new(AtomicUsize::new(0));
        let clone = counter.clone();

        let (tx,rx) = mpsc::channel();
        rt.spawn(async move{
            let mut results =vec![];
            for _ in 0..100{
                let clone=clone.clone();
                let result=spawn(async move{
                    clone.fetch_add(1, Ordering::Relaxed);
                });
                results.push(result);
            }
            tx.send(results).unwrap();
        }).unwrap();

        let results =rx.recv_timeout(Duration::from_secs(5)).unwrap();
        let r=results.iter().filter(|&x|x.is_ok()).count();
        assert_eq!(r,100);
        rt.shutdown().unwrap();

        assert_eq!(counter.load(Ordering::Relaxed),100);
    }

    #[test]
    fn test_global_spawn_nested_runtime_contexts(){
        let rt_a = Runtime::new(4);
        let rt_b = Runtime::new(4);
    
        let (tx,rx) = mpsc::channel();
        let _guard =  enter(rt_a.handle());
        spawn(async move{
            tx.send(current_handle()).unwrap();
        }).unwrap();

        let (tx2,rx2) = mpsc::channel();
        let _guard_b = enter(rt_b.handle());
        spawn(async move{
            tx2.send(current_handle()).unwrap();
        }).unwrap();

        drop(_guard_b);

        let (tx3,rx3) = mpsc::channel();
        spawn(async move{
            tx3.send(current_handle()).unwrap();
        }).unwrap();

        drop(_guard);

        let result=spawn(async{

        });
        assert_eq!(result,Err(SpawnError::NoRuntimeContext));

        let h1 = rx.recv_timeout(Duration::from_secs(5))
            .unwrap().unwrap();

        let h2 = rx2.recv_timeout(Duration::from_secs(5))
            .unwrap().unwrap();

        let h3 = rx3.recv_timeout(Duration::from_secs(5))
            .unwrap().unwrap();

        assert!(h1.same_runtime(&rt_a.handle()));
        assert!(h2.same_runtime(&rt_b.handle()));
        assert!(h3.same_runtime(&rt_a.handle()));
        
        rt_a.shutdown().unwrap();
        rt_b.shutdown().unwrap();
    }

    #[test]
    fn test_global_spawn_independent_runtimes(){
        let rt_a = Runtime::new(4);
        let rt_b = Runtime::new(4);

        let (tx,rx) = mpsc::channel();
        let (tx2,rx2) = mpsc::channel();
        rt_a.spawn(async move{
            spawn(async move{
                tx.send(current_handle()).unwrap()
            }).unwrap();
        }).unwrap();

        rt_b.spawn(async move{
            spawn(async move{
                tx2.send(current_handle()).unwrap()
            }).unwrap();
        }).unwrap();

        let h1 = rx.recv_timeout(Duration::from_secs(5))
            .unwrap().unwrap();

        let h2 = rx2.recv_timeout(Duration::from_secs(5))
            .unwrap().unwrap();
    
        assert!(h1.same_runtime(&rt_a.handle()));
        assert!(h2.same_runtime(&rt_b.handle()));

        rt_a.shutdown().unwrap();
        rt_b.shutdown().unwrap();
    }

    #[test]
    fn test_global_spawn_stale_runtime_context(){
        let rt_a = Runtime::new(4);
        let _guard = enter(rt_a.handle());

        let counter = Arc::new(AtomicUsize::new(0));
        let clone = counter.clone();
        rt_a.shutdown().unwrap();

        assert!(current_handle().is_some());

        let r=spawn(async move {
            clone.fetch_add(1, Ordering::Relaxed);
        });

        assert_eq!(r,Err(SpawnError::RuntimeNotRunning));
        assert_eq!(counter.load(Ordering::Relaxed),0);

        drop(_guard);
        assert!(current_handle().is_none());
    }
}