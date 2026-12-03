use moxie::{Runtime, RuntimeBuildError, RuntimeBuilder};

#[test]
fn test_public_runtime_construction(){
    let rt = Runtime::new(4);
    let result=rt.block_on(async{
        42
    });

    assert_eq!(result,42);
    rt.shutdown().unwrap();
}

#[test]
fn test_public_runtime_builder(){
    let rt = RuntimeBuilder::new().worker_threads(4).build().unwrap();
    let result=rt.block_on(async{
        42
    });

    assert_eq!(result,42);
    rt.shutdown().unwrap();
}

#[test]
fn test_public_fallible_construction(){
    let rt = Runtime::try_new(4).unwrap();
    let result=rt.block_on(async{
        42
    });

    assert_eq!(result,42);
    rt.shutdown().unwrap();
}

#[test]
fn test_public_invalid_worker_count(){
    let rt = Runtime::try_new(0);
    assert!(matches!(rt,Err(RuntimeBuildError::InvalidWorkerCount)));

    let rt = RuntimeBuilder::new().worker_threads(0).build();
    assert!(matches!(rt,Err(RuntimeBuildError::InvalidWorkerCount)));
}

#[test]
#[should_panic(expected = "Worker count can't be zero")]
fn test_public_constructor_panic(){
    let _rt = Runtime::new(0);
}