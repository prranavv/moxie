use moxie::RuntimeBuildError;

fn accept(e: RuntimeBuildError){
    match e{
        RuntimeBuildError::InvalidWorkerCount=>{},
        RuntimeBuildError::ThreadCreationFailed(e)=>{},
    }
}

fn main(){
}