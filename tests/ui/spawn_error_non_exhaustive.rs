use moxie_runtime::SpawnError;

fn accept(e: SpawnError){
    match e{
        SpawnError::IdExhausted=>{},
        SpawnError::RuntimeNotRunning=>{},
        SpawnError::NoRuntimeContext=>{},
    }
}

fn main(){
}