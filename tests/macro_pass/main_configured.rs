#[moxie_runtime::main(worker_threads=2)]
async fn main(){
    let future = async{42}.await;
    assert_eq!(future,42)
}