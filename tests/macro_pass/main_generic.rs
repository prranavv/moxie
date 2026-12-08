#[moxie_runtime::main(worker_threads=2)]
async fn example<T: Clone>(value: T) -> T{
    value.clone()
}

fn main(){
    assert_eq!(example(1),1);
    assert_eq!(example(String::from("a")),String::from("a"))
}