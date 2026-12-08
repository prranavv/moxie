#[moxie::main]
async fn example(rt: usize, result: usize) -> usize{
    rt+result
}

fn main(){
    assert_eq!(example(20, 22), 42);
}