#[moxie_runtime::main(worker_threads = 2)]
async fn main() {
    let x = async { 42 }.await;
    println!("{x}")
}
