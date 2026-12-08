#[my_runtime::main]
async fn main() {
    println!("Hello, world!");
}

#[cfg(test)]
mod tests {
    #[my_runtime::test(worker_threads=2)]
    async fn test_renamed_dependency_async(){
        let future = async{42}.await;
        assert_eq!(future,42)
    }
}
