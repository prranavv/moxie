use moxie::runtime::runtime::Runtime;

fn main(){
    Runtime::new(4).block_on(foo());
}


async fn foo(){
    println!("32")
}