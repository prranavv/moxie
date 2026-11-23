use moxie::runtime::runtime::Runtime;

fn main(){
    Runtime::new().block_on(foo());
}


async fn foo(){
    println!("32")
}