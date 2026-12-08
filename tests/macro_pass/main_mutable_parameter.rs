#[moxie_runtime::main]
async fn example(mut value: String) -> String{
    value.push_str(" World");
    value
}

fn main(){
    let x = example(String::from("Hello"));
    assert_eq!(x,String::from("Hello World"))
}