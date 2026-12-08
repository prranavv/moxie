#[moxie_runtime::main]
async fn example<'a>(value: &'a str) -> &'a str{
    value
}

fn main(){
    let x = String::new();
    let s=example(&x);
    assert_eq!(s,"");
    assert!(std::ptr::eq(s, x.as_str()));
}