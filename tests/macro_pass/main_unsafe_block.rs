#[moxie_runtime::main]
async fn main(){
    let x=42;
    let y =&raw const x;
    let val = unsafe{*y};
    assert_eq!(val,x);
}