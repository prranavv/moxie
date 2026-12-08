#[moxie::main]
async fn main(){
    let future = async{42}.await;
    assert_eq!(future,42)
}