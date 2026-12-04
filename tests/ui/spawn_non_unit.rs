use moxie::Runtime;

fn main(){
    let rt = Runtime::new(4);
    rt.spawn(async{
        42
    });
}