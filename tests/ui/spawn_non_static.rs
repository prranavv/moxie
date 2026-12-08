use moxie_runtime::Runtime;

fn main(){
    let rt = Runtime::new(4);
    let string = String::from("str");
    rt.spawn(async{
        println!("{}",string)
    });
}