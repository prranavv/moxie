use moxie_runtime::Runtime;
use std::rc::Rc;

fn main(){
    let rt = Runtime::new(4);
    let i = Rc::new(1);
    rt.spawn(async move{
        i;
    });
}