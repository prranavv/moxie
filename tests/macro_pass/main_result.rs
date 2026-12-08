async fn helper(success: bool) -> Result<usize, &'static str>{
    if success{
        return Ok(42)
    }
    Err("Failed")
}

#[moxie_runtime::main]
async fn example(success: bool) -> Result<usize, &'static str>{
    let value=helper(success).await?;
    Ok(value)
}

fn main(){
    assert_eq!(example(true), Ok(42));
    assert_eq!(example(false), Err("Failed"));
}