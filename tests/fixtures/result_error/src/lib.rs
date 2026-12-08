pub fn add(left: u64, right: u64) -> u64 {
    left + right
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn helper()->Result<(), &'static str>{
        Err("Failed")
    }

    #[my_runtime::test]
    async fn test_async_macro_result_error() -> Result<(), &'static str> {
        helper().await?;
        Ok(())
    }
}
