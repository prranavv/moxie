use syn::{ItemFn, Safety, spanned::Spanned};

pub(crate) fn validate_test_signature(
    function: &ItemFn,
) -> syn::Result<()> {
    if !function.sig.inputs.is_empty(){
        return Err(syn::Error::new(function.sig.inputs.span(), "Test functions must not accept arguments"))
    }

    if !function.sig.generics.params.is_empty(){
        return Err(syn::Error::new(function.sig.generics.params.span(), "Test functions must not have generic parameters"))
    }
    Ok(())
}

pub(crate) fn validate_common_signature(
    function: &ItemFn,
) -> syn::Result<()> {
    if function.sig.asyncness.is_none() {
        return Err(syn::Error::new(
            function.sig.ident.span(),
            "Function must be async",
        ));
    }

    if let Some(token)=function.sig.constness{
        return Err(syn::Error::new(
            token.span(),
            "Function must not be const",
        ));
    }

    if let Safety::Unsafe(token)=&function.sig.safety{
        return Err(syn::Error::new(token.span(), "Function must not be unsafe"))
    }

    if let Some(token)=&function.sig.abi{
        return Err(syn::Error::new(token.extern_token.span(), "Function must not declare an explicit ABI"))
    }

    if let Some(token) = &function.sig.variadic{
        return Err(syn::Error::new(token.dots.span(), "Function must not accept variadic arguments"))
    }
    Ok(())
}

#[cfg(test)]
mod tests{
    use syn::{ItemFn, parse_quote};
    use crate::validate::{validate_common_signature, validate_test_signature};


    #[test]
    fn test_valid_test_signature(){
        let function: ItemFn = parse_quote!{
            async fn test_example(){}
        };

        validate_test_signature(&function).unwrap();
    }

    #[test]
    fn test_signature_with_arguments(){
        let function: ItemFn = parse_quote! {
            async fn test_example(value: usize) {}
        };

        let msg=validate_test_signature(&function).unwrap_err();
        assert_eq!(msg.to_string(),"Test functions must not accept arguments");
    }

    #[test]
    fn test_signature_with_generic_type(){
        let function: ItemFn = parse_quote! {
            async fn test_example<T>() {}
        };

        let msg=validate_test_signature(&function).unwrap_err();
        assert_eq!(msg.to_string(),"Test functions must not have generic parameters");
    }

    #[test]
    fn test_signature_with_lifetime(){
        let function: ItemFn = parse_quote! {
            async fn test_example<'a>() {}
        };

        let msg=validate_test_signature(&function).unwrap_err();
        assert_eq!(msg.to_string(),"Test functions must not have generic parameters");
    }

    #[test]
    fn test_signature_with_const_generic(){
        let function: ItemFn = parse_quote! {
            async fn test_example<const N: usize>() {}
        };

        let msg=validate_test_signature(&function).unwrap_err();
        assert_eq!(msg.to_string(),"Test functions must not have generic parameters");
    }

    #[test]
    fn test_signature_with_result(){
        let function: ItemFn = parse_quote! {
            async fn test_example() -> Result<(), &'static str> {
                Ok(())
            }
        };

        validate_test_signature(&function).unwrap();
    }

    #[test]
    fn test_valid_common_signature(){
        let function: ItemFn = parse_quote!{
            async fn test_example(){}
        };

        validate_common_signature(&function).unwrap();
    }

    #[test]
    fn test_common_signature_sync_function(){
        let function: ItemFn = parse_quote!{
            fn test_example(){}
        };

        let e=validate_common_signature(&function).unwrap_err();
        assert_eq!(e.to_string(),"Function must be async");
    }

    #[test]
    fn test_common_signature_const_function(){
        let function: ItemFn = parse_quote!{
            const async fn test_example(){}
        };

        let e=validate_common_signature(&function).unwrap_err();
        assert_eq!(e.to_string(),"Function must not be const");
    }

    #[test]
    fn test_common_signature_unsafe_function(){
        let function: ItemFn = parse_quote!{
            async unsafe fn test_example(){}
        };

        let e=validate_common_signature(&function).unwrap_err();
        assert_eq!(e.to_string(),"Function must not be unsafe");
    }

    #[test]
    fn test_common_signature_unsafe_block(){
        let function: ItemFn = parse_quote!{
            async fn test_example() {
                unsafe {
                    let ptr = std::ptr::null::<u8>();
                    let _ = ptr.read();
                }
            }
        };
        validate_common_signature(&function).unwrap();
    }

    #[test]
    fn test_common_signature_explicit_abi(){
        let function: ItemFn = parse_quote!{
            async extern "C" fn test_example() {}
        };

        let e=validate_common_signature(&function).unwrap_err();
        assert_eq!(e.to_string(),"Function must not declare an explicit ABI");
    }

    #[test]
    fn test_common_signature_variadic(){
        let function: ItemFn = parse_quote!{
            async fn test_example(count: i32, ...) {}
        };

        let e=validate_common_signature(&function).unwrap_err();
        assert_eq!(e.to_string(),"Function must not accept variadic arguments");
    }

    #[test]
    fn test_common_signature_with_parameters(){
        let function: ItemFn = parse_quote!{
            async fn test_example(x: usize, y: String) {}
        };

        validate_common_signature(&function).unwrap();
    }

    #[test]
    fn test_common_signature_generic_function(){
        let function: ItemFn = parse_quote!{
            async fn test_example<T: Clone>(value: T) -> T {
                value.clone()
            }
        };

        validate_common_signature(&function).unwrap();
    }
}
