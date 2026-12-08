use syn::{FnArg, ItemFn, Pat, Safety, spanned::Spanned};

pub(crate) fn validate_test_signature(function: &ItemFn) -> syn::Result<()> {
    if !function.sig.inputs.is_empty() {
        return Err(syn::Error::new(
            function.sig.inputs.span(),
            "Test functions must not accept arguments",
        ));
    }

    if !function.sig.generics.params.is_empty() {
        return Err(syn::Error::new(
            function.sig.generics.params.span(),
            "Test functions must not have generic parameters",
        ));
    }
    Ok(())
}

pub(crate) fn validate_common_signature(function: &ItemFn) -> syn::Result<()> {
    if function.sig.asyncness.is_none() {
        return Err(syn::Error::new(
            function.sig.ident.span(),
            "Function must be async",
        ));
    }

    if let Some(token) = function.sig.constness {
        return Err(syn::Error::new(token.span(), "Function must not be const"));
    }

    if let Safety::Unsafe(token) = &function.sig.safety {
        return Err(syn::Error::new(token.span(), "Function must not be unsafe"));
    }

    if let Some(token) = &function.sig.abi {
        return Err(syn::Error::new(
            token.extern_token.span(),
            "Function must not declare an explicit ABI",
        ));
    }

    if let Some(token) = &function.sig.variadic {
        return Err(syn::Error::new(
            token.dots.span(),
            "Function must not accept variadic arguments",
        ));
    }
    Ok(())
}

pub(crate) fn validate_parameter_patterns(function: &ItemFn) -> syn::Result<()> {
    for input in &function.sig.inputs {
        match input {
            FnArg::Receiver(token) => {
                return Err(syn::Error::new(
                    token.span(),
                    "Unsupported parameter pattern: expected a named parameter",
                ));
            }
            FnArg::Typed(token) => {
                let pat = &token.pat;
                match pat.as_ref() {
                    Pat::Ident(ident) => {
                        if ident.by_ref.is_some() {
                            return Err(syn::Error::new(
                                ident.by_ref.span(),
                                "Unsupported parameter pattern: reference bindings are not supported",
                            ));
                        }
                        if let Some((at, _inner_pat)) = &ident.subpat {
                            return Err(syn::Error::new(
                                at.span(),
                                "Unsupported parameter pattern: @ bindings are not supported",
                            ));
                        }
                    }
                    _ => {
                        return Err(syn::Error::new(
                            pat.span(),
                            "Unsupported parameter pattern: expected a named parameter",
                        ));
                    }
                }
            }
        }
    }
    Ok(())
}

pub(crate) fn validate_test_attributes(function: &ItemFn) -> syn::Result<()> {
    for attr in &function.attrs {
        let path = attr.path();
        if path.is_ident("test") {
            return Err(syn::Error::new(
                path.span(),
                "The test attribute is automatically added by #[moxie_runtime::test]",
            ));
        }
        if path.segments.len() == 4 {
            let mut iter = path.segments.iter();
            let first = iter.next().unwrap();
            if (first.ident == "core" || first.ident == "std")
                && iter.next().unwrap().ident == "prelude"
                && iter.next().unwrap().ident == "v1"
                && iter.next().unwrap().ident == "test"
            {
                return Err(syn::Error::new(
                    path.span(),
                    "The test attribute is automatically added by #[moxie_runtime::test]",
                ));
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use crate::validate::{
        validate_common_signature, validate_parameter_patterns, validate_test_attributes,
        validate_test_signature,
    };
    use syn::{ItemFn, parse_quote};

    #[test]
    fn test_valid_test_signature() {
        let function: ItemFn = parse_quote! {
            async fn test_example(){}
        };

        validate_test_signature(&function).unwrap();
    }

    #[test]
    fn test_signature_with_arguments() {
        let function: ItemFn = parse_quote! {
            async fn test_example(value: usize) {}
        };

        let msg = validate_test_signature(&function).unwrap_err();
        assert_eq!(msg.to_string(), "Test functions must not accept arguments");
    }

    #[test]
    fn test_signature_with_generic_type() {
        let function: ItemFn = parse_quote! {
            async fn test_example<T>() {}
        };

        let msg = validate_test_signature(&function).unwrap_err();
        assert_eq!(
            msg.to_string(),
            "Test functions must not have generic parameters"
        );
    }

    #[test]
    fn test_signature_with_lifetime() {
        let function: ItemFn = parse_quote! {
            async fn test_example<'a>() {}
        };

        let msg = validate_test_signature(&function).unwrap_err();
        assert_eq!(
            msg.to_string(),
            "Test functions must not have generic parameters"
        );
    }

    #[test]
    fn test_signature_with_const_generic() {
        let function: ItemFn = parse_quote! {
            async fn test_example<const N: usize>() {}
        };

        let msg = validate_test_signature(&function).unwrap_err();
        assert_eq!(
            msg.to_string(),
            "Test functions must not have generic parameters"
        );
    }

    #[test]
    fn test_signature_with_result() {
        let function: ItemFn = parse_quote! {
            async fn test_example() -> Result<(), &'static str> {
                Ok(())
            }
        };

        validate_test_signature(&function).unwrap();
    }

    #[test]
    fn test_valid_common_signature() {
        let function: ItemFn = parse_quote! {
            async fn test_example(){}
        };

        validate_common_signature(&function).unwrap();
    }

    #[test]
    fn test_common_signature_sync_function() {
        let function: ItemFn = parse_quote! {
            fn test_example(){}
        };

        let e = validate_common_signature(&function).unwrap_err();
        assert_eq!(e.to_string(), "Function must be async");
    }

    #[test]
    fn test_common_signature_const_function() {
        let function: ItemFn = parse_quote! {
            const async fn test_example(){}
        };

        let e = validate_common_signature(&function).unwrap_err();
        assert_eq!(e.to_string(), "Function must not be const");
    }

    #[test]
    fn test_common_signature_unsafe_function() {
        let function: ItemFn = parse_quote! {
            async unsafe fn test_example(){}
        };

        let e = validate_common_signature(&function).unwrap_err();
        assert_eq!(e.to_string(), "Function must not be unsafe");
    }

    #[test]
    fn test_common_signature_unsafe_block() {
        let function: ItemFn = parse_quote! {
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
    fn test_common_signature_explicit_abi() {
        let function: ItemFn = parse_quote! {
            async extern "C" fn test_example() {}
        };

        let e = validate_common_signature(&function).unwrap_err();
        assert_eq!(e.to_string(), "Function must not declare an explicit ABI");
    }

    #[test]
    fn test_common_signature_variadic() {
        let function: ItemFn = parse_quote! {
            async fn test_example(count: i32, ...) {}
        };

        let e = validate_common_signature(&function).unwrap_err();
        assert_eq!(e.to_string(), "Function must not accept variadic arguments");
    }

    #[test]
    fn test_common_signature_with_parameters() {
        let function: ItemFn = parse_quote! {
            async fn test_example(x: usize, y: String) {}
        };

        validate_common_signature(&function).unwrap();
    }

    #[test]
    fn test_common_signature_generic_function() {
        let function: ItemFn = parse_quote! {
            async fn test_example<T: Clone>(value: T) -> T {
                value.clone()
            }
        };

        validate_common_signature(&function).unwrap();
    }

    #[test]
    fn test_parameter_patterns_empty() {
        let function: ItemFn = parse_quote! {
            async fn test_example() {}
        };

        validate_parameter_patterns(&function).unwrap();
    }

    #[test]
    fn test_parameter_patterns_named() {
        let function: ItemFn = parse_quote! {
            async fn test_example(x: usize) {}
        };

        validate_parameter_patterns(&function).unwrap();
    }

    #[test]
    fn test_parameter_patterns_mutable() {
        let function: ItemFn = parse_quote! {
            async fn test_example(mut x: usize) {}
        };

        validate_parameter_patterns(&function).unwrap();
    }

    #[test]
    fn test_parameter_patterns_reference_type() {
        let function: ItemFn = parse_quote! {
            async fn test_example(x: &String) {}
        };

        validate_parameter_patterns(&function).unwrap();
    }

    #[test]
    fn test_parameter_patterns_multiple_named() {
        let function: ItemFn = parse_quote! {
            async fn test_example(x: usize, mut y: String, z: &str) {}
        };

        validate_parameter_patterns(&function).unwrap();
    }

    #[test]
    fn test_parameter_patterns_wildcard() {
        let function: ItemFn = parse_quote! {
            async fn test_example(_: usize) {}
        };

        let e = validate_parameter_patterns(&function).unwrap_err();
        assert_eq!(
            e.to_string(),
            "Unsupported parameter pattern: expected a named parameter"
        );
    }

    #[test]
    fn test_parameter_patterns_tuple() {
        let function: ItemFn = parse_quote! {
            async fn test_example((x, y): (usize, usize)) {}
        };

        let e = validate_parameter_patterns(&function).unwrap_err();
        assert_eq!(
            e.to_string(),
            "Unsupported parameter pattern: expected a named parameter"
        );
    }

    #[test]
    fn test_parameter_patterns_struct() {
        let function: ItemFn = parse_quote! {
            async fn test_example(Point { x, y }: Point) {}
        };

        let e = validate_parameter_patterns(&function).unwrap_err();
        assert_eq!(
            e.to_string(),
            "Unsupported parameter pattern: expected a named parameter"
        );
    }

    #[test]
    fn test_parameter_patterns_reference() {
        let function: ItemFn = parse_quote! {
            async fn test_example(&x: &usize) {}
        };

        let e = validate_parameter_patterns(&function).unwrap_err();
        assert_eq!(
            e.to_string(),
            "Unsupported parameter pattern: expected a named parameter"
        );
    }

    #[test]
    fn test_parameter_patterns_ref_binding() {
        let function: ItemFn = parse_quote! {
            async fn test_example(ref x: String) {}
        };

        let e = validate_parameter_patterns(&function).unwrap_err();
        assert_eq!(
            e.to_string(),
            "Unsupported parameter pattern: reference bindings are not supported"
        );
    }

    #[test]
    fn test_parameter_patterns_ref_mut_binding() {
        let function: ItemFn = parse_quote! {
            async fn test_example(ref mut x: String) {}
        };

        let e = validate_parameter_patterns(&function).unwrap_err();
        assert_eq!(
            e.to_string(),
            "Unsupported parameter pattern: reference bindings are not supported"
        );
    }

    #[test]
    fn test_parameter_patterns_at_binding() {
        let function: ItemFn = parse_quote! {
            async fn test_example(x @ _: usize) {}
        };

        let e = validate_parameter_patterns(&function).unwrap_err();
        assert_eq!(
            e.to_string(),
            "Unsupported parameter pattern: @ bindings are not supported"
        );
    }

    #[test]
    fn test_parameter_patterns_receiver() {
        let function: ItemFn = parse_quote! {
            async fn test_example(&self) {}
        };

        let e = validate_parameter_patterns(&function).unwrap_err();
        assert_eq!(
            e.to_string(),
            "Unsupported parameter pattern: expected a named parameter"
        );
    }

    #[test]
    fn test_test_attributes_empty() {
        let function: ItemFn = parse_quote! {
            async fn test_example() {}
        };

        validate_test_attributes(&function).unwrap();
    }

    #[test]
    fn test_test_attributes_supported() {
        let function: ItemFn = parse_quote! {
            #[should_panic]
            #[ignore]
            async fn test_example() {}
        };

        validate_test_attributes(&function).unwrap();
    }

    #[test]
    fn test_test_attributes_duplicate() {
        let function: ItemFn = parse_quote! {
            #[test]
            async fn test_example() {}
        };

        let e = validate_test_attributes(&function).unwrap_err();
        assert_eq!(
            e.to_string(),
            "The test attribute is automatically added by #[moxie_runtime::test]"
        );
    }

    #[test]
    fn test_test_attributes_qualified_core() {
        let function: ItemFn = parse_quote! {
            #[core::prelude::v1::test]
            async fn test_example() {}
        };

        let e = validate_test_attributes(&function).unwrap_err();
        assert_eq!(
            e.to_string(),
            "The test attribute is automatically added by #[moxie_runtime::test]"
        );
    }

    #[test]
    fn test_test_attributes_absolute_core() {
        let function: ItemFn = parse_quote! {
            #[::core::prelude::v1::test]
            async fn test_example() {}
        };

        let e = validate_test_attributes(&function).unwrap_err();
        assert_eq!(
            e.to_string(),
            "The test attribute is automatically added by #[moxie_runtime::test]"
        );
    }

    #[test]
    fn test_test_attributes_qualified_std() {
        let function: ItemFn = parse_quote! {
            #[std::prelude::v1::test]
            async fn test_example() {}
        };

        let e = validate_test_attributes(&function).unwrap_err();
        assert_eq!(
            e.to_string(),
            "The test attribute is automatically added by #[moxie_runtime::test]"
        );
    }

    #[test]
    fn test_test_attributes_absolute_std() {
        let function: ItemFn = parse_quote! {
            #[::std::prelude::v1::test]
            async fn test_example() {}
        };

        let e = validate_test_attributes(&function).unwrap_err();
        assert_eq!(
            e.to_string(),
            "The test attribute is automatically added by #[moxie_runtime::test]"
        );
    }

    #[test]
    fn test_test_attributes_unrelated() {
        let function: ItemFn = parse_quote! {
            #[other_crate::test]
            async fn test_example() {}
        };
        validate_test_attributes(&function).unwrap()
    }

    #[test]
    fn test_test_attributes_multiple_with_duplicate() {
        let function: ItemFn = parse_quote! {
            #[should_panic]
            #[test]
            #[ignore]
            async fn test_example() {}
        };
        let e = validate_test_attributes(&function).unwrap_err();
        assert_eq!(
            e.to_string(),
            "The test attribute is automatically added by #[moxie_runtime::test]"
        );
    }
}
