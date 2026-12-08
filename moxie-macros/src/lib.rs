mod config;
mod expand;
mod validate;
use config::MacroConfig;
use expand::expand;
use validate::{validate_test_attributes, validate_test_signature};

use proc_macro::TokenStream;
use quote::quote;
use syn::{ItemFn, parse_macro_input, parse_quote};

#[proc_macro_attribute]
pub fn main(attr: TokenStream, item: TokenStream) -> TokenStream {
    let config = parse_macro_input!(attr as MacroConfig);
    let function = parse_macro_input!(item as ItemFn);
    let function = expand(config, function);
    let function = match function {
        Ok(f) => f,
        Err(e) => return e.into_compile_error().into(),
    };
    let generated = quote! {#function};
    generated.into()
}

#[proc_macro_attribute]
pub fn test(attr: TokenStream, item: TokenStream) -> TokenStream {
    let config = parse_macro_input!(attr as MacroConfig);
    let function = parse_macro_input!(item as ItemFn);
    let validate = validate_test_signature(&function);
    if let Err(err) = validate {
        return err.into_compile_error().into();
    }
    let validate = validate_test_attributes(&function);
    if let Err(err) = validate {
        return err.into_compile_error().into();
    }
    let function = expand(config, function);
    let mut function = match function {
        Ok(f) => f,
        Err(e) => return e.into_compile_error().into(),
    };
    let attribute: syn::Attribute = parse_quote! {
        #[::core::prelude::v1::test]
    };
    function.attrs.insert(0, attribute);
    let generated = quote! {#function};
    generated.into()
}
