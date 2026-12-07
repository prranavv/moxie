mod config;
mod expand;
use config::MacroConfig;

use proc_macro::TokenStream;
use quote::quote;
use syn::{ItemFn,parse_macro_input, parse_quote};

use crate::expand::expand;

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
pub fn test(attr: TokenStream, item: TokenStream) -> TokenStream{
    let config = parse_macro_input!(attr as MacroConfig);
    let function = parse_macro_input!(item as ItemFn);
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
