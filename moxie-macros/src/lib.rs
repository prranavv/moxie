use proc_macro::TokenStream;
use quote::quote;
use syn::{ItemFn, parse_macro_input, parse_quote};

#[proc_macro_attribute]
pub fn main(_attr: TokenStream,item: TokenStream)->TokenStream{
    let mut function = parse_macro_input!(item as ItemFn);
    if function.sig.asyncness.is_none(){
        return syn::Error::new(function.sig.ident.span(), "Function must be async").to_compile_error().into()
    }
    function.sig.asyncness=None;
    let block = &function.block;
    let newblock = parse_quote!{
        {
            let rt = ::moxie::RuntimeBuilder::new().build().unwrap();
            let result=rt.block_on(async #block);

            rt.shutdown().unwrap();

            result
        }
    };
    function.block=newblock;
    let generated = quote! {#function};
    generated.into()
}