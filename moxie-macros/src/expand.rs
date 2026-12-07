use proc_macro_crate::{FoundCrate, crate_name};
use proc_macro2::Span;
use quote::quote;
use syn::{Ident, ItemFn, Pat, Stmt, parse_quote};

use crate::MacroConfig;

pub(crate) fn expand(config: MacroConfig, mut function: ItemFn) -> syn::Result<ItemFn> {
    let crate_path = match crate_name("moxie") {
        Ok(FoundCrate::Itself) => {
            quote! { crate }
        }
        Ok(FoundCrate::Name(name)) => {
            let ident = Ident::new(&name, Span::call_site());
            quote! { ::#ident }
        }
        Err(e) => return Err(syn::Error::new(Span::call_site(), e.to_string())),
    };
    let worker_threads_tokens = match config.worker_threads {
        Some(x) => {
            quote! { .worker_threads(#x)}
        }
        None => {
            quote! {}
        }
    };

    if function.sig.asyncness.is_none() {
        return Err(syn::Error::new(
            function.sig.ident.span(),
            "Function must be async",
        ));
    }
    function.sig.asyncness = None;
    let runtime_ident = Ident::new("rt", Span::mixed_site());
    let result = Ident::new("result", Span::mixed_site());
    let mut inputs = vec![];
    for x in &function.sig.inputs {
        match x {
            syn::FnArg::Typed(y) => {
                let pat = y.pat.as_ref();
                match pat {
                    Pat::Ident(e) => {
                        let ident = &e.ident;
                        let x: Stmt = parse_quote! {
                            let _ = &#ident;
                        };
                        inputs.push(x);
                    }
                    _ => {}
                }
            }
            _ => {}
        }
    }
    function.block.stmts.splice(0..0, inputs);
    let block = &function.block;
    let newblock = parse_quote! {
        {
            let #runtime_ident = #crate_path::RuntimeBuilder::new()#worker_threads_tokens.build().unwrap();
            let #result=#runtime_ident.block_on(async move #block);

            #runtime_ident.shutdown().unwrap();

            #result
        }
    };
    function.block = newblock;
    Ok(function)
}
