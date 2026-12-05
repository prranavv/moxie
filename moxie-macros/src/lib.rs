use proc_macro::TokenStream;
use proc_macro2::{Ident, Span};
use quote::quote;
use syn::{ItemFn, Pat, Stmt, parse_macro_input, parse_quote};

#[proc_macro_attribute]
pub fn main(_attr: TokenStream,item: TokenStream)->TokenStream{
    let mut function = parse_macro_input!(item as ItemFn);
    if function.sig.asyncness.is_none(){
        return syn::Error::new(function.sig.ident.span(), "Function must be async").to_compile_error().into()
    }
    function.sig.asyncness=None;
    let runtime_ident = Ident::new("rt", Span::mixed_site());
    let result= Ident::new("result", Span::mixed_site());
    let mut inputs =vec![];
    for x in &function.sig.inputs{
        match x{
            syn::FnArg::Typed(y)=>{
                let pat= y.pat.as_ref();
                match pat{
                    Pat::Ident(e)=>{ 
                        let ident=&e.ident;
                        let x: Stmt = parse_quote!{
                            let _ = &#ident;
                        };
                        inputs.push(x);
                    }
                    _ =>{}
                }
            }
            _ =>{}
        }
    }
    function.block.stmts.splice(0..0, inputs);
    let block = &function.block;
    let newblock = parse_quote!{
        {
            let #runtime_ident = ::moxie::RuntimeBuilder::new().build().unwrap();
            let #result=#runtime_ident.block_on(async move #block);

            #runtime_ident.shutdown().unwrap();

            #result
        }
    };
    function.block=newblock;
    let generated = quote! {#function};
    generated.into()
}