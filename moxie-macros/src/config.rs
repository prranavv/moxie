use syn::{Ident, LitInt, Token, parse::Parse};

#[derive(Debug,Default)]
pub(crate) struct MacroConfig{
    pub(crate) worker_threads:Option<usize>
}

impl Parse for MacroConfig {
    fn parse(input: syn::parse::ParseStream) -> syn::Result<Self> {
        let mut config = Self::default();
        while !input.is_empty(){
            let ident: Ident = input.parse()?;
            if ident!="worker_threads"{
                return Err(syn::Error::new(
                    ident.span(),
                    "Unknown configuration option; expected worker_threads",
                ));
            }
            if config.worker_threads.is_some(){
                return Err(syn::Error::new(ident.span(), "Duplicate configuration option: worker_threads"));
            }
            let _punct = input.parse::<Token![=]>()?;
            let literal: LitInt =input.parse()?;
            let value = literal.base10_parse::<usize>()?;
            
            if value==0{
                return Err(syn::Error::new(
                    literal.span(),
                    "worker_threads must be greater than zero",
                ));
            }
            config.worker_threads = Some(value);
            if !input.is_empty(){
                let _comma = input.parse::<Token![,]>()?;
            }      
        }
        Ok(config)
    }
}