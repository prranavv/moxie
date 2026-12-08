use syn::{Ident, LitInt, Token, parse::Parse};

#[derive(Debug, Default)]
pub(crate) struct MacroConfig {
    pub(crate) worker_threads: Option<usize>,
}

impl Parse for MacroConfig {
    fn parse(input: syn::parse::ParseStream) -> syn::Result<Self> {
        let mut config = Self::default();
        while !input.is_empty() {
            let ident: Ident = input.parse()?;
            if ident != "worker_threads" {
                return Err(syn::Error::new(
                    ident.span(),
                    "Unknown configuration option; expected worker_threads",
                ));
            }
            if config.worker_threads.is_some() {
                return Err(syn::Error::new(
                    ident.span(),
                    "Duplicate configuration option: worker_threads",
                ));
            }
            let _punct = input.parse::<Token![=]>()?;
            let literal: LitInt = input.parse()?;
            let suffix = literal.suffix();
            if !suffix.is_empty() && suffix != "usize" {
                return Err(syn::Error::new(
                    literal.span(),
                    "worker_threads must be an unsuffixed integer or a usize literal",
                ));
            }

            let value = literal.base10_parse::<usize>()?;

            if value == 0 {
                return Err(syn::Error::new(
                    literal.span(),
                    "worker_threads must be greater than zero",
                ));
            }
            config.worker_threads = Some(value);
            if !input.is_empty() {
                let _comma = input.parse::<Token![,]>()?;
            }
        }
        Ok(config)
    }
}

#[cfg(test)]
mod tests {
    use crate::MacroConfig;

    #[test]
    fn test_empty_config() {
        let config: MacroConfig = syn::parse_str("").unwrap();
        assert!(config.worker_threads.is_none())
    }

    #[test]
    fn test_valid_worker_threads() {
        let config: MacroConfig = syn::parse_str("worker_threads=4").unwrap();
        assert_eq!(config.worker_threads, Some(4))
    }

    #[test]
    fn test_single_worker_thread() {
        let config: MacroConfig = syn::parse_str("worker_threads=1").unwrap();
        assert_eq!(config.worker_threads, Some(1))
    }

    #[test]
    fn test_trailing_comma() {
        let config: MacroConfig = syn::parse_str("worker_threads=4,").unwrap();
        assert_eq!(config.worker_threads, Some(4))
    }

    #[test]
    fn test_zero_worker_threads() {
        let config: Result<MacroConfig, syn::Error> = syn::parse_str("worker_threads=0");
        let err = config.unwrap_err().to_string();
        assert_eq!(err, "worker_threads must be greater than zero")
    }

    #[test]
    fn test_duplicate_worker_threads() {
        let config: Result<MacroConfig, syn::Error> =
            syn::parse_str("worker_threads = 4, worker_threads = 8");
        let err = config.unwrap_err().to_string();
        assert_eq!(err, "Duplicate configuration option: worker_threads")
    }

    #[test]
    fn test_unknown_config_option() {
        let config: Result<MacroConfig, syn::Error> = syn::parse_str("workers = 4");
        let err = config.unwrap_err().to_string();
        assert_eq!(err, "Unknown configuration option; expected worker_threads")
    }

    #[test]
    fn test_missing_equals_sign() {
        let config: Result<MacroConfig, syn::Error> = syn::parse_str("worker_threads 4");
        let err = config.unwrap_err().to_string();
        assert!(err.contains("="));
    }

    #[test]
    fn test_missing_worker_threads_value() {
        let config: Result<MacroConfig, syn::Error> = syn::parse_str("worker_threads =");
        let err = config.unwrap_err().to_string();
        assert!(err.contains("literal"));
    }

    #[test]
    fn test_string_worker_threads() {
        let config: Result<MacroConfig, syn::Error> = syn::parse_str("worker_threads = \"four\"");
        let err = config.unwrap_err().to_string();
        assert!(err.contains("integer"));
    }

    #[test]
    fn test_negative_worker_threads() {
        let config: Result<MacroConfig, syn::Error> = syn::parse_str("worker_threads = -4");
        assert!(config.is_err())
    }

    #[test]
    fn test_float_worker_threads() {
        let config: Result<MacroConfig, syn::Error> = syn::parse_str("worker_threads = 4.5");
        assert!(config.is_err())
    }

    #[test]
    fn test_worker_threads_overflow() {
        let overflow = (usize::MAX as u128) + 1;
        let s = format!("worker_threads={}", overflow);
        let config: Result<MacroConfig, syn::Error> = syn::parse_str(&s);
        assert!(config.is_err())
    }

    #[test]
    fn test_multiple_trailing_commas() {
        let config: Result<MacroConfig, syn::Error> = syn::parse_str("worker_threads = 4,,");
        assert!(config.is_err())
    }

    #[test]
    fn test_missing_comma_between_arguments() {
        let config: Result<MacroConfig, syn::Error> =
            syn::parse_str("worker_threads = 4 worker_threads = 8");
        assert!(config.is_err())
    }

    #[test]
    fn test_worker_threads_usize_suffix() {
        let config: MacroConfig = syn::parse_str("worker_threads=4usize").unwrap();
        assert_eq!(config.worker_threads, Some(4))
    }

    #[test]
    fn test_worker_threads_u8_suffix() {
        let config: Result<MacroConfig, syn::Error> = syn::parse_str("worker_threads=4u8");
        let err = config.err().unwrap();
        assert_eq!(
            err.to_string(),
            "worker_threads must be an unsuffixed integer or a usize literal"
        )
    }

    #[test]
    fn test_worker_threads_i32_suffix() {
        let config: Result<MacroConfig, syn::Error> = syn::parse_str("worker_threads=4i32");
        let err = config.err().unwrap();
        assert_eq!(
            err.to_string(),
            "worker_threads must be an unsuffixed integer or a usize literal"
        )
    }

    #[test]
    fn test_worker_threads_invalid_suffix() {
        let config: Result<MacroConfig, syn::Error> = syn::parse_str("worker_threads=4invalid");
        let err = config.err().unwrap();
        assert_eq!(
            err.to_string(),
            "worker_threads must be an unsuffixed integer or a usize literal"
        )
    }

    #[test]
    fn test_worker_threads_partial_suffix() {
        let config: Result<MacroConfig, syn::Error> =
            syn::parse_str("worker_threads=4invalidusize");
        let err = config.err().unwrap();
        assert_eq!(
            err.to_string(),
            "worker_threads must be an unsuffixed integer or a usize literal"
        )
    }

    #[test]
    fn test_worker_threads_integer_separator() {
        let config: MacroConfig = syn::parse_str("worker_threads=1_000").unwrap();
        assert_eq!(config.worker_threads, Some(1000))
    }

    #[test]
    fn test_worker_threads_zero_usize_suffix() {
        let config: Result<MacroConfig, syn::Error> = syn::parse_str("worker_threads=0usize");
        let err = config.err().unwrap();
        assert_eq!(err.to_string(), "worker_threads must be greater than zero")
    }

    #[test]
    fn test_worker_threads_duplicate_invalid_value() {
        let config: Result<MacroConfig, syn::Error> =
            syn::parse_str("worker_threads = 4, worker_threads = \"invalid\"");
        let err = config.err().unwrap();
        assert_eq!(
            err.to_string(),
            "Duplicate configuration option: worker_threads"
        )
    }
}
