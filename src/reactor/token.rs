#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct Token(u64);

impl Token {
    pub(crate) const fn from_raw(raw: u64) -> Self {
        Self(raw)
    }

    pub(crate) const fn as_raw(self) -> u64 {
        self.0
    }
}

#[cfg(test)]
mod tests {
    use std::{collections::HashMap, fmt::Debug, hash::Hash};

    use static_assertions::assert_impl_all;

    use crate::reactor::token::Token;

    #[test]
    fn test_token_round_trip() {
        let raw_values = [0_u64, 1, 42, 1024];
        for v in raw_values {
            let x = Token::from_raw(v);
            let r = x.as_raw();
            assert_eq!(r, v);
        }
    }

    #[test]
    fn test_token_boundaries() {
        let raw_values = [
            u64::MIN,
            u32::MAX as u64,
            u32::MAX as u64 + 1,
            u64::MAX - 1,
            u64::MAX,
        ];

        for v in raw_values {
            let x = Token::from_raw(v);
            let r = x.as_raw();
            assert_eq!(r, v);
        }
    }

    #[test]
    fn test_token_equality() {
        let a = Token::from_raw(42);
        let b = Token::from_raw(42);
        let c = Token::from_raw(99);
        assert_eq!(a, a);
        assert_eq!(a, b);
        assert_eq!(b, a);
        assert_ne!(a, c);

        let copied = a;
        assert_eq!(a, copied);

        assert_ne!(Token::from_raw(u64::MIN), Token::from_raw(u64::MAX));
    }

    #[test]
    fn test_token_hash() {
        let mut hashmap: HashMap<Token, u64> = HashMap::new();
        let a = Token::from_raw(42);
        let b = Token::from_raw(99);
        hashmap.insert(a, 100);
        hashmap.insert(b, 200);

        assert_eq!(hashmap.get(&Token::from_raw(42)), Some(&100));
        assert_eq!(hashmap.get(&Token::from_raw(99)), Some(&200));
        let x = hashmap.insert(a, 300);

        assert_eq!(x, Some(100));

        let x = hashmap.get(&Token(42)).unwrap();
        assert_eq!(*x, 300);
        assert_eq!(hashmap.len(), 2)
    }

    #[test]
    fn test_token_const_evaluation() {
        const T: Token = Token::from_raw(42);
        const U: u64 = T.as_raw();
        assert_eq!(U, 42);

        const T2: Token = Token::from_raw(u64::MAX);
        const U2: u64 = T2.as_raw();
        assert_eq!(U2, u64::MAX);
    }

    #[test]
    fn test_token_traits() {
        assert_impl_all!(Token:Debug, Clone, Copy, PartialEq, Eq, Hash, Send, Sync);
    }
}
