use std::{
    io,
    sync::atomic::{AtomicU64, Ordering},
};

use crate::reactor::token::Token;

pub(crate) struct TokenAllocator {
    next: AtomicU64,
}

impl TokenAllocator {
    pub(crate) fn new() -> Self {
        let next = AtomicU64::new(1);
        Self { next }
    }

    pub(crate) fn allocate(&self) -> io::Result<Token> {
        let result = self
            .next
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |x| x.checked_add(1))
            .map_err(|_| io::Error::other("Token space exhausted"))?;
        Ok(Token::from_raw(result))
    }

    #[cfg(test)]
    pub(crate) const fn exhausted_for_test() -> Self {
        Self {
            next: AtomicU64::new(u64::MAX),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{
        collections::HashSet,
        io,
        sync::atomic::{AtomicU64, Ordering},
    };

    use static_assertions::{assert_impl_all, assert_not_impl_any};

    use crate::reactor::{token::Token, token_allocator::TokenAllocator};

    #[test]
    fn test_token_allocator_first_allocation() {
        let token_allocator = TokenAllocator::new();
        let token = token_allocator.allocate().unwrap();
        assert_eq!(token.as_raw(), 1);
        assert_eq!(token_allocator.next.load(Ordering::Relaxed), 2);
    }

    #[test]
    fn test_token_allocator_sequential_allocation() {
        let token_allocator = TokenAllocator::new();
        for i in 0..100 {
            let token = token_allocator.allocate().unwrap();
            assert_eq!(token.as_raw(), i + 1);
            assert_eq!(token_allocator.next.load(Ordering::Relaxed), i + 2);
        }
        assert_eq!(token_allocator.next.load(Ordering::Relaxed), 101);
    }

    #[test]
    fn test_token_allocator_uniqueness() {
        let token_allocator = TokenAllocator::new();
        let mut hashset: HashSet<Token> = HashSet::new();

        for i in 0..10_000 {
            let token = token_allocator.allocate().unwrap();
            assert!(hashset.insert(token));
            assert_eq!(token.as_raw(), i + 1);
            assert_eq!(token_allocator.next.load(Ordering::Relaxed), i + 2);
        }
        assert_eq!(token_allocator.next.load(Ordering::Relaxed), 10_001);

        assert_eq!(hashset.len(), 10000);
    }

    #[test]
    fn test_independent_token_allocators() {
        let token_allocator = TokenAllocator::new();
        let token_allocator2 = TokenAllocator::new();

        let token = token_allocator.allocate().unwrap();
        assert_eq!(token.as_raw(), 1);
        let token = token_allocator.allocate().unwrap();
        assert_eq!(token.as_raw(), 2);
        let token = token_allocator.allocate().unwrap();
        assert_eq!(token.as_raw(), 3);

        let token = token_allocator2.allocate().unwrap();
        assert_eq!(token.as_raw(), 1);

        assert_eq!(token_allocator.next.load(Ordering::Relaxed), 4);
        assert_eq!(token_allocator2.next.load(Ordering::Relaxed), 2);
    }

    #[test]
    fn test_token_allocator_overflow_boundary() {
        let token_allocator = TokenAllocator {
            next: AtomicU64::new(u64::MAX - 2),
        };

        let token = token_allocator.allocate().unwrap();
        assert_eq!(token.as_raw(), u64::MAX - 2);

        let token = token_allocator.allocate().unwrap();
        assert_eq!(token.as_raw(), u64::MAX - 1);

        let err = token_allocator.allocate().unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::Other);
        assert_eq!(token_allocator.next.load(Ordering::Relaxed), u64::MAX);
    }

    #[test]
    fn test_token_allocator_persistent_exhaustion() {
        let token_allocator = TokenAllocator {
            next: AtomicU64::new(u64::MAX),
        };

        for _ in 0..100 {
            let err = token_allocator.allocate().unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::Other);
        }
        assert_eq!(token_allocator.next.load(Ordering::Relaxed), u64::MAX);
    }

    #[test]
    fn test_token_allocator_traits() {
        assert_impl_all!(TokenAllocator: Send, Sync);
        assert_not_impl_any!(TokenAllocator: Clone, Copy);
    }
}
