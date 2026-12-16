use std::{
    collections::{
        HashMap,
        hash_map::Entry::{Occupied, Vacant},
    },
    io,
};

use crate::reactor::{interest::Interest, resource_entry::ResourceEntry, token::Token};

pub(crate) struct ResourceRegistry {
    entries: HashMap<Token, ResourceEntry>,
}

impl ResourceRegistry {
    pub(crate) fn new() -> Self {
        let entries = HashMap::new();
        Self { entries }
    }

    pub(crate) fn insert(&mut self, entry: ResourceEntry) -> io::Result<()> {
        let token = entry.token();

        let hmap_entry = self.entries.entry(token);
        match hmap_entry {
            Vacant(s) => {
                s.insert_entry(entry);
                return Ok(());
            }
            Occupied(_) => return Err(io::ErrorKind::AlreadyExists.into()),
        }
    }

    pub(crate) fn get(&self, token: Token) -> Option<&ResourceEntry> {
        self.entries.get(&token)
    }

    pub(crate) fn set_interest(&mut self, token: Token, interest: Interest) -> io::Result<()> {
        let entry = self
            .entries
            .get_mut(&token)
            .ok_or(io::ErrorKind::NotFound)?;
        entry.set_interest(interest);
        Ok(())
    }

    pub(crate) fn remove(&mut self, token: Token) -> Option<ResourceEntry> {
        self.entries.remove(&token)
    }

    pub(crate) fn len(&self) -> usize {
        self.entries.len()
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub(crate) fn contains(&self, token: Token) -> bool {
        self.entries.contains_key(&token)
    }
}
