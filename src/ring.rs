use std::hash::{BuildHasher, Hash};

const DEFAULT_VNODES_PER_NODE: usize = 3;

#[derive(Debug)]
pub struct HashRingNode<T: Hash + Copy> {
    key: u64,
    node: T,
}

impl<T: Hash + Copy> HashRingNode<T> {
    pub fn new(key: u64, value: T) -> Self {
        Self { key, node: value }
    }
}

#[derive(Debug)]
pub struct HashRing<T: Hash + Copy, H: BuildHasher> {
    ring: Vec<HashRingNode<T>>,
    hasher: H,

    vnodes: usize,
}

impl<T: Hash + Copy, H: BuildHasher> HashRing<T, H> {
    pub fn new(hasher: H) -> Self {
        Self {
            ring: Vec::new(),
            hasher,
            vnodes: DEFAULT_VNODES_PER_NODE,
        }
    }

    pub fn add_node(&mut self, value: T) {
        let value_hash = self.hasher.hash_one(value);

        for i in 0..self.vnodes {
            let key = self.hasher.hash_one(format!("vnode#{i}{value_hash}"));
            let new_node = HashRingNode::new(key, value);

            let pos = match self
                .ring
                .binary_search_by(|other| other.key.cmp(&new_node.key))
            {
                Err(pos) | Ok(pos) => pos,
            };

            if let Some(node) = self.ring.get(pos)
                && node.key == new_node.key
            {
                panic!("collision when adding new node");
            }

            self.ring.insert(pos, new_node);
        }
    }

    pub fn get_node<K: Hash>(&self, key: K) -> Option<&T> {
        if self.ring.is_empty() {
            return None;
        }

        let key = self.hasher.hash_one(key);

        let pos = match self.ring.binary_search_by(|other| other.key.cmp(&key)) {
            Err(pos) | Ok(pos) => pos,
        } % self.ring.len();

        // Not expected
        if let Some(node) = self.ring.get(pos) {
            return Some(&node.node);
        }

        None
    }
}

#[cfg(test)]
mod test {

    mod hash_ring_node {
        use crate::ring::HashRingNode;

        #[test]
        fn new() {
            let key = 1u64;
            let value = String::from("node 1");

            let node = HashRingNode::new(key, &value);

            assert_eq!(node.key, key);
            assert_eq!(node.node, &value);
        }
    }

    mod hash_ring {
        use std::hash::{BuildHasherDefault, DefaultHasher};

        use crate::ring::{DEFAULT_VNODES_PER_NODE, HashRing};

        fn get_u32_ring() -> HashRing<u32, BuildHasherDefault<DefaultHasher>> {
            HashRing::new(BuildHasherDefault::new())
        }

        #[test]
        fn new() {
            let hasher: BuildHasherDefault<DefaultHasher> = BuildHasherDefault::new();
            let ring: HashRing<u32, BuildHasherDefault<DefaultHasher>> =
                HashRing::new(hasher.clone());

            assert!(ring.ring.is_empty());
            assert_eq!(ring.hasher, hasher);
        }

        #[test]
        fn add_node() {
            let entries = 1000u32;
            let mut ring = get_u32_ring();

            for i in 0..entries {
                ring.add_node(i);
            }
            for i in (entries..entries * 2).rev() {
                ring.add_node(i);
            }

            assert_eq!(
                ring.ring.len(),
                DEFAULT_VNODES_PER_NODE * (entries * 2) as usize
            );
            assert!(ring.ring.is_sorted_by(|n1, n2| n1.key <= n2.key));
        }

        #[test]
        fn get() {
            let entries = 1000u32;
            let mut ring = get_u32_ring();

            assert!(ring.get_node(0).is_none());

            for i in 0..entries {
                ring.add_node(i);
            }

            assert_eq!(ring.ring.len(), DEFAULT_VNODES_PER_NODE * entries as usize);

            for i in 0..entries {
                assert!(ring.get_node(i).is_some());
            }
        }
    }
}
