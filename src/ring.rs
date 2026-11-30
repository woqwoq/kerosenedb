use std::hash::{BuildHasher, BuildHasherDefault, DefaultHasher, Hash};

use crate::options::DEFAULT_VNODES_PER_SHARD;

// Internal Node Encapsulation
#[derive(Debug, Clone)]
pub struct HashRingNode<T: Hash + Clone + PartialEq> {
    key: u64,
    node: T,
}

impl<T: Hash + Clone + PartialEq> HashRingNode<T> {
    pub fn new(key: u64, value: T) -> Self {
        Self { key, node: value }
    }
}

pub type HashRingDefaultBuildHasher = BuildHasherDefault<DefaultHasher>;

// HashRing Data Structure
#[derive(Debug, Clone)]
pub struct HashRing<T: Hash + Clone + PartialEq, H = HashRingDefaultBuildHasher> {
    vnodes: usize,
    ring: Vec<HashRingNode<T>>,
    hasher: H,
}

impl<T: Hash + Clone + PartialEq> Default for HashRing<T> {
    fn default() -> Self {
        Self {
            vnodes: DEFAULT_VNODES_PER_SHARD,
            ring: Default::default(),
            hasher: BuildHasherDefault::new(),
        }
    }
}

impl<T: Hash + Clone + PartialEq, H: BuildHasher> HashRing<T, H> {
    pub fn with_hasher(hasher: H, vnodes: usize) -> Self {
        Self {
            vnodes,
            ring: Vec::new(),
            hasher,
        }
    }
}

impl<T: Hash + Clone + PartialEq> HashRing<T> {
    pub fn new(vnodes: usize) -> Self {
        Self {
            vnodes,
            ring: Vec::new(),
            hasher: BuildHasherDefault::new(),
        }
    }
    pub fn add_node(&mut self, value: T) {
        for i in 0..self.vnodes {
            let key = self.hasher.hash_one((&value, i));
            let new_node = HashRingNode::new(key, value.clone());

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

    pub fn remove_node(&mut self, value: &T) {
        self.ring.retain(|v| &v.node != value);
    }

    pub fn get_node<K: Hash>(&self, key: &K) -> Option<&T> {
        if self.ring.is_empty() {
            return None;
        }

        let key = self.hasher.hash_one(key);

        let pos = match self.ring.binary_search_by(|other| other.key.cmp(&key)) {
            Err(pos) | Ok(pos) => pos,
        } % self.ring.len();

        if let Some(node) = self.ring.get(pos) {
            return Some(&node.node);
        }

        // Not expected
        None
    }

    // When the given nunmber of replicas can't be satisfied we either:
    // 1. Take mininum of the requested replicas and own size
    // 2. Error/Return None
    pub fn get_node_replicated<K: Hash>(&self, key: &K, replica_count: usize) -> Option<Vec<T>> {
        if self.ring.is_empty() {
            return None;
        }

        let replica_count = replica_count.min(self.ring.len() / self.vnodes);
        let mut replicas: Vec<T> = Vec::new();

        let key = self.hasher.hash_one(key);

        let pos = match self.ring.binary_search_by(|other| other.key.cmp(&key)) {
            Err(pos) | Ok(pos) => pos,
        } % self.ring.len();

        let mut i = 0;
        while replicas.len() < replica_count {
            if let Some(node) = self.ring.get((pos + i) % self.ring.len())
                && !replicas.contains(&node.node)
            {
                replicas.push(node.node.clone());
            }
            i += 1;
        }

        Some(replicas)
    }

    pub fn len(&self) -> usize {
        self.ring.len() / self.vnodes
    }

    pub fn is_empty(&self) -> bool {
        self.ring.is_empty()
    }

    pub fn contains(&self, node: &T) -> bool {
        self.ring.iter().any(|ring_node| ring_node.node == *node)
    }
}

// Unit tests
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
        use std::{collections::HashSet, hash::BuildHasherDefault};

        use crate::{options::DEFAULT_VNODES_PER_SHARD, ring::HashRing};

        type DB = Vec<u32>;
        struct HashRingTest {
            ring: HashRing<u32>,
            nodes: Vec<DB>,
        }

        impl HashRingTest {
            fn push(&mut self, value: u32) {
                self.nodes
                    .get_mut(*self.ring.get_node(&value).unwrap() as usize)
                    .unwrap()
                    .push(value);
            }

            fn push_replicated(&mut self, value: u32, replica_count: usize) {
                for node in self
                    .ring
                    .get_node_replicated(&value, replica_count)
                    .unwrap()
                {
                    self.nodes.get_mut(node as usize).unwrap().push(value);
                }
            }

            fn get_node_containing(&mut self, value: u32) -> &DB {
                self.nodes
                    .get(*self.ring.get_node(&value).unwrap() as usize)
                    .unwrap()
            }

            fn get_node_containing_replicated(
                &mut self,
                value: u32,
                replica_count: usize,
            ) -> Vec<&DB> {
                self.ring
                    .get_node_replicated(&value, replica_count)
                    .unwrap()
                    .iter()
                    .map(|&key| self.nodes.get(key as usize).unwrap())
                    .collect()
            }
        }

        #[test]
        fn new() {
            let hasher = BuildHasherDefault::new();
            let ring: HashRing<u32> =
                HashRing::with_hasher(hasher.clone(), DEFAULT_VNODES_PER_SHARD);

            assert!(ring.ring.is_empty());
            assert_eq!(ring.hasher, hasher);
        }

        #[test]
        fn add_node() {
            let entries = 1000u32;
            let mut ring = HashRing::default();
            assert!(ring.is_empty());

            for i in 0..entries {
                ring.add_node(i);
            }
            for i in (entries..entries * 2).rev() {
                ring.add_node(i);
            }

            assert_eq!(ring.len(), (entries * 2) as usize);
            assert!(!ring.is_empty());
            assert_eq!(
                ring.ring.len(),
                DEFAULT_VNODES_PER_SHARD * (entries * 2) as usize
            );
            assert!(ring.ring.is_sorted_by(|n1, n2| n1.key <= n2.key));
        }

        #[test]
        fn remove_node() {
            let entries = 1000u32;
            let mut ring = HashRing::default();

            for i in 0..entries {
                ring.add_node(i);
            }
            assert_eq!(ring.ring.len(), DEFAULT_VNODES_PER_SHARD * entries as usize);

            for i in 0..500u32 {
                ring.remove_node(&i);

                assert_eq!(ring.ring.iter().filter(|node| node.node == i).count(), 0);
            }

            assert_eq!(
                ring.ring.len(),
                DEFAULT_VNODES_PER_SHARD * (entries / 2) as usize
            );
            assert!(ring.ring.is_sorted_by(|n1, n2| n1.key <= n2.key));
        }

        #[test]
        fn get() {
            let entries = 1000u32;
            let mut ring = HashRing::default();

            assert!(ring.get_node(&0).is_none());

            for i in 0..entries {
                ring.add_node(i);
            }

            assert_eq!(ring.ring.len(), DEFAULT_VNODES_PER_SHARD * entries as usize);

            for i in 0..entries {
                assert!(ring.get_node(&i).is_some());
            }
        }

        #[test]
        fn get_with_replicas() {
            let entries = 10u32;
            let mut ring = HashRing::default();

            for i in 0..entries {
                ring.add_node(i);
            }

            for i in 0..entries {
                let nodes = ring.get_node_replicated(&i, 3).unwrap();
                let set: HashSet<&u32> = HashSet::from_iter(nodes.iter());
                assert_eq!(set.len(), 3);
            }
        }
        #[test]
        fn get_with_replicas_survives_infinite_loop() {
            let entries = 10u32;
            let mut ring = HashRing::default();

            for i in 0..entries {
                ring.add_node(i);
            }

            for i in 0..entries {
                let nodes = ring.get_node_replicated(&i, 99).unwrap();
                let set: HashSet<&u32> = HashSet::from_iter(nodes.iter());
                assert_eq!(set.len(), entries as usize);
            }
        }

        #[test]
        fn integration() {
            let mut cluster = HashRingTest {
                ring: HashRing::default(),
                nodes: Vec::new(),
            };

            let nodes = 4u32;
            for i in 0..nodes {
                cluster.ring.add_node(i);
                cluster.nodes.push(DB::new());
            }

            let entries = 1000u32;

            for i in 0..entries {
                cluster.push(i);
            }

            for i in 0..entries {
                assert!(cluster.get_node_containing(i).contains(&i));
            }
        }

        #[test]
        fn integration_replicated() {
            let replication_factor = 3usize;
            let mut cluster = HashRingTest {
                ring: HashRing::default(),
                nodes: Vec::new(),
            };

            let nodes = 5u32;
            for i in 0..nodes {
                cluster.ring.add_node(i);
                cluster.nodes.push(DB::new());
            }

            let entries = 1000u32;

            for i in 0..entries {
                cluster.push_replicated(i, replication_factor);
            }

            for i in 0..entries {
                cluster
                    .get_node_containing_replicated(i, replication_factor)
                    .iter()
                    .for_each(|&db| assert!(db.contains(&i)));
            }
        }
    }
}
