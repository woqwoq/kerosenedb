use rs_merkle::{Hasher, algorithms::Sha256};
use sha2::Digest;

struct HashTree {
    depth: u32,
    tree: Vec<[u8; 32]>,
}

impl HashTree {
    pub fn new(depth: u32) -> Self {
        Self {
            depth,
            tree: vec![[0u8; 32]; 2usize.pow(depth) - 1],
        }
    }

    pub fn insert(&mut self, hash: [u8; 32]) {
        let leaf_start = 2u32.pow(self.depth - 1) - 1;
        let leaf_count = 2u32.pow(self.depth - 1);

        let int = u32::from_be_bytes(hash[28..32].try_into().unwrap());
        self.tree[(leaf_start + (int % leaf_count)) as usize] = hash;
    }

    fn or(left: &[u8; 32], right: &[u8; 32]) -> [u8; 32] {
        let mut hasher = sha2::Sha256::new();

        hasher.update(left);
        hasher.update(right);

        hasher.finalize().into()
    }

    pub fn commit(&mut self) {
        for i in (0..(2u32.pow(self.depth - 1) - 1)).rev() {
            let left = self.tree[(2 * i + 1) as usize];
            let right = self.tree[(2 * i + 2) as usize];
            self.tree[i as usize] = Sha256::hash(&Self::or(&left, &right));
        }
    }
}

#[cfg(test)]
mod test {
    use rs_merkle::{Hasher, algorithms::Sha256};

    use crate::droplet::hash_tree::HashTree;

    #[test]
    fn insert() {
        // Capacity 4
        let depth = 3;
        let mut tree = HashTree::new(depth);

        assert_eq!(tree.tree.len(), 7);

        for i in 0..4u32 {
            let hash = Sha256::hash(&(i + 1).to_be_bytes());
            tree.insert(hash);

            assert!(tree.tree.contains(&hash));
        }
    }

    #[test]
    fn commit() {
        let depth = 3;
        let mut tree = HashTree::new(depth);

        for i in 0..4u32 {
            let hash = Sha256::hash(&(i + 1).to_be_bytes());
            tree.insert(hash);
        }

        tree.commit();

        for i in (0..3u32).rev() {
            let left = tree.tree[(2 * i + 1) as usize];
            let right = tree.tree[(2 * i + 2) as usize];
            assert_eq!(
                tree.tree[i as usize],
                Sha256::hash(&HashTree::or(&left, &right))
            );
        }
    }
}
