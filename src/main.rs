use std::hash::{BuildHasherDefault, DefaultHasher};

use nosql_db::ring::HashRing;

fn main() {
    let mut ring: HashRing<u32, BuildHasherDefault<DefaultHasher>> =
        HashRing::new(BuildHasherDefault::new());

    println!("{ring:?}");
    ring.add_node(2);
    println!("{ring:?}");
    ring.add_node(555);
    println!("{ring:?}");
}
