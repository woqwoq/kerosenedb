use nosql_db::ring::HashRing;

fn main() {
    let mut ring = HashRing::default();

    println!("{ring:?}");
    ring.add_node(2);
    println!("{ring:?}");
    ring.add_node(555);
    println!("{ring:?}");
}
