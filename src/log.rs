use std::net::SocketAddr;

pub fn emit_heartbeat_log(src: &SocketAddr, dest: &SocketAddr, ping_ok: bool) {
    log::info!(
        "[HEARTBEAT] {src} -> {dest}:{}",
        if ping_ok { "OK" } else { "ERR" }
    );
}

pub fn emit_anti_entropy_log(src: &SocketAddr, dest: &SocketAddr) {
    log::info!("[ANTI ENTROPY] {src} -> {dest}: Found later key.",);
}

pub fn emit_droplet_start_log(addr: &SocketAddr) {
    log::info!("Droplet started and listening at {}", addr);
}
