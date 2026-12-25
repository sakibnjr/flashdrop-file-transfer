pub mod discovery;
pub mod protocol;
pub mod transfer;

use std::net::{IpAddr, UdpSocket};

pub const DEFAULT_DISCOVERY_PORT: u16 = 45891;
pub const DEFAULT_TRANSFER_PORT: u16 = 45892;

/// Detect the primary local LAN IPv4 address without making external connections.
pub fn local_lan_ip() -> Option<IpAddr> {
    let socket = UdpSocket::bind("0.0.0.0:0").ok()?;
    socket.connect("8.8.8.8:80").ok()?;
    let addr = socket.local_addr().ok()?.ip();
    if addr.is_loopback() {
        None
    } else {
        Some(addr)
    }
}

/// Return a human-readable default device name.
pub fn default_device_name() -> String {
    gethostname::gethostname()
        .into_string()
        .unwrap_or_else(|_| "FlashDrop Device".to_string())
}

/// Return current OS tag for peer display.
pub fn current_os() -> &'static str {
    if cfg!(target_os = "android") {
        "Android"
    } else if cfg!(target_os = "linux") {
        "Linux"
    } else if cfg!(target_os = "windows") {
        "Windows"
    } else if cfg!(target_os = "macos") {
        "macOS"
    } else {
        "Unknown"
    }
}

/// Generate a short random device ID.
pub fn generate_device_id() -> String {
    let val: u64 = rand::random();
    format!("{val:016x}")
}
