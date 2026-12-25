use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use socket2::{Domain, Protocol, Socket, Type};
use tokio::net::UdpSocket;
use tokio::sync::{RwLock, watch};

const BEACON_INTERVAL: Duration = Duration::from_secs(2);
const PEER_TIMEOUT: Duration = Duration::from_secs(7);

#[derive(Debug, Clone, Serialize, Deserialize)]
struct BeaconPacket {
    magic: String,
    device_id: String,
    device_name: String,
    os: String,
    transfer_port: u16,
}

#[derive(Debug, Clone)]
pub struct PeerInfo {
    pub device_id: String,
    pub device_name: String,
    pub os: String,
    pub ip: IpAddr,
    pub transfer_port: u16,
    pub last_seen: Instant,
}

impl PeerInfo {
    pub fn transfer_addr(&self) -> SocketAddr {
        SocketAddr::new(self.ip, self.transfer_port)
    }
}

pub struct DiscoveryService {
    peers: Arc<RwLock<HashMap<String, PeerInfo>>>,
    shutdown_tx: watch::Sender<bool>,
}

impl DiscoveryService {
    pub async fn start(
        device_id: String,
        device_name: Arc<RwLock<String>>,
        discovery_port: u16,
        transfer_port: u16,
        on_peers_changed: Arc<dyn Fn(Vec<PeerInfo>) + Send + Sync>,
    ) -> std::io::Result<Self> {
        let socket = create_broadcast_udp_socket(discovery_port)?;
        let socket = Arc::new(UdpSocket::from_std(socket)?);

        let peers: Arc<RwLock<HashMap<String, PeerInfo>>> = Arc::new(RwLock::new(HashMap::new()));
        let (shutdown_tx, mut shutdown_rx_bcast) = watch::channel(false);
        let mut shutdown_rx_recv = shutdown_tx.subscribe();
        let mut shutdown_rx_prune = shutdown_tx.subscribe();

        // Task 1: Periodically broadcast our presence on the LAN
        let bcast_sock = Arc::clone(&socket);
        let bcast_id = device_id.clone();
        let bcast_name = Arc::clone(&device_name);
        tokio::spawn(async move {
            let broadcast_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::BROADCAST), discovery_port);
            let mut interval = tokio::time::interval(BEACON_INTERVAL);
            loop {
                tokio::select! {
                    _ = interval.tick() => {
                        let name = bcast_name.read().await.clone();
                        let pkt = BeaconPacket {
                            magic: "FLSH_DISC_V1".to_string(),
                            device_id: bcast_id.clone(),
                            device_name: name,
                            os: crate::current_os().to_string(),
                            transfer_port,
                        };
                        if let Ok(bytes) = serde_json::to_vec(&pkt) {
                            let _ = bcast_sock.send_to(&bytes, broadcast_addr).await;
                        }
                    }
                    _ = shutdown_rx_bcast.changed() => {
                        if *shutdown_rx_bcast.borrow() {
                            break;
                        }
                    }
                }
            }
        });

        // Task 2: Listen for beacons from other LAN peers
        let recv_sock = Arc::clone(&socket);
        let recv_peers = Arc::clone(&peers);
        let self_id = device_id;
        let recv_cb = Arc::clone(&on_peers_changed);
        tokio::spawn(async move {
            let mut buf = [0u8; 2048];
            loop {
                tokio::select! {
                    res = recv_sock.recv_from(&mut buf) => {
                        if let Ok((len, src)) = res {
                            if let Ok(pkt) = serde_json::from_slice::<BeaconPacket>(&buf[..len]) {
                                if pkt.magic != "FLSH_DISC_V1" || pkt.device_id == self_id {
                                    continue;
                                }
                                let peer = PeerInfo {
                                    device_id: pkt.device_id.clone(),
                                    device_name: pkt.device_name,
                                    os: pkt.os,
                                    ip: src.ip(),
                                    transfer_port: pkt.transfer_port,
                                    last_seen: Instant::now(),
                                };
                                let list = {
                                    let mut map = recv_peers.write().await;
                                    map.insert(pkt.device_id, peer);
                                    sorted_peers(&map)
                                };
                                recv_cb(list);
                            }
                        }
                    }
                    _ = shutdown_rx_recv.changed() => {
                        if *shutdown_rx_recv.borrow() {
                            break;
                        }
                    }
                }
            }
        });

        // Task 3: Prune stale peers that haven't announced recently
        let prune_peers = Arc::clone(&peers);
        let prune_cb = on_peers_changed;
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(3));
            loop {
                tokio::select! {
                    _ = interval.tick() => {
                        let changed = {
                            let mut map = prune_peers.write().await;
                            let before = map.len();
                            map.retain(|_, p| p.last_seen.elapsed() < PEER_TIMEOUT);
                            if map.len() != before {
                                Some(sorted_peers(&map))
                            } else {
                                None
                            }
                        };
                        if let Some(list) = changed {
                            prune_cb(list);
                        }
                    }
                    _ = shutdown_rx_prune.changed() => {
                        if *shutdown_rx_prune.borrow() {
                            break;
                        }
                    }
                }
            }
        });

        Ok(Self { peers, shutdown_tx })
    }

    pub async fn peers(&self) -> Vec<PeerInfo> {
        let map = self.peers.read().await;
        sorted_peers(&map)
    }

    pub fn shutdown(&self) {
        let _ = self.shutdown_tx.send(true);
    }
}

fn sorted_peers(map: &HashMap<String, PeerInfo>) -> Vec<PeerInfo> {
    let mut list: Vec<PeerInfo> = map.values().cloned().collect();
    list.sort_by(|a, b| a.device_name.cmp(&b.device_name).then(a.ip.cmp(&b.ip)));
    list
}

fn create_broadcast_udp_socket(port: u16) -> std::io::Result<std::net::UdpSocket> {
    let socket = Socket::new(Domain::IPV4, Type::DGRAM, Some(Protocol::UDP))?;
    socket.set_reuse_address(true)?;
    #[cfg(unix)]
    socket.set_reuse_port(true)?;
    socket.set_broadcast(true)?;
    socket.set_nonblocking(true)?;
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), port);
    socket.bind(&addr.into())?;
    Ok(socket.into())
}
