use std::net::{IpAddr, SocketAddr};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use flashdrop_core::discovery::{DiscoveryService, PeerInfo};
use flashdrop_core::transfer::{
    IncomingOffer, TransferDirection, TransferEvent, send_files, start_receiver,
};
use flashdrop_core::{
    DEFAULT_DISCOVERY_PORT, DEFAULT_TRANSFER_PORT, default_device_name, generate_device_id,
    local_lan_ip,
};
use slint::{ComponentHandle, ModelRc, SharedString, VecModel};
use tokio::sync::{RwLock, mpsc, oneshot};

slint::include_modules!();

#[cfg(target_os = "android")]
#[unsafe(export_name = "_ZNSt6__ndk113__hash_memoryEPKvm")]
pub unsafe extern "C" fn __ndk1_hash_memory(ptr: *const u8, len: usize) -> usize {
    let slice = if ptr.is_null() || len == 0 {
        &[]
    } else {
        unsafe { std::slice::from_raw_parts(ptr, len) }
    };
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for &b in slice {
        hash ^= b as u64;
        hash = hash.wrapping_mul(0x0100_0000_01b3);
    }
    hash as usize
}

#[cfg(target_os = "android")]
#[unsafe(no_mangle)]
fn android_main(app: slint::android::AndroidApp) {
    let public_downloads = PathBuf::from("/sdcard/Download/FlashDrop");
    let default_dir = if std::fs::create_dir_all(&public_downloads).is_ok() {
        public_downloads
    } else {
        app.external_data_path()
            .or_else(|| app.internal_data_path())
            .map(|p| p.join("Received"))
            .unwrap_or(public_downloads)
    };
    slint::android::init(app).expect("Failed to initialize Slint Android backend");
    run_app_with_save_dir(default_dir);
}

pub fn run_app() {
    let default_save = dirs::download_dir().unwrap_or_else(|| PathBuf::from("."));
    run_app_with_save_dir(default_save);
}

fn run_app_with_save_dir(default_save: PathBuf) {
    let rt = Arc::new(
        tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .expect("Failed to create Tokio runtime"),
    );

    let ui = MainWindow::new().expect("Failed to create MainWindow");

    let device_id = generate_device_id();
    let mut initial_name = default_device_name();
    if cfg!(target_os = "android") && (initial_name == "localhost" || initial_name.is_empty()) {
        initial_name = "Android Phone".to_string();
    }
    let device_name = Arc::new(RwLock::new(initial_name.clone()));

    let save_dir = Arc::new(RwLock::new(default_save.clone()));
    let auto_accept = Arc::new(RwLock::new(false));

    ui.set_device_name(initial_name.into());
    ui.set_save_dir(default_save.display().to_string().into());

    let (offer_tx, mut offer_rx) = mpsc::unbounded_channel::<IncomingOffer>();
    let (event_tx, mut event_rx) = mpsc::unbounded_channel::<TransferEvent>();

    // Pending incoming offer responder
    let pending_responder: Arc<Mutex<Option<oneshot::Sender<bool>>>> = Arc::new(Mutex::new(None));

    // Start TCP receiver server
    let bind_addr = rt.block_on(async {
        match start_receiver(
            DEFAULT_TRANSFER_PORT,
            Arc::clone(&save_dir),
            Arc::clone(&auto_accept),
            offer_tx.clone(),
            event_tx.clone(),
        )
        .await
        {
            Ok(addr) => addr,
            Err(_) => start_receiver(
                0,
                Arc::clone(&save_dir),
                Arc::clone(&auto_accept),
                offer_tx,
                event_tx.clone(),
            )
            .await
            .expect("Failed to bind TCP receiver"),
        }
    });

    let transfer_port = bind_addr.port();
    let ip_display = match local_lan_ip() {
        Some(ip) => format!("{ip}:{transfer_port}"),
        None => format!("0.0.0.0:{transfer_port}"),
    };
    ui.set_local_ip(ip_display.into());

    // Start LAN UDP discovery
    let ui_weak_peers = ui.as_weak();
    let _discovery = rt.block_on(async {
        DiscoveryService::start(
            device_id.clone(),
            Arc::clone(&device_name),
            DEFAULT_DISCOVERY_PORT,
            transfer_port,
            Arc::new(move |peers: Vec<PeerInfo>| {
                let ui_weak = ui_weak_peers.clone();
                let _ = slint::invoke_from_event_loop(move || {
                    if let Some(ui) = ui_weak.upgrade() {
                        let items: Vec<PeerItem> = peers
                            .into_iter()
                            .map(|p| PeerItem {
                                device_id: p.device_id.into(),
                                name: p.device_name.into(),
                                os: p.os.into(),
                                ip: p.ip.to_string().into(),
                                port: p.transfer_port as i32,
                            })
                            .collect();
                        ui.set_peers(ModelRc::new(VecModel::from(items)));
                    }
                });
            }),
        )
        .await
    });

    // Listen for incoming transfer offers
    let ui_weak_offer = ui.as_weak();
    let pending_for_rx = Arc::clone(&pending_responder);
    rt.spawn(async move {
        while let Some(incoming) = offer_rx.recv().await {
            let sender = format!("{} ({})", incoming.offer.sender_name, incoming.peer_addr.ip());
            let summary = format!(
                "{} file(s) • {}",
                incoming.offer.files.len(),
                format_bytes(incoming.offer.total_bytes)
            );
            {
                let mut guard = pending_for_rx.lock().unwrap();
                *guard = Some(incoming.respond);
            }
            let ui_weak = ui_weak_offer.clone();
            let _ = slint::invoke_from_event_loop(move || {
                if let Some(ui) = ui_weak.upgrade() {
                    ui.set_incoming_sender(sender.into());
                    ui.set_incoming_summary(summary.into());
                    ui.set_has_incoming_offer(true);
                }
            });
        }
    });

    // Listen for transfer progress / completion / error events
    let ui_weak_ev = ui.as_weak();
    rt.spawn(async move {
        while let Some(ev) = event_rx.recv().await {
            let ui_weak = ui_weak_ev.clone();
            let _ = slint::invoke_from_event_loop(move || {
                let Some(ui) = ui_weak.upgrade() else { return };
                match ev {
                    TransferEvent::Progress(p) => {
                        let dir = match p.direction {
                            TransferDirection::Sending => "Sending to",
                            TransferDirection::Receiving => "Receiving from",
                        };
                        let pct = if p.total_bytes > 0 {
                            (p.bytes_transferred as f32 / p.total_bytes as f32).clamp(0.0, 1.0)
                        } else {
                            1.0
                        };
                        ui.set_transfer_active(true);
                        ui.set_transfer_title(format!("{dir} {}", p.peer_name).into());
                        ui.set_transfer_file(
                            format!("[{}/{}] {}", p.file_index, p.total_files, p.current_file)
                                .into(),
                        );
                        ui.set_transfer_progress(pct);
                        ui.set_transfer_speed(format!("{:.1} MB/s", p.speed_mbps).into());
                        ui.set_transfer_detail(
                            format!(
                                "{} / {} ({:.0}%)",
                                format_bytes(p.bytes_transferred),
                                format_bytes(p.total_bytes),
                                pct * 100.0
                            )
                            .into(),
                        );
                    }
                    TransferEvent::Completed {
                        direction,
                        peer_name,
                        total_files,
                        total_bytes,
                        avg_speed_mbps,
                        saved_dir,
                    } => {
                        ui.set_transfer_active(false);
                        ui.set_transfer_progress(1.0);
                        let msg = match direction {
                            TransferDirection::Sending => format!(
                                "Sent {total_files} file(s) ({}) to {peer_name} at {:.1} MB/s (BLAKE3 verified)",
                                format_bytes(total_bytes),
                                avg_speed_mbps
                            ),
                            TransferDirection::Receiving => format!(
                                "Received {total_files} file(s) ({}) from {peer_name} at {:.1} MB/s -> {}",
                                format_bytes(total_bytes),
                                avg_speed_mbps,
                                saved_dir
                                    .map(|d| d.display().to_string())
                                    .unwrap_or_default()
                            ),
                        };
                        ui.set_status_text(msg.into());
                    }
                    TransferEvent::Failed { direction, message } => {
                        ui.set_transfer_active(false);
                        let dir = match direction {
                            TransferDirection::Sending => "Send",
                            TransferDirection::Receiving => "Receive",
                        };
                        ui.set_status_text(format!("{dir} failed: {message}").into());
                    }
                }
            });
        }
    });

    // UI callbacks
    {
        let device_name = Arc::clone(&device_name);
        let rt = Arc::clone(&rt);
        ui.on_device_name_changed(move |new_name: SharedString| {
            let device_name = Arc::clone(&device_name);
            let name = new_name.to_string();
            rt.spawn(async move {
                *device_name.write().await = name;
            });
        });
    }

    {
        let auto_accept = Arc::clone(&auto_accept);
        let rt = Arc::clone(&rt);
        ui.on_auto_accept_toggled(move |enabled: bool| {
            let auto_accept = Arc::clone(&auto_accept);
            rt.spawn(async move {
                *auto_accept.write().await = enabled;
            });
        });
    }

    {
        let pending = Arc::clone(&pending_responder);
        let ui_weak = ui.as_weak();
        ui.on_accept_incoming(move || {
            if let Some(tx) = pending.lock().unwrap().take() {
                let _ = tx.send(true);
            }
            if let Some(ui) = ui_weak.upgrade() {
                ui.set_has_incoming_offer(false);
            }
        });
    }

    {
        let pending = Arc::clone(&pending_responder);
        let ui_weak = ui.as_weak();
        ui.on_reject_incoming(move || {
            if let Some(tx) = pending.lock().unwrap().take() {
                let _ = tx.send(false);
            }
            if let Some(ui) = ui_weak.upgrade() {
                ui.set_has_incoming_offer(false);
                ui.set_status_text("Incoming transfer declined.".into());
            }
        });
    }

    #[cfg(not(target_os = "android"))]
    {
        let save_dir = Arc::clone(&save_dir);
        let rt = Arc::clone(&rt);
        let ui_weak = ui.as_weak();
        ui.on_choose_save_dir(move || {
            let save_dir = Arc::clone(&save_dir);
            let ui_weak = ui_weak.clone();
            rt.spawn(async move {
                if let Some(handle) = rfd::AsyncFileDialog::new().pick_folder().await {
                    let path = handle.path().to_path_buf();
                    *save_dir.write().await = path.clone();
                    let _ = slint::invoke_from_event_loop(move || {
                        if let Some(ui) = ui_weak.upgrade() {
                            ui.set_save_dir(path.display().to_string().into());
                        }
                    });
                }
            });
        });
    }

    #[cfg(not(target_os = "android"))]
    {
        let rt_peer = Arc::clone(&rt);
        let dev_id = device_id.clone();
        let dev_name = Arc::clone(&device_name);
        let ev_tx = event_tx.clone();
        let ui_weak = ui.as_weak();
        ui.on_send_to_peer(move |ip_str: SharedString, port: i32, peer_name: SharedString| {
            let Ok(ip) = ip_str.parse::<IpAddr>() else { return };
            let target = SocketAddr::new(ip, port as u16);
            spawn_file_picker_and_send(
                Arc::clone(&rt_peer),
                target,
                peer_name.to_string(),
                dev_id.clone(),
                Arc::clone(&dev_name),
                ev_tx.clone(),
                ui_weak.clone(),
            );
        });
    }

    #[cfg(not(target_os = "android"))]
    {
        let rt_manual = Arc::clone(&rt);
        let dev_id = device_id;
        let dev_name = Arc::clone(&device_name);
        let ev_tx = event_tx;
        let ui_weak = ui.as_weak();
        ui.on_send_to_manual_ip(move |input: SharedString| {
            let trimmed = input.trim();
            if trimmed.is_empty() {
                return;
            }
            let target = if let Ok(sock) = trimmed.parse::<SocketAddr>() {
                sock
            } else if let Ok(ip) = trimmed.parse::<IpAddr>() {
                SocketAddr::new(ip, DEFAULT_TRANSFER_PORT)
            } else {
                if let Some(ui) = ui_weak.upgrade() {
                    ui.set_status_text(
                        format!("Invalid IP address: {trimmed} (use e.g. 192.168.1.42)").into(),
                    );
                }
                return;
            };
            spawn_file_picker_and_send(
                Arc::clone(&rt_manual),
                target,
                target.ip().to_string(),
                dev_id.clone(),
                Arc::clone(&dev_name),
                ev_tx.clone(),
                ui_weak.clone(),
            );
        });
    }

    #[cfg(target_os = "android")]
    {
        use std::collections::HashSet;

        struct AndroidPickerState {
            target: Option<(SocketAddr, String)>,
            current_dir: PathBuf,
            entries: Vec<PathBuf>,
            selected: HashSet<PathBuf>,
        }

        let picker_state = Arc::new(Mutex::new(AndroidPickerState {
            target: None,
            current_dir: PathBuf::from("/sdcard/Download"),
            entries: Vec::new(),
            selected: HashSet::new(),
        }));

        let load_dir = {
            let picker_state = Arc::clone(&picker_state);
            move |ui: &MainWindow, dir: PathBuf| {
                let mut state = picker_state.lock().unwrap();
                state.current_dir = dir.clone();
                state.entries.clear();

                let mut dirs_vec: Vec<(String, PathBuf)> = Vec::new();
                let mut files_vec: Vec<(String, PathBuf, u64)> = Vec::new();
                let mut needs_perm = false;

                match std::fs::read_dir(&dir) {
                    Ok(rd) => {
                        for entry in rd.flatten() {
                            let path = entry.path();
                            let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
                                continue;
                            };
                            if name.starts_with('.') {
                                continue;
                            }
                            if let Ok(meta) = entry.metadata() {
                                if meta.is_dir() {
                                    dirs_vec.push((name.to_string(), path));
                                } else if meta.is_file() {
                                    files_vec.push((name.to_string(), path, meta.len()));
                                }
                            }
                        }
                    }
                    Err(_) => {
                        needs_perm = true;
                    }
                }

                dirs_vec.sort_by(|a, b| a.0.to_lowercase().cmp(&b.0.to_lowercase()));
                files_vec.sort_by(|a, b| a.0.to_lowercase().cmp(&b.0.to_lowercase()));

                let mut ui_items = Vec::with_capacity(dirs_vec.len() + files_vec.len());
                for (name, path) in dirs_vec {
                    state.entries.push(path.clone());
                    ui_items.push(PickerEntry {
                        name: name.into(),
                        path: path.display().to_string().into(),
                        is_dir: true,
                        size_text: "Folder".into(),
                        selected: false,
                    });
                }
                for (name, path, size) in files_vec {
                    let is_sel = state.selected.contains(&path);
                    state.entries.push(path.clone());
                    ui_items.push(PickerEntry {
                        name: name.into(),
                        path: path.display().to_string().into(),
                        is_dir: false,
                        size_text: format_bytes(size).into(),
                        selected: is_sel,
                    });
                }

                ui.set_picker_current_dir(dir.display().to_string().into());
                ui.set_picker_needs_permission(needs_perm);
                ui.set_picker_entries(ModelRc::new(VecModel::from(ui_items)));
                ui.set_picker_selected_count(state.selected.len() as i32);
            }
        };

        // Open picker when tapping a discovered peer
        {
            let picker_state = Arc::clone(&picker_state);
            let load_dir = load_dir.clone();
            let ui_weak = ui.as_weak();
            ui.on_send_to_peer(move |ip_str: SharedString, port: i32, peer_name: SharedString| {
                let Ok(ip) = ip_str.parse::<IpAddr>() else { return };
                let target = SocketAddr::new(ip, port as u16);
                let start_dir = {
                    let mut st = picker_state.lock().unwrap();
                    st.target = Some((target, peer_name.to_string()));
                    st.selected.clear();
                    st.current_dir.clone()
                };
                if let Some(ui) = ui_weak.upgrade() {
                    ui.set_picker_target_label(format!("{peer_name} ({ip})").into());
                    ui.set_picker_open(true);
                    load_dir(&ui, start_dir);
                }
            });
        }

        // Open picker when tapping Direct IP Send
        {
            let picker_state = Arc::clone(&picker_state);
            let load_dir = load_dir.clone();
            let ui_weak = ui.as_weak();
            ui.on_send_to_manual_ip(move |input: SharedString| {
                let trimmed = input.trim();
                if trimmed.is_empty() {
                    return;
                }
                let target = if let Ok(sock) = trimmed.parse::<SocketAddr>() {
                    sock
                } else if let Ok(ip) = trimmed.parse::<IpAddr>() {
                    SocketAddr::new(ip, DEFAULT_TRANSFER_PORT)
                } else {
                    if let Some(ui) = ui_weak.upgrade() {
                        ui.set_status_text(
                            format!("Invalid IP: {trimmed} (e.g. 192.168.0.100)").into(),
                        );
                    }
                    return;
                };
                let start_dir = {
                    let mut st = picker_state.lock().unwrap();
                    st.target = Some((target, target.ip().to_string()));
                    st.selected.clear();
                    st.current_dir.clone()
                };
                if let Some(ui) = ui_weak.upgrade() {
                    ui.set_picker_target_label(target.to_string().into());
                    ui.set_picker_open(true);
                    load_dir(&ui, start_dir);
                }
            });
        }

        // Navigate into folder or shortcut
        {
            let load_dir = load_dir.clone();
            let ui_weak = ui.as_weak();
            ui.on_picker_navigate(move |path_str: SharedString| {
                if let Some(ui) = ui_weak.upgrade() {
                    load_dir(&ui, PathBuf::from(path_str.as_str()));
                }
            });
        }

        // Go up one directory (clamped at /sdcard)
        {
            let picker_state = Arc::clone(&picker_state);
            let load_dir = load_dir.clone();
            let ui_weak = ui.as_weak();
            ui.on_picker_go_up(move || {
                let parent = {
                    let st = picker_state.lock().unwrap();
                    if st.current_dir == PathBuf::from("/sdcard") {
                        PathBuf::from("/sdcard")
                    } else {
                        st.current_dir
                            .parent()
                            .map(|p| p.to_path_buf())
                            .unwrap_or_else(|| PathBuf::from("/sdcard"))
                    }
                };
                if let Some(ui) = ui_weak.upgrade() {
                    load_dir(&ui, parent);
                }
            });
        }

        // Toggle file selection
        {
            let picker_state = Arc::clone(&picker_state);
            let load_dir = load_dir.clone();
            let ui_weak = ui.as_weak();
            ui.on_picker_toggle_file(move |idx: i32| {
                let cur_dir = {
                    let mut st = picker_state.lock().unwrap();
                    if let Some(path) = st.entries.get(idx as usize).cloned() {
                        if !st.selected.remove(&path) {
                            st.selected.insert(path);
                        }
                    }
                    st.current_dir.clone()
                };
                if let Some(ui) = ui_weak.upgrade() {
                    load_dir(&ui, cur_dir);
                }
            });
        }

        // Close picker
        {
            let ui_weak = ui.as_weak();
            ui.on_picker_close(move || {
                if let Some(ui) = ui_weak.upgrade() {
                    ui.set_picker_open(false);
                }
            });
        }

        // Confirm and send selected files
        {
            let picker_state = Arc::clone(&picker_state);
            let rt_send = Arc::clone(&rt);
            let dev_id = device_id;
            let dev_name = Arc::clone(&device_name);
            let ev_tx = event_tx;
            let ui_weak = ui.as_weak();
            ui.on_picker_confirm_send(move || {
                let (target_opt, paths) = {
                    let mut st = picker_state.lock().unwrap();
                    let list: Vec<PathBuf> = st.selected.drain().collect();
                    (st.target.clone(), list)
                };
                if let Some(ui) = ui_weak.upgrade() {
                    ui.set_picker_open(false);
                }
                let Some((target, peer_name)) = target_opt else { return };
                if paths.is_empty() {
                    return;
                }
                let ui_weak_status = ui_weak.clone();
                let peer_label = peer_name.clone();
                if let Some(ui) = ui_weak_status.upgrade() {
                    ui.set_status_text(format!("Waiting for {peer_label} to accept...").into());
                }
                let dev_id = dev_id.clone();
                let dev_name = Arc::clone(&dev_name);
                let ev_tx = ev_tx.clone();
                rt_send.spawn(async move {
                    let my_name = dev_name.read().await.clone();
                    if let Err(err) =
                        send_files(target, peer_name, dev_id, my_name, paths, ev_tx.clone()).await
                    {
                        let _ = ev_tx.send(TransferEvent::Failed {
                            direction: TransferDirection::Sending,
                            message: err.to_string(),
                        });
                    }
                });
            });
        }
    }

    ui.run().expect("Slint UI event loop failed");
}

#[cfg(not(target_os = "android"))]
fn spawn_file_picker_and_send(
    rt: Arc<tokio::runtime::Runtime>,
    target: SocketAddr,
    peer_name: String,
    sender_id: String,
    sender_name: Arc<RwLock<String>>,
    event_tx: mpsc::UnboundedSender<TransferEvent>,
    ui_weak: slint::Weak<MainWindow>,
) {
    rt.spawn(async move {
        let Some(files) = rfd::AsyncFileDialog::new()
            .set_title("Select files to send via FlashDrop")
            .pick_files()
            .await
        else {
            return;
        };
        let paths: Vec<PathBuf> = files.into_iter().map(|f| f.path().to_path_buf()).collect();
        if paths.is_empty() {
            return;
        }

        let ui_weak_status = ui_weak.clone();
        let peer_label = peer_name.clone();
        let _ = slint::invoke_from_event_loop(move || {
            if let Some(ui) = ui_weak_status.upgrade() {
                ui.set_status_text(format!("Waiting for {peer_label} to accept...").into());
            }
        });

        let my_name = sender_name.read().await.clone();
        if let Err(err) = send_files(target, peer_name, sender_id, my_name, paths, event_tx.clone()).await {
            let _ = event_tx.send(TransferEvent::Failed {
                direction: TransferDirection::Sending,
                message: err.to_string(),
            });
        }
    });
}

fn format_bytes(bytes: u64) -> String {
    const KB: f64 = 1024.0;
    const MB: f64 = KB * 1024.0;
    const GB: f64 = MB * 1024.0;
    let b = bytes as f64;
    if b >= GB {
        format!("{:.2} GB", b / GB)
    } else if b >= MB {
        format!("{:.2} MB", b / MB)
    } else if b >= KB {
        format!("{:.1} KB", b / KB)
    } else {
        format!("{bytes} B")
    }
}
