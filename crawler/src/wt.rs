//! WebTorrent: the BitTorrent wire protocol over WebRTC data channels. Peers are found through a
//! WebSocket tracker: our SDP offers ride on an announce, the tracker hands them to peers of that
//! infohash, their answers come back on the same socket. One socket per tracker is shared by all
//! lookups; answers are routed by offer_id. Non-trickle ICE: an offer is sent once gathering is done.

use crate::meta::Io;
use bytes::BytesMut;
use futures_util::{SinkExt, StreamExt};
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::{mpsc, oneshot};
use tokio_tungstenite::tungstenite::Message;
use webrtc::data_channel::{DataChannel, DataChannelEvent};
use webrtc::peer_connection::{
    PeerConnection, PeerConnectionBuilder, PeerConnectionEventHandler, RTCConfigurationBuilder,
    RTCIceGatheringState, RTCIceServer, RTCSessionDescription,
};
use webrtc::runtime::TokioRuntime;

#[derive(Default)]
pub struct WtStats {
    pub lookups: AtomicU64,
    pub offers: AtomicU64,
    pub answers: AtomicU64,
    pub open: AtomicU64,
    pub ws_reconnects: AtomicU64,
}

impl WtStats {
    pub fn json(&self) -> serde_json::Value {
        let g = |a: &AtomicU64| a.load(Relaxed);
        serde_json::json!({"lookups": g(&self.lookups), "offers": g(&self.offers), "answers": g(&self.answers),
            "open": g(&self.open), "ws_reconnects": g(&self.ws_reconnects)})
    }
}

type Answers = Arc<Mutex<HashMap<[u8; 20], oneshot::Sender<String>>>>;

pub struct Wt {
    out: mpsc::UnboundedSender<String>,
    answers: Answers,
    peer_id: [u8; 20],
    stun: Vec<String>,
    bind_ip: String,
    pub stats: WtStats,
}

fn latin1(b: &[u8]) -> String { b.iter().map(|&c| c as char).collect() }
fn from_latin1(s: &str) -> Option<Vec<u8>> { s.chars().map(|c| u8::try_from(c as u32).ok()).collect() }

/// Local IP the default route uses (no packet is sent), for the ICE host candidate.
fn local_ip() -> String {
    std::net::UdpSocket::bind("0.0.0.0:0").and_then(|s| { s.connect("8.8.8.8:53")?; s.local_addr() })
        .map(|a| a.ip().to_string()).unwrap_or_else(|_| "0.0.0.0".into())
}

impl Wt {
    /// Connects to a ws:// or wss:// tracker and keeps the socket up (reconnecting) in the background.
    pub fn start(url: String, peer_id: [u8; 20], local: bool) -> Arc<Wt> {
        let (out, mut out_rx) = mpsc::unbounded_channel::<String>();
        let answers: Answers = Arc::new(Mutex::new(HashMap::new()));
        let wt = Arc::new(Wt {
            out, answers: answers.clone(), peer_id,
            stun: if local { vec![] } else { vec!["stun:stun.l.google.com:19302".into()] },
            // node-datachannel (libjuice) offers no loopback candidates, so even local tests use the LAN address
            bind_ip: local_ip(),
            stats: WtStats::default(),
        });
        let w2 = wt.clone();
        tokio::spawn(async move {
            loop {
                let Ok(Ok((ws, _))) = tokio::time::timeout(Duration::from_secs(10), tokio_tungstenite::connect_async(url.as_str())).await else {
                    tokio::time::sleep(Duration::from_secs(5)).await;
                    w2.stats.ws_reconnects.fetch_add(1, Relaxed);
                    continue;
                };
                let (mut tx, mut rx) = ws.split();
                loop {
                    tokio::select! {
                        m = out_rx.recv() => {
                            let Some(m) = m else { return };
                            if tx.send(Message::text(m)).await.is_err() { break; }
                        }
                        m = rx.next() => {
                            let Some(Ok(m)) = m else { break };
                            let Ok(text) = m.into_text() else { continue };
                            let Ok(v) = serde_json::from_str::<serde_json::Value>(&text) else { continue };
                            let (Some(sdp), Some(oid)) = (v["answer"]["sdp"].as_str(), v["offer_id"].as_str()) else { continue };
                            let Some(oid) = from_latin1(oid).and_then(|b| <[u8; 20]>::try_from(b).ok()) else { continue };
                            if let Some(tx) = answers.lock().unwrap().remove(&oid) { let _ = tx.send(sdp.to_string()); }
                        }
                    }
                }
                w2.stats.ws_reconnects.fetch_add(1, Relaxed);
                tokio::time::sleep(Duration::from_secs(2)).await;
            }
        });
        wt
    }

    /// Announces ih with n offers and returns the first data channel that opens, as a byte stream.
    pub async fn connect(self: &Arc<Self>, ih: &[u8; 20], n: usize, timeout: Duration) -> Option<Box<dyn Io>> {
        self.stats.lookups.fetch_add(1, Relaxed);
        let (open_tx, mut open_rx) = mpsc::channel::<Box<dyn Io>>(1);
        let mut offers = vec![];
        let mut ids = vec![];
        for _ in 0..n {
            let oid: [u8; 20] = rand::random();
            let (atx, arx) = oneshot::channel::<String>();
            let Some(sdp) = self.offer(oid, arx, open_tx.clone(), timeout).await else { continue };
            self.answers.lock().unwrap().insert(oid, atx);
            ids.push(oid);
            offers.push(serde_json::json!({"offer": {"type": "offer", "sdp": sdp}, "offer_id": latin1(&oid)}));
        }
        if offers.is_empty() { return None; }
        self.stats.offers.fetch_add(offers.len() as u64, Relaxed);
        let ann = serde_json::json!({"action": "announce", "info_hash": latin1(ih), "peer_id": latin1(&self.peer_id),
            "numwant": offers.len(), "uploaded": 0, "downloaded": 0, "left": 1, "event": "started", "offers": offers});
        let _ = self.out.send(ann.to_string());
        drop(open_tx);
        let r = tokio::time::timeout(timeout, open_rx.recv()).await.ok().flatten();
        let mut a = self.answers.lock().unwrap();
        for id in ids { a.remove(&id); }
        r
    }

    /// Builds one peer connection with a data channel; once the tracker relays an answer, the
    /// channel's stream is sent on open_tx. Returns the offer SDP.
    async fn offer(self: &Arc<Self>, _oid: [u8; 20], answer: oneshot::Receiver<String>, open_tx: mpsc::Sender<Box<dyn Io>>, life: Duration) -> Option<String> {
        let (gtx, mut grx) = mpsc::channel::<()>(1);
        let ice = if self.stun.is_empty() { vec![] } else { vec![RTCIceServer { urls: self.stun.clone(), ..Default::default() }] };
        let pc = PeerConnectionBuilder::new()
            .with_configuration(RTCConfigurationBuilder::new().with_ice_servers(ice).build())
            .with_handler(Arc::new(Gather(gtx)))
            .with_runtime(Arc::new(TokioRuntime))
            .with_udp_addrs(vec![format!("{}:0", self.bind_ip)])
            .build().await.ok()?;
        let dc = pc.create_data_channel("bdx", None).await.ok()?;
        let offer = pc.create_offer(None).await.ok()?;
        pc.set_local_description(offer).await.ok()?;
        let _ = tokio::time::timeout(Duration::from_secs(3), grx.recv()).await;
        let sdp = pc.local_description().await?.sdp;
        let stats = self.clone();
        tokio::spawn(async move {
            // keep the connection alive until the answer is in and the channel has opened or timed out
            let Ok(Ok(ans)) = tokio::time::timeout(life, answer).await else { let _ = pc.close().await; return };
            stats.stats.answers.fetch_add(1, Relaxed);
            let Ok(desc) = RTCSessionDescription::answer(ans) else { let _ = pc.close().await; return };
            if pc.set_remote_description(desc).await.is_err() { let _ = pc.close().await; return; }
            let opened = tokio::time::timeout(life, async {
                loop {
                    match dc.poll().await {
                        Some(DataChannelEvent::OnOpen) => return true,
                        Some(DataChannelEvent::OnClose) | None => return false,
                        _ => {}
                    }
                }
            }).await.unwrap_or(false);
            if !opened { let _ = pc.close().await; return; }
            stats.stats.open.fetch_add(1, Relaxed);
            let (mine, theirs) = tokio::io::duplex(1 << 16);
            if open_tx.send(Box::new(mine)).await.is_err() { let _ = pc.close().await; return; }
            pump(dc, theirs).await;
            let _ = pc.close().await;
        });
        Some(sdp)
    }
}

/// Moves bytes between a data channel and the caller's duplex until either side closes.
async fn pump(dc: Arc<dyn DataChannel>, io: tokio::io::DuplexStream) {
    let (mut r, mut w) = tokio::io::split(io);
    let dc2 = dc.clone();
    let up = async move {
        let mut b = vec![0u8; 16384];
        loop {
            let Ok(n) = r.read(&mut b).await else { break };
            if n == 0 || dc2.send(BytesMut::from(&b[..n])).await.is_err() { break; }
        }
    };
    let down = async move {
        loop {
            match dc.poll().await {
                Some(DataChannelEvent::OnMessage(m)) => { if w.write_all(&m.data).await.is_err() { break; } }
                Some(DataChannelEvent::OnClose) | None => break,
                _ => {}
            }
        }
    };
    tokio::select! { _ = up => {}, _ = down => {} }
}

struct Gather(mpsc::Sender<()>);

#[async_trait::async_trait]
impl PeerConnectionEventHandler for Gather {
    async fn on_ice_gathering_state_change(&self, state: RTCIceGatheringState) {
        if state == RTCIceGatheringState::Complete { let _ = self.0.try_send(()); }
    }
}

