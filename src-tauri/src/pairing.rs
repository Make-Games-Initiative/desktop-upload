use axum::{
    extract::{
        ws::{Message, WebSocket, WebSocketUpgrade},
        Path, Query, State,
    },
    http::{header, HeaderValue, StatusCode},
    response::{IntoResponse, Response},
    routing::get,
    Router,
};
use futures_util::{SinkExt, StreamExt};
use local_ip_address::local_ip;
use serde::{Deserialize, Serialize};
use std::{
    collections::HashMap,
    net::{IpAddr, Ipv4Addr},
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{
    net::TcpListener,
    sync::{mpsc, oneshot, Mutex},
};
use uuid::Uuid;

#[derive(Clone, Serialize)]
pub struct PairingInfo {
    pub token: String,
    pub phone_url: String,
    pub desktop_ws_url: String,
    pub expires_epoch_ms: u64,
}

#[derive(Clone)]
pub struct PairingManager {
    inner: Arc<Mutex<PairingManagerInner>>,
}

struct PairingManagerInner {
    running: Option<RunningServer>,
}

struct RunningServer {
    state: Arc<ServerState>,
    shutdown: Arc<Mutex<Option<oneshot::Sender<()>>>>,
}

#[derive(Clone)]
struct ServerState {
    sessions: Arc<Mutex<HashMap<String, Session>>>,
    shutdown: Arc<Mutex<Option<oneshot::Sender<()>>>>,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Role {
    Desktop,
    Phone,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum SessionStatus {
    New,
    InUse,
    Consumed,
}

struct Peer {
    id: String,
    tx: mpsc::UnboundedSender<Message>,
}

struct Session {
    expires_at_ms: u64,
    status: SessionStatus,
    desktop: Option<Peer>,
    phone: Option<Peer>,
    pending_to_desktop: Vec<String>,
    pending_to_phone: Vec<String>,
}

#[derive(Deserialize)]
struct WsQuery {
    role: String,
}

fn epoch_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or(Duration::from_secs(0))
        .as_millis() as u64
}

fn headers_harden(resp: &mut Response, content_type: &'static str) {
    let headers = resp.headers_mut();
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static(content_type),
    );
    headers.insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("no-store"),
    );
    headers.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    headers.insert(
        header::CONTENT_SECURITY_POLICY,
        HeaderValue::from_static(
            "default-src 'self'; object-src 'none'; base-uri 'none'; frame-ancestors 'none'",
        ),
    );
}

impl PairingManager {
    pub fn new() -> Self {
        Self {
            inner: Arc::new(Mutex::new(PairingManagerInner { running: None })),
        }
    }

    pub async fn start_pairing(&self) -> Result<PairingInfo, String> {
        let mut inner = self.inner.lock().await;

        if let Some(prev) = inner.running.take() {
            try_shutdown(prev.shutdown.clone()).await;
        }

        let listener = TcpListener::bind(("0.0.0.0", 0))
            .await
            .map_err(|e| e.to_string())?;
        let local_addr = listener.local_addr().map_err(|e| e.to_string())?;
        let port = local_addr.port();

        let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
        let shutdown = Arc::new(Mutex::new(Some(shutdown_tx)));

        let state = Arc::new(ServerState {
            sessions: Arc::new(Mutex::new(HashMap::new())),
            shutdown: shutdown.clone(),
        });

        let app = Router::new()
            .route("/p/:token", get(phone_page))
            .route("/phone.js", get(phone_js))
            .route("/ws/:token", get(ws_handler))
            .with_state(state.clone());

        tauri::async_runtime::spawn({
            async move {
                let _ = axum::serve(listener, app)
                    .with_graceful_shutdown(async move {
                        let _ = shutdown_rx.await;
                    })
                    .await;
            }
        });

        tauri::async_runtime::spawn({
            let state = state.clone();
            async move {
                let mut interval = tokio::time::interval(Duration::from_secs(2));
                loop {
                    interval.tick().await;
                    let now = epoch_ms();
                    let mut sessions = state.sessions.lock().await;
                    let mut remove_keys = Vec::new();
                    for (k, s) in sessions.iter() {
                        if now > s.expires_at_ms {
                            remove_keys.push(k.clone());
                        }
                    }
                    for k in remove_keys {
                        sessions.remove(&k);
                    }
                    if sessions.is_empty() {
                        drop(sessions);
                        try_shutdown(state.shutdown.clone()).await;
                        break;
                    }
                }
            }
        });

        let token = Uuid::new_v4().to_string();
        let now = epoch_ms();
        let expires_at_ms = now + Duration::from_secs(10 * 60).as_millis() as u64;

        {
            let mut sessions = state.sessions.lock().await;
            sessions.insert(
                token.clone(),
                Session {
                    expires_at_ms,
                    status: SessionStatus::New,
                    desktop: None,
                    phone: None,
                    pending_to_desktop: Vec::new(),
                    pending_to_phone: Vec::new(),
                },
            );
        }

        let lan_ip = match local_ip() {
            Ok(IpAddr::V4(ip)) => ip,
            Ok(IpAddr::V6(_)) => Ipv4Addr::LOCALHOST,
            Err(_) => Ipv4Addr::LOCALHOST,
        };

        inner.running = Some(RunningServer { state, shutdown });

        Ok(PairingInfo {
            token: token.clone(),
            phone_url: format!("http://{}:{}/p/{}", lan_ip, port, token),
            desktop_ws_url: format!("ws://127.0.0.1:{}/ws/{}?role=desktop", port, token),
            expires_epoch_ms: expires_at_ms,
        })
    }

    pub async fn assert_token_valid(&self, token: &str) -> Result<(), String> {
        let inner = self.inner.lock().await;
        let running = inner
            .running
            .as_ref()
            .ok_or_else(|| "pairing server not running".to_string())?;
        let state = running.state.clone();
        drop(inner);

        validate_token(&state, token)
            .await
            .map_err(|code| format!("token invalid ({})", code.as_u16()))
    }
}

async fn try_shutdown(shutdown: Arc<Mutex<Option<oneshot::Sender<()>>>>) {
    let mut guard = shutdown.lock().await;
    if let Some(tx) = guard.take() {
        let _ = tx.send(());
    }
}

async fn validate_token(state: &ServerState, token: &str) -> Result<(), StatusCode> {
    let now = epoch_ms();
    let sessions = state.sessions.lock().await;
    let s = sessions.get(token).ok_or(StatusCode::GONE)?;
    if now > s.expires_at_ms {
        return Err(StatusCode::GONE);
    }
    if s.status == SessionStatus::Consumed {
        return Err(StatusCode::GONE);
    }
    Ok(())
}

async fn phone_page(
    State(state): State<Arc<ServerState>>,
    Path(token): Path<String>,
) -> Response {
    println!("[pairing] GET /p/{}", token);
    match validate_token(&state, &token).await {
        Ok(()) => {}
        Err(code) => return (code, "invalid").into_response(),
    }

    let html = format!(
        r#"<!doctype html>
<html lang="en">
  <head>
    <meta charset="utf-8" />
    <meta name="viewport" content="width=device-width, initial-scale=1" />
    <title>Upload video</title>
  </head>
  <body data-token="{token}">
    <h1>Send a video to desktop</h1>
    <input id="file" type="file" accept="video/*" />
    <button id="send" type="button">Send</button>
    <pre id="status"></pre>
    <script src="/phone.js" defer></script>
  </body>
</html>"#,
        token = token
    );

    let mut resp = (StatusCode::OK, html).into_response();
    headers_harden(&mut resp, "text/html; charset=utf-8");
    resp
}

async fn phone_js() -> Response {
    let js = r#"(function () {
  const statusEl = document.getElementById('status');
  const fileEl = document.getElementById('file');
  const sendBtn = document.getElementById('send');
  const token = (document.body && document.body.dataset && document.body.dataset.token) ? document.body.dataset.token : '';

  function setStatus(s) {
    if (statusEl) statusEl.textContent = String(s);
  }

  if (!token) {
    setStatus('Missing token.');
    return;
  }

  if (sendBtn) sendBtn.disabled = true;

  const wsProto = location.protocol === 'https:' ? 'wss' : 'ws';
  const wsUrl = wsProto + '://' + location.host + '/ws/' + encodeURIComponent(token) + '?role=phone';
  const ws = new WebSocket(wsUrl);

  let pc;
  try {
    pc = new RTCPeerConnection({ iceServers: [] });
  } catch (e) {
    setStatus('Failed to create RTCPeerConnection: ' + String(e && e.message ? e.message : e));
    return;
  }
  let dc = null;

  pc.onicecandidate = (ev) => {
    if (ev.candidate) {
      const c = ev.candidate.toJSON ? ev.candidate.toJSON() : ev.candidate;
      ws.send(JSON.stringify({ t: 'ice', c }));
    }
  };

  pc.ondatachannel = (ev) => {
    dc = ev.channel;
    dc.binaryType = 'arraybuffer';
    dc.onopen = () => {
      if (sendBtn) sendBtn.disabled = false;
      setStatus('Paired. Select a video and tap Send.');
    };
    dc.onclose = () => setStatus('DataChannel closed.');
    dc.onerror = () => setStatus('DataChannel error.');
  };

  ws.onopen = () => {
    setStatus('Connected. Waiting for desktop…');
    try { ws.send(JSON.stringify({ t: 'ready' })); } catch (_) {}
  };

  ws.onmessage = async (ev) => {
    let msg;
    try { msg = JSON.parse(ev.data); } catch (_) { return; }
    if (msg.t === 'offer' && msg.sdp) {
      setStatus('Offer received. Creating answer...');
      try {
        await pc.setRemoteDescription(msg.sdp);
        const answer = await pc.createAnswer();
        await pc.setLocalDescription(answer);
        ws.send(JSON.stringify({ t: 'answer', sdp: answer }));
        setStatus('Answer sent. Waiting for DataChannel...');
      } catch (e) {
        setStatus('Failed to handle offer: ' + String(e && e.message ? e.message : e));
      }
      return;
    }
    if (msg.t === 'ice' && msg.c) {
      try { await pc.addIceCandidate(msg.c); } catch (e) { setStatus('ICE error: ' + String(e && e.message ? e.message : e)); }
      return;
    }
  };

  ws.onclose = () => setStatus('Signaling disconnected.');
  ws.onerror = () => setStatus('Signaling error.');

  function waitForBufferedLow() {
    if (!dc) return Promise.resolve();
    if (dc.bufferedAmount <= dc.bufferedAmountLowThreshold) return Promise.resolve();
    return new Promise((resolve) => {
      const onlow = () => {
        dc.removeEventListener('bufferedamountlow', onlow);
        resolve();
      };
      dc.addEventListener('bufferedamountlow', onlow);
    });
  }

  async function sendFile(file) {
    if (!dc || dc.readyState !== 'open') {
      setStatus('Not paired yet.');
      return;
    }

    const chunkSize = 256 * 1024;
    dc.bufferedAmountLowThreshold = 1024 * 1024;

    dc.send(JSON.stringify({ t: 'meta', name: file.name || 'video', size: file.size, mime: file.type || 'video/*' }));

    let sent = 0;
    for (let off = 0; off < file.size; off += chunkSize) {
      const blob = file.slice(off, off + chunkSize);
      const buf = await blob.arrayBuffer();
      dc.send(buf);
      sent += buf.byteLength;

      if (dc.bufferedAmount > 8 * 1024 * 1024) {
        await waitForBufferedLow();
      }
      setStatus('Sending… ' + sent + ' / ' + file.size + ' bytes');
    }

    dc.send(JSON.stringify({ t: 'done' }));
    try { ws.send(JSON.stringify({ t: 'done' })); } catch (_) {}
    setStatus('Done.');
  }

  if (sendBtn) {
    sendBtn.addEventListener('click', async () => {
      const file = fileEl && fileEl.files && fileEl.files[0] ? fileEl.files[0] : null;
      if (!file) {
        setStatus('Select a video first.');
        return;
      }
      await sendFile(file);
    });
  }
})();"#;

    let mut resp = (StatusCode::OK, js).into_response();
    headers_harden(&mut resp, "application/javascript; charset=utf-8");
    resp
}

async fn ws_handler(
    ws: WebSocketUpgrade,
    State(state): State<Arc<ServerState>>,
    Path(token): Path<String>,
    Query(q): Query<WsQuery>,
) -> Response {
    let role = match q.role.as_str() {
        "desktop" => Role::Desktop,
        "phone" => Role::Phone,
        _ => return (StatusCode::BAD_REQUEST, "bad role").into_response(),
    };

    println!("[pairing] WS connect token={} role={}", token, q.role);

    match validate_token(&state, &token).await {
        Ok(()) => {}
        Err(code) => return (code, "invalid").into_response(),
    }

    let (tx, rx) = mpsc::unbounded_channel::<Message>();
    let peer_id = Uuid::new_v4().to_string();

    {
        let mut sessions = state.sessions.lock().await;
        let s = match sessions.get_mut(&token) {
            Some(s) => s,
            None => return (StatusCode::NOT_FOUND, "invalid").into_response(),
        };

        let now = epoch_ms();
        if now > s.expires_at_ms || s.status == SessionStatus::Consumed {
            return (StatusCode::GONE, "invalid").into_response();
        }

        match role {
            Role::Desktop => {
                if s.desktop.is_some() {
                    return (StatusCode::FORBIDDEN, "in use").into_response();
                }
                s.desktop = Some(Peer {
                    id: peer_id.clone(),
                    tx: tx.clone(),
                });
                s.status = SessionStatus::InUse;
                for msg in s.pending_to_desktop.drain(..) {
                    let _ = tx.send(Message::Text(msg));
                }
            }
            Role::Phone => {
                if s.phone.is_some() {
                    return (StatusCode::FORBIDDEN, "in use").into_response();
                }
                s.phone = Some(Peer {
                    id: peer_id.clone(),
                    tx: tx.clone(),
                });
                s.status = SessionStatus::InUse;
                for msg in s.pending_to_phone.drain(..) {
                    let _ = tx.send(Message::Text(msg));
                }
            }
        }
    }

    ws.on_upgrade(move |socket| handle_ws(state, token, role, peer_id, socket, rx))
}

async fn handle_ws(
    state: Arc<ServerState>,
    token: String,
    role: Role,
    peer_id: String,
    socket: WebSocket,
    mut outgoing: mpsc::UnboundedReceiver<Message>,
) {
    let (mut ws_tx, mut ws_rx) = socket.split();

    let send_task = tauri::async_runtime::spawn(async move {
        while let Some(msg) = outgoing.recv().await {
            if ws_tx.send(msg).await.is_err() {
                break;
            }
        }
    });

    while let Some(Ok(msg)) = ws_rx.next().await {
        match msg {
            Message::Text(text) => {
                println!(
                    "[pairing] WS msg token={} role={:?} len={}",
                    token,
                    role,
                    text.len()
                );
                if is_done_message(&text) {
                    mark_consumed_and_close(state.clone(), &token).await;
                    break;
                } else {
                    relay_text(state.clone(), &token, role, text).await;
                }
            }
            Message::Close(_) => break,
            _ => {}
        }
    }

    detach_peer(state.clone(), &token, role, &peer_id).await;
    println!("[pairing] WS disconnect token={} role={:?}", token, role);
    send_task.abort();
}

fn is_done_message(text: &str) -> bool {
    if let Ok(v) = serde_json::from_str::<serde_json::Value>(text) {
        if let Some(t) = v.get("t").and_then(|x| x.as_str()) {
            return t == "done";
        }
    }
    false
}

async fn relay_text(state: Arc<ServerState>, token: &str, from: Role, text: String) {
    let mut sessions = state.sessions.lock().await;
    let s = match sessions.get_mut(token) {
        Some(s) => s,
        None => return,
    };

    let now = epoch_ms();
    if now > s.expires_at_ms || s.status == SessionStatus::Consumed {
        return;
    }

    match from {
        Role::Desktop => {
            if let Some(peer) = &s.phone {
                let _ = peer.tx.send(Message::Text(text));
            } else {
                s.pending_to_phone.push(text);
            }
        }
        Role::Phone => {
            if let Some(peer) = &s.desktop {
                let _ = peer.tx.send(Message::Text(text));
            } else {
                s.pending_to_desktop.push(text);
            }
        }
    }
}

async fn mark_consumed_and_close(state: Arc<ServerState>, token: &str) {
    let mut sessions = state.sessions.lock().await;
    let s = match sessions.get_mut(token) {
        Some(s) => s,
        None => return,
    };

    if s.status == SessionStatus::Consumed {
        return;
    }

    s.status = SessionStatus::Consumed;
    s.expires_at_ms = epoch_ms() + Duration::from_secs(30).as_millis() as u64;

    let done = Message::Text("{\"t\":\"done\"}".to_string());
    if let Some(peer) = &s.desktop {
        let _ = peer.tx.send(done.clone());
        let _ = peer.tx.send(Message::Close(None));
    }
    if let Some(peer) = &s.phone {
        let _ = peer.tx.send(done);
        let _ = peer.tx.send(Message::Close(None));
    }
}

async fn detach_peer(state: Arc<ServerState>, token: &str, role: Role, peer_id: &str) {
    let mut sessions = state.sessions.lock().await;
    let s = match sessions.get_mut(token) {
        Some(s) => s,
        None => return,
    };

    match role {
        Role::Desktop => {
            if let Some(p) = &s.desktop {
                if p.id == peer_id {
                    s.desktop = None;
                }
            }
        }
        Role::Phone => {
            if let Some(p) = &s.phone {
                if p.id == peer_id {
                    s.phone = None;
                }
            }
        }
    }

    if s.status == SessionStatus::InUse && s.desktop.is_none() && s.phone.is_none() {
        s.status = SessionStatus::New;
    }
}
