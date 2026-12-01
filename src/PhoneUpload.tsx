import { useEffect, useMemo, useRef, useState } from "react";
import { invoke } from "@tauri-apps/api/core";
import { QRCodeCanvas } from "qrcode.react";

type PairingInfo = {
  token: string;
  phone_url: string;
  desktop_ws_url: string;
  expires_epoch_ms: number;
};

type Meta = {
  t: "meta";
  name: string;
  size: number;
  mime: string;
};

type Done = { t: "done" };

type WriterOpened = { path: string };

type WriterProgress = { received: number; expected: number };

const MAX_EXPECTED_BYTES = 2 * 1024 * 1024 * 1024;

export default function PhoneUpload() {
  const [pairing, setPairing] = useState<PairingInfo | null>(null);
  const [status, setStatus] = useState<string>("");
  const [progress, setProgress] = useState<WriterProgress | null>(null);
  const [outputPath, setOutputPath] = useState<string>("");
  const [expiresIn, setExpiresIn] = useState<number>(0);

  const wsRef = useRef<WebSocket | null>(null);
  const pcRef = useRef<RTCPeerConnection | null>(null);
  const dcRef = useRef<RTCDataChannel | null>(null);

  const expiresAt = pairing?.expires_epoch_ms || 0;
  useEffect(() => {
    if (!expiresAt) return;
    const tick = () => {
      const ms = expiresAt - Date.now();
      setExpiresIn(Math.max(0, Math.floor(ms / 1000)));
    };
    tick();
    const id = window.setInterval(tick, 250);
    return () => window.clearInterval(id);
  }, [expiresAt]);

  const canStart = useMemo(() => true, []);

  async function cleanup() {
    try {
      wsRef.current?.close();
    } catch (_) {}
    wsRef.current = null;

    try {
      dcRef.current?.close();
    } catch (_) {}
    dcRef.current = null;

    try {
      pcRef.current?.close();
    } catch (_) {}
    pcRef.current = null;
  }

  useEffect(() => {
    return () => {
      void cleanup();
    };
  }, []);

  async function start() {
    if (!canStart) return;

    setStatus("Starting pairing server...");
    setOutputPath("");
    setProgress(null);

    await cleanup();

    const info = (await invoke("start_pairing")) as PairingInfo;
    setPairing(info);
    setStatus("Scan QR with your phone camera.");

    const ws = new WebSocket(info.desktop_ws_url);
    wsRef.current = ws;

    let pc: RTCPeerConnection;
    try {
      pc = new RTCPeerConnection({ iceServers: [] });
    } catch (e: any) {
      setStatus(`Failed to create RTCPeerConnection: ${String(e?.message || e)}`);
      return;
    }
    pcRef.current = pc;

    let lastOffer: RTCSessionDescriptionInit | null = null;

    pc.onconnectionstatechange = () => {
      // Helpful for debugging; keep UI concise.
      if (pc.connectionState === "failed") {
        setStatus("WebRTC connection failed");
      }
    };

    pc.oniceconnectionstatechange = () => {
      if (pc.iceConnectionState === "failed") {
        setStatus("ICE failed (LAN candidate exchange issue)");
      }
    };

    pc.onicecandidate = (ev) => {
      if (ev.candidate && ws.readyState === WebSocket.OPEN) {
        const c = (ev.candidate as any).toJSON ? (ev.candidate as any).toJSON() : ev.candidate;
        ws.send(JSON.stringify({ t: "ice", c }));
      }
    };

    let dc: RTCDataChannel;
    try {
      dc = pc.createDataChannel("xfer", { ordered: true });
    } catch (e: any) {
      setStatus(`Failed to create DataChannel: ${String(e?.message || e)}`);
      return;
    }
    dcRef.current = dc;
    dc.binaryType = "arraybuffer";

    let writerOpen = false;
    let chain = Promise.resolve<void>(undefined);

    async function ensureWriter(meta: Meta) {
      if (writerOpen) return;

      if (!meta.size || meta.size <= 0) {
        throw new Error("Missing size");
      }
      if (meta.size > MAX_EXPECTED_BYTES) {
        throw new Error("File too large");
      }
      if (!meta.mime || !meta.mime.startsWith("video/")) {
        throw new Error("Invalid mime");
      }

      const opened = (await invoke("open_upload_writer", {
        token: info.token,
        meta: { name: meta.name, size: meta.size, mime: meta.mime },
      })) as WriterOpened;

      setOutputPath(opened.path);
      setProgress({ received: 0, expected: meta.size });
      writerOpen = true;
    }

    async function appendChunk(buf: ArrayBuffer) {
      const data = new Uint8Array(buf);
      const tauriCoreInvoke = (window as unknown as { __TAURI__?: any })?.__TAURI__?.core
        ?.invoke as ((cmd: string, payload?: any, opts?: any) => Promise<any>) | undefined;
      if (!tauriCoreInvoke) {
        throw new Error("Tauri core invoke not available");
      }

      const p = (await tauriCoreInvoke(
        "append_upload_chunk_raw",
        data,
        { headers: { "X-Token": info.token } },
      )) as WriterProgress;
      setProgress(p);
    }

    async function closeWriter() {
      const closed = (await invoke("close_upload_writer", {
        token: info.token,
      })) as WriterOpened;
      setOutputPath(closed.path);
    }

    dc.onopen = () => {
      setStatus("Desktop ready. Waiting for phone to select a video...");
    };

    dc.onmessage = (ev) => {
      chain = chain
        .then(async () => {
          if (typeof ev.data === "string") {
            const parsed = JSON.parse(ev.data) as Meta | Done;
            if (parsed.t === "meta") {
              setStatus("Receiving... (metadata)");
              await ensureWriter(parsed);
              return;
            }
            if (parsed.t === "done") {
              setStatus("Finalizing...");
              await closeWriter();
              setStatus("Upload complete.");
              return;
            }
            return;
          }

          if (ev.data instanceof ArrayBuffer) {
            if (!writerOpen) {
              throw new Error("Received bytes before meta");
            }
            await appendChunk(ev.data);
            return;
          }

          if (ev.data instanceof Blob) {
            if (!writerOpen) {
              throw new Error("Received bytes before meta");
            }
            const buf = await ev.data.arrayBuffer();
            await appendChunk(buf);
            return;
          }
        })
        .catch((e: any) => {
          setStatus(`Error: ${String(e?.message || e)}`);
        });
    };

    dc.onerror = () => setStatus("DataChannel error");
    dc.onclose = () => setStatus("DataChannel closed");

    ws.onopen = async () => {
      setStatus("Signaling socket open. Creating offer...");
      try {
        if (!lastOffer) {
          const offer = await pc.createOffer();
          await pc.setLocalDescription(offer);
          lastOffer = offer;
        }
        ws.send(JSON.stringify({ t: "offer", sdp: lastOffer }));
        setStatus("Offer sent. Waiting for phone...");
      } catch (e: any) {
        setStatus(`Failed to create/send offer: ${String(e?.message || e)}`);
      }
    };

    ws.onmessage = async (ev) => {
      let msg: any;
      try {
        msg = JSON.parse(ev.data);
      } catch (_) {
        return;
      }

      if (msg.t === "answer" && msg.sdp) {
        await pc.setRemoteDescription(msg.sdp);
        return;
      }

      if (msg.t === "ready") {
        setStatus("Phone connected. Sending offer...");
        try {
          if (!lastOffer) {
            const offer = await pc.createOffer();
            await pc.setLocalDescription(offer);
            lastOffer = offer;
          }
          ws.send(JSON.stringify({ t: "offer", sdp: lastOffer }));
          setStatus("Offer sent. Waiting for answer...");
        } catch (e: any) {
          setStatus(`Failed to send offer: ${String(e?.message || e)}`);
        }
        return;
      }

      if (msg.t === "ice" && msg.c) {
        try {
          await pc.addIceCandidate(msg.c);
        } catch (_) {}
        return;
      }

      if (msg.t === "done") {
        setStatus("Session consumed.");
      }
    };

    ws.onerror = () => setStatus("Signaling error (desktop WS)");
    ws.onclose = () => {
      // Server may shut down after done/expiry.
    };
  }

  return (
    <section style={{ marginTop: 16 }}>
      <h2>Upload from phone</h2>

      <button onClick={() => void start()} disabled={!canStart}>
        Upload from phone
      </button>

      {pairing ? (
        <div style={{ marginTop: 16 }}>
          <div>
            <strong>Status:</strong> {status}
          </div>
          <div>
            <strong>Expires in:</strong> {expiresIn}s
          </div>

          <div style={{ marginTop: 12 }}>
            <QRCodeCanvas value={pairing.phone_url} size={220} />
          </div>

          <div style={{ marginTop: 12 }}>
            <div>
              <strong>Phone URL:</strong>
            </div>
            <div style={{ wordBreak: "break-all" }}>{pairing.phone_url}</div>
          </div>

          {progress ? (
            <div style={{ marginTop: 12 }}>
              <div>
                <strong>Progress:</strong> {progress.received} / {progress.expected} bytes
              </div>
            </div>
          ) : null}

          {outputPath ? (
            <div style={{ marginTop: 12 }}>
              <div>
                <strong>Saved to:</strong>
              </div>
              <div style={{ wordBreak: "break-all" }}>{outputPath}</div>
            </div>
          ) : null}
        </div>
      ) : (
        <div style={{ marginTop: 16 }}>{status}</div>
      )}
    </section>
  );
}
