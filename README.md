# desktop-upload

A Tauri 2 desktop app that receives video files (up to 2 GB) from a phone on the same local
network.

1. The desktop app starts a pairing session and shows a QR code.
2. The phone scans it and opens a small page served by the app over HTTP on the LAN.
3. The phone and the desktop set up a WebRTC data channel, using the app's
   WebSocket endpoint for signalling. No ICE/STUN/TURN servers are configured
   (`iceServers: []`), so traffic stays on the local network.
4. The video is streamed in chunks and written to `phone_uploads/` in the app's
   data directory, with the file name sanitised.

A pairing token stops working after one completed transfer or after 10 minutes,
whichever comes first. The pairing server binds a random port and shuts down when
the session ends or expires.

## Requirements

- Node.js 18+ and npm
- Rust (stable) and the [Tauri v2 prerequisites](https://v2.tauri.app/start/prerequisites/)
  for your OS
- Phone and desktop on the same network, with the desktop firewall allowing the
  pairing port

## Build and run

```
npm install
npm run tauri dev     # development
npm run tauri build   # packaged app
```

## Example

Run `npm run tauri dev`, start pairing in the window, scan the QR code with the
phone camera, pick a video on the phone. The desktop window shows bytes received
and the saved path when the transfer finishes.

## Security notes

The phone page is plain HTTP on the LAN, and the pairing server listens on all
interfaces so the phone can reach it. The token in the URL is the only
credential: until a transfer completes or the 10 minutes pass, any device on the
same network that has the QR code or URL can connect with it. Only video MIME
types are accepted, and uploads larger than 2 GB are refused.

The desktop window runs with a Content Security Policy that limits connections
to the app itself, Tauri IPC and the local WebSocket signalling endpoint.

## License

MIT. See `LICENSE`.
