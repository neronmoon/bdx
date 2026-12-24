// Local WebTorrent seed and WebSocket tracker for crawler WebRTC tests.
// Prints one JSON line {"ih", "tracker"} once seeding; runs until killed.
// Usage: node seed.js [NFILES]
import { Server } from 'bittorrent-tracker'
import WebTorrent from 'webtorrent'

const nfiles = Number(process.argv[2] || 30)
const server = new Server({ udp: false, http: false, ws: true, stats: false })
server.on('error', e => console.error('tracker error', e.message))
server.listen(0, '127.0.0.1', () => {
  const port = server.ws.address().port
  const tracker = 'ws://127.0.0.1:' + port
  const client = new WebTorrent({ dht: false, lsd: false, utp: false, natUpnp: false, natPmp: false, torrentPort: 0 })
  client.on('error', e => console.error('client error', e.message))
  const files = []
  for (let i = 0; i < nfiles; i++) {
    const b = Buffer.alloc(4096, i)
    b.name = 'wt-file-' + String(i).padStart(4, '0') + '-' + 'y'.repeat(30) + '.bin'
    files.push(b)
  }
  client.seed(files, { name: 'wt-test', announce: [tracker] }, t => {
    console.log(JSON.stringify({ ih: t.infoHash, tracker, metadata_size: t.info ? undefined : 0 }))
  })
})
