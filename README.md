# singtube

A shared YouTube queue for parties. Open the player on a TV or laptop, your guests scan a QR code with their phones, paste YouTube links, and the player autoplays the next song. Drag-to-reorder, live-syncs across all devices, persists across restarts.

## Requirements

- **Node 18+** (uses built-in `fetch` and `AbortSignal.timeout`)
- **[ngrok](https://ngrok.com/download)** with a free authtoken configured (`ngrok config add-authtoken <YOUR_TOKEN>`) — needed so phones on cellular can reach your laptop. Set `TUNNEL=0` if you only need it on your local network.

## Quick start

```sh
npm install
npm start
```

You'll see two URLs printed in the terminal — a public ngrok URL for the player, and the same URL with `/` for the add page. Open the player URL on the screen everyone can see; the QR code shown in the player sidebar points at the add page.

## How to use

1. **Open `/player`** on the TV / laptop / projector.
2. **Guests scan the QR code** with their phone camera, which opens the add page.
3. **They paste a YouTube link**, optionally with their name, and hit Add.
4. The player automatically plays each song in order. When one ends, the next starts.
5. Drag the `⋮⋮` handle on any item to reorder. Click the ✕ to remove. Click any item in the sidebar to jump to it.

## Configuration

| env var      | default | what it does                                                                 |
|--------------|---------|------------------------------------------------------------------------------|
| `PORT`       | `3000`  | port the server listens on                                                    |
| `TUNNEL`     | (on)    | set to `0` to skip auto-starting ngrok (e.g. local-network-only use)          |
| `PUBLIC_URL` | (auto)  | override the URL the QR code points at (otherwise auto-detected from ngrok)   |

## How it works

- **Express** server with **Server-Sent Events** for live state sync — every add / remove / reorder / skip is broadcast to all connected clients (player + every phone) instantly.
- **SQLite** (via `better-sqlite3`, WAL mode) persists the queue and current playback position so a restart picks up where it left off.
- **YouTube IFrame API** drives the player; on the `ENDED` event the player POSTs `/api/next` and the server broadcasts the new state.
- **ngrok** is spawned as a child process at startup so there's no second-terminal dance.

## Data & privacy

The queue is stored in `singtube.db` (gitignored) along with submitter names. To reset the queue, stop the server and delete `singtube.db*`.

## License

MIT
