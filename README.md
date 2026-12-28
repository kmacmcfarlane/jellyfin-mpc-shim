# Jellyfin MPC Shim

Jellyfin MPC Shim is a Windows cast client for Jellyfin. It will play your media files using [Media Player Classic - Home Cinema](https://github.com/clsid2/mpc-hc) or [MPC-BE](https://github.com/Aleksoid1978/MPC-BE).

Similar to what [jellyfin-mpv-shim](https://github.com/jellyfin/jellyfin-mpv-shim) does.

Works with Jellyfin 10.10 and Jellyfin 12, including servers with legacy authorization turned off.

## How it behaves

- Jellyfin is told an item started once, gets progress while it plays or is paused, and is told it stopped once, at the last position MPC showed. Resume points and "played" follow from that, so a finished episode is marked played and a half-watched one resumes where you left off.
- If the connection to Jellyfin drops, the shim keeps running and reconnects, retrying with increasing delays.
- If MPC is closed, the next play starts it again. If MPC hangs (its web interface stops answering), the next play closes the stuck MPC and starts a fresh one. Only an MPC started from the configured path with no window left, or a window that stopped responding, is closed.
- Play, pause and seek commands from Jellyfin are written to the log, under `%LOCALAPPDATA%\JellyfinMPCShim.Tray\logs`.

## Setup

1. Install MPC, for example by installing the [K-Lite Codec Pack](https://codecguide.com/download_kl.htm)
1. Open MPC and make sure View/Options/Player/Web Interface "Listen on port" is enabled.
1. Start Jellyfin-mpc-shim.Tray
1. Configure Jellyfin and MPC Setting. Use the same port as in 2.
1. Save settings
1. Use Jellyfin Web or another Jellyfin client to cast to "Jellyfin MPC Shim Tray"

## SyncPlay

You can use the systray menu to join a SyncPlay group.