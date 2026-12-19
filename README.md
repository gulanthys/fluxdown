<div align="center">

<img src="assets/logo/fluxdown_logo.png" alt="FluxDown Logo" width="128" />

# FluxDown

### Downloads, Supercharged.

*A blazing fast, multi-protocol download manager — the free & open-source IDM alternative.*

[![Latest Release](https://img.shields.io/github/v/release/zerx-lab/FluxDown?style=flat-square&color=06b6d4&label=release)](https://github.com/zerx-lab/FluxDown/releases/latest)
[![Downloads](https://img.shields.io/github/downloads/zerx-lab/FluxDown/total?style=flat-square&color=22c55e)](https://github.com/zerx-lab/FluxDown/releases)
[![License: AGPL-3.0](https://img.shields.io/badge/license-AGPL--3.0-blue?style=flat-square)](LICENSE)
[![Platform](https://img.shields.io/badge/platform-Windows%20%7C%20macOS%20%7C%20Linux%20%7C%20NAS%20%7C%20Android-8b5cf6?style=flat-square)](#installation)
[![Rust](https://img.shields.io/badge/engine-Rust-f74c00?style=flat-square&logo=rust)](native/engine)
[![GPUI](https://img.shields.io/badge/desktop-GPUI-f74c00?style=flat-square&logo=rust)](crates/app)
[![Android](https://img.shields.io/badge/mobile-Kotlin%20%2B%20Swift-02569B?style=flat-square)](mobile)
[![MCP Server](https://glama.ai/mcp/servers/zerx-lab/FluxDown/badges/score.svg)](https://glama.ai/mcp/servers/zerx-lab/FluxDown)

[![Awesome Rust](https://img.shields.io/badge/Awesome-Rust-orange?logo=rust&style=flat-square)](https://github.com/rust-unofficial/awesome-rust#utilities)
[![Awesome Windows](https://img.shields.io/badge/Awesome-Windows-0078D4?style=flat-square)](https://github.com/thechampagne/awesome-windows#utilities)
[![Awesome Free Apps](https://img.shields.io/badge/Awesome-Free%20Apps-22c55e?style=flat-square)](https://github.com/Axorax/awesome-free-apps#download-managers)
[![Android FOSS](https://img.shields.io/badge/Android-FOSS-3DDC84?style=flat-square&logo=android&logoColor=white)](https://github.com/offa/android-foss#-downloader--manager)
[![Open Source Android](https://img.shields.io/badge/Open%20Source-Android%20Apps-3DDC84?style=flat-square&logo=android&logoColor=white)](https://github.com/pcqpcq/open-source-android-apps/blob/master/categories/tools.md)
[![Portainer](https://img.shields.io/badge/Portainer-Template-13BEF9?style=flat-square&logo=portainer&logoColor=white)](https://portainer-templates.as93.net/fluxdown)
[![Unraid CA](https://img.shields.io/badge/Unraid-CA-F15A2C?style=flat-square)](https://github.com/selfhosters/unRAID-CA-templates/blob/master/templates/fluxdown.xml)
[![Chinese Indie Dev](https://img.shields.io/badge/Chinese%20Indie-Dev-ef4444?style=flat-square)](https://github.com/1c7/chinese-independent-developer)

[**Website**](https://fluxdown.com) · [**Download**](https://fluxdown.com/#download) · [**Changelog**](https://fluxdown.com/changelog) · [**FAQ**](https://fluxdown.com/faq) · [**Feedback**](https://fluxdown.com/feedback)

**English** | [简体中文](README.zh-CN.md) | [日本語](README.ja.md)

</div>

---

## Highlights

- **Dynamic download acceleration** — Rust + Tokio engine with adaptive segmentation and slow-segment rescue
- **Multi-protocol** — HTTP/HTTPS, FTP, BitTorrent, eD2K, HLS & DASH streaming
- **One engine, multiple clients** — native GPUI desktop, Kotlin Android and SwiftUI iOS apps, React Web UI and CLI
- **Browser integration** — Chrome / Edge / Firefox extension with a 3-layer interception engine, plus a userscript
- **AI-agent ready** — built-in MCP (Model Context Protocol) server: let Claude, Cursor & other AI clients manage your downloads
- **Automation & remote management** — RSS subscriptions, scheduled queues, webhooks, plugins and optional FluxCloud device collaboration
- **Local-first** — free and open source, no ads, no account required for local downloads; resumable state stored locally by default

In Desktop or Web, group downloads by **Series title** to fold individual episodes together without moving files. Names like `Show.S01E100` and `剧名第05话` are recognised. A trailing ` - 05` also works for extensionless names, videos, common subtitle files and `.nfo` files. Release suffixes like `v2`, `END` and `[1080p]` are supported. Subtitles can include language tags, flags and the video extension, as in `Show - 05.mkv.pt_BR.forced.srt`. Existing task groups and torrent bundles keep their own structure.

For a single local download in Desktop, **Use a named subfolder** reuses or creates a folder under the displayed save location. Recognised episodes use the series title; other downloads use the file or magnet name. Folder names follow the filesystem's case rules: `Show` and `show` group together in the view but can be separate folders on case-sensitive storage. A manually entered or picked directory takes precedence.

Desktop RSS only collects history on the first fetch. **Download all eligible** queues new and initially collected items matching the current search after confirmation. If the eligible items change, review the new results and confirm again.

## Features

| Feature | Description |
|---|---|
| **Rust-Powered Engine** | Shared Rust + Tokio engine, independent of UI and FFI, used by desktop, mobile, server and standalone CLI hosts |
| **Smart Segmentation** | Segments split dynamically at runtime; idle workers take over slow segments |
| **Multi-Protocol** | Dedicated engines for HTTP/HTTPS, FTP, BitTorrent (DHT/UPnP/magnet), eD2K (server + Kad DHT source finding, MD4 verification), HLS (AES-decrypt) and DASH |
| **BitTorrent Web Seeds** | On desktop and Web, right-click a torrent to add a BEP 19 source: a direct HTTP(S) file URL for a single-file torrent, or the root of a mirror that preserves the original torrent folder and file paths for a multi-file torrent. The server must support HTTP range requests. The address is saved with the task. |
| **Queues & Speed Control** | Named queues, scheduling and token-bucket global rate limiting |
| **Persistence & Resume** | SQLite with WAL by default; server deployments can use PostgreSQL; recover downloads from persisted state |
| **Browser Integration** | Download interception, streaming media sniffing, Alt+Click bypass, right-click send and connection diagnostics |
| **Desktop & Web UI** | GPUI desktop and React Web management, light/dark themes, custom themes, task details and segment visualization; desktop tray keeps the service available after the UI closes |
| **Batch TXT Export** | Select tasks or select all in the download list, or use **Export task information (.txt)** from the new-download batch or resolved file list. Available in desktop, Web, Android, and iOS; resolved plugin lists are available in desktop, Web, and full iOS. |
| **RSS & Automation** | Feed filters, unattended downloads, JavaScript plugins, managed FFmpeg/yt-dlp components and task-event webhooks |
| **Remote Devices** | Optional FluxCloud account, settings sync and remote task management, plus LAN device pairing and direct connections |
| **APIs & CLI** | REST/OpenAPI, aria2-compatible JSON-RPC, MCP with 15 tools, and a CLI for scripts or standalone downloads |

Download-list exports include selected tasks from the current host and selected FluxCloud remote tasks, even when only remote tasks are selected.
The URL column for a FluxCloud remote task is available only if its source device shares download URLs.

Task exports are UTF-8 text with three tab-separated columns: name, URL, and size in bytes. The header row uses the app's current UI language (English: `Name`, `URL`, `Size (bytes)`), so parse columns by position, not by header text. Decode `\\`, `\t`, `\r`, and `\n` as a backslash, tab, carriage return, and line feed respectively, in a single pass after splitting fields. Unknown values are blank; resolved plugin lists do not expose direct per-file URLs. The desktop and Web clipboard action additionally prefixes text starting with spreadsheet formula markers or a quote (after leading whitespace) with an apostrophe; TXT files do not add that prefix.

New-download batches use explicit `out=` names first, then available names from the link itself (HTTP(S)/FTP file paths, magnet `dn`, or eD2k file names). Links without a known name leave that field blank.
A new-download batch exports the byte size declared by an eD2k file link, including `0` for a valid empty file. Links without known size metadata leave the size blank.

Resolved plugin lists export only checked files, including checked files hidden by the current search or filter. The name column contains each file's relative path. Where variant selection is available, an explicitly chosen variant with unknown size leaves the size blank, even if the default item size is known.

**Privacy:** local downloads do not require a FluxCloud account. Cloud features are optional. Anonymous installation and daily-active statistics are controlled by `analytics_enabled` and can be disabled; they do not collect download/task information. The CDN acceleration network (`cdn_crowd_enabled`, on by default) anonymously shares node speed measurements for direct HTTPS downloads (domain, CDN node IP, speed — never URL paths, file names or account details) and can be disabled in Settings → Download → Connection; see the [privacy policy](https://fluxdown.com/privacy/#cdn-network). This is not a zero-telemetry application.

## FluxDown vs. IDM

| | FluxDown | IDM |
|---|:---:|:---:|
| Price | **Free & open source** | $24.95 + renewals |
| Open source | Yes (AGPL-3.0) | No |
| Platforms | Windows / macOS / Linux / NAS / Android | Windows only |
| BitTorrent & magnet | Yes | No |
| eD2K / eMule links | Yes | No |
| HLS / DASH streaming | Yes | Partial |
| Dynamic segmentation | Yes | Yes |
| Browser extension | Chrome / Edge / Firefox | Yes |
| Ads | **None** | — |

## Installation

Grab the latest build from [**GitHub Releases**](https://github.com/zerx-lab/FluxDown/releases/latest) or [**fluxdown.com**](https://fluxdown.com/#download):

| Platform | Packages |
|---|---|
| **Windows** (x64 / ARM64) | `setup.exe` installer · portable `.zip` |
| **macOS** (Intel / Apple Silicon) | `.dmg` · portable `.tar.gz` |
| **Linux** (x64) | `.AppImage` · `.deb` · Arch `.pkg.tar.zst` · portable `.tar.gz` |
| **Android** (arm64-v8a / armeabi-v7a / x86_64) | per-ABI `.apk` · universal `.apk` |
| **NAS / Server** (headless, x64 / ARM64) | [Docker](https://ghcr.io/zerx-lab/fluxdown-server) · Synology DSM 6/7 `.spk` · QNAP `.qpkg` · OpenWrt `.apk` (25.12+) / `.ipk` · Unraid CA template · CasaOS / ZimaOS app store |

### Before starting a desktop or server installation

Installers, portable ZIPs, drag-and-drop apps, AppImage, deb, tar archives and NAS packages all require explicit storage registration. Installation and the Web wizard do not establish trust. Use a verified `fluxdownd` from an administrator-controlled location, never elevate a binary from a user-writable or untrusted package. For Docker use the procedure below instead.

1. Stop all clients and writers, exclude older versions and other hosts, back up the data, checkpoint SQLite and close it. Resolve any remaining WAL, SHM or journal offline; do not just delete them. All writers must see the same files and locks. Use existing canonical absolute directories: `DATA` for the engine, `AGENT` for agent state, `PRODUCT` for downloads and a separate, empty, administrator-protected `CONTROL` outside all three. `AGENT` is `FLUXDOWN_AGENT_DATA_DIR` if set, otherwise `FLUXDOWN_DATA_DIR/agent` if set, otherwise the application data directory (`ProjectDirs("dev", "zerx", "FluxDown")`) plus `agent`, **not necessarily** the engine directory plus `agent`.
2. For Windows portable mode keep the regular `portable` marker beside the executable, use `portable_data` and its `agent` child, and append `--portable` to **both** commands. First reconcile old root-level files, pending migrations and previous agent state offline. Never hide them with an empty database.
3. Only for a confirmed new, empty installation, exclusively create a zero-byte `DATA/flux_down.db` before populating `DATA`. Never truncate an existing file. Use `fresh` for this file or a verified pre-identity FluxDown database; otherwise use the existing library UUID from trusted records. Exclusively create `CONTROL/libraries` containing exactly `FluxDown-Libraries:1` followed by one LF (no BOM). Substitute actual paths and one identity below. `--isolated` attests to the safeguards above; it does not enforce them.

```text
fluxdownd --provision-storage CONTROL DATA AGENT PRODUCT fresh|UUID --isolated [--portable]
```

4. Provisioning only stages files. Protect the control directory, index and lock names from replacement; allow the runtime account to traverse and read them, lock the fences and read/write `libraries`. As administrator, publish `CONTROL/storage.json` **without overwriting anything**. On Unix create a regular, single-link copy at `/etc/fluxdown/storage.json` (macOS: `/private/etc/fluxdown/storage.json`); the file and every parent must be root-owned, without symlinks or group/other write access. On Windows create `StorageDeployment` as `REG_SZ` under the administrator-protected **64-bit** `HKLM\SOFTWARE\FluxDown` key, using the JSON text, not its path.
5. Verify as the service user before starting and on every upgrade. Stop on missing, damaged or changed identities, including ancestor directories; investigate offline rather than registering again or replacing the pin.

```text
fluxdownd --verify-storage DATA AGENT PRODUCT [--portable]
```

### Browser Extension

Install the extension so FluxDown takes over browser downloads automatically:

[<img src="https://img.shields.io/badge/Chrome-Web%20Store-4285F4?style=for-the-badge&logo=googlechrome&logoColor=white" alt="Chrome Web Store" />](https://chromewebstore.google.com/detail/fluxdown/meleenglfggcmcajknpeeeiobnpfmahc)
[<img src="https://img.shields.io/badge/Edge-Add--ons-0078D4?style=for-the-badge&logo=microsoftedge&logoColor=white" alt="Edge Add-ons" />](https://microsoftedge.microsoft.com/addons/detail/fluxdown/nglkkjbogjghekbhhcnccnpfedjbdhhd)
[<img src="https://img.shields.io/badge/Firefox-Add--ons-FF7139?style=for-the-badge&logo=firefoxbrowser&logoColor=white" alt="Firefox Add-ons" />](https://addons.mozilla.org/firefox/addon/fluxdown)

The extension connects to the desktop agent through Native Messaging. A [Tampermonkey userscript](userscript/) is also available.

### NAS / Server

The current headless service is **`fluxdown-agent --server` + `fluxdownd`**, with an embedded Web UI. The Docker image retains the name `ghcr.io/zerx-lab/fluxdown-server`.

**Docker, new installation only:** verify the image and [Compose configuration](docker/docker-compose.yml), ensure the names are unused and exclude all other writers. The administrator delivers a one-use request to the stopped **final** container. Do not use `compose run` or a helper container: the complete directory identities must match at runtime.

```shell
cd docker
mkdir downloads
docker volume create fluxdown-data
docker volume create fluxdown-control
docker volume create fluxdown-pin
docker compose create
request=$(mktemp)
printf 'new\n' > "$request"
docker cp "$request" fluxdown-server:/app/provision-storage.once
rm "$request"
docker compose start
```

For the **first** registration of an existing installation, follow the offline precautions above. Instead of creating data or downloads, select the original volume with `FLUXDOWN_DATA_VOLUME` (including any old Compose project prefix), keep the original download mount and prepare `/data/agent`. Grant UID/GID `65532:65532` write access to the data and downloads offline. Send the independently verified UUID instead of `new`, or `legacy` only for a verified nonempty pre-identity database. Do not use this procedure to repair a registered installation.

Restarts and upgrades (`docker compose up -d`) only verify. Preserve the mounts and their identities; even recreating the container can change an ancestor. If verification fails, keep the service stopped and investigate offline. Never resend the request to bypass a failure.

Open `http://<server>:17800/` and complete the first-run wizard: it asks for a one-time setup code, then lets you set an access key. For Docker, read the code from `docker logs <container>` or from `agent/setup-bootstrap` in the data volume; the Synology, fnOS and QNAP packages put `FluxDown-setup-code.txt` in the download (Public) shared folder, and OpenWrt shows it in LuCI. The key must contain 8–128 visible ASCII characters, including both a letter and a digit. Set it up on a trusted network before exposing the service; use an HTTPS reverse proxy for remote access.

**Browser extension:** Viewing remote progress and removing tasks requires the host’s Management API. If an existing Docker deployment can accept downloads but cannot list tasks, open the server’s Web UI, enable **Settings → API Service → Management API**, then test the connection again in the extension. If you use a reverse proxy, make sure it forwards `/api/v1/` requests. Remote Only shows the server automatically; in Desktop First, select Remote server in the task panel. Removing tasks does not delete downloaded files.

**iOS:** In FluxDown, go to Devices → Add Host switch the mode to **Access key** (the default is LAN pairing), then enter the server address and access key. Switch to that host, then use Downloads to add tasks, check progress, or remove tasks.

- Server mode listens on `[::]:17800` (IPv4 + IPv6, falling back to `0.0.0.0` without IPv6) by default; override it with `FLUXDOWN_BIND`.
- For unattended setup, supply `FLUXDOWN_TOKEN` through your deployment environment or secret manager, not a committed file. It initializes the key only if one has not already been set.
- Persist `/data` (database, logs, key), `/root/Downloads` (`docker/downloads/` on the host), and two separate protected volumes: `/control` and `/etc/fluxdown` (machine pin `storage.json`). Never share them with other writers.
- Prefer SSD/cache storage for `/data` if download disks need to sleep.
- Native deployments must keep `fluxdown-agent` and `fluxdownd` in the same directory.

## CLI & HTTP APIs

The `fluxdown` CLI connects to the running desktop or server HTTP API by default. On desktop, enable the management API in Settings → API Service first. Supply the access key via `FLUXDOWN_TOKEN`; use `FLUXDOWN_URL` or `--url` to select a remote server.

```shell
fluxdown ping
fluxdown add "https://example.com/file.zip"
fluxdown --json list

# Standalone mode: embed the engine instead of connecting to a service
fluxdown add --local "https://example.com/file.zip"
```

Standalone mode cannot share a data directory with a running engine: stop the service using that directory first.

| Interface | Endpoint | Purpose |
|---|---|---|
| REST management API | `/api/v1/*` | Tasks, queues, RSS and other management operations |
| OpenAPI | `/api/v1/openapi.json` | Machine-readable API schema |
| aria2-compatible JSON-RPC | `/jsonrpc` (HTTP / WebSocket) | Integration with aria2-compatible clients |
| MCP | `/mcp` | AI-agent tools |
| Official UI protocol | `/rpc` (WebSocket) | GPUI/Web gateway; distinct from the aria2 API |

Desktop defaults to `127.0.0.1:17800`, with management API and MCP disabled until enabled. Server mode enables both by default and requires an access key. See the [OpenAPI specification](website-v2/public/openapi.json) for the REST contract.

## MCP Server (Model Context Protocol)

FluxDown ships a built-in **MCP server** so AI agents (Claude Desktop, Cursor, Cline, …) can manage downloads via the [Model Context Protocol](https://modelcontextprotocol.io). It implements a stateless **Streamable HTTP** subset (JSON-RPC 2.0 over `POST /mcp`) on the same API port — no separate MCP process needed.

- **Endpoint**: `http://127.0.0.1:17800/mcp` for the default desktop configuration; use your server address for headless deployments
- **Auth**: Bearer token (`Authorization: Bearer <token>` or `X-FluxDown-Token`), shared with the management API
- **Enable**: Settings → API Service → toggle *MCP endpoint* (a token is generated automatically); the headless server enables it by default

### Tools (15)

| Tool | Description |
|---|---|
| `download_add` | Create a download task (HTTP/HTTPS, FTP, magnet, BitTorrent) |
| `download_list` | List tasks with progress/speed/status, optional status filter |
| `download_get` | Return the task and its `pendingSelection`, or `null` for that field when no choice is pending |
| `download_selection_list` | List pending choices, optionally filtered by `taskId` |
| `download_selection_resolve` | Send `taskId` and `requestId` with an `optionIndex` for HLS or variants, or `fileIndices` for BitTorrent (omit or pass `[]` for all files) |
| `download_pause` / `download_resume` | Pause / resume one task |
| `download_pause_all` / `download_resume_all` | Pause / resume all tasks |
| `download_remove` | Remove a task, optionally deleting downloaded files |
| `download_verify` | Compare a completed file with an expected digest |
| `queue_list` | List named queues and their configuration |
| `rss_list` | List RSS subscriptions with their configuration and runtime state |
| `rss_add` | Subscribe to an RSS feed and start polling it on a schedule |
| `rss_remove` | Delete an RSS subscription and the items it collected |

For headless downloads, set `autoSelect: true` on `download_add` to select all torrent files, the highest-bandwidth HLS stream and plugin defaults without prompts. The default is `false`. Pending choices appear only while a desktop, web or tray client is listening for them. Otherwise FluxDown applies defaults immediately.

### Client configuration

```json
{
  "mcpServers": {
    "fluxdown": {
      "url": "http://127.0.0.1:17800/mcp",
      "headers": { "Authorization": "Bearer <your-token>" }
    }
  }
}
```

The MCP layer is implemented in [`native/api/src/mcp.rs`](native/api/src/mcp.rs) on top of the same `ApiHost` trait that powers the REST management API and aria2-compatible JSON-RPC.

## Architecture

**One Rust download engine, multiple hosts and clients.** Desktop uses `fluxdown-desktop → fluxdown-agent → fluxdownd`; headless deployments reuse the agent and daemon with a React Web UI. Native Android and iOS clients connect through UniFFI (`native/mobile`), using an embedded agent and daemon for local downloads or `/rpc` for remote hosts.

```mermaid
flowchart TD
    UI["GPUI desktop"] -->|"WebSocket /rpc"| AGENT["fluxdown-agent — UI gateway and desktop shell"]
    WEB["React Web UI"] -->|"WebSocket /rpc"| AGENT
    EXT["Browser Extension (WXT)"] -->|Native Messaging| NMH["fluxdown_nmh"]
    NMH --> AGENT
    CLI["fluxdown CLI"] -->|"HTTP API"| AGENT
    AGENT -->|"Authenticated JSON-RPC"| DAEMON["fluxdownd — download core"]
    DAEMON --> ENGINE["fluxdown_engine"]
    MOBILE["Native Android / iOS"] -->|"UniFFI"| CORE["fluxdown_mobile"]
    CORE -->|"embedded or remote"| AGENT
    LOCAL["fluxdown add --local"] --> ENGINE
    ENGINE --> PROTOCOLS["HTTP/HTTPS, FTP, BitTorrent, eD2K, HLS, DASH"]
    ENGINE --> DB[("SQLite / PostgreSQL")]
```

- **Daemon owns downloads:** engine, download database, queues, RSS, plugins and webhooks.
- **Agent owns integration:** UI gateway, FluxCloud account/sync, device collaboration, browser capture and desktop tray/lifecycle.
- **Shared contracts:** `native/protocol` defines transport-independent DTOs, methods and events; `native/api` exposes REST, aria2 and MCP through `ApiHost`, without depending on the engine.
- **Engine independence:** `EventSink` and `HostSelection` connect the engine to hosts. Only one engine may write to a data directory at a time; the diagram shows alternative hosts, not concurrent writers.

| Layer | Tech | Path |
|---|---|---|
| Desktop UI | Rust + GPUI; app composition and capability crates | [`crates/`](crates), [`crates/app/`](crates/app) |
| Agent / daemon | UI gateway and headless host / download core | [`native/agent/`](native/agent), [`native/daemon/`](native/daemon) |
| Shared protocol / HTTP API | JSON-RPC DTOs / REST, aria2, MCP adapters | [`native/protocol/`](native/protocol), [`native/api/`](native/api) |
| Download engine | Rust + Tokio, no UI or FFI dependencies | [`native/engine/`](native/engine) |
| Mobile UI / bridge | Kotlin + Jetpack Compose / SwiftUI + UniFFI | [`mobile/Android/`](mobile/Android), [`mobile/FluxDown/`](mobile/FluxDown), [`native/mobile/`](native/mobile) |
| Web management UI | React + TypeScript + Vite | [`web/`](web) |
| CLI | HTTP client or embedded engine | [`native/cli/`](native/cli) |
| Browser integration | WXT + TypeScript, Native Messaging, userscript | [`fluxDown/`](fluxDown), [`native/nmh/`](native/nmh), [`userscript/`](userscript) |
| Website | Astro + React | [`website-v2/`](website-v2) |

## Building from Source

Start with the [Rust toolchain](https://www.rust-lang.org/tools/install) and your platform's native build tools (MSVC on Windows, Xcode command-line tools on macOS). Linux desktop builds also need graphics, audio and tray development libraries; the maintained Ubuntu package list is in [CI](.github/workflows/ci.yml). [Bun](https://bun.sh) is needed for the Web UI. Android uses Android Studio's JBR, Android SDK/NDK and `cargo-ndk`; iOS uses Xcode.

```shell
# Clone the development branch (main = active development, stable = stable releases)
git clone -b main https://github.com/zerx-lab/FluxDown.git
cd FluxDown
```

### Desktop (GPUI)

```shell
# Build desktop UI, agent, daemon and browser relay, then launch
cargo desktop-dev

# Build only (also stages a signed development .app on macOS)
cargo desktop-dev --build-only
```

The launcher reuses an existing desktop/service instance rather than forcibly restarting it. Quit the UI and stop its services before testing changes to running code.

### Headless server & Web UI

```shell
# Build the Web UI BEFORE building the agent
cd web
bun install --frozen-lockfile
bun run build
cd ..

cargo build -p fluxdown_daemon
cargo run -p fluxdown_agent --features web-ui -- --server
```

The `web-ui` feature embeds `web/dist` into the agent binary at compile time. After changing the frontend, rebuild the Web UI and then the agent. `FLUXDOWN_WEBROOT` optionally serves a directory from disk instead.

For frontend development, run `cd web && bun run dev` in a second terminal while the server is running: Vite listens on port 5173 and proxies backend requests to port 17800.

### CLI

```shell
cargo build -p fluxdown_cli
cargo run -p fluxdown_cli -- ping
```

### Native mobile

Android lives in `mobile/Android`; iOS lives in `mobile/FluxDown`. Both use the shared Rust core in `native/mobile` and shared translations in `assets/i18n`.

```shell
# Android: use Android Studio's JBR as JAVA_HOME
(cd mobile/Android && ./gradlew :core:testDebugUnitTest :bridge:testDebugUnitTest :app:assembleDebug)
# iOS: from repository root
mobile/FluxDown/scripts/build-core.sh
(cd mobile/FluxDown && xcodebuild build -project FluxDown.xcodeproj -scheme FluxDown -destination 'generic/platform=iOS Simulator')
```

Official Android releases use the native project's `ANDROID_NATIVE_*` signing credentials. **They cannot be installed over the old Flutter APK**; back up needed data before uninstalling the old app. The retired Flutter SDK, Rinf and hub are no longer build prerequisites. Shared assets, legacy desktop data/theme upgrade compatibility and the website's legacy theme editor remain supported.

<details>
<summary><b>Running tests</b></summary>

```shell
cargo test -p fluxdown_engine        # Engine tests
cargo test -p fluxdown_api           # HTTP / aria2 / MCP contracts
cargo test -p fluxdown_agent         # Gateway / server
cargo test -p fluxdown_cli           # CLI
cd web && bun test && cd ..          # Web UI
cargo test -p fluxdown_mobile        # Shared native mobile core
```

</details>

## Contributing & Community

- **Bug reports / feature requests** — [GitHub Issues](https://github.com/zerx-lab/FluxDown/issues) or the [website feedback page](https://fluxdown.com/feedback)
- **QQ Group** — [832143651](https://fluxdown.com/qq-group)

Pull requests are welcome! Branch off `main` and target `main` — it is the development branch, while `stable` only tracks stable releases (maintainers advance it from `main`). Before submitting, please make sure:

```shell
cargo fmt --check
cargo clippy --workspace --all-targets -- -D warnings
```

See [CONTRIBUTING.md](CONTRIBUTING.md) for the full workflow.

## Thanks

<a href="https://www.ghxi.com"><img src="https://img.lovestu.com/uploads/2019/12/2020logo.png" alt="果核剥壳" height="40"></a>

- Thanks to [果核剥壳 (ghxi.com)](https://www.ghxi.com) for listing FluxDown.
- Recommended: [果核看图 (pic.ghxi.com)](https://pic.ghxi.com), an image viewer from the 果核 team.

## License

Distributed under the [GNU Affero General Public License v3.0](LICENSE).

<div align="center">

**If FluxDown saves you time, consider giving it a Star — it helps more people discover the project.**

Made by [zerx-lab](https://github.com/zerx-lab)

</div>
