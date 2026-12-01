# SyncPlay Protocol Lab

Real-time WebRTC peer-mesh and leaderless synchronization workbench built strictly on `@syncplay/protocol`, `@syncplay/peer-mesh`, `@syncplay/control-events`, `@syncplay/sync-engine`, and `@syncplay/bootstrap-server` without reimplementing core protocol mechanics.

## Current Milestone Status

- **Milestone 1 (`Network Topology` — ACCEPTED & FROZEN):** Equal-peer 3D Three.js topology (`TopologyScene`), room creation/join/rejoin/leave, generation high-water fencing, three-axis telemetry (`LocalSessionState`, `PeerMembershipState` incl. `GRACE_EXPIRED_UNCONFIRMED`, WebRTC `DataChannel` + SCTP limit), and real RTT telemetry (`latest`, `avg`, `med`, `p90`, probes).
- **Milestone 1.5 (`UI Foundation` — COMPLETED):** Dark Graphite Studio theme, responsive collapsible sidebar + mobile drawer, contextual header, 7 hash-routed destinations (`#/topology`, `#/playback`, `#/events`, `#/replication`, `#/failures`, `#/recovery`, `#/roadmap`), reusable UI components, and honest capability boundaries.
- **Stage 2B.1 (`Reconnect Lifecycle Hotfix + Live Two-Peer Control Sync` — `ACCEPTED AND CLOSED` · FROZEN):**
  - Live `PLAY` / `PAUSE` / `SEEK` / `RATE_CHANGE` synchronization via `SyncSessionBridge` → `ControlEventServiceImpl` → `LeaderlessSyncEngine`, pre-commit `isControlReady()` readiness gating, recoverable `PeerManager` replacement with preserved `SyncSessionBridge` / `LeaderlessSyncEngine` causal state, generation fencing, and fail-closed reload protection.
  - Authoritative closure record: [`docs/reports/STAGE2B_1_PHYSICAL_LIFECYCLE_CLOSURE_REPORT.md`](../../docs/reports/STAGE2B_1_PHYSICAL_LIFECYCLE_CLOSURE_REPORT.md).
  - Preserved M2 limitations: (1) fresh-join historical catch-up deferred to M3/M4; (2) `50–500 ms` post-ack DataChannel handshake delivery gap with single-event `Retry Last` deferred to M3 anti-entropy repair.
  - Four optional future diagnostic enhancements recorded in the closure report remain non-blocking and unauthorized.
- **Milestone M3 (`Live Anti-Entropy Integration` — ARCHITECTURE PROPOSAL & PLAN READY · UNAUTHORIZED FOR IMPLEMENTATION):**
  - Core Phase 7.4 anti-entropy packages (`AntiEntropyManager`, `RepairRequestPipeline`, `RepairSupplierService`, `TrustedTransportAdapter`) exist and are unit-tested inside `@syncplay/sync-engine`, but are **NOT yet integrated** into `apps/protocol-lab`. Page 4 (`#/replication`) remains unsubscribed.
  - Architecture & phase plan: [`docs/M3_ANTI_ENTROPY_ARCHITECTURE_PROPOSAL.md`](../../docs/M3_ANTI_ENTROPY_ARCHITECTURE_PROPOSAL.md) and [`docs/M3_ANTI_ENTROPY_IMPLEMENTATION_PLAN.md`](../../docs/M3_ANTI_ENTROPY_IMPLEMENTATION_PLAN.md).
- **M4 (`Snapshot Recovery`) & M5.0 (`R18–R49`) Boundary:**
  - `recovery/` in `@syncplay/sync-engine` remains reopened under R43–R49 findings (`0` runtime closures) and unwired live; `M5.0` is `DESIGN-ONLY · NOT ACCEPTED / NOT FROZEN`, and `Track B` / `M5.1` / `M5.1a` remain **strictly blocked and unauthorized**.
- *Note on In-App Roadmap Page:* `src/data/roadmap-evidence.ts` (rendered on `#/roadmap`) reflects the earlier M1.5 snapshot and remains unmodified while under documentation-only authorization.

## Prerequisites & Verification Commands

Build shared workspace packages first (from repository root):

```bash
npm run build --workspace=@syncplay/protocol --workspace=@syncplay/peer-mesh
```

Run strict TypeScript check, Vite production bundle, and Protocol Lab unit tests:

```bash
npm run typecheck --workspace=@syncplay/protocol-lab
npm run build --workspace=@syncplay/protocol-lab
npm run test --workspace=@syncplay/protocol-lab
```

## 3-Device Physical LAN Setup (Laptop 1 + Laptop 2 + Android)

1. **Start the existing Bootstrap Server on Laptop 1:**
   ```bash
   npm run dev --workspace=@syncplay/bootstrap-server
   ```
   Defaults to `0.0.0.0:3001`. Keep it running alongside Vite.

2. **Start Protocol Lab on Laptop 1 (Vite LAN server + proxy):**
   ```bash
   npm run dev --workspace=@syncplay/protocol-lab
   ```
   Vite binds `host: true` on port `5173` (`http://localhost:5173/` and `http://<LAN-IP>:5173/`), proxying `/api` and `/socket.io` to `127.0.0.1:3001` with normalized origin.

3. **Connect all 3 devices (Page 1 · Network Topology):**
   - **Laptop 1:** Open `http://localhost:5173`, click **Create Room**, then **Copy LAN Link** (`http://<Laptop1-LAN-IP>:5173/?room=<ROOM_ID>`). Preserved `?room=` query parameters persist across hash route changes (`#/topology`, `#/events`, etc.).
   - **Laptop 2 & Android Chrome:** Open the copied LAN link and tap **Join Room**.

## Windows Defender & Wi-Fi Notes

- Set Laptop 1's Wi-Fi profile to **Private**, allow inbound TCP port `5173` for Vite (`node.exe`), and permit Chrome/Edge UDP traffic for ICE host candidates.
- Avoid guest Wi-Fi or hotspots with client isolation enabled. Default ICE mode is `LAN Host + Public STUN`; switch to `LAN Host Only` on air-gapped routers without internet.
- Epistemic membership note: Bootstrap expires silent disconnects after `30s` without emitting `session:peer-left`, so peers transition to `GRACE_EXPIRED_UNCONFIRMED` rather than `DEPARTED`.
