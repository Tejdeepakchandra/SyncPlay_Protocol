import * as THREE from 'three';
import { OrbitControls } from 'three/examples/jsm/controls/OrbitControls.js';
import type { PeerId } from '@syncplay/protocol';
import type {
  RemotePeerTelemetry,
  TelemetrySnapshot,
} from '../types/telemetry.js';

interface NodeVisual {
  readonly group: THREE.Group;
  readonly coreMesh: THREE.Mesh<THREE.IcosahedronGeometry, THREE.MeshStandardMaterial>;
  readonly haloMesh: THREE.Mesh<THREE.RingGeometry, THREE.MeshBasicMaterial>;
  readonly targetPos: THREE.Vector3;
  readonly anchorWorld: THREE.Vector3;
}

interface EdgeVisual {
  readonly group: THREE.Group;
  readonly solidMesh: THREE.Mesh<THREE.CylinderGeometry, THREE.MeshBasicMaterial>;
  readonly dashedLine: THREE.Line<THREE.BufferGeometry, THREE.LineDashedMaterial>;
  readonly pulseBead: THREE.Mesh<THREE.SphereGeometry, THREE.MeshBasicMaterial>;
  readonly start: THREE.Vector3;
  readonly end: THREE.Vector3;
  readonly midpoint: THREE.Vector3;
  isDialing: boolean;
}

const UP_AXIS = new THREE.Vector3(0, 1, 0);
const UNIT_DIR = new THREE.Vector3();
const QUAT_TMP = new THREE.Quaternion();
const PROJ_TMP = new THREE.Vector3();

const COLOR_CYAN = 0x38bdf8;
const COLOR_EMERALD = 0x34d399;
const COLOR_AMBER = 0xfbbf24;
const COLOR_ORANGE = 0xfb923c;
const COLOR_ROSE = 0xfb7185;
const COLOR_SLATE = 0x64748b;

export class TopologyScene {
  private readonly hostEl: HTMLElement;
  private readonly labelsEl: HTMLElement;
  private readonly scene: THREE.Scene;
  private readonly camera: THREE.PerspectiveCamera;
  private readonly renderer: THREE.WebGLRenderer | null = null;
  private readonly controls: OrbitControls | null = null;
  private readonly resizeObserver: ResizeObserver | null = null;

  private readonly nodeGeometry: THREE.IcosahedronGeometry;
  private readonly haloGeometry: THREE.RingGeometry;
  private readonly beamGeometry: THREE.CylinderGeometry;
  private readonly pulseGeometry: THREE.SphereGeometry;

  private readonly nodeMap = new Map<string, NodeVisual>();
  private readonly edgeMap = new Map<string, EdgeVisual>();
  private readonly nodeLabels = new Map<string, HTMLDivElement>();
  private readonly edgeLabels = new Map<string, HTMLDivElement>();

  private snapshot: TelemetrySnapshot | null = null;
  private rafId: number | null = null;
  private lastTickTimeMs = 0;
  private disposed = false;

  constructor(hostEl: HTMLElement, labelsEl: HTMLElement) {
    this.hostEl = hostEl;
    this.labelsEl = labelsEl;

    this.scene = new THREE.Scene();
    this.scene.background = new THREE.Color(0x080c14);

    const width = Math.max(hostEl.clientWidth, 320);
    const height = Math.max(hostEl.clientHeight, 240);
    this.camera = new THREE.PerspectiveCamera(45, width / height, 0.1, 100);
    this.camera.position.set(0, 5.8, 7.6);
    this.camera.lookAt(0, 0, 0);

    const ambient = new THREE.AmbientLight(0xdbeafe, 0.9);
    const keyLight = new THREE.DirectionalLight(0x93c5fd, 1.3);
    keyLight.position.set(5, 9, 6);
    const fillLight = new THREE.DirectionalLight(0x34d399, 0.45);
    fillLight.position.set(-6, 4, -5);
    const grid = new THREE.GridHelper(16, 24, 0x1e293b, 0x131c2e);
    grid.position.y = -0.6;
    this.scene.add(ambient, keyLight, fillLight, grid);

    this.nodeGeometry = new THREE.IcosahedronGeometry(0.42, 2);
    this.haloGeometry = new THREE.RingGeometry(0.58, 0.66, 36);
    this.beamGeometry = new THREE.CylinderGeometry(0.032, 0.032, 1, 12);
    this.pulseGeometry = new THREE.SphereGeometry(0.09, 12, 12);

    try {
      const renderer = new THREE.WebGLRenderer({
        antialias: true,
        powerPreference: 'high-performance',
      });
      renderer.setPixelRatio(Math.min(window.devicePixelRatio || 1, 2));
      renderer.setSize(width, height, false);
      this.hostEl.insertBefore(renderer.domElement, this.labelsEl);
      this.renderer = renderer;

      const controls = new OrbitControls(this.camera, renderer.domElement);
      controls.enableDamping = true;
      controls.dampingFactor = 0.08;
      controls.minDistance = 3.2;
      controls.maxDistance = 20;
      controls.maxPolarAngle = Math.PI * 0.47;
      controls.target.set(0, 0, 0);
      this.controls = controls;
    } catch {
      this.showFallbackNotice();
    }

    if (typeof ResizeObserver !== 'undefined') {
      this.resizeObserver = new ResizeObserver(() => {
        this.handleResize();
      });
      this.resizeObserver.observe(this.hostEl);
    }

    this.startLoop();
  }

  resetCamera(): void {
    if (this.disposed || !this.controls) return;
    this.camera.position.set(0, 5.8, 7.6);
    this.controls.target.set(0, 0, 0);
    this.controls.update();
  }

  update(snapshot: TelemetrySnapshot): void {
    if (this.disposed) return;
    this.snapshot = snapshot;
    this.syncSceneObjects(snapshot);
  }

  dispose(): void {
    if (this.disposed) return;
    this.disposed = true;

    if (this.rafId !== null) {
      cancelAnimationFrame(this.rafId);
      this.rafId = null;
    }

    this.resizeObserver?.disconnect();
    this.controls?.dispose();

    for (const id of [...this.nodeMap.keys()]) {
      this.removeNodeVisual(id);
    }
    for (const id of [...this.edgeMap.keys()]) {
      this.removeEdgeVisual(id);
    }

    this.nodeGeometry.dispose();
    this.haloGeometry.dispose();
    this.beamGeometry.dispose();
    this.pulseGeometry.dispose();

    if (this.renderer) {
      this.renderer.dispose();
      this.renderer.domElement.remove();
    }
    this.labelsEl.replaceChildren();
  }

  private handleResize(): void {
    if (this.disposed || !this.renderer) return;
    const width = Math.max(this.hostEl.clientWidth, 1);
    const height = Math.max(this.hostEl.clientHeight, 1);
    this.camera.aspect = width / height;
    this.camera.updateProjectionMatrix();
    this.renderer.setSize(width, height, false);
  }

  private startLoop(): void {
    const tick = (nowMs: number) => {
      if (this.disposed) return;
      this.rafId = requestAnimationFrame(tick);

      const dtSec = this.lastTickTimeMs > 0 ? Math.min((nowMs - this.lastTickTimeMs) / 1000, 0.1) : 0.016;
      this.lastTickTimeMs = nowMs;

      for (const node of this.nodeMap.values()) {
        node.group.position.lerp(node.targetPos, Math.min(1, dtSec * 8));
        node.coreMesh.rotation.y += dtSec * 0.45;
        node.anchorWorld.copy(node.group.position);
        node.anchorWorld.y += 0.85;
      }

      this.updateDynamicEdges(nowMs);
      this.controls?.update();

      if (this.renderer) {
        this.renderer.render(this.scene, this.camera);
      }

      if (this.snapshot) {
        this.projectLabels(this.snapshot, Date.now());
      }
    };

    this.rafId = requestAnimationFrame(tick);
  }

  private syncSceneObjects(snapshot: TelemetrySnapshot): void {
    const visibleRemotes = snapshot.peers.filter((p) => p.membershipState !== 'DEPARTED');
    const activeNodeIds = new Set<string>();

    if (snapshot.localPeerId) {
      activeNodeIds.add(snapshot.localPeerId);
      const totalParticipants = 1 + visibleRemotes.length;
      const radius =
        totalParticipants === 1
          ? 0
          : totalParticipants <= 3
            ? 2.85
            : Math.min(4.6, 2.3 + totalParticipants * 0.45);

      // Equal-peer ring layout: local peer stands on the same plane & radius as all peers
      const localAngle = -Math.PI / 2;
      const localPos = new THREE.Vector3(
        Math.cos(localAngle) * radius,
        0,
        Math.sin(localAngle) * radius,
      );
      const localVisual = this.getOrCreateNodeVisual(snapshot.localPeerId, true);
      localVisual.targetPos.copy(localPos);
      this.styleLocalNode(localVisual, snapshot);

      const activeEdgeKeys = new Set<string>();

      for (let i = 0; i < visibleRemotes.length; i += 1) {
        const peer = visibleRemotes[i];
        if (!peer) continue;

        activeNodeIds.add(peer.peerId);
        const angle = localAngle + ((2 * Math.PI * (i + 1)) / totalParticipants);
        const peerPos = new THREE.Vector3(Math.cos(angle) * radius, 0, Math.sin(angle) * radius);

        const nodeVisual = this.getOrCreateNodeVisual(peer.peerId, false);
        nodeVisual.targetPos.copy(peerPos);
        this.styleRemoteNode(nodeVisual, peer);

        // Render edge ONLY if local PeerManager actually tracks a transport and membership is not unconfirmed-expired
        const hasObservableTransport =
          peer.transportState !== null &&
          peer.membershipState !== 'GRACE_EXPIRED_UNCONFIRMED';

        if (hasObservableTransport) {
          const edgeKey = `${snapshot.localPeerId}->${peer.peerId}`;
          activeEdgeKeys.add(edgeKey);
          const edgeVisual = this.getOrCreateEdgeVisual(edgeKey);
          this.styleEdgeVisual(edgeVisual, peer);
        }
      }

      for (const existingEdgeKey of [...this.edgeMap.keys()]) {
        if (!activeEdgeKeys.has(existingEdgeKey)) {
          this.removeEdgeVisual(existingEdgeKey);
        }
      }
    } else {
      for (const existingEdgeKey of [...this.edgeMap.keys()]) {
        this.removeEdgeVisual(existingEdgeKey);
      }
    }

    for (const existingNodeId of [...this.nodeMap.keys()]) {
      if (!activeNodeIds.has(existingNodeId)) {
        this.removeNodeVisual(existingNodeId);
      }
    }
  }

  private getOrCreateNodeVisual(peerId: PeerId, isLocal: boolean): NodeVisual {
    const existing = this.nodeMap.get(peerId);
    if (existing) return existing;

    const group = new THREE.Group();
    const coreMaterial = new THREE.MeshStandardMaterial({
      color: isLocal ? COLOR_CYAN : COLOR_SLATE,
      emissive: isLocal ? COLOR_CYAN : 0x000000,
      emissiveIntensity: 0.25,
      roughness: 0.35,
      metalness: 0.2,
      transparent: true,
      opacity: 1,
    });
    const coreMesh = new THREE.Mesh(this.nodeGeometry, coreMaterial);

    const haloMaterial = new THREE.MeshBasicMaterial({
      color: isLocal ? COLOR_CYAN : COLOR_SLATE,
      side: THREE.DoubleSide,
      transparent: true,
      opacity: isLocal ? 0.9 : 0.65,
    });
    const haloMesh = new THREE.Mesh(this.haloGeometry, haloMaterial);
    haloMesh.rotation.x = -Math.PI / 2;
    haloMesh.position.y = -0.35;

    group.add(coreMesh, haloMesh);
    this.scene.add(group);

    const visual: NodeVisual = {
      group,
      coreMesh,
      haloMesh,
      targetPos: new THREE.Vector3(),
      anchorWorld: new THREE.Vector3(),
    };
    this.nodeMap.set(peerId, visual);

    const labelEl = document.createElement('div');
    labelEl.className = 'scene-node-label';
    this.labelsEl.appendChild(labelEl);
    this.nodeLabels.set(peerId, labelEl);

    return visual;
  }

  private removeNodeVisual(peerId: string): void {
    const visual = this.nodeMap.get(peerId);
    if (visual) {
      this.scene.remove(visual.group);
      visual.coreMesh.material.dispose();
      visual.haloMesh.material.dispose();
      this.nodeMap.delete(peerId);
    }
    const label = this.nodeLabels.get(peerId);
    if (label) {
      label.remove();
      this.nodeLabels.delete(peerId);
    }
  }

  private getOrCreateEdgeVisual(edgeKey: string): EdgeVisual {
    const existing = this.edgeMap.get(edgeKey);
    if (existing) return existing;

    const group = new THREE.Group();

    const solidMat = new THREE.MeshBasicMaterial({
      color: COLOR_EMERALD,
      transparent: true,
      opacity: 0.85,
    });
    const solidMesh = new THREE.Mesh(this.beamGeometry, solidMat);

    const lineGeo = new THREE.BufferGeometry().setFromPoints([
      new THREE.Vector3(),
      new THREE.Vector3(1, 0, 0),
    ]);
    const dashedMat = new THREE.LineDashedMaterial({
      color: COLOR_AMBER,
      dashSize: 0.22,
      gapSize: 0.14,
      transparent: true,
      opacity: 0.9,
    });
    const dashedLine = new THREE.Line(lineGeo, dashedMat);

    const pulseMat = new THREE.MeshBasicMaterial({
      color: COLOR_AMBER,
      transparent: true,
      opacity: 0.95,
    });
    const pulseBead = new THREE.Mesh(this.pulseGeometry, pulseMat);

    group.add(solidMesh, dashedLine, pulseBead);
    this.scene.add(group);

    const visual: EdgeVisual = {
      group,
      solidMesh,
      dashedLine,
      pulseBead,
      start: new THREE.Vector3(),
      end: new THREE.Vector3(),
      midpoint: new THREE.Vector3(),
      isDialing: false,
    };
    this.edgeMap.set(edgeKey, visual);

    const labelEl = document.createElement('div');
    labelEl.className = 'scene-edge-label';
    this.labelsEl.appendChild(labelEl);
    this.edgeLabels.set(edgeKey, labelEl);

    return visual;
  }

  private removeEdgeVisual(edgeKey: string): void {
    const visual = this.edgeMap.get(edgeKey);
    if (visual) {
      this.scene.remove(visual.group);
      visual.solidMesh.material.dispose();
      visual.dashedLine.geometry.dispose();
      visual.dashedLine.material.dispose();
      visual.pulseBead.material.dispose();
      this.edgeMap.delete(edgeKey);
    }
    const label = this.edgeLabels.get(edgeKey);
    if (label) {
      label.remove();
      this.edgeLabels.delete(edgeKey);
    }
  }

  private styleLocalNode(visual: NodeVisual, snapshot: TelemetrySnapshot): void {
    const color =
      snapshot.localSessionState === 'ACTIVE'
        ? COLOR_CYAN
        : snapshot.localSessionState === 'SIGNALING_DISCONNECTED'
          ? COLOR_AMBER
          : COLOR_ROSE;
    visual.coreMesh.material.color.setHex(color);
    visual.coreMesh.material.emissive.setHex(color);
    visual.coreMesh.material.wireframe = false;
    visual.coreMesh.material.opacity = 1;
    visual.haloMesh.material.color.setHex(COLOR_CYAN);
    visual.haloMesh.material.opacity = 0.9;
  }

  private styleRemoteNode(visual: NodeVisual, peer: RemotePeerTelemetry): void {
    if (peer.membershipState === 'GRACE_EXPIRED_UNCONFIRMED') {
      visual.coreMesh.material.color.setHex(COLOR_SLATE);
      visual.coreMesh.material.emissive.setHex(0x000000);
      visual.coreMesh.material.wireframe = true;
      visual.coreMesh.material.opacity = 0.42;
      visual.haloMesh.material.color.setHex(COLOR_SLATE);
      visual.haloMesh.material.opacity = 0.25;
      return;
    }

    visual.coreMesh.material.wireframe = false;
    visual.coreMesh.material.opacity =
      peer.membershipState === 'SIGNAL_DISCONNECTED_GRACE' ? 0.72 : 1;

    let color = COLOR_SLATE;
    if (peer.membershipState === 'SIGNAL_DISCONNECTED_GRACE') {
      color = COLOR_ORANGE;
    } else if (peer.transportState === 'CONNECTED' && peer.dataChannelState === 'open') {
      color = COLOR_EMERALD;
    } else if (peer.transportState === 'SIGNALING' || peer.transportState === 'CONNECTING') {
      color = COLOR_AMBER;
    } else if (peer.transportState === 'DISCONNECTED' || peer.transportState === 'FAILED' || peer.transportState === 'CLOSED') {
      color = COLOR_ROSE;
    }

    visual.coreMesh.material.color.setHex(color);
    visual.coreMesh.material.emissive.setHex(color);
    visual.haloMesh.material.color.setHex(color);
    visual.haloMesh.material.opacity = 0.65;
  }

  private styleEdgeVisual(visual: EdgeVisual, peer: RemotePeerTelemetry): void {
    const isOpen = peer.transportState === 'CONNECTED' && peer.dataChannelState === 'open';
    const isDialing =
      peer.transportState === 'SIGNALING' ||
      peer.transportState === 'CONNECTING' ||
      (peer.transportState === 'CONNECTED' && peer.dataChannelState !== 'open');

    visual.isDialing = isDialing;

    if (isOpen) {
      visual.solidMesh.visible = true;
      visual.solidMesh.material.color.setHex(
        peer.membershipState === 'SIGNAL_DISCONNECTED_GRACE' ? COLOR_ORANGE : COLOR_EMERALD,
      );
      visual.solidMesh.material.opacity =
        peer.membershipState === 'SIGNAL_DISCONNECTED_GRACE' ? 0.5 : 0.88;
      visual.dashedLine.visible = false;
      visual.pulseBead.visible = false;
    } else if (isDialing) {
      visual.solidMesh.visible = false;
      visual.dashedLine.visible = true;
      visual.dashedLine.material.color.setHex(COLOR_AMBER);
      visual.dashedLine.material.opacity = 0.92;
      visual.pulseBead.visible = true;
    } else {
      visual.solidMesh.visible = false;
      visual.dashedLine.visible = true;
      visual.dashedLine.material.color.setHex(COLOR_ROSE);
      visual.dashedLine.material.opacity = 0.48;
      visual.pulseBead.visible = false;
    }
  }

  private updateDynamicEdges(nowMs: number): void {
    const snap = this.snapshot;
    if (!snap || !snap.localPeerId) return;

    const localVisual = this.nodeMap.get(snap.localPeerId);
    if (!localVisual) return;

    for (const [edgeKey, edgeVisual] of this.edgeMap.entries()) {
      const arrowIdx = edgeKey.indexOf('->');
      if (arrowIdx === -1) continue;
      const remotePeerId = edgeKey.slice(arrowIdx + 2);
      const remoteVisual = this.nodeMap.get(remotePeerId);
      if (!remoteVisual) continue;

      edgeVisual.start.copy(localVisual.group.position);
      edgeVisual.end.copy(remoteVisual.group.position);
      edgeVisual.midpoint.addVectors(edgeVisual.start, edgeVisual.end).multiplyScalar(0.5);
      edgeVisual.midpoint.y += 0.28;

      UNIT_DIR.subVectors(edgeVisual.end, edgeVisual.start);
      const length = UNIT_DIR.length();

      if (length > 0.001) {
        UNIT_DIR.divideScalar(length);
        QUAT_TMP.setFromUnitVectors(UP_AXIS, UNIT_DIR);
        edgeVisual.solidMesh.position.addVectors(edgeVisual.start, edgeVisual.end).multiplyScalar(0.5);
        edgeVisual.solidMesh.quaternion.copy(QUAT_TMP);
        edgeVisual.solidMesh.scale.set(1, length, 1);

        const posAttr = edgeVisual.dashedLine.geometry.getAttribute('position');
        if (posAttr instanceof THREE.BufferAttribute) {
          posAttr.setXYZ(0, edgeVisual.start.x, edgeVisual.start.y, edgeVisual.start.z);
          posAttr.setXYZ(1, edgeVisual.end.x, edgeVisual.end.y, edgeVisual.end.z);
          posAttr.needsUpdate = true;
          edgeVisual.dashedLine.computeLineDistances();
        }

        if (edgeVisual.isDialing) {
          // Animated solely during real SIGNALING / CONNECTING establishment
          const phase = ((nowMs * 0.0012) % 1 + 1) % 1;
          edgeVisual.pulseBead.position.lerpVectors(edgeVisual.start, edgeVisual.end, phase);
        }
      }
    }
  }

  private projectLabels(snapshot: TelemetrySnapshot, nowMs: number): void {
    const width = this.hostEl.clientWidth;
    const height = this.hostEl.clientHeight;
    if (width <= 0 || height <= 0) return;

    if (snapshot.localPeerId) {
      const localNode = this.nodeMap.get(snapshot.localPeerId);
      const localLabel = this.nodeLabels.get(snapshot.localPeerId);
      if (localNode && localLabel) {
        localLabel.className = 'scene-node-label scene-node-label-local';
        const sigTag = snapshot.signalingConnected ? 'SIG OK' : 'SIG OFF';
        const nextText = `THIS DEVICE · ${shortId(snapshot.localPeerId)}\ngen:${snapshot.localGeneration} · ${sigTag}`;
        if (localLabel.textContent !== nextText) {
          localLabel.textContent = nextText;
        }
        this.positionOverlay(localLabel, localNode.anchorWorld, width, height);
      }
    }

    for (const peer of snapshot.peers) {
      if (peer.membershipState === 'DEPARTED') continue;

      const node = this.nodeMap.get(peer.peerId);
      const label = this.nodeLabels.get(peer.peerId);
      if (node && label) {
        let stateText = 'ACTIVE';
        let extraClass = '';
        if (peer.membershipState === 'SIGNAL_DISCONNECTED_GRACE') {
          const secs = peer.graceDeadlineMs
            ? Math.max(0, Math.ceil((peer.graceDeadlineMs - nowMs) / 1000))
            : 0;
          stateText = `GRACE ${secs}s`;
          extraClass = ' scene-node-label-grace';
        } else if (peer.membershipState === 'GRACE_EXPIRED_UNCONFIRMED') {
          stateText = 'UNCONFIRMED EXPIRY';
          extraClass = ' scene-node-label-unconfirmed';
        }

        label.className = `scene-node-label${extraClass}`;
        const nextText = `${shortId(peer.peerId)} · gen:${peer.generation}\n${stateText}`;
        if (label.textContent !== nextText) {
          label.textContent = nextText;
        }
        this.positionOverlay(label, node.anchorWorld, width, height);
      }

      if (snapshot.localPeerId) {
        const edgeKey = `${snapshot.localPeerId}->${peer.peerId}`;
        const edgeVisual = this.edgeMap.get(edgeKey);
        const edgeLabel = this.edgeLabels.get(edgeKey);
        if (edgeVisual && edgeLabel) {
          const isOpen = peer.transportState === 'CONNECTED' && peer.dataChannelState === 'open';
          const isDialing = edgeVisual.isDialing;
          const rttPart =
            peer.rttEstimate !== undefined
              ? ` · ${peer.rttEstimate.latestRttMs.toFixed(1)} ms${peer.rttEstimate.isStale ? ' (stale)' : ''}`
              : '';
          const dcLabel = peer.dataChannelState ? `DC:${peer.dataChannelState}` : 'DC:none';
          const nextEdgeText = `${peer.transportState ?? 'NEW'} (${dcLabel})${rttPart}`;

          edgeLabel.className = isOpen
            ? 'scene-edge-label scene-edge-label-open'
            : isDialing
              ? 'scene-edge-label scene-edge-label-dialing'
              : 'scene-edge-label scene-edge-label-closed';

          if (edgeLabel.textContent !== nextEdgeText) {
            edgeLabel.textContent = nextEdgeText;
          }
          this.positionOverlay(edgeLabel, edgeVisual.midpoint, width, height);
        }
      }
    }
  }

  private positionOverlay(
    el: HTMLElement,
    worldPos: THREE.Vector3,
    width: number,
    height: number,
  ): void {
    PROJ_TMP.copy(worldPos).project(this.camera);
    if (PROJ_TMP.z > 1) {
      el.style.display = 'none';
      return;
    }
    const x = (PROJ_TMP.x * 0.5 + 0.5) * width;
    const y = (-PROJ_TMP.y * 0.5 + 0.5) * height;
    el.style.display = 'block';
    el.style.left = `${x.toFixed(1)}px`;
    el.style.top = `${y.toFixed(1)}px`;
  }

  private showFallbackNotice(): void {
    const notice = document.createElement('div');
    notice.className = 'empty-state';
    notice.textContent = 'WebGL renderer unavailable in this environment; peer telemetry remains active in inspector.';
    this.hostEl.appendChild(notice);
  }
}

function shortId(id: string): string {
  return id.length > 10 ? `${id.slice(0, 8)}..` : id;
}
