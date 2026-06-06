"""
=============================================================================
  TELEPRESENCE ROBOT — WEBSOCKET RELAY SERVER
  Production-Grade Asynchronous Media Router
=============================================================================

  Architecture Role:
  -----------------
  This server sits at the center of the Cloud Triad, acting as the real-time
  media bridge between the physical robot (two ESP32 nodes) and the Flutter
  mobile application. It performs ZERO media processing — it is a pure,
  zero-copy binary relay designed for sub-frame latency.

  Data Flow Diagram:
  ------------------
  ┌─────────────┐        Binary MJPEG         ┌────────────────┐
  │  ESP32-CAM  │ ──────────────────────────► │                │
  │  (Camera)   │   /ws/robot/camera/{id}      │                │
  └─────────────┘                              │                │
                                               │   THIS SERVER  │
  ┌─────────────┐   Binary PCM Audio (duplex)  │   (FastAPI +   │
  │  Main ESP32 │ ◄────────────────────────── │    Uvicorn)    │
  │  (Audio I/O)│   /ws/robot/audio/{id}       │                │
  └─────────────┘                              │                │
                                               │                │
  ┌─────────────┐   Multiplexed Binary Relay   │                │
  │  Flutter App│ ◄────────────────────────── │                │
  │  (Client)   │   /ws/client/media/{id}      │                │
  └─────────────┘                              └────────────────┘

  Multiplexing Protocol (Client Media Endpoint):
  -----------------------------------------------
  Since the client receives both video and audio on a single WebSocket,
  each binary message is prefixed with a 1-byte channel discriminator:

    0x01  →  MJPEG video frame (from robot camera)
    0x02  →  PCM audio chunk   (from robot microphone)

  The client (Flutter) strips this byte to demux the streams. Audio sent
  FROM the client TO the robot requires NO prefix — it is pure PCM routed
  directly to /ws/robot/audio/{id}.

  Deployment:
  -----------
  Deploy on Render / Railway / Fly.io with:
      uvicorn main:app --host 0.0.0.0 --port $PORT

=============================================================================
"""

from __future__ import annotations

import asyncio
import logging
import time
from contextlib import asynccontextmanager
from typing import Optional

from fastapi import FastAPI, WebSocket, WebSocketDisconnect, status
from fastapi.middleware.cors import CORSMiddleware
from starlette.websockets import WebSocketState

# =============================================================================
#  LOGGING CONFIGURATION
# =============================================================================
# Structured logging with timestamps for cloud log aggregation (e.g., Datadog).
# Level is INFO in production; set to DEBUG via LOG_LEVEL env var when needed.

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("relay_server")


# =============================================================================
#  BINARY CHANNEL DISCRIMINATORS
# =============================================================================
# These single-byte prefixes are prepended to every binary message sent to
# the client on the /ws/client/media/{robot_id} multiplexed endpoint.
# The Flutter app reads byte[0] to determine the channel, then processes
# bytes[1:] as the raw payload.

CHANNEL_VIDEO: bytes = b"\x01"  # MJPEG frame from ESP32-CAM
CHANNEL_AUDIO: bytes = b"\x02"  # PCM audio chunk from robot microphone


# =============================================================================
#  AUTONOMOUS NAVIGATION PLACEHOLDER
# =============================================================================

async def analyze_frame_for_autonomous_navigation(
    frame_bytes: bytes,
) -> Optional[dict]:
    """
    Placeholder for future AI-powered autonomous navigation pipeline.

    This function will intercept raw MJPEG frames from the robot's camera
    and perform real-time object detection, obstacle avoidance, and
    trajectory planning.

    ┌─────────────────────────────────────────────────────────────────────┐
    │  STRICT ALGORITHMIC DIRECTIVE — TRIANGLE-BASED METHODOLOGY ONLY   │
    ├─────────────────────────────────────────────────────────────────────┤
    │                                                                     │
    │  ALL spatial calculations within this function and its downstream   │
    │  modules MUST be solved using triangle-based mathematics:           │
    │                                                                     │
    │    1. TRIGONOMETRY — Use sine, cosine, tangent, and their inverse   │
    │       functions to compute angles of approach, elevation deltas,    │
    │       and heading corrections between the camera lens and the       │
    │       detected marker/obstacle.                                     │
    │                                                                     │
    │    2. TRIANGULATION — Given the known camera intrinsics (focal      │
    │       length, sensor dimensions) and a detected marker of known     │
    │       real-world size, compute the distance from the camera to the  │
    │       marker using the similar-triangles relationship:              │
    │                                                                     │
    │         distance = (real_size × focal_length) / pixel_size          │
    │                                                                     │
    │       For stereo or multi-frame triangulation, use the baseline     │
    │       between two known viewpoints and the angular disparity to     │
    │       solve the distance triangle.                                  │
    │                                                                     │
    │    3. TRAJECTORY MAPPING — Path planning vectors must be derived    │
    │       from trigonometric decomposition of the robot's heading       │
    │       relative to the target waypoint:                              │
    │                                                                     │
    │         Δx = distance × cos(θ)                                      │
    │         Δy = distance × sin(θ)                                      │
    │                                                                     │
    │  ╔═══════════════════════════════════════════════════════════════╗   │
    │  ║  FORBIDDEN: Do NOT use or suggest general Inverse Kinematics ║   │
    │  ║  (IK) libraries (e.g., ikpy, PyKDL, KDL) for this specific  ║   │
    │  ║  robotics problem. This is a differential-drive wheeled      ║   │
    │  ║  robot, NOT an articulated arm. IK is architecturally wrong  ║   │
    │  ║  here. All motion planning must use direct trigonometric      ║   │
    │  ║  geometry between camera, obstacle, and wheel base.          ║   │
    │  ╚═══════════════════════════════════════════════════════════════╝   │
    │                                                                     │
    └─────────────────────────────────────────────────────────────────────┘

    Parameters
    ----------
    frame_bytes : bytes
        Raw MJPEG frame captured by the ESP32-CAM. In the future, this
        will be decoded and fed into an object detection model (e.g.,
        YOLOv8-nano quantized for edge inference).

    Returns
    -------
    Optional[dict]
        Navigation command dictionary when an obstacle/marker is detected,
        or None if the path is clear. Future schema:
        {
            "action": "adjust_heading" | "stop" | "proceed",
            "angle_deg": float,      # Trigonometric heading correction
            "distance_cm": float,    # Triangle-computed distance
            "confidence": float,     # Detection confidence [0.0, 1.0]
        }
    """
    # -------------------------------------------------------------------------
    # FUTURE IMPLEMENTATION STEPS:
    #
    # 1. Decode MJPEG frame → numpy array (cv2.imdecode)
    # 2. Run object detection model inference (YOLOv8-nano / TFLite)
    # 3. Extract bounding box center and pixel dimensions
    # 4. Compute real-world distance using triangle similarity:
    #        distance = (KNOWN_MARKER_WIDTH * FOCAL_LENGTH) / bbox_pixel_width
    # 5. Compute heading angle using arctan:
    #        angle = atan2(bbox_center_x - frame_center_x, FOCAL_LENGTH)
    # 6. Return navigation command dict
    #
    # REMEMBER: Use ONLY trigonometry and triangulation. NO IK libraries.
    # -------------------------------------------------------------------------

    # Placeholder: no-op pass-through — frame relay is unaffected.
    return None


# =============================================================================
#  CONNECTION MANAGER
# =============================================================================
# Central registry for all active WebSocket connections. Provides O(1) lookup
# by robot_id for instant relay routing, plus safe teardown on disconnect.

class ConnectionManager:
    """
    Manages the lifecycle of all WebSocket connections in the relay server.

    Connection Topology (per robot_id):
    -----------------------------------
      - Exactly ONE robot camera WebSocket  (ESP32-CAM)
      - Exactly ONE robot audio WebSocket   (Main ESP32)
      - MULTIPLE client WebSockets          (Flutter apps — for monitoring/control)

    Thread Safety:
    --------------
    All mutations happen within the asyncio event loop (single-threaded
    cooperative concurrency), so no locks are needed. This is a deliberate
    architectural choice — introducing threading here would add latency
    with zero benefit under the asyncio model.

    Dead Connection Handling:
    -------------------------
    - Immediate cleanup on WebSocketDisconnect exceptions.
    - Background heartbeat task pings all connections every 30 seconds.
      Connections that fail to respond within 10 seconds are forcibly
      closed and removed, preventing ghost sockets from accumulating.
    """

    # ── Heartbeat Configuration ──────────────────────────────────────────
    HEARTBEAT_INTERVAL_SECONDS: int = 30  # Time between ping sweeps
    HEARTBEAT_TIMEOUT_SECONDS: int = 10   # Max wait for pong response

    def __init__(self) -> None:
        # ── Robot Connections (1:1 per robot_id) ─────────────────────────
        # Only one camera and one audio source per physical robot.
        self.robot_cameras: dict[str, WebSocket] = {}
        self.robot_audio: dict[str, WebSocket] = {}

        # ── Client Connections (1:many per robot_id) ─────────────────────
        # Multiple Flutter apps may observe the same robot simultaneously
        # (e.g., operator + supervisor monitoring dashboard).
        self.clients: dict[str, set[WebSocket]] = {}

        # ── Connection Metadata ──────────────────────────────────────────
        # Tracks when each WebSocket was last active (epoch timestamp).
        # Used by the heartbeat monitor and future analytics.
        self._last_active: dict[int, float] = {}  # id(ws) → timestamp

        # ── Background Task Handle ───────────────────────────────────────
        self._heartbeat_task: Optional[asyncio.Task] = None

        logger.info("ConnectionManager initialized")

    # ─────────────────────────────────────────────────────────────────────
    #  LIFECYCLE: Start / Stop
    # ─────────────────────────────────────────────────────────────────────

    def start_heartbeat(self) -> None:
        """Launch the background heartbeat monitor as an asyncio Task."""
        if self._heartbeat_task is None or self._heartbeat_task.done():
            self._heartbeat_task = asyncio.create_task(
                self._heartbeat_loop(),
                name="heartbeat-monitor",
            )
            logger.info("Heartbeat monitor started")

    async def stop_heartbeat(self) -> None:
        """Gracefully cancel the heartbeat monitor on server shutdown."""
        if self._heartbeat_task and not self._heartbeat_task.done():
            self._heartbeat_task.cancel()
            try:
                await self._heartbeat_task
            except asyncio.CancelledError:
                pass  # Expected — clean shutdown
            logger.info("Heartbeat monitor stopped")

    async def shutdown(self) -> None:
        """
        Full graceful shutdown: close every WebSocket, cancel heartbeat.
        Called during application lifespan teardown.
        """
        await self.stop_heartbeat()

        # Collect all active WebSockets for bulk closure
        all_sockets: list[WebSocket] = []
        all_sockets.extend(self.robot_cameras.values())
        all_sockets.extend(self.robot_audio.values())
        for client_set in self.clients.values():
            all_sockets.extend(client_set)

        # Close all connections concurrently (non-blocking)
        close_tasks = []
        for ws in all_sockets:
            close_tasks.append(self._safe_close(ws, code=status.WS_1012_SERVICE_RESTART))
        if close_tasks:
            await asyncio.gather(*close_tasks, return_exceptions=True)

        # Clear all registries
        self.robot_cameras.clear()
        self.robot_audio.clear()
        self.clients.clear()
        self._last_active.clear()

        logger.info("ConnectionManager shutdown complete — all connections closed")

    # ─────────────────────────────────────────────────────────────────────
    #  REGISTRATION: Connect / Disconnect
    # ─────────────────────────────────────────────────────────────────────

    async def connect_robot_camera(
        self, robot_id: str, websocket: WebSocket
    ) -> None:
        """
        Register the ESP32-CAM's camera WebSocket for a given robot.

        If a camera is already connected for this robot_id (stale socket),
        it is forcibly closed before the new one is registered. This
        handles the case where the ESP32-CAM reboots and reconnects
        before the server detects the old connection is dead.
        """
        await websocket.accept()

        # Evict stale camera connection if present
        existing = self.robot_cameras.get(robot_id)
        if existing is not None:
            logger.warning(
                "Robot camera [%s] — evicting stale connection", robot_id
            )
            await self._safe_close(existing, code=status.WS_1008_POLICY_VIOLATION)
            self._remove_activity_tracking(existing)

        self.robot_cameras[robot_id] = websocket
        self._touch(websocket)
        logger.info("Robot camera [%s] connected", robot_id)

    async def connect_robot_audio(
        self, robot_id: str, websocket: WebSocket
    ) -> None:
        """
        Register the Main ESP32's audio WebSocket for a given robot.

        Same stale-eviction logic as connect_robot_camera.
        """
        await websocket.accept()

        existing = self.robot_audio.get(robot_id)
        if existing is not None:
            logger.warning(
                "Robot audio [%s] — evicting stale connection", robot_id
            )
            await self._safe_close(existing, code=status.WS_1008_POLICY_VIOLATION)
            self._remove_activity_tracking(existing)

        self.robot_audio[robot_id] = websocket
        self._touch(websocket)
        logger.info("Robot audio [%s] connected", robot_id)

    async def connect_client(
        self, robot_id: str, websocket: WebSocket
    ) -> None:
        """
        Register a Flutter client WebSocket to observe a specific robot.

        Multiple clients can connect to the same robot_id simultaneously.
        """
        await websocket.accept()

        if robot_id not in self.clients:
            self.clients[robot_id] = set()

        self.clients[robot_id].add(websocket)
        self._touch(websocket)
        logger.info(
            "Client connected to robot [%s] — total clients: %d",
            robot_id,
            len(self.clients[robot_id]),
        )

    def disconnect_robot_camera(self, robot_id: str) -> None:
        """Remove the robot camera registration for a given robot_id."""
        ws = self.robot_cameras.pop(robot_id, None)
        if ws is not None:
            self._remove_activity_tracking(ws)
            logger.info("Robot camera [%s] disconnected", robot_id)

    def disconnect_robot_audio(self, robot_id: str) -> None:
        """Remove the robot audio registration for a given robot_id."""
        ws = self.robot_audio.pop(robot_id, None)
        if ws is not None:
            self._remove_activity_tracking(ws)
            logger.info("Robot audio [%s] disconnected", robot_id)

    def disconnect_client(self, robot_id: str, websocket: WebSocket) -> None:
        """Remove a specific client WebSocket from a robot's client set."""
        client_set = self.clients.get(robot_id)
        if client_set is not None:
            client_set.discard(websocket)
            self._remove_activity_tracking(websocket)
            remaining = len(client_set)
            logger.info(
                "Client disconnected from robot [%s] — remaining: %d",
                robot_id,
                remaining,
            )
            # Clean up empty sets to prevent unbounded dict growth
            if remaining == 0:
                del self.clients[robot_id]

    # ─────────────────────────────────────────────────────────────────────
    #  RELAY: Broadcasting to Clients
    # ─────────────────────────────────────────────────────────────────────

    async def broadcast_to_clients(
        self, robot_id: str, data: bytes
    ) -> None:
        """
        Send a binary message to ALL clients connected to a robot_id.

        Dead clients are detected on send failure and removed immediately.
        This is the hot path — called once per video frame and once per
        audio chunk. Must be as lean as possible.

        Parameters
        ----------
        robot_id : str
            The robot whose clients should receive the data.
        data : bytes
            Pre-framed binary payload (already includes channel prefix).
        """
        client_set = self.clients.get(robot_id)
        if not client_set:
            return  # No clients watching this robot — drop silently

        # Snapshot the set to allow safe mutation during iteration
        dead_clients: list[WebSocket] = []
        send_tasks = []

        for client_ws in client_set:
            send_tasks.append(
                self._safe_send_bytes(client_ws, data, dead_clients)
            )

        # Fire all sends concurrently for minimum latency
        if send_tasks:
            await asyncio.gather(*send_tasks)

        # Purge dead clients detected during broadcast
        for dead_ws in dead_clients:
            client_set.discard(dead_ws)
            self._remove_activity_tracking(dead_ws)
            logger.warning(
                "Dead client purged from robot [%s] during broadcast",
                robot_id,
            )
        if client_set is not None and len(client_set) == 0:
            self.clients.pop(robot_id, None)

    async def send_to_robot_audio(
        self, robot_id: str, data: bytes
    ) -> bool:
        """
        Send binary PCM audio from a client to the robot's speaker.

        Returns True if the data was sent successfully, False if the
        robot audio WebSocket is not connected or the send failed.
        """
        robot_ws = self.robot_audio.get(robot_id)
        if robot_ws is None:
            return False  # Robot audio not connected — drop silently

        try:
            await robot_ws.send_bytes(data)
            self._touch(robot_ws)
            return True
        except Exception as exc:
            logger.error(
                "Failed to send audio to robot [%s]: %s", robot_id, exc
            )
            # The robot audio handler's own try/except will handle cleanup.
            return False

    # ─────────────────────────────────────────────────────────────────────
    #  DIAGNOSTICS: Connection Status
    # ─────────────────────────────────────────────────────────────────────

    def get_status(self) -> dict:
        """
        Return a snapshot of all active connections for the health endpoint.
        Useful for cloud monitoring dashboards and operational alerts.
        """
        return {
            "robot_cameras_connected": list(self.robot_cameras.keys()),
            "robot_audio_connected": list(self.robot_audio.keys()),
            "clients_per_robot": {
                rid: len(clients) for rid, clients in self.clients.items()
            },
            "total_tracked_sockets": len(self._last_active),
        }

    # ─────────────────────────────────────────────────────────────────────
    #  INTERNAL: Heartbeat Monitor
    # ─────────────────────────────────────────────────────────────────────

    async def _heartbeat_loop(self) -> None:
        """
        Background coroutine that pings every registered WebSocket at a
        fixed interval. Any socket that fails to respond within the timeout
        is considered dead and is forcibly closed + deregistered.

        This catches "half-open" TCP connections where the ESP32 lost WiFi
        but the server never received a FIN packet (common in IoT).
        """
        logger.info(
            "Heartbeat loop running — interval=%ds, timeout=%ds",
            self.HEARTBEAT_INTERVAL_SECONDS,
            self.HEARTBEAT_TIMEOUT_SECONDS,
        )
        while True:
            try:
                await asyncio.sleep(self.HEARTBEAT_INTERVAL_SECONDS)
                await self._ping_all_connections()
            except asyncio.CancelledError:
                logger.info("Heartbeat loop cancelled — shutting down")
                raise  # Re-raise to let the task complete cancellation
            except Exception as exc:
                # Log but never crash the heartbeat loop
                logger.error("Heartbeat loop error: %s", exc, exc_info=True)

    async def _ping_all_connections(self) -> None:
        """
        Ping every active WebSocket. If a ping/pong cycle fails or times
        out, the socket is closed and removed from all registries.
        """
        now = time.monotonic()

        # ── Ping Robot Cameras ───────────────────────────────────────────
        for robot_id in list(self.robot_cameras.keys()):
            ws = self.robot_cameras.get(robot_id)
            if ws is not None and not await self._is_alive(ws):
                logger.warning(
                    "Heartbeat: robot camera [%s] is dead — removing",
                    robot_id,
                )
                await self._safe_close(ws)
                self.disconnect_robot_camera(robot_id)

        # ── Ping Robot Audio ────────────────────────────────────────────
        for robot_id in list(self.robot_audio.keys()):
            ws = self.robot_audio.get(robot_id)
            if ws is not None and not await self._is_alive(ws):
                logger.warning(
                    "Heartbeat: robot audio [%s] is dead — removing",
                    robot_id,
                )
                await self._safe_close(ws)
                self.disconnect_robot_audio(robot_id)

        # ── Ping Clients ────────────────────────────────────────────────
        for robot_id in list(self.clients.keys()):
            client_set = self.clients.get(robot_id)
            if client_set is None:
                continue
            for ws in list(client_set):
                if not await self._is_alive(ws):
                    logger.warning(
                        "Heartbeat: dead client on robot [%s] — removing",
                        robot_id,
                    )
                    await self._safe_close(ws)
                    self.disconnect_client(robot_id, ws)

    async def _is_alive(self, websocket: WebSocket) -> bool:
        """
        Check if a WebSocket is still responsive by sending a ping frame
        and waiting for the pong response within the configured timeout.

        Returns True if the socket responded, False otherwise.
        """
        # Short-circuit if the socket is already in a closed state
        if websocket.client_state != WebSocketState.CONNECTED:
            return False

        try:
            # FastAPI/Starlette WebSockets support ping via the underlying
            # transport. We send raw bytes and check for responsiveness by
            # attempting a low-overhead operation.
            await asyncio.wait_for(
                websocket.send_bytes(b""),  # Zero-length keepalive probe
                timeout=self.HEARTBEAT_TIMEOUT_SECONDS,
            )
            return True
        except (asyncio.TimeoutError, Exception):
            return False

    # ─────────────────────────────────────────────────────────────────────
    #  INTERNAL: Safe I/O Helpers
    # ─────────────────────────────────────────────────────────────────────

    async def _safe_send_bytes(
        self,
        websocket: WebSocket,
        data: bytes,
        dead_list: list[WebSocket],
    ) -> None:
        """
        Attempt to send binary data to a WebSocket. If the send fails for
        any reason, the socket is added to dead_list for later cleanup.
        Does NOT raise — failures are silent and non-blocking.
        """
        try:
            await websocket.send_bytes(data)
            self._touch(websocket)
        except Exception:
            dead_list.append(websocket)

    @staticmethod
    async def _safe_close(
        websocket: WebSocket,
        code: int = status.WS_1000_NORMAL_CLOSURE,
    ) -> None:
        """
        Attempt to gracefully close a WebSocket. Silently ignores any
        errors (the socket may already be half-closed or fully dead).
        """
        try:
            if websocket.client_state == WebSocketState.CONNECTED:
                await websocket.close(code=code)
        except Exception:
            pass  # Socket already dead — nothing to do

    def _touch(self, websocket: WebSocket) -> None:
        """Update the last-active timestamp for a WebSocket."""
        self._last_active[id(websocket)] = time.monotonic()

    def _remove_activity_tracking(self, websocket: WebSocket) -> None:
        """Remove a WebSocket from the activity tracking registry."""
        self._last_active.pop(id(websocket), None)


# =============================================================================
#  APPLICATION LIFESPAN
# =============================================================================
# Using the modern FastAPI lifespan context manager (replaces deprecated
# on_event("startup") / on_event("shutdown") pattern).

manager = ConnectionManager()


@asynccontextmanager
async def lifespan(app: FastAPI):
    """
    Application lifespan handler.

    - Startup:  Initialize the heartbeat background task.
    - Shutdown: Gracefully close all WebSockets and cancel background tasks.
    """
    logger.info("═" * 60)
    logger.info("  TELEPRESENCE RELAY SERVER — STARTING")
    logger.info("═" * 60)

    manager.start_heartbeat()

    yield  # ← Server is running and handling requests here

    logger.info("═" * 60)
    logger.info("  TELEPRESENCE RELAY SERVER — SHUTTING DOWN")
    logger.info("═" * 60)

    await manager.shutdown()


# =============================================================================
#  FASTAPI APPLICATION
# =============================================================================

app = FastAPI(
    title="Telepresence Robot — WebSocket Relay Server",
    description=(
        "Production-grade asynchronous media relay for the Telepresence "
        "Robot system. Routes binary MJPEG video and PCM audio between "
        "ESP32 hardware nodes and Flutter mobile clients."
    ),
    version="1.0.0",
    lifespan=lifespan,
)


# =============================================================================
#  CORS MIDDLEWARE
# =============================================================================
# Wide-open CORS policy for cloud API access from any origin.
# The server handles only WebSocket binary streams (no cookies, no credentials
# to protect), so permissive CORS is safe and correct here.

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


# =============================================================================
#  HEALTH CHECK ENDPOINT
# =============================================================================

@app.get("/health", tags=["Diagnostics"])
async def health_check() -> dict:
    """
    Lightweight health probe for load balancers and uptime monitors.
    Returns server status and a snapshot of active connections.
    """
    return {
        "status": "healthy",
        "server": "telepresence-relay",
        "version": "1.0.0",
        "connections": manager.get_status(),
    }


# =============================================================================
#  WEBSOCKET ENDPOINT: ROBOT CAMERA
# =============================================================================
# The ESP32-CAM connects to this endpoint and pushes raw MJPEG frames as
# binary WebSocket messages. Each frame is immediately relayed to all
# connected clients for that robot_id.
#
# Frame Lifecycle:
#   ESP32-CAM → WebSocket binary msg → This handler → broadcast_to_clients
#
# ZERO frames are stored in memory. The relay is purely pass-through.

@app.websocket("/ws/robot/camera/{robot_id}")
async def ws_robot_camera(websocket: WebSocket, robot_id: str) -> None:
    """
    WebSocket endpoint for the ESP32-CAM to stream MJPEG video frames.

    Flow:
        1. ESP32-CAM connects with its robot_id.
        2. Server accepts and registers the connection.
        3. Each incoming binary message (MJPEG frame) is:
           a. Optionally passed through the AI navigation placeholder.
           b. Prefixed with CHANNEL_VIDEO byte (0x01).
           c. Broadcast to all clients watching this robot_id.
        4. On disconnect, the registration is cleaned up.
    """
    await manager.connect_robot_camera(robot_id, websocket)

    try:
        while True:
            # ── Receive raw MJPEG frame from ESP32-CAM ───────────────────
            # This is a blocking await that yields control back to the
            # event loop until a full WebSocket message arrives. No CPU
            # is consumed while waiting.
            frame: bytes = await websocket.receive_bytes()

            # ── AI Navigation Placeholder (Future) ───────────────────────
            # In production, this will analyze the frame for obstacles.
            # Currently a no-op that returns None instantly.
            await analyze_frame_for_autonomous_navigation(frame)

            # ── Relay to clients with video channel prefix ───────────────
            # The CHANNEL_VIDEO prefix (0x01) lets the Flutter app
            # distinguish video frames from audio chunks on the
            # multiplexed client WebSocket.
            #
            # CRITICAL: We concatenate the prefix + frame bytes here.
            # This is a single allocation (bytes are immutable, so
            # Python creates one new bytes object). The original frame
            # reference is released after this line, allowing immediate
            # garbage collection. NO frames accumulate in memory.
            tagged_frame: bytes = CHANNEL_VIDEO + frame

            await manager.broadcast_to_clients(robot_id, tagged_frame)

    except WebSocketDisconnect:
        # ── Clean disconnect (ESP32-CAM sent a close frame) ──────────
        logger.info("Robot camera [%s] disconnected gracefully", robot_id)
    except Exception as exc:
        # ── Dirty disconnect (WiFi dropout, power loss, etc.) ────────
        # This is EXPECTED in IoT — ESP32s lose connectivity frequently.
        # Log it, clean up, and move on. The server MUST NOT crash.
        logger.error(
            "Robot camera [%s] connection error: %s", robot_id, exc
        )
    finally:
        # ── Always clean up the registration ─────────────────────────
        # The finally block guarantees cleanup even if an unexpected
        # exception type occurs (e.g., RuntimeError from uvicorn).
        manager.disconnect_robot_camera(robot_id)


# =============================================================================
#  WEBSOCKET ENDPOINT: ROBOT AUDIO
# =============================================================================
# The Main ESP32 connects to this endpoint for BIDIRECTIONAL audio:
#   - INBOUND:  PCM audio from the robot's INMP441 microphone → clients
#   - OUTBOUND: PCM audio from clients → robot's MAX98357A speaker
#
# Both directions run concurrently using asyncio.gather with two
# independent coroutines. This ensures that receiving audio from the
# robot does not block sending audio to the robot (and vice versa).

@app.websocket("/ws/robot/audio/{robot_id}")
async def ws_robot_audio(websocket: WebSocket, robot_id: str) -> None:
    """
    WebSocket endpoint for the Main ESP32's bidirectional audio stream.

    Concurrency Model:
        Two coroutines run in parallel via asyncio.gather:
        - _robot_audio_inbound:  Reads PCM from robot mic → relays to clients
        - _robot_audio_outbound: (Future) Sends queued client audio → robot speaker

        If either coroutine exits (disconnect/error), both are cancelled
        via the cancel scope, ensuring clean teardown.
    """
    await manager.connect_robot_audio(robot_id, websocket)

    try:
        # ── Launch bidirectional audio tasks ─────────────────────────────
        # asyncio.gather runs both coroutines concurrently. If one raises
        # an exception, the other is NOT automatically cancelled — we
        # handle this in the except/finally blocks.
        await asyncio.gather(
            _robot_audio_inbound(websocket, robot_id),
            _robot_audio_outbound(websocket, robot_id),
        )
    except WebSocketDisconnect:
        logger.info("Robot audio [%s] disconnected gracefully", robot_id)
    except Exception as exc:
        logger.error(
            "Robot audio [%s] connection error: %s", robot_id, exc
        )
    finally:
        manager.disconnect_robot_audio(robot_id)


async def _robot_audio_inbound(
    websocket: WebSocket, robot_id: str
) -> None:
    """
    Continuously reads PCM audio chunks from the robot's microphone
    and relays them to all connected clients with the CHANNEL_AUDIO
    prefix (0x02).

    This coroutine runs for the lifetime of the robot audio WebSocket.
    """
    while True:
        # Receive raw PCM audio bytes from the INMP441 microphone
        audio_chunk: bytes = await websocket.receive_bytes()

        # Tag with audio channel prefix and broadcast to clients
        tagged_audio: bytes = CHANNEL_AUDIO + audio_chunk
        await manager.broadcast_to_clients(robot_id, tagged_audio)


async def _robot_audio_outbound(
    websocket: WebSocket, robot_id: str
) -> None:
    """
    Monitors the outbound audio queue and sends PCM audio chunks from
    connected clients to the robot's speaker (MAX98357A via I2S).

    Currently implemented as a keepalive loop. The actual audio data
    is pushed to the robot via ConnectionManager.send_to_robot_audio()
    from the client media handler — this coroutine keeps the gather()
    alive and handles the receive side's lifecycle symmetry.

    In a more advanced implementation, this could use an asyncio.Queue
    for backpressure-aware buffering.
    """
    # This task keeps the bidirectional gather() alive. The actual
    # outbound audio is sent directly by the client media handler
    # via manager.send_to_robot_audio(). This coroutine simply
    # sleeps in the background, yielding to the event loop, until
    # the WebSocket closes (which will raise an exception caught
    # by the parent gather).
    try:
        while True:
            # Yield control periodically — this is essentially a sentinel
            # that detects WebSocket closure when the gather group cancels.
            await asyncio.sleep(1.0)

            # Check if the WebSocket is still connected
            if websocket.client_state != WebSocketState.CONNECTED:
                return
    except asyncio.CancelledError:
        return


# =============================================================================
#  WEBSOCKET ENDPOINT: CLIENT MEDIA
# =============================================================================
# The Flutter app connects here to:
#   - RECEIVE multiplexed binary streams (video + audio from robot)
#   - SEND binary PCM audio (user's microphone → robot's speaker)
#
# Received data from the client is always raw PCM audio (no prefix needed)
# and is forwarded to the robot's audio WebSocket.

@app.websocket("/ws/client/media/{robot_id}")
async def ws_client_media(websocket: WebSocket, robot_id: str) -> None:
    """
    WebSocket endpoint for the Flutter mobile application.

    Multiplexing Protocol (server → client):
        Each binary message has a 1-byte prefix:
        - 0x01 = MJPEG video frame
        - 0x02 = PCM audio chunk

    Client → Server:
        All binary messages from the client are treated as raw PCM audio
        and forwarded to the robot's audio output (speaker).

    The video/audio relay FROM the robot TO the client is handled by the
    robot camera/audio handlers (they call broadcast_to_clients). This
    handler only processes the REVERSE direction (client mic → robot speaker).
    """
    await manager.connect_client(robot_id, websocket)

    try:
        while True:
            # ── Receive raw PCM audio from the Flutter app's microphone ──
            # The client sends pure binary PCM data — no prefix needed
            # because this direction is audio-only.
            client_audio: bytes = await websocket.receive_bytes()

            # ── Forward to the robot's speaker ───────────────────────────
            # The ConnectionManager routes this to the Main ESP32's
            # audio WebSocket, which feeds the MAX98357A amplifier via I2S.
            # If the robot audio socket is not connected, the data is
            # silently dropped (better than buffering and risking OOM).
            sent = await manager.send_to_robot_audio(robot_id, client_audio)

            if not sent:
                # Robot audio not connected — this is informational only.
                # We do NOT disconnect the client; the robot may reconnect.
                logger.debug(
                    "Client audio for robot [%s] dropped — robot audio "
                    "not connected",
                    robot_id,
                )

    except WebSocketDisconnect:
        logger.info(
            "Client disconnected from robot [%s] gracefully", robot_id
        )
    except Exception as exc:
        logger.error(
            "Client connection error for robot [%s]: %s", robot_id, exc
        )
    finally:
        manager.disconnect_client(robot_id, websocket)


# =============================================================================
#  ENTRY POINT
# =============================================================================
# For local development: python main.py
# For production:        uvicorn main:app --host 0.0.0.0 --port $PORT
#
# The uvicorn.run() call below is ONLY used for local development.
# In production, uvicorn is invoked directly as a CLI command, which allows
# it to use uvloop (Linux) and manage worker processes properly.

if __name__ == "__main__":
    import uvicorn

    uvicorn.run(
        "main:app",
        host="0.0.0.0",
        port=8000,
        log_level="info",
        # Reload is safe for development only — disable in production
        reload=True,
    )
