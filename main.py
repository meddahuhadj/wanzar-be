import asyncio
import json
import os
import secrets
import sqlite3
import time
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Literal

from fastapi import FastAPI, HTTPException, Query, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field


# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------
HOST = os.getenv("HOST", "0.0.0.0")
PORT = int(os.getenv("PORT", "8000"))
DB_PATH = os.getenv("DB_PATH", "wanzar.db")
ALLOWED_ORIGINS = os.getenv("ALLOWED_ORIGINS", "*")
BUZZ_WINDOW_MS = int(os.getenv("BUZZ_WINDOW_MS", "300"))
SUSPECT_RT_MS = int(os.getenv("SUSPECT_RT_MS", "80"))
HEARTBEAT_SEC = int(os.getenv("HEARTBEAT_SEC", "5"))
MAX_WS_PAYLOAD_BYTES = int(os.getenv("MAX_WS_PAYLOAD_BYTES", "65536"))
RATE_LIMIT_PER_SEC = int(os.getenv("RATE_LIMIT_PER_SEC", "20"))
RATE_LIMIT_BURST = int(os.getenv("RATE_LIMIT_BURST", "40"))
REQUIRE_WSS = os.getenv("REQUIRE_WSS", "0") == "1"  # enable behind TLS proxy
LEGACY_COMPAT = os.getenv("LEGACY_COMPAT", "1") == "1"


# ---------------------------------------------------------------------------
# Database helpers
# ---------------------------------------------------------------------------
def _db_conn() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    return conn


def init_db() -> None:
    conn = _db_conn()
    try:
        conn.executescript(
            """
            PRAGMA journal_mode=WAL;
            CREATE TABLE IF NOT EXISTS rooms (
                room_id TEXT PRIMARY KEY,
                host_secret TEXT NOT NULL,
                jury_secret TEXT NOT NULL,
                observer_secret TEXT NOT NULL,
                revision INTEGER NOT NULL DEFAULT 0,
                state_json TEXT NOT NULL,
                updated_at REAL NOT NULL
            );
            CREATE TABLE IF NOT EXISTS teams (
                room_id TEXT NOT NULL,
                team_id TEXT NOT NULL,
                token TEXT NOT NULL,
                name TEXT NOT NULL,
                PRIMARY KEY (room_id, team_id)
            );
            CREATE TABLE IF NOT EXISTS audit_log (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                room_id TEXT NOT NULL,
                ts REAL NOT NULL,
                actor TEXT NOT NULL,
                event_type TEXT NOT NULL,
                payload_json TEXT NOT NULL
            );
            """
        )
        conn.commit()
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# Models
# ---------------------------------------------------------------------------
class TeamIn(BaseModel):
    id: str = Field(min_length=1, max_length=64)
    name: str = Field(min_length=1, max_length=120)
    token: str | None = Field(default=None, max_length=128)


class CreateRoomRequest(BaseModel):
    room_id: str | None = Field(default=None, max_length=64)
    team_names: list[str] | None = None


class RegisterTeamsRequest(BaseModel):
    host_secret: str
    teams: list[dict[str, str]]


@dataclass
class RoomRuntime:
    """Etat runtime volatile pour une salle active."""

    def __init__(self, room_id: str) -> None:
        self.room_id = room_id
        self.host_ws: WebSocket | None = None
        self.display_wss: set[WebSocket] = set()
        self.jury_wss: set[WebSocket] = set()
        self.observer_wss: set[WebSocket] = set()
        self.team_wss: dict[str, WebSocket] = {}
        self.team_last_seen: dict[str, float] = {}
        self.team_rtt_ms: dict[str, int] = {}
        self.pending_buzzes: list[dict[str, Any]] = []
        self.buzz_task: asyncio.Task[None] | None = None
        self.buzz_open: bool = False
        self.locked_teams: set[str] = set()


class RoomManager:
    """Gestionnaire central des salles, persistance SQLite et diffusion."""

    def __init__(self) -> None:
        self.runtimes: dict[str, RoomRuntime] = {}
        self.limiter = RateLimiter()

    def get_runtime(self, room_id: str) -> RoomRuntime:
        if room_id not in self.runtimes:
            self.runtimes[room_id] = RoomRuntime(room_id)
        return self.runtimes[room_id]

    def create_room(self, room_id: str | None = None, team_names: list[str] | None = None) -> dict[str, Any]:
        rid = room_id or f"wanzar-{secrets.token_urlsafe(6)}"
        host_secret = secrets.token_urlsafe(16)
        jury_secret = secrets.token_urlsafe(12)
        observer_secret = secrets.token_urlsafe(12)
        now = time.time()
        teams = team_names or ["Équipe 1", "Équipe 2", "Équipe 3", "Équipe 4"]
        teams_data = []
        for idx, name in enumerate(teams, start=1):
            tid = f"tm_{secrets.token_urlsafe(6)}"
            tok = secrets.token_urlsafe(16)
            teams_data.append(
                {
                    "id": tid,
                    "token": tok,
                    "name": name,
                    "order": idx,
                }
            )
        initial_state = {
            "version": 2,
            "roomId": rid,
            "createdAt": int(now * 1000),
            "updatedAt": int(now * 1000),
            "phase": "lobby",
            "roundIndex": 0,
            "roundTitle": "Warm-up",
            "activeTeamId": None,
            "teams": [{k: v for k, v in t.items() if k != "token"} for t in teams_data],
            "buzz": {"open": False, "locked": [], "winnerTeamId": None, "order": []},
            "question": {"idx": -1, "text": "", "category": "", "value": 0, "clues": [], "visibleClue": 0},
            "settings": {"jitsiDomain": "meet.jit.si", "jitsiRoom": "Competition-Bibliotheques-Saida", "buzzWindowMs": BUZZ_WINDOW_MS},
        }
        conn = _db_conn()
        try:
            conn.execute(
                """
                INSERT OR REPLACE INTO rooms (room_id, host_secret, jury_secret, observer_secret, revision, state_json, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (rid, host_secret, jury_secret, observer_secret, 0, json.dumps(initial_state), time.time()),
            )
            conn.execute("DELETE FROM teams WHERE room_id = ?", (rid,))
            for t in teams_data:
                conn.execute(
                    "INSERT INTO teams (room_id, team_id, token, name) VALUES (?, ?, ?, ?)",
                    (rid, t["id"], t["token"], t["name"]),
                )
            conn.commit()
        finally:
            conn.close()
        return {
            "room_id": rid,
            "host_secret": host_secret,
            "jury_secret": jury_secret,
            "observer_secret": observer_secret,
            "teams": teams_data,
            "ws_url_template": f"/ws/{rid}/{{role}}",
            "state": initial_state,
        }

    def ensure_room(self, room_id: str, host_secret: str = "", team_names: list[str] | None = None) -> sqlite3.Row:
        row = self.get_room_row(room_id)
        if row:
            return row
        # Legacy auto-provision: allows v4.0 frontend to connect without pre-creating a room.
        now = time.time()
        teams = team_names or []
        initial_state = {
            "version": 2,
            "roomId": room_id,
            "createdAt": int(now * 1000),
            "updatedAt": int(now * 1000),
            "phase": "lobby",
            "roundIndex": 0,
            "roundTitle": "Warm-up",
            "activeTeamId": None,
            "teams": [],
            "buzz": {"open": False, "locked": [], "winnerTeamId": None, "order": []},
            "question": {"idx": -1, "text": "", "category": "", "value": 0, "clues": [], "visibleClue": 0},
            "settings": {"jitsiDomain": "meet.jit.si", "jitsiRoom": "Competition-Bibliotheques-Saida", "buzzWindowMs": BUZZ_WINDOW_MS},
        }
        conn = _db_conn()
        try:
            conn.execute(
                """
                INSERT OR IGNORE INTO rooms (room_id, host_secret, jury_secret, observer_secret, revision, state_json, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (room_id, host_secret or "", "", "", 0, json.dumps(initial_state), time.time()),
            )
            conn.commit()
        finally:
            conn.close()
        row = self.get_room_row(room_id)
        assert row is not None
        return row

    def get_room_row(self, room_id: str) -> sqlite3.Row | None:
        conn = _db_conn()
        try:
            return conn.execute("SELECT * FROM rooms WHERE room_id = ?", (room_id,)).fetchone()
        finally:
            conn.close()

    def verify_team(self, room_id: str, team_id: str, token: str) -> sqlite3.Row | None:
        conn = _db_conn()
        try:
            return conn.execute(
                "SELECT * FROM teams WHERE room_id = ? AND team_id = ? AND token = ?",
                (room_id, team_id, token),
            ).fetchone()
        finally:
            conn.close()

    def ensure_team(self, room_id: str, team_id: str, token: str, name: str = "") -> sqlite3.Row:
        row = self.verify_team(room_id, team_id, token)
        if row:
            return row
        conn = _db_conn()
        try:
            existing = conn.execute(
                "SELECT * FROM teams WHERE room_id = ? AND team_id = ?",
                (room_id, team_id),
            ).fetchone()
            if existing:
                # Legacy mode: accept provided token by updating missing/legacy token.
                conn.execute(
                    "UPDATE teams SET token = ?, name = COALESCE(NULLIF(?, ''), name) WHERE room_id = ? AND team_id = ?",
                    (token or existing["token"], name, room_id, team_id),
                )
            else:
                conn.execute(
                    "INSERT INTO teams (room_id, team_id, token, name) VALUES (?, ?, ?, ?)",
                    (room_id, team_id, token or secrets.token_urlsafe(8), name or team_id),
                )
            conn.commit()
        finally:
            conn.close()
        row = conn = None
        conn = _db_conn()
        try:
            row = conn.execute(
                "SELECT * FROM teams WHERE room_id = ? AND team_id = ?",
                (room_id, team_id),
            ).fetchone()
        finally:
            conn.close()
        assert row is not None
        return row

    def register_teams(self, room_id: str, teams: list[dict[str, str]]) -> list[dict[str, str]]:
        conn = _db_conn()
        registered = []
        try:
            conn.execute("DELETE FROM teams WHERE room_id = ?", (room_id,))
            for t in teams:
                tid = t.get("id") or f"tm_{secrets.token_urlsafe(6)}"
                tok = t.get("token") or secrets.token_urlsafe(16)
                name = t.get("name") or tid
                conn.execute(
                    "INSERT INTO teams (room_id, team_id, token, name) VALUES (?, ?, ?, ?)",
                    (room_id, tid, tok, name),
                )
                registered.append({"id": tid, "token": tok, "name": name})
            conn.commit()
        finally:
            conn.close()
        return registered

    def get_state(self, room_id: str) -> dict[str, Any] | None:
        row = self.get_room_row(room_id)
        if not row:
            return None
        state = json.loads(row["state_json"])
        state["revision"] = row["revision"]
        return state

    def save_state(self, room_id: str, new_state: dict[str, Any], actor: str = "host") -> int:
        conn = _db_conn()
        try:
            row = conn.execute("SELECT revision FROM rooms WHERE room_id = ?", (room_id,)).fetchone()
            if not row:
                raise ValueError("Room not found")
            next_rev = int(row["revision"]) + 1
            new_state["revision"] = next_rev
            conn.execute(
                "UPDATE rooms SET revision = ?, state_json = ?, updated_at = ? WHERE room_id = ?",
                (next_rev, json.dumps(new_state), time.time(), room_id),
            )
            conn.execute(
                "INSERT INTO audit_log (room_id, ts, actor, event_type, payload_json) VALUES (?, ?, ?, ?, ?)",
                (room_id, time.time(), actor, "state_update", json.dumps({"revision": next_rev})),
            )
            conn.commit()
            return next_rev
        finally:
            conn.close()

    def log_event(self, room_id: str, actor: str, event_type: str, payload: dict[str, Any]) -> None:
        conn = _db_conn()
        try:
            conn.execute(
                "INSERT INTO audit_log (room_id, ts, actor, event_type, payload_json) VALUES (?, ?, ?, ?, ?)",
                (room_id, time.time(), actor, event_type, json.dumps(payload)),
            )
            conn.commit()
        finally:
            conn.close()

    async def broadcast_presence(self, room_id: str) -> None:
        rt = self.get_runtime(room_id)
        conn = _db_conn()
        try:
            rows = conn.execute("SELECT team_id, name FROM teams WHERE room_id = ?", (room_id,)).fetchall()
        finally:
            conn.close()
        now = time.time()
        teams = []
        for r in rows:
            tid = r["team_id"]
            last_seen = rt.team_last_seen.get(tid)
            connected = tid in rt.team_wss
            rtt = rt.team_rtt_ms.get(tid)
            teams.append(
                {
                    "teamId": tid,
                    "name": r["name"],
                    "connected": connected,
                    "online": connected,
                    "lastSeen": last_seen,
                    "lastSeenAgoSec": int(now - last_seen) if last_seen else None,
                    "rttMs": rtt,
                }
            )
        msg = {
            "type": "presence",
            "teams": teams,
            "ts": int(time.time() * 1000),
        }
        await self._send_to_roles(rt, msg, include_teams=False)
        # Legacy host UI expects a simple presence ping too
        if rt.host_ws:
            await self._send_safe(rt.host_ws, {"type": "presence"})

    async def _send_safe(self, ws: WebSocket | None, data: dict[str, Any]) -> bool:
        if ws is None:
            return False
        try:
            await ws.send_json(data)
            return True
        except Exception:
            return False

    async def _send_to_roles(
        self,
        rt: RoomRuntime,
        data: dict[str, Any],
        include_host: bool = True,
        include_display: bool = True,
        include_jury: bool = True,
        include_observer: bool = True,
        include_teams: bool = True,
    ) -> None:
        tasks: list[asyncio.Task[Any]] = []
        if include_host and rt.host_ws is not None:
            tasks.append(asyncio.create_task(self._send_safe(rt.host_ws, data)))
        if include_display:
            for ws in list(rt.display_wss):
                tasks.append(asyncio.create_task(self._send_safe(ws, data)))
        if include_jury:
            for ws in list(rt.jury_wss):
                tasks.append(asyncio.create_task(self._send_safe(ws, data)))
        if include_observer:
            for ws in list(rt.observer_wss):
                tasks.append(asyncio.create_task(self._send_safe(ws, data)))
        if include_teams:
            for ws in list(rt.team_wss.values()):
                tasks.append(asyncio.create_task(self._send_safe(ws, data)))
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)

    async def _resolve_buzz_window(self, room_id: str) -> None:
        await asyncio.sleep(BUZZ_WINDOW_MS / 1000.0)
        rt = self.get_runtime(room_id)
        if not rt.pending_buzzes:
            return
        # Trier par reactionMs mesuré sur la tablette, puis horodatage serveur en départage
        ordered = sorted(rt.pending_buzzes, key=lambda b: (b["reactionMs"], b["serverTs"]))
        winner = ordered[0]
        rt.buzz_open = False
        rt.pending_buzzes.clear()

        result_msg = {
            "type": "buzz_winner",
            "winner": winner,
            "candidates": ordered,
            "ts": int(time.time() * 1000),
        }
        self.log_event(room_id, winner["teamId"], "buzz_winner", result_msg)
        await self._send_to_roles(rt, result_msg)


class RateLimiter:
    """Simple token bucket per key."""

    def __init__(self) -> None:
        self.state: dict[str, tuple[float, float]] = {}

    def allow(self, key: str) -> bool:
        now = time.monotonic()
        tokens, last = self.state.get(key, (float(RATE_LIMIT_BURST), now))
        elapsed = max(0.0, now - last)
        tokens = min(float(RATE_LIMIT_BURST), tokens + elapsed * RATE_LIMIT_PER_SEC)
        if tokens < 1.0:
            self.state[key] = (tokens, now)
            return False
        self.state[key] = (tokens - 1.0, now)
        return True


manager = RoomManager()


# ---------------------------------------------------------------------------
# FastAPI app
# ---------------------------------------------------------------------------
async def _heartbeat_loop() -> None:
    while True:
        await asyncio.sleep(HEARTBEAT_SEC)
        now = int(time.time() * 1000)
        for room_id, rt in list(manager.runtimes.items()):
            for tid, ws in list(rt.team_wss.items()):
                ok = await manager._send_safe(ws, {"type": "ping", "ts": now, "t": now})
                if not ok:
                    rt.team_wss.pop(tid, None)
                    await manager.broadcast_presence(room_id)


@asynccontextmanager
async def lifespan(_app: FastAPI):
    init_db()
    task = asyncio.create_task(_heartbeat_loop())
    yield
    task.cancel()


app = FastAPI(title="WANZAR ASSISTANT v4.1 Server", version="4.1.0", lifespan=lifespan)
app.add_middleware(
    CORSMiddleware,
    allow_origins=ALLOWED_ORIGINS,
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


def _check_wss(ws: WebSocket) -> bool:
    if not REQUIRE_WSS:
        return True
    proto = ws.headers.get("x-forwarded-proto", ws.url.scheme)
    return proto in ("https", "wss")


@app.get("/health")
async def health() -> dict[str, str]:
    return {"status": "ok", "version": "4.1.0"}


@app.get("/")
async def index():
    v41 = Path("WANZAR_ASSISTANT_v4_1.html")
    if v41.exists():
        return FileResponse(v41)
    v40 = Path("WANZAR_ASSISTANT_v4_0.html")
    if v40.exists():
        return FileResponse(v40)
    return JSONResponse({"message": "WANZAR ASSISTANT v4.1 Server running"})


@app.post("/api/rooms")
async def create_room(req: CreateRoomRequest) -> dict[str, Any]:
    return manager.create_room(req.room_id, req.team_names)


@app.get("/api/rooms/{room_id}/state")
async def get_room_state(room_id: str, secret: str = Query(...)) -> dict[str, Any]:
    row = manager.get_room_row(room_id)
    if not row:
        raise HTTPException(status_code=404, detail="Salle introuvable")
    if secret not in (row["host_secret"], row["jury_secret"], row["observer_secret"]):
        raise HTTPException(status_code=403, detail="Secret invalide")
    state = json.loads(row["state_json"])
    state["revision"] = row["revision"]
    return state


@app.post("/api/rooms/{room_id}/teams/register")
async def register_teams(room_id: str, req: RegisterTeamsRequest) -> dict[str, Any]:
    row = manager.get_room_row(room_id)
    if not row:
        raise HTTPException(status_code=404, detail="Salle introuvable")
    if req.host_secret != row["host_secret"]:
        raise HTTPException(status_code=403, detail="Secret animateur invalide")
    teams = manager.register_teams(room_id, req.teams)
    await manager.broadcast_presence(room_id)
    return {"teams": teams}


async def _parse_ws_json(ws: WebSocket, rate_key: str) -> dict[str, Any] | None:
    raw = await ws.receive_text()
    if len(raw.encode("utf-8")) > MAX_WS_PAYLOAD_BYTES:
        await ws.send_json({"type": "error", "code": "payload_too_large"})
        return None
    if not manager.limiter.allow(rate_key):
        await ws.send_json({"type": "error", "code": "rate_limited"})
        return None
    try:
        data = json.loads(raw)
        if not isinstance(data, dict) or "type" not in data:
            await ws.send_json({"type": "error", "code": "invalid_message"})
            return None
        return data
    except json.JSONDecodeError:
        await ws.send_json({"type": "error", "code": "invalid_json"})
        return None


@app.websocket("/ws/{room_id}/{role}")
async def websocket_endpoint(
    ws: WebSocket,
    room_id: str,
    role: Literal["host", "team", "display", "jury", "observer"],
    secret: str = Query(default=""),
    team_id: str = Query(default=""),
    token: str = Query(default=""),
) -> None:
    if not _check_wss(ws):
        await ws.close(code=4003, reason="WSS requis")
        return

    row = manager.get_room_row(room_id)
    if not row:
        if LEGACY_COMPAT and role in ("host", "team", "display", "observer"):
            row = manager.ensure_room(room_id, host_secret=secret)
        else:
            await ws.close(code=4004, reason="Salle introuvable")
            return

    # Vérification stricte des accès selon le rôle
    if role == "host":
        if row["host_secret"] and secret != row["host_secret"]:
            await ws.close(code=4001, reason="Secret animateur invalide")
            return
        if not row["host_secret"] and secret:
            # bind first host secret in legacy room
            conn = _db_conn()
            try:
                conn.execute("UPDATE rooms SET host_secret = ? WHERE room_id = ? AND host_secret = ''", (secret, room_id))
                conn.commit()
            finally:
                conn.close()
            row = manager.get_room_row(room_id) or row
    if role == "jury" and secret not in (row["jury_secret"], row["host_secret"]):
        await ws.close(code=4001, reason="Secret jury invalide")
        return
    if role in ("display", "observer") and secret not in (
        row["observer_secret"],
        row["host_secret"],
        row["jury_secret"],
        "",
    ):
        # allow empty-secret legacy display/observer
        if not (LEGACY_COMPAT and secret == "" and (row["observer_secret"] == "" or row["host_secret"] == "")):
            await ws.close(code=4001, reason="Secret observateur invalide")
            return

    team_name = ""
    if role == "team":
        trow = manager.verify_team(room_id, team_id, token)
        if not trow:
            if LEGACY_COMPAT:
                trow = manager.ensure_team(room_id, team_id, token)
            else:
                await ws.close(code=4001, reason="Jeton équipe invalide")
                return
        team_name = trow["name"]

    await ws.accept()
    rt = manager.get_runtime(room_id)
    rate_key = f"{room_id}:{role}:{team_id or secrets.token_hex(4)}"

    if role == "host":
        rt.host_ws = ws
    elif role == "display":
        rt.display_wss.add(ws)
    elif role == "jury":
        rt.jury_wss.add(ws)
    elif role == "observer":
        rt.observer_wss.add(ws)
    elif role == "team":
        rt.team_wss[team_id] = ws
        rt.team_last_seen[team_id] = time.time()

    # Synchronisation complète immédiate à chaque connexion/reconnexion
    state = manager.get_state(room_id)
    await manager._send_safe(ws, {"type": "state_sync", "state": state})
    await manager._send_safe(ws, {"type": "state", "ps": state, "state": state})  # legacy v4.0 clients
    await manager.broadcast_presence(room_id)

    try:
        while True:
            msg = await _parse_ws_json(ws, rate_key)
            if msg is None:
                continue
            mtype = msg["type"]

            if mtype == "pong" and role == "team":
                sent_ts = int(msg.get("ts", msg.get("t", 0)) or 0)
                if sent_ts > 0:
                    rtt = max(0, int(time.time() * 1000) - sent_ts)
                    rt.team_rtt_ms[team_id] = rtt
                    rt.team_last_seen[team_id] = time.time()
                    await manager.broadcast_presence(room_id)

            elif mtype == "ping":
                await manager._send_safe(ws, {"type": "pong", "ts": msg.get("ts", msg.get("t", int(time.time() * 1000)))})

            elif role == "host":
                if mtype in ("state_update", "state") and isinstance(msg.get("state") or msg.get("ps"), dict):
                    new_state = msg.get("state") or msg.get("ps")
                    rev = manager.save_state(room_id, new_state, actor="host")
                    new_state["revision"] = rev
                    await manager._send_to_roles(rt, {"type": "state_sync", "state": new_state}, include_host=False)
                    await manager._send_to_roles(rt, {"type": "state", "ps": new_state, "state": new_state}, include_host=False)
                elif mtype == "buzz_open":
                    rt.buzz_open = True
                    rt.pending_buzzes.clear()
                    rt.locked_teams = set(msg.get("lockedTeams", []))
                    await manager._send_to_roles(rt, {"type": "buzz_open", "lockedTeams": list(rt.locked_teams)})
                elif mtype == "buzz_close":
                    rt.buzz_open = False
                    rt.pending_buzzes.clear()
                    await manager._send_to_roles(rt, {"type": "buzz_close"})
                elif mtype == "buzz":
                    # legacy host-side relay (ignore)
                    pass
                elif mtype in ("display_cmd", "jitsi_cmd", "audio_cmd"):
                    await manager._send_to_roles(rt, msg, include_host=False)

            elif role == "jury":
                if mtype in ("jury_decision", "score_lock"):
                    manager.log_event(room_id, "jury", mtype, msg)
                    await manager._send_to_roles(rt, msg)

            elif role == "team" and mtype == "buzz":
                # Legacy v4.0: relay buzz to host; host decides winner.
                if not rt.host_ws or LEGACY_COMPAT:
                    payload = {
                        "type": "buzz",
                        "team_id": team_id,
                        "teamId": team_id,
                        "name": team_name,
                        "rt": msg.get("rt", msg.get("reactionMs", 9999)),
                        "reactionMs": int(msg.get("reactionMs", msg.get("rt", 9999)) or 9999),
                        "open_id": msg.get("open_id", msg.get("openId")),
                        "openId": msg.get("openId", msg.get("open_id")),
                        "serverTs": int(time.time() * 1000),
                        "suspect": int(msg.get("reactionMs", msg.get("rt", 9999)) or 9999) < SUSPECT_RT_MS,
                    }
                    manager.log_event(room_id, team_id, "buzz_press", payload)
                    await manager._send_safe(rt.host_ws, payload)
                    # keep v4.1 arbitration only when buzz_open was explicitly set
                    if not rt.buzz_open:
                        continue
                if not rt.buzz_open or team_id in rt.locked_teams:
                    continue
                if any(b["teamId"] == team_id for b in rt.pending_buzzes):
                    continue
                reaction_ms = int(msg.get("reactionMs", msg.get("rt", 9999)) or 9999)
                suspect = reaction_ms < SUSPECT_RT_MS
                entry = {
                    "teamId": team_id,
                    "name": team_name,
                    "reactionMs": reaction_ms,
                    "serverTs": int(time.time() * 1000),
                    "suspect": suspect,
                }
                rt.pending_buzzes.append(entry)
                manager.log_event(room_id, team_id, "buzz_press", entry)
                if len(rt.pending_buzzes) == 1:
                    if rt.buzz_task and not rt.buzz_task.done():
                        rt.buzz_task.cancel()
                    rt.buzz_task = asyncio.create_task(manager._resolve_buzz_window(room_id))

    except WebSocketDisconnect:
        pass
    finally:
        if role == "host" and rt.host_ws is ws:
            rt.host_ws = None
        elif role == "display":
            rt.display_wss.discard(ws)
        elif role == "jury":
            rt.jury_wss.discard(ws)
        elif role == "observer":
            rt.observer_wss.discard(ws)
        elif role == "team" and rt.team_wss.get(team_id) is ws:
            rt.team_wss.pop(team_id, None)
        await manager.broadcast_presence(room_id)


if __name__ == "__main__":
    import uvicorn

    uvicorn.run("main:app", host=HOST, port=PORT, ws_ping_interval=20, ws_ping_timeout=20)
