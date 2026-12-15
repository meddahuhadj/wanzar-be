from fastapi import FastAPI, WebSocket, WebSocketDisconnect, HTTPException, Depends, BackgroundTasks
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field
from typing import Optional, List, Dict, Any
import asyncio
import json
import os
import uuid
from datetime import datetime
import hashlib

# ============================================================
# Database Setup (SQLAlchemy)
# ============================================================

from sqlalchemy import (
    create_engine, Column, Integer, String, Float, Boolean,
    DateTime, JSON, Text, Index
)
from sqlalchemy.ext.declarative import declarative_base
from sqlalchemy.orm import sessionmaker, Session

SQLALCHEMY_DATABASE_URL = os.getenv("DATABASE_URL", "sqlite:///./wanzar.db")
if SQLALCHEMY_DATABASE_URL.startswith("postgres://"):
    SQLALCHEMY_DATABASE_URL = SQLALCHEMY_DATABASE_URL.replace("postgres://", "postgresql://", 1)

engine_kwargs = {}
if SQLALCHEMY_DATABASE_URL.startswith("sqlite"):
    engine_kwargs["connect_args"] = {"check_same_thread": False}
engine = create_engine(SQLALCHEMY_DATABASE_URL, **engine_kwargs)
SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)
Base = declarative_base()

# ============================================================
# Database Models
# ============================================================

class Team(Base):
    __tablename__ = "teams"

    id = Column(String, primary_key=True, index=True)
    name = Column(String, index=True, nullable=False)
    points = Column(Integer, default=0)
    token = Column(String, unique=True, index=True)
    created_at = Column(DateTime, default=datetime.utcnow)

class Competition(Base):
    __tablename__ = "competitions"

    id = Column(String, primary_key=True, index=True, default=lambda: str(uuid.uuid4()))
    name = Column(String, nullable=False)
    status = Column(String, default="waiting")  # waiting, active, paused, finished
    round_index = Column(Integer, default=0)
    round_title = Column(String, default="Warm-up")
    created_at = Column(DateTime, default=datetime.utcnow)
    finished_at = Column(DateTime, nullable=True)

class CompetitionTeam(Base):
    __tablename__ = "competition_teams"

    id = Column(String, primary_key=True, index=True, default=lambda: str(uuid.uuid4()))
    competition_id = Column(String, index=True)
    team_id = Column(String, index=True)
    order_index = Column(Integer, default=0)
    status = Column(String, default="waiting")  # waiting, active, eliminated
    points = Column(Integer, default=0)

class Question(Base):
    __tablename__ = "questions"

    id = Column(String, primary_key=True, index=True, default=lambda: str(uuid.uuid4()))
    round = Column(String, default="warmup", index=True)
    category = Column(String, default="general")
    question = Column(Text, nullable=False)
    answer = Column(Text, nullable=False)
    clues = Column(JSON, default=[])
    points = Column(Integer, default=0)
    note = Column(String, default="")
    image = Column(String, nullable=True)
    group = Column(String, nullable=True)
    used = Column(Boolean, default=False)
    created_at = Column(DateTime, default=datetime.utcnow)

class LogEntry(Base):
    __tablename__ = "log_entries"

    id = Column(String, primary_key=True, index=True, default=lambda: str(uuid.uuid4()))
    competition_id = Column(String, index=True)
    team_id = Column(String, index=True)
    action = Column(String, nullable=False)
    details = Column(JSON, default={})
    points = Column(Integer, default=0)
    created_at = Column(DateTime, default=datetime.utcnow)

class Settings(Base):
    __tablename__ = "settings"

    key = Column(String, primary_key=True, index=True)
    value = Column(Text, nullable=False)
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)

# Create tables
Base.metadata.create_all(bind=engine)

# ============================================================
# Dependency: Get DB Session
# ============================================================

def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()

# ============================================================
# FastAPI App Setup
# ============================================================

app = FastAPI(
    title="WANZAR v4.0 API",
    description="Competition Inter-Libraries System - Saïda",
    version="4.0.0"
)

# CORS middleware
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# ============================================================
# Models & Schemas
# ============================================================

class TeamCreate(BaseModel):
    name: str = Field(..., min_length=1, max_length=100)
    points: int = Field(0, ge=0)

class TeamUpdate(BaseModel):
    points: Optional[int] = Field(None, ge=0)

class CompetitionCreate(BaseModel):
    name: str = Field(..., min_length=1, max_length=200)

class QuestionCreate(BaseModel):
    round: str = Field("warmup", max_length=50)
    category: str = Field("general", max_length=100)
    question: str = Field(..., min_length=1)
    answer: str = Field(..., min_length=1)
    clues: List[str] = Field(default_factory=list)
    points: int = Field(0, ge=0)
    image: Optional[str] = Field(None, max_length=500)
    group: Optional[str] = Field(None, max_length=100)

class QuestionUpdate(BaseModel):
    question: Optional[str] = Field(None, min_length=1)
    answer: Optional[str] = Field(None, min_length=1)
    clues: Optional[List[str]] = Field(None)
    points: Optional[int] = Field(None, ge=0)
    image: Optional[str] = Field(None, max_length=500)
    group: Optional[str] = Field(None, max_length=100)
    used: Optional[bool] = Field(None)

class LogEntryCreate(BaseModel):
    team_id: str
    action: str = Field(..., max_length=100)
    details: Optional[Dict[str, Any]] = Field(default_factory=dict)
    points: int = Field(0)

class SettingsUpdate(BaseModel):
    domain: Optional[str] = Field(None, max_length=200)
    room: Optional[str] = Field(None, max_length=200)
    jitsiEmbed: Optional[bool] = Field(None)
    model: Optional[str] = Field(None, max_length=100)
    penalty: Optional[int] = Field(None, ge=0)
    buzzWindow: Optional[int] = Field(None, ge=0)
    answerSec: Optional[int] = Field(None, ge=0)

# ============================================================
# WebSocket Manager
# ============================================================

class WSManager:
    def __init__(self):
        self.active_connections: List[WebSocket] = []
        self.team_connections: Dict[str, WebSocket] = {}  # team_id -> WebSocket
        self.lock = asyncio.Lock()

    async def connect(self, ws: WebSocket):
        async with self.lock:
            self.active_connections.append(ws)

    def disconnect(self, ws: WebSocket):
        self.active_connections.remove(ws)
        # Also remove team connection if present
        for team_id, conn in list(self.team_connections.items()):
            if conn == ws:
                del self.team_connections[team_id]
                break

    async def send_personal(self, message: dict, ws: WebSocket):
        try:
            await ws.send(json.dumps(message))
        except Exception:
            pass

    async def broadcast(self, message: dict, exclude: WebSocket = None):
        async with self.lock:
            for conn in self.active_connections:
                if conn != exclude:
                    try:
                        await conn.send(json.dumps(message))
                    except Exception:
                        pass

    async def send_to_team(self, message: dict, team_id: str):
        ws = self.team_connections.get(team_id)
        if ws:
            try:
                await ws.send(json.dumps(message))
            except Exception:
                pass

ws_manager = WSManager()

# ============================================================
# API Routes
# ============================================================

@app.get("/")
async def root():
    return {"message": "WANZAR v4.0 API is running", "version": "4.0.0"}

@app.get("/health")
async def health():
    return {"status": "healthy", "timestamp": datetime.utcnow().isoformat()}

# ============================================================
# Team Routes
# ============================================================

@app.post("/api/teams/", response_model=dict)
async def create_team(team: TeamCreate, db: Session = Depends(get_db)):
    """Create a new team/library."""
    token = str(uuid.uuid4())
    db_team = Team(id=token, name=team.name, token=token)
    db.add(db_team)
    db.commit()
    db.refresh(db_team)

    return {
        "id": db_team.id,
        "name": db_team.name,
        "points": db_team.points,
        "token": db_team.token
    }

@app.get("/api/teams/", response_model=List[dict])
async def list_teams(db: Session = Depends(get_db)):
    """List all teams/libraries."""
    teams = db.query(Team).all()
    return [
        {
            "id": t.id,
            "name": t.name,
            "points": t.points,
            "token": t.token
        }
        for t in teams
    ]

@app.put("/api/teams/{team_id}", response_model=dict)
async def update_team(
    team_id: str,
    team_update: TeamUpdate,
    db: Session = Depends(get_db)
):
    """Update team points."""
    db_team = db.query(Team).filter(Team.id == team_id).first()
    if not db_team:
        raise HTTPException(status_code=404, detail="Team not found")

    if team_update.points is not None:
        db_team.points = team_update.points

    db.commit()
    db.refresh(db_team)

    return {
        "id": db_team.id,
        "name": db_team.name,
        "points": db_team.points,
        "token": db_team.token
    }

# ============================================================
# Competition Routes
# ============================================================

@app.post("/api/competitions/", response_model=dict)
async def create_competition(
    competition: CompetitionCreate,
    db: Session = Depends(get_db)
):
    """Create a new competition."""
    db_competition = Competition(
        id=str(uuid.uuid4()),
        name=competition.name,
        status="waiting"
    )
    db.add(db_competition)
    db.commit()
    db.refresh(db_competition)

    return {
        "id": db_competition.id,
        "name": db_competition.name,
        "status": db_competition.status,
        "round_index": db_competition.round_index,
        "round_title": db_competition.round_title
    }

@app.get("/api/competitions/", response_model=List[dict])
async def list_competitions(db: Session = Depends(get_db)):
    """List all competitions."""
    competitions = db.query(Competition).all()
    return [
        {
            "id": c.id,
            "name": c.name,
            "status": c.status,
            "round_index": c.round_index,
            "round_title": c.round_title
        }
        for c in competitions
    ]

@app.put("/api/competitions/{competition_id}")
async def set_competition_round(
    competition_id: str,
    round_data: dict,
    db: Session = Depends(get_db)
):
    """Set current round for competition."""
    db_competition = db.query(Competition).filter(Competition.id == competition_id).first()
    if not db_competition:
        raise HTTPException(status_code=404, detail="Competition not found")

    round_index = round_data.get("round_index", 0)
    round_title = round_data.get("round_title", "Warm-up")

    db_competition.round_index = round_index
    db_competition.round_title = round_title

    if round_index > 0:
        db_competition.status = "active"
    else:
        db_competition.status = "waiting"

    db.commit()

    return {
        "id": db_competition.id,
        "name": db_competition.name,
        "status": db_competition.status,
        "round_index": db_competition.round_index,
        "round_title": db_competition.round_title
    }

# ============================================================
# Question Routes
# ============================================================

@app.post("/api/questions/", response_model=dict)
async def create_question(question: QuestionCreate, db: Session = Depends(get_db)):
    """Create a new question."""
    db_question = Question(
        id=str(uuid.uuid4()),
        round=question.round,
        category=question.category,
        question=question.question,
        answer=question.answer,
        clues=question.clues,
        points=question.points,
        image=question.image,
        group=question.group
    )
    db.add(db_question)
    db.commit()
    db.refresh(db_question)

    return {
        "id": db_question.id,
        "round": db_question.round,
        "category": db_question.category,
        "question": db_question.question,
        "answer": db_question.answer,
        "clues": db_question.clues,
        "points": db_question.points,
        "note": db_question.note,
        "image": db_question.image,
        "group": db_question.group,
        "used": db_question.used,
        "created_at": db_question.created_at.isoformat()
    }

@app.get("/api/questions/", response_model=List[dict])
async def list_questions(
    round: Optional[str] = None,
    category: Optional[str] = None,
    used: Optional[bool] = None,
    db: Session = Depends(get_db)
):
    """List questions with optional filters."""
    query = db.query(Question)

    if round:
        query = query.filter(Question.round == round)
    if category:
        query = query.filter(Question.category == category)
    if used is not None:
        query = query.filter(Question.used == used)

    questions = query.all()
    return [
        {
            "id": q.id,
            "round": q.round,
            "category": q.category,
            "question": q.question,
            "answer": q.answer,
            "clues": q.clues,
            "points": q.points,
            "note": q.note,
            "image": q.image,
            "group": q.group,
            "used": q.used,
            "created_at": q.created_at.isoformat()
        }
        for q in questions
    ]

@app.put("/api/questions/{question_id}")
async def update_question(
    question_id: str,
    question_update: QuestionUpdate,
    db: Session = Depends(get_db)
):
    """Update a question."""
    db_question = db.query(Question).filter(Question.id == question_id).first()
    if not db_question:
        raise HTTPException(status_code=404, detail="Question not found")

    if question_update.question is not None:
        db_question.question = question_update.question
    if question_update.answer is not None:
        db_question.answer = question_update.answer
    if question_update.clues is not None:
        db_question.clues = question_update.clues
    if question_update.points is not None:
        db_question.points = question_update.points
    if question_update.image is not None:
        db_question.image = question_update.image
    if question_update.group is not None:
        db_question.group = question_update.group
    if question_update.used is not None:
        db_question.used = question_update.used

    db.commit()
    db.refresh(db_question)

    return {
        "id": db_question.id,
        "round": db_question.round,
        "category": db_question.category,
        "question": db_question.question,
        "answer": db_question.answer,
        "clues": db_question.clues,
        "points": db_question.points,
        "note": db_question.note,
        "image": db_question.image,
        "group": db_question.group,
        "used": db_question.used
    }

# ============================================================
# Log Routes
# ============================================================

@app.post("/api/log/", response_model=dict)
async def create_log_entry(log: LogEntryCreate, db: Session = Depends(get_db)):
    """Create a log entry."""
    db_log = LogEntry(
        id=str(uuid.uuid4()),
        competition_id=log.competition_id or "",
        team_id=log.team_id,
        action=log.action,
        details=log.details,
        points=log.points,
        created_at=datetime.utcnow()
    )
    db.add(db_log)
    db.commit()
    db.refresh(db_log)

    return {
        "id": db_log.id,
        "competition_id": db_log.competition_id,
        "team_id": db_log.team_id,
        "action": db_log.action,
        "details": db_log.details,
        "points": db_log.points,
        "created_at": db_log.created_at.isoformat()
    }

@app.get("/api/log/")
async def list_logs(
    competition_id: Optional[str] = None,
    team_id: Optional[str] = None,
    db: Session = Depends(get_db)
):
    """List log entries."""
    query = db.query(LogEntry)

    if competition_id:
        query = query.filter(LogEntry.competition_id == competition_id)
    if team_id:
        query = query.filter(LogEntry.team_id == team_id)

    logs = query.order_by(LogEntry.created_at.desc()).limit(100).all()
    return [
        {
            "id": log.id,
            "competition_id": log.competition_id,
            "team_id": log.team_id,
            "action": log.action,
            "details": log.details,
            "points": log.points,
            "created_at": log.created_at.isoformat()
        }
        for log in logs
    ]

# ============================================================
# Settings Routes
# ============================================================

@app.get("/api/settings/")
async def get_settings(db: Session = Depends(get_db)):
    """Get application settings."""
    settings = db.query(Settings).all()
    return {s.key: s.value for s in settings}

@app.put("/api/settings/")
async def update_settings(
    settings: SettingsUpdate,
    db: Session = Depends(get_db)
):
    """Update application settings."""
    # Update or create settings
    for key, value in settings.dict(exclude_unset=True).items():
        # Convert boolean to string for storage
        str_value = str(value) if value is not None else ""

        db_setting = db.query(Settings).filter(Settings.key == key).first()
        if db_setting:
            db_setting.value = str_value
        else:
            db_setting = Settings(key=key, value=str_value)
            db.add(db_setting)

    db.commit()

    return {"message": "Settings updated successfully"}

# ============================================================
# WebSocket Endpoint
# ============================================================

@app.websocket("/ws/{team_id}")
async def websocket_endpoint(websocket: WebSocket, team_id: str):
    await ws_manager.connect(websocket)
    ws_manager.team_connections[team_id] = websocket

    try:
        while True:
            data = await websocket.receive_text()
            message = json.loads(data)

            # Handle different message types
            msg_type = message.get("type")

            if msg_type == "hello":
                # Team identification
                token = message.get("token")
                # Verify token and set connection state
                await websocket.send_json({"type": "hello_ack", "accepted": True})

            elif msg_type == "buzz":
                # Handle buzzer press
                rt = message.get("rt", 0)
                open_id = message.get("openId", 0)
                # Process buzzer through central logic
                await process_buzz(team_id, rt, open_id)

            elif msg_type == "state":
                # Send current state to team
                state = build_public_state()
                await websocket.send_json({"type": "state", "data": state})

            elif msg_type == "ping":
                # Keepalive
                await websocket.send_json({"type": "pong", "t": int(datetime.utcnow().timestamp() * 1000)})

    except WebSocketDisconnect:
        ws_manager.disconnect(websocket)

async def process_buzz(team_id: str, rt: float, open_id: int):
    """Process a buzzer press through the central server."""
    # Validate team exists
    # Check if buzzer is open
    # Check if team already buzzed
    # Record the buzz with timestamp
    # Determine order
    # Broadcast to all connections

    # For now, just broadcast the buzz to all connections
    buzz_message = {
        "type": "buzz",
        "team_id": team_id,
        "rt": rt,
        "open_id": open_id,
        "timestamp": datetime.utcnow().isoformat()
    }

    await ws_manager.broadcast(buzz_message)

def build_public_state() -> dict:
    """Build the public state to broadcast to all clients."""
    sorted_teams = sorted(
        [{"id": t.id, "name": t.name, "points": t.points}
         for t in []],  # Would query DB
        key=lambda x: x["points"],
        reverse=True
    )

    return {
        "type": "state",
        "data": {
            "teams": sorted_teams,
            "buzz": {
                "open": False,
                "order": [],
                "locked": []
            },
            "timer": {"running": False, "remaining": 0},
            "round": "warmup",
            "question": None
        }
    }

# ============================================================
# Static File Serving
# ============================================================

# Mount static files for development
# In production, serve from frontend/build

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)