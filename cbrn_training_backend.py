"""
Virtual Reality-Based Training for CBRN Disaster Response
FastAPI Backend Server & Instructor Dashboard
Based on Project Architecture (SSBT's COET, Bambhori, Jalgaon)
Authors: Prapti Shravan Mali, Harshada Sunil Mali, Rohit Pramod Nehete, Khush Aravind Borse
Guided by: Mrs. Bhagyashree Patil
"""

import os
import json
import base64
import sqlite3
import hashlib
import hmac
import secrets
import urllib.request
import urllib.error
from datetime import datetime
from typing import List, Optional, Dict, Any
from fastapi import FastAPI, HTTPException
from fastapi.responses import HTMLResponse
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel

# -------------------------------------------------------------
# Database Setup (Permanent Turso Cloud SQLite + Local sqlite3 fallback)
# Zero Cython / WDAC blocks! Preserves exact existing schema & records.
# Set TURSO_DATABASE_URL and TURSO_AUTH_TOKEN env vars on Render for permanent storage.
# -------------------------------------------------------------
DB_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "cbrn_training.db")
TURSO_DATABASE_URL = os.getenv("TURSO_DATABASE_URL", "").strip()
TURSO_AUTH_TOKEN = os.getenv("TURSO_AUTH_TOKEN", "").strip()


def _normalize_turso_url(raw_url: str) -> str:
    url = raw_url.strip().rstrip("/")
    if url.startswith("libsql://"):
        url = "https://" + url[len("libsql://"):]
    return url


def _turso_encode_arg(val: Any) -> Dict[str, Any]:
    if val is None:
        return {"type": "null"}
    if isinstance(val, bool):
        return {"type": "integer", "value": str(int(val))}
    if isinstance(val, int):
        return {"type": "integer", "value": str(val)}
    if isinstance(val, float):
        return {"type": "float", "value": val}
    if isinstance(val, (bytes, bytearray)):
        return {"type": "blob", "base64": base64.b64encode(bytes(val)).decode("ascii")}
    return {"type": "text", "value": str(val)}


def _turso_decode_val(cell: Dict[str, Any]) -> Any:
    ctype = cell.get("type")
    if ctype == "null":
        return None
    if ctype == "integer":
        return int(cell["value"])
    if ctype == "float":
        return float(cell["value"])
    if ctype == "blob":
        return base64.b64decode(cell.get("base64", ""))
    return cell.get("value")


class TursoRow:
    """Drop-in replacement for sqlite3.Row supporting index, key, .keys(), and dict(row)."""
    def __init__(self, cols: List[str], values: List[Any]):
        self._cols = cols
        self._values = values
        self._map = dict(zip(cols, values))

    def __getitem__(self, key):
        if isinstance(key, int):
            return self._values[key]
        return self._map[key]

    def __contains__(self, key):
        return key in self._map

    def __iter__(self):
        return iter(self._values)

    def __len__(self):
        return len(self._values)

    def keys(self):
        return list(self._cols)

    def get(self, key, default=None):
        return self._map.get(key, default)


class TursoCursor:
    def __init__(self, conn: "TursoConnection"):
        self._conn = conn
        self._rows: List[TursoRow] = []
        self._pos = 0
        self.lastrowid: Optional[int] = None
        self.rowcount: int = 0

    def execute(self, sql: str, params=()):
        res = self._conn._exec_pipeline(sql, list(params) if params is not None else [])
        cols = [c["name"] for c in res.get("cols", [])]
        raw_rows = res.get("rows", [])
        self._rows = [
            TursoRow(cols, [_turso_decode_val(cell) for cell in row])
            for row in raw_rows
        ]
        self._pos = 0
        lid = res.get("last_insert_rowid")
        self.lastrowid = int(lid) if lid is not None else None
        self.rowcount = int(res.get("affected_row_count", 0))
        return self

    def fetchone(self):
        if self._pos >= len(self._rows):
            return None
        row = self._rows[self._pos]
        self._pos += 1
        return row

    def fetchall(self):
        rows = self._rows[self._pos:]
        self._pos = len(self._rows)
        return rows


class TursoConnection:
    def __init__(self, db_url: str, auth_token: str):
        self._endpoint = f"{_normalize_turso_url(db_url)}/v2/pipeline"
        self._token = auth_token

    def _exec_pipeline(self, sql: str, params: List[Any]) -> Dict[str, Any]:
        stmt: Dict[str, Any] = {"sql": sql}
        if params:
            stmt["args"] = [_turso_encode_arg(p) for p in params]
        payload = json.dumps({
            "requests": [
                {"type": "execute", "stmt": stmt},
                {"type": "close"}
            ]
        }).encode("utf-8")
        req = urllib.request.Request(
            self._endpoint,
            data=payload,
            method="POST",
            headers={
                "Authorization": f"Bearer {self._token}",
                "Content-Type": "application/json",
            },
        )
        try:
            with urllib.request.urlopen(req, timeout=20) as resp:
                data = json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as e:
            err_body = e.read().decode("utf-8", errors="replace")
            raise RuntimeError(f"Turso HTTP {e.code}: {err_body}") from e

        results = data.get("results", [])
        if not results:
            raise RuntimeError("Turso returned empty pipeline results")
        first = results[0]
        if first.get("type") == "error":
            err = first.get("error", {})
            raise RuntimeError(f"Turso SQL error: {err.get('message', err)}")
        return first.get("response", {}).get("result", {})

    def cursor(self) -> TursoCursor:
        return TursoCursor(self)

    def execute(self, sql: str, params=()) -> TursoCursor:
        return self.cursor().execute(sql, params)

    def commit(self):
        # Turso HTTP pipeline auto-commits each executed statement
        pass

    def close(self):
        pass


USE_TURSO = bool(TURSO_DATABASE_URL and TURSO_AUTH_TOKEN)


def get_db_mode() -> str:
    return "turso" if USE_TURSO else "sqlite"


def get_conn():
    if USE_TURSO:
        return TursoConnection(TURSO_DATABASE_URL, TURSO_AUTH_TOKEN)
    conn = sqlite3.connect(DB_PATH, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    return conn

def init_db():
    conn = get_conn()
    try:
        cur = conn.cursor()
        cur.execute("""
            CREATE TABLE IF NOT EXISTS users (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                username VARCHAR(64) UNIQUE,
                role VARCHAR(32) DEFAULT 'trainee',
                full_name VARCHAR(128),
                department VARCHAR(128) DEFAULT 'Disaster Response & Safety',
                created_at DATETIME
            )
        """)
        cur.execute("""
            CREATE TABLE IF NOT EXISTS scenarios (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                scenario_id VARCHAR(64) UNIQUE,
                title VARCHAR(128),
                category VARCHAR(32),
                difficulty VARCHAR(32) DEFAULT 'Intermediate',
                estimated_duration_min INTEGER DEFAULT 10,
                max_score INTEGER DEFAULT 100,
                description TEXT,
                is_active BOOLEAN DEFAULT 1
            )
        """)
        cur.execute("""
            CREATE TABLE IF NOT EXISTS training_sessions (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                session_id VARCHAR(64),
                trainee_id VARCHAR(64),
                trainee_name VARCHAR(128) DEFAULT '',
                scenario_id VARCHAR(64),
                scenario_title VARCHAR(128) DEFAULT 'Chemical Emergency Safety Training',
                started_at DATETIME,
                completed_at DATETIME,
                final_score INTEGER DEFAULT 0,
                total_errors INTEGER DEFAULT 0,
                response_time VARCHAR(32) DEFAULT '00:00',
                performance_rating VARCHAR(32) DEFAULT 'IN_PROGRESS',
                status VARCHAR(32) DEFAULT 'ACTIVE'
            )
        """)
        # Safe migration for existing DBs created before multi-user trainee_name / password_hash columns
        cols = [r[1] for r in cur.execute("PRAGMA table_info(training_sessions)").fetchall()]
        if "trainee_name" not in cols:
            cur.execute("ALTER TABLE training_sessions ADD COLUMN trainee_name VARCHAR(128) DEFAULT ''")
        ucols = [r[1] for r in cur.execute("PRAGMA table_info(users)").fetchall()]
        if "password_hash" not in ucols:
            cur.execute("ALTER TABLE users ADD COLUMN password_hash VARCHAR(128) DEFAULT ''")
        cur.execute("""
            CREATE TABLE IF NOT EXISTS training_actions (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                session_id VARCHAR(64),
                trainee_id VARCHAR(64),
                action_type VARCHAR(64),
                details TEXT,
                created_at DATETIME
            )
        """)
        cur.execute("""
            CREATE TABLE IF NOT EXISTS training_task_results (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                session_id VARCHAR(64),
                trainee_id VARCHAR(64),
                task_id INTEGER,
                task_title VARCHAR(128),
                is_completed BOOLEAN DEFAULT 1,
                errors INTEGER DEFAULT 0,
                current_score INTEGER DEFAULT 0,
                recorded_at DATETIME
            )
        """)
        conn.commit()
    finally:
        conn.close()

def hash_password(pw: str) -> str:
    return hashlib.sha256(f"cbrn-ssbt:{pw}".encode("utf-8")).hexdigest()


def seed_default_data():
    conn = get_conn()
    try:
        cur = conn.cursor()
        now = datetime.utcnow().isoformat()
        scenarios = [
            ("CHEM-DISASTER-01", "Chemical Emergency Safety Training", "Chemical", "Basic", 5, 100,
             "Identify hazard perimeter, inspect chemical detection vapor sensor, select certified Level-B protective gear, evacuate through decontamination arch, and submit control telemetry report.", 1),
            ("RAD-DISASTER-02", "Radiological Dispersion Perimeter Containment", "Radiological", "Intermediate", 8, 100,
             "Survey area using digital ionizing radiation dosimeter, assess shielding zones, observe ALARA guidelines, and secure contaminated material perimeter.", 1),
            ("BIO-DISASTER-03", "Biological Agent Quarantine Protocol", "Biological", "Advanced", 12, 100,
             "Verify negative pressure airlock, inspect biosafety cabinet level-3 seals, don PAPR respirators, and record sample telemetry.", 1),
            ("NUC-DISASTER-04", "Nuclear Thermal Fallout Drill", "Nuclear", "Advanced", 10, 100,
             "Respond to simulated fallout particulate release, verify dosimetry levels, equip encapsulated suit, clear decontamination shower, and report.", 1),
        ]
        for sc in scenarios:
            cur.execute("""
                INSERT OR IGNORE INTO scenarios
                (scenario_id, title, category, difficulty, estimated_duration_min, max_score, description, is_active)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """, sc)

        users = [
            ("instructor01", "instructor", "Mrs. Bhagyashree Patil", "CBRN Project Guide", now),
            ("TRAINEE-0149", "trainee", "Rohit Pramod Nehete", "Computer Engineering", now),
            ("TRAINEE-0150", "trainee", "Prapti Shravan Mali", "Computer Engineering", now),
            ("TRAINEE-0151", "trainee", "Harshada Sunil Mali", "Computer Engineering", now),
            ("TRAINEE-0152", "trainee", "Khush Aravind Borse", "Computer Engineering", now),
        ]
        for u in users:
            cur.execute("""
                INSERT OR IGNORE INTO users (username, role, full_name, department, created_at)
                VALUES (?, ?, ?, ?, ?)
            """, u)
        # Ensure instructor01 has a default password hash (admin123)
        cur.execute("""
            UPDATE users SET password_hash = ?
            WHERE username = 'instructor01' AND (password_hash IS NULL OR password_hash = '')
        """, (hash_password("admin123"),))
        conn.commit()
    except Exception as e:
        print(f"Error seeding data: {e}")
    finally:
        conn.close()

init_db()
seed_default_data()


# -------------------------------------------------------------
# Pydantic Schemas
# -------------------------------------------------------------
class LoginRequest(BaseModel):
    username: str
    password: Optional[str] = "admin123"

class SessionStartRequest(BaseModel):
    trainee_id: str = "TRAINEE-0149"
    trainee_name: Optional[str] = ""
    scenario_id: str = "CHEM-DISASTER-01"
    started_at: Optional[str] = None

class ActionLogRequest(BaseModel):
    trainee_id: str
    trainee_name: Optional[str] = ""
    session_id: Optional[str] = ""
    scenario_id: str
    action_type: str
    details: str
    timestamp: Optional[str] = None

class TaskResultRequest(BaseModel):
    trainee_id: str
    trainee_name: Optional[str] = ""
    session_id: Optional[str] = ""
    scenario_id: str
    task_id: int
    task_title: str
    is_completed: bool
    errors: int
    current_score: int

class SessionCompleteRequest(BaseModel):
    trainee_id: str
    trainee_name: Optional[str] = ""
    session_id: Optional[str] = ""
    scenario_id: str
    final_score: int
    total_errors: int
    response_time: str
    performance_rating: str

class ControlCommandRequest(BaseModel):
    power_failure: Optional[bool] = None
    hazard_escalated: Optional[bool] = None
    alert_message: Optional[str] = None

class ScenarioCreateRequest(BaseModel):
    scenario_id: str
    title: str
    category: str = "Chemical"
    difficulty: str = "Intermediate"
    estimated_duration_min: int = 8
    max_score: int = 100
    description: str = ""

# In-memory live simulation hazard state polled by Unity every 2s (zero lag)
LIVE_CONTROL_STATE: Dict[str, Any] = {
    "power_failure": False,
    "hazard_escalated": False,
    "alert_message": "",
    "alert_id": 0
}


# -------------------------------------------------------------
# FastAPI App Initialization
# -------------------------------------------------------------
app = FastAPI(
    title="CBRN Disaster Response Virtual Training System - Backend",
    description="Architecture Component: FastAPI Server & Instructor Dashboard for Unity 3D Simulation",
    version="2.0.0"
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

SCENARIO_TITLES = {
    "CHEM-DISASTER-01": "Chemical Emergency Safety Training",
    "RAD-DISASTER-02": "Radiological Dispersion Perimeter Containment",
    "BIO-DISASTER-03": "Biological Agent Quarantine Protocol",
    "NUC-DISASTER-04": "Nuclear Thermal Fallout Drill",
}


# -------------------------------------------------------------
# Authentication & User Endpoints
# -------------------------------------------------------------
@app.post("/api/auth/login")
def login(req: LoginRequest):
    conn = get_conn()
    try:
        uname = (req.username or "").strip()
        pw = req.password or ""
        if not uname:
            raise HTTPException(status_code=400, detail="Username is required")
        row = conn.execute("SELECT * FROM users WHERE username = ?", (uname,)).fetchone()
        if not row:
            raise HTTPException(status_code=401, detail="Invalid username or password")
        stored_hash = row["password_hash"] if "password_hash" in row.keys() and row["password_hash"] else ""
        if row["role"] == "instructor":
            expected = stored_hash or hash_password("admin123")
            if not hmac.compare_digest(hash_password(pw), expected):
                raise HTTPException(status_code=401, detail="Invalid instructor password")
        token = secrets.token_hex(16)
        return {
            "status": "success",
            "token": token,
            "username": row["username"],
            "role": row["role"],
            "full_name": row["full_name"],
            "department": row["department"]
        }
    finally:
        conn.close()


# -------------------------------------------------------------
# Scenario Management Endpoints (CRUD + Toggle Active)
# -------------------------------------------------------------
@app.get("/api/scenarios")
def get_scenarios():
    conn = get_conn()
    try:
        rows = conn.execute("SELECT * FROM scenarios ORDER BY id ASC").fetchall()
        return [dict(r) for r in rows]
    finally:
        conn.close()


@app.post("/api/scenarios")
def create_scenario(req: ScenarioCreateRequest):
    conn = get_conn()
    try:
        sid = req.scenario_id.strip().upper().replace(" ", "-")
        title = req.title.strip()
        if not sid or not title:
            raise HTTPException(status_code=400, detail="Scenario ID and Title are required")
        existing = conn.execute("SELECT id FROM scenarios WHERE scenario_id = ?", (sid,)).fetchone()
        if existing:
            raise HTTPException(status_code=409, detail="Scenario ID already exists")
        conn.execute("""
            INSERT INTO scenarios (scenario_id, title, category, difficulty, estimated_duration_min, max_score, description, is_active)
            VALUES (?, ?, ?, ?, ?, ?, ?, 1)
        """, (sid, title, req.category.strip(), req.difficulty.strip(), int(req.estimated_duration_min), int(req.max_score), req.description.strip()))
        conn.commit()
        SCENARIO_TITLES[sid] = title
        row = conn.execute("SELECT * FROM scenarios WHERE scenario_id = ?", (sid,)).fetchone()
        return dict(row)
    finally:
        conn.close()


@app.patch("/api/scenarios/{scenario_id}/toggle")
def toggle_scenario(scenario_id: str):
    conn = get_conn()
    try:
        row = conn.execute("SELECT * FROM scenarios WHERE scenario_id = ?", (scenario_id,)).fetchone()
        if not row:
            raise HTTPException(status_code=404, detail="Scenario not found")
        new_val = 0 if row["is_active"] else 1
        conn.execute("UPDATE scenarios SET is_active = ? WHERE scenario_id = ?", (new_val, scenario_id))
        conn.commit()
        updated = conn.execute("SELECT * FROM scenarios WHERE scenario_id = ?", (scenario_id,)).fetchone()
        return dict(updated)
    finally:
        conn.close()


@app.get("/api/scenarios/{scenario_id}")
def get_scenario(scenario_id: str):
    conn = get_conn()
    try:
        row = conn.execute("SELECT * FROM scenarios WHERE scenario_id = ?", (scenario_id,)).fetchone()
        if not row:
            raise HTTPException(status_code=404, detail="Scenario not found")
        return dict(row)
    finally:
        conn.close()


# -------------------------------------------------------------
# Training Simulation Telemetry Endpoints (Connected with Unity)
# -------------------------------------------------------------
def upsert_trainee_user(conn, trainee_id: str, trainee_name: str):
    clean_id = (trainee_id or "UNKNOWN").strip()
    clean_name = (trainee_name or "").strip() or clean_id
    existing = conn.execute("SELECT id FROM users WHERE username = ?", (clean_id,)).fetchone()
    if existing:
        if trainee_name and trainee_name.strip():
            conn.execute("UPDATE users SET full_name = ? WHERE username = ?", (clean_name, clean_id))
    else:
        conn.execute(
            "INSERT INTO users (username, role, full_name, department, created_at) VALUES (?, 'trainee', ?, 'CBRN Trainee', ?)",
            (clean_id, clean_name, datetime.utcnow().isoformat())
        )
    return clean_id, clean_name


@app.post("/api/training/session/start")
def start_session(req: SessionStartRequest):
    conn = get_conn()
    try:
        clean_id, clean_name = upsert_trainee_user(conn, req.trainee_id, req.trainee_name or "")
        sess_id = f"SESS-{int(datetime.utcnow().timestamp() * 1000) % 1000000000}"
        sc_title = SCENARIO_TITLES.get(req.scenario_id, "Chemical Emergency Safety Training")
        conn.execute("""
            INSERT INTO training_sessions
            (session_id, trainee_id, trainee_name, scenario_id, scenario_title, started_at, final_score, total_errors, response_time, performance_rating, status)
            VALUES (?, ?, ?, ?, ?, ?, 0, 0, '00:00', 'IN_PROGRESS', 'ACTIVE')
        """, (sess_id, clean_id, clean_name, req.scenario_id, sc_title, datetime.utcnow().isoformat()))
        conn.commit()
        return {
            "status": "success",
            "message": "Training session started",
            "session_id": sess_id,
            "trainee_id": clean_id,
            "trainee_name": clean_name
        }
    finally:
        conn.close()


@app.post("/api/training/action")
def log_action(req: ActionLogRequest):
    conn = get_conn()
    try:
        clean_id, clean_name = upsert_trainee_user(conn, req.trainee_id, req.trainee_name or "")
        label = f"{clean_name} ({clean_id})" if clean_name != clean_id else clean_id
        conn.execute("""
            INSERT INTO training_actions (session_id, trainee_id, action_type, details, created_at)
            VALUES (?, ?, ?, ?, ?)
        """, (req.session_id or req.scenario_id, label, req.action_type, req.details, datetime.utcnow().isoformat()))
        conn.commit()
        return {"status": "success", "message": "Action logged"}
    finally:
        conn.close()


@app.post("/api/training/task-result")
def record_task_result(req: TaskResultRequest):
    conn = get_conn()
    try:
        clean_id, _ = upsert_trainee_user(conn, req.trainee_id, req.trainee_name or "")
        conn.execute("""
            INSERT INTO training_task_results
            (session_id, trainee_id, task_id, task_title, is_completed, errors, current_score, recorded_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        """, (req.session_id or req.scenario_id, clean_id, req.task_id, req.task_title, int(req.is_completed), req.errors, req.current_score, datetime.utcnow().isoformat()))
        conn.commit()
        return {"status": "success", "message": f"Task {req.task_id} result logged"}
    finally:
        conn.close()


@app.post("/api/training/session/complete")
def complete_session(req: SessionCompleteRequest):
    conn = get_conn()
    try:
        clean_id, clean_name = upsert_trainee_user(conn, req.trainee_id, req.trainee_name or "")
        row = None
        if req.session_id:
            row = conn.execute("SELECT * FROM training_sessions WHERE session_id = ? LIMIT 1", (req.session_id,)).fetchone()
        if not row:
            row = conn.execute(
                "SELECT * FROM training_sessions WHERE trainee_id = ? AND status = 'ACTIVE' ORDER BY id DESC LIMIT 1",
                (clean_id,)
            ).fetchone()
        now = datetime.utcnow().isoformat()
        sc_title = SCENARIO_TITLES.get(req.scenario_id, "Chemical Emergency Safety Training")

        if not row:
            sess_id = req.session_id or f"SESS-{int(datetime.utcnow().timestamp() * 1000) % 1000000000}"
            conn.execute("""
                INSERT INTO training_sessions
                (session_id, trainee_id, trainee_name, scenario_id, scenario_title, started_at, completed_at, final_score, total_errors, response_time, performance_rating, status)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'COMPLETED')
            """, (sess_id, clean_id, clean_name, req.scenario_id, sc_title, now, now, req.final_score, req.total_errors, req.response_time, req.performance_rating))
        else:
            sess_id = row["session_id"]
            conn.execute("""
                UPDATE training_sessions
                SET trainee_name = ?, scenario_id = ?, scenario_title = ?, completed_at = ?, final_score = ?, total_errors = ?, response_time = ?, performance_rating = ?, status = 'COMPLETED'
                WHERE id = ?
            """, (clean_name, req.scenario_id, sc_title, now, req.final_score, req.total_errors, req.response_time, req.performance_rating, row["id"]))
        conn.commit()
        return {
            "status": "success",
            "message": "Training session completed and report persisted",
            "session_id": sess_id,
            "trainee_name": clean_name,
            "score": req.final_score,
            "rating": req.performance_rating
        }
    finally:
        conn.close()


@app.get("/api/training/sessions")
def list_sessions():
    conn = get_conn()
    try:
        rows = conn.execute("""
            SELECT s.*, COALESCE(NULLIF(s.trainee_name, ''), u.full_name, s.trainee_id) AS display_name
            FROM training_sessions s
            LEFT JOIN users u ON u.username = s.trainee_id
            ORDER BY s.id DESC LIMIT 100
        """).fetchall()
        return [dict(r) for r in rows]
    finally:
        conn.close()


@app.get("/api/training/actions")
def list_actions(session_id: Optional[str] = None):
    conn = get_conn()
    try:
        if session_id:
            rows = conn.execute("SELECT * FROM training_actions WHERE session_id = ? ORDER BY id DESC LIMIT 100", (session_id,)).fetchall()
        else:
            rows = conn.execute("SELECT * FROM training_actions ORDER BY id DESC LIMIT 100").fetchall()
        return [dict(r) for r in rows]
    finally:
        conn.close()


@app.get("/api/training/analytics")
def get_analytics():
    conn = get_conn()
    try:
        total_sessions = conn.execute("SELECT COUNT(*) FROM training_sessions").fetchone()[0]
        completed_sessions = conn.execute("SELECT COUNT(*) FROM training_sessions WHERE status = 'COMPLETED'").fetchone()[0]
        score_rows = conn.execute("SELECT final_score FROM training_sessions WHERE status = 'COMPLETED'").fetchall()
        avg_score = round(sum(r[0] for r in score_rows) / len(score_rows), 1) if score_rows else 0
        total_errors = conn.execute("SELECT COUNT(*) FROM training_actions WHERE action_type LIKE '%Incorrect%'").fetchone()[0]
        active_trainees = conn.execute("SELECT COUNT(*) FROM users WHERE role = 'trainee'").fetchone()[0]
        return {
            "total_sessions": total_sessions,
            "completed_sessions": completed_sessions,
            "average_score": avg_score,
            "total_incorrect_actions": total_errors,
            "active_trainees": active_trainees
        }
    finally:
        conn.close()


@app.get("/api/health")
def health_check():
    """Lightweight 24x7 keep-alive & DB status endpoint for UptimeRobot / cron-job.org."""
    db_mode = get_db_mode()
    db_ok = True
    try:
        conn = get_conn()
        try:
            conn.execute("SELECT 1").fetchone()
        finally:
            conn.close()
    except Exception:
        db_ok = False
    return {
        "status": "ok" if db_ok else "degraded",
        "database": db_mode,
        "db_connected": db_ok,
        "timestamp": datetime.utcnow().isoformat() + "Z"
    }


@app.get("/api/control/state")
def get_live_control_state():
    return LIVE_CONTROL_STATE


@app.post("/api/control/command")
def post_live_control_command(cmd: ControlCommandRequest):
    if cmd.power_failure is not None:
        LIVE_CONTROL_STATE["power_failure"] = cmd.power_failure
    if cmd.hazard_escalated is not None:
        LIVE_CONTROL_STATE["hazard_escalated"] = cmd.hazard_escalated
    if cmd.alert_message is not None:
        LIVE_CONTROL_STATE["alert_message"] = cmd.alert_message
        if cmd.alert_message.strip():
            LIVE_CONTROL_STATE["alert_id"] = LIVE_CONTROL_STATE.get("alert_id", 0) + 1
    return {"status": "ok", "state": LIVE_CONTROL_STATE}


@app.get("/api/training/sessions/{session_id}/certificate", response_class=HTMLResponse)
def get_session_certificate(session_id: str):
    conn = get_conn()
    try:
        sess = conn.execute("SELECT * FROM training_sessions WHERE session_id = ? LIMIT 1", (session_id,)).fetchone()
        if not sess:
            raise HTTPException(status_code=404, detail="Training session not found")
        display_name = (sess["trainee_name"] or "").strip() if "trainee_name" in sess.keys() else ""
        if not display_name:
            user = conn.execute("SELECT full_name FROM users WHERE username = ? LIMIT 1", (sess["trainee_id"],)).fetchone()
            display_name = user["full_name"] if user else sess["trainee_id"]
        raw_dt = sess["completed_at"] or sess["started_at"] or datetime.utcnow().isoformat()
        try:
            date_str = datetime.fromisoformat(str(raw_dt).replace("Z", "")).strftime("%d %B %Y")
        except Exception:
            date_str = str(raw_dt)[:10]
        score = int(sess["final_score"] or 0)
        grade_color = "#10b981" if score >= 75 else "#f59e0b" if score >= 50 else "#ef4444"
        passed = "CERTIFIED RESPONDER" if score >= 60 else "RETRAINING ADVISED"

        cert_html = f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<title>CBRN Training Certificate - {sess['session_id']}</title>
<style>
  body {{ font-family: 'Segoe UI', Arial, sans-serif; background: #0f172a; margin: 0; padding: 32px; display: flex; flex-direction: column; align-items: center; }}
  .cert {{ background: #ffffff; color: #0f172a; width: 880px; max-width: 96vw; padding: 48px 56px; border: 12px double #0284c7; border-radius: 12px; box-shadow: 0 24px 60px rgba(0,0,0,.45); text-align: center; }}
  .college {{ font-size: 15px; font-weight: 700; color: #0369a1; letter-spacing: 1px; text-transform: uppercase; }}
  h1 {{ font-size: 36px; margin: 14px 0 6px; letter-spacing: 2px; color: #0f172a; }}
  .sub {{ font-size: 14px; color: #475569; margin-bottom: 26px; }}
  .name {{ font-size: 32px; font-weight: 800; color: #0284c7; margin: 10px 0; border-bottom: 2px solid #cbd5e1; display: inline-block; padding: 0 28px 6px; }}
  .metrics {{ display: grid; grid-template-columns: repeat(4, 1fr); gap: 14px; margin: 28px 0; }}
  .box {{ background: #f1f5f9; border-radius: 8px; padding: 14px; }}
  .box span {{ display: block; font-size: 11px; color: #64748b; text-transform: uppercase; font-weight: 700; }}
  .box strong {{ font-size: 20px; color: #0f172a; }}
  .badge {{ display: inline-block; padding: 8px 22px; border-radius: 99px; background: {grade_color}; color: #fff; font-weight: 800; letter-spacing: 1px; margin: 10px 0 26px; }}
  .sigs {{ display: flex; justify-content: space-between; margin-top: 38px; padding: 0 24px; font-size: 13px; color: #334155; }}
  .sig-line {{ border-top: 1px solid #334155; padding-top: 6px; min-width: 210px; }}
  .print-btn {{ margin-top: 20px; background: #0284c7; color: #fff; border: none; padding: 12px 26px; border-radius: 8px; font-size: 15px; font-weight: 700; cursor: pointer; }}
  @media print {{ body {{ background: #fff; padding: 0; }} .print-btn {{ display: none; }} .cert {{ box-shadow: none; width: 100%; border-width: 10px; }} }}
</style>
</head>
<body>
  <div class="cert">
    <div class="college">SSBT's College of Engineering &amp; Technology, Bambhori, Jalgaon</div>
    <h1>CERTIFICATE OF COMPLETION</h1>
    <div class="sub">Virtual Reality-Based Training for CBRN Disaster Response</div>
    <p style="font-size:15px;color:#334155;">This certifies that</p>
    <div class="name">{display_name}</div>
    <p style="font-size:14px;color:#475569;">({sess['trainee_id']}) has completed the virtual simulation module:</p>
    <p style="font-size:19px;font-weight:700;color:#0f172a;margin:8px 0;">{sess['scenario_title']}</p>
    <div class="badge">{passed} &bull; {sess['performance_rating']}</div>
    <div class="metrics">
      <div class="box"><span>Final Score</span><strong>{score} / 100</strong></div>
      <div class="box"><span>Errors</span><strong>{sess['total_errors']}</strong></div>
      <div class="box"><span>Response Time</span><strong>{sess['response_time']}</strong></div>
      <div class="box"><span>Session ID</span><strong style="font-size:13px;">{sess['session_id']}</strong></div>
    </div>
    <div class="sigs">
      <div class="sig-line">Date: {date_str}</div>
      <div class="sig-line">Mrs. Bhagyashree Patil<br><small>Project Guide / Instructor</small></div>
    </div>
  </div>
  <button class="print-btn" onclick="window.print()">Print / Save as PDF Certificate</button>
</body>
</html>"""
        return HTMLResponse(content=cert_html)
    finally:
        conn.close()


# -------------------------------------------------------------
# Instructor Dashboard (Frontend: HTML5 + CSS3 + React-style UI)
# Directly fulfills Slide 7 & Slide 10 Requirements
# -------------------------------------------------------------
@app.get("/", response_class=HTMLResponse)
@app.get("/dashboard", response_class=HTMLResponse)
def instructor_dashboard():
    html_content = """<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>CBRN Disaster Response - Instructor Dashboard</title>
    <link href="https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700;800&family=JetBrains+Mono:wght@400;600&display=swap" rel="stylesheet">
    <style>
        :root {
            --bg-primary: #0a0e17;
            --bg-secondary: #111827;
            --bg-card: #162032;
            --accent-cyan: #06b6d4;
            --accent-blue: #3b82f6;
            --accent-green: #10b981;
            --accent-amber: #f59e0b;
            --accent-red: #ef4444;
            --text-primary: #f9fafb;
            --text-secondary: #9ca3af;
            --border-color: rgba(255, 255, 255, 0.08);
            --font-main: 'Inter', -apple-system, sans-serif;
            --font-mono: 'JetBrains Mono', monospace;
        }

        * { margin: 0; padding: 0; box-sizing: border-box; }
        body {
            background-color: var(--bg-primary);
            color: var(--text-primary);
            font-family: var(--font-main);
            min-height: 100vh;
            display: flex;
            flex-direction: column;
        }

        /* Top Header */
        header {
            background: linear-gradient(180deg, #131c2e 0%, var(--bg-secondary) 100%);
            border-bottom: 1px solid var(--border-color);
            padding: 16px 32px;
            display: flex;
            align-items: center;
            justify-content: space-between;
        }
        .brand {
            display: flex;
            align-items: center;
            gap: 16px;
        }
        .brand-badge {
            background: linear-gradient(135deg, #0ea5e9, #0284c7);
            color: white;
            font-size: 13px;
            font-weight: 800;
            padding: 6px 12px;
            border-radius: 6px;
            letter-spacing: 1px;
        }
        .brand-title {
            font-size: 20px;
            font-weight: 700;
            letter-spacing: -0.5px;
        }
        .brand-sub {
            font-size: 12px;
            color: var(--text-secondary);
        }
        .header-meta {
            text-align: right;
            font-size: 13px;
            color: var(--text-secondary);
        }
        .header-meta strong {
            color: var(--accent-cyan);
        }

        /* Nav Tabs */
        .nav-tabs {
            background-color: var(--bg-secondary);
            border-bottom: 1px solid var(--border-color);
            padding: 0 32px;
            display: flex;
            gap: 24px;
        }
        .tab-btn {
            background: none;
            border: none;
            color: var(--text-secondary);
            font-family: var(--font-main);
            font-size: 14px;
            font-weight: 600;
            padding: 14px 4px;
            cursor: pointer;
            position: relative;
            transition: color 0.2s;
        }
        .tab-btn:hover { color: var(--text-primary); }
        .tab-btn.active {
            color: var(--accent-cyan);
        }
        .tab-btn.active::after {
            content: '';
            position: absolute;
            bottom: -1px;
            left: 0;
            right: 0;
            height: 2px;
            background: var(--accent-cyan);
            border-radius: 2px;
        }

        /* Main Container */
        main {
            padding: 28px 32px;
            flex: 1;
            max-width: 1600px;
            width: 100%;
            margin: 0 auto;
        }

        /* Stats Grid */
        .stats-grid {
            display: grid;
            grid-template-columns: repeat(auto-fit, minmax(240px, 1fr));
            gap: 20px;
            margin-bottom: 28px;
        }
        .stat-card {
            background: var(--bg-card);
            border: 1px solid var(--border-color);
            border-radius: 12px;
            padding: 20px;
            display: flex;
            flex-direction: column;
            gap: 8px;
            box-shadow: 0 4px 16px rgba(0, 0, 0, 0.2);
        }
        .stat-label {
            font-size: 13px;
            font-weight: 600;
            color: var(--text-secondary);
            text-transform: uppercase;
            letter-spacing: 0.5px;
        }
        .stat-value {
            font-size: 32px;
            font-weight: 800;
            color: var(--text-primary);
            font-family: var(--font-mono);
        }
        .stat-sub {
            font-size: 12px;
            color: var(--accent-green);
        }

        /* Live Indicator Banner */
        .live-banner {
            background: rgba(16, 185, 129, 0.1);
            border: 1px solid rgba(16, 185, 129, 0.3);
            border-radius: 10px;
            padding: 12px 20px;
            margin-bottom: 24px;
            display: flex;
            align-items: center;
            justify-content: space-between;
        }
        .live-pulse {
            display: flex;
            align-items: center;
            gap: 10px;
            font-size: 14px;
            font-weight: 600;
            color: var(--accent-green);
        }
        .pulse-dot {
            width: 10px;
            height: 10px;
            background: var(--accent-green);
            border-radius: 50%;
            animation: pulse 1.5s infinite;
        }
        @keyframes pulse {
            0% { transform: scale(0.9); opacity: 1; box-shadow: 0 0 0 0 rgba(16, 185, 129, 0.7); }
            70% { transform: scale(1.1); opacity: 0.8; box-shadow: 0 0 0 8px rgba(16, 185, 129, 0); }
            100% { transform: scale(0.9); opacity: 1; box-shadow: 0 0 0 0 rgba(16, 185, 129, 0); }
        }

        /* Section Cards */
        .content-card {
            background: var(--bg-card);
            border: 1px solid var(--border-color);
            border-radius: 12px;
            padding: 24px;
            margin-bottom: 28px;
            box-shadow: 0 4px 20px rgba(0, 0, 0, 0.25);
        }
        .card-header {
            display: flex;
            align-items: center;
            justify-content: space-between;
            margin-bottom: 20px;
        }
        .card-title {
            font-size: 18px;
            font-weight: 700;
        }

        /* Table */
        .table-responsive {
            overflow-x: auto;
        }
        table {
            width: 100%;
            border-collapse: collapse;
            text-align: left;
            font-size: 14px;
        }
        th {
            background-color: var(--bg-secondary);
            color: var(--text-secondary);
            font-weight: 600;
            padding: 12px 16px;
            border-bottom: 1px solid var(--border-color);
        }
        td {
            padding: 14px 16px;
            border-bottom: 1px solid var(--border-color);
        }
        tr:hover td {
            background-color: rgba(255, 255, 255, 0.02);
        }

        /* Badges */
        .badge {
            display: inline-block;
            padding: 4px 8px;
            border-radius: 4px;
            font-size: 12px;
            font-weight: 700;
            font-family: var(--font-mono);
        }
        .badge-success { background: rgba(16, 185, 129, 0.15); color: #34d399; }
        .badge-warning { background: rgba(245, 158, 11, 0.15); color: #fbbf24; }
        .badge-danger { background: rgba(239, 68, 68, 0.15); color: #f87171; }
        .badge-info { background: rgba(6, 182, 212, 0.15); color: #38bdf8; }

        /* Action Buttons */
        .btn {
            background: var(--accent-blue);
            color: white;
            border: none;
            padding: 8px 14px;
            border-radius: 6px;
            font-size: 13px;
            font-weight: 600;
            cursor: pointer;
            transition: opacity 0.2s;
            text-decoration: none;
            display: inline-flex;
            align-items: center;
            gap: 6px;
        }
        .btn:hover { opacity: 0.9; }
        .btn-outline {
            background: transparent;
            border: 1px solid var(--border-color);
            color: var(--text-primary);
        }
        .btn-outline:hover { background: rgba(255, 255, 255, 0.05); }

        /* Report Modal */
        .modal-overlay {
            display: none;
            position: fixed;
            inset: 0;
            background: rgba(0, 0, 0, 0.85);
            backdrop-filter: blur(4px);
            z-index: 999;
            align-items: center;
            justify-content: center;
            padding: 20px;
        }
        .modal-overlay.active { display: flex; }
        .modal-card {
            background: var(--bg-card);
            border: 1px solid rgba(255, 255, 255, 0.15);
            border-radius: 14px;
            max-width: 750px;
            width: 100%;
            padding: 32px;
            box-shadow: 0 16px 40px rgba(0, 0, 0, 0.6);
            position: relative;
        }
        .modal-close {
            position: absolute;
            top: 20px;
            right: 20px;
            background: none;
            border: none;
            color: var(--text-secondary);
            font-size: 24px;
            cursor: pointer;
        }

        /* College / Project Header inside Report */
        .report-header {
            text-align: center;
            border-bottom: 2px solid var(--accent-cyan);
            padding-bottom: 16px;
            margin-bottom: 24px;
        }
        .report-header h2 { font-size: 20px; color: var(--accent-cyan); }
        .report-header p { font-size: 13px; color: var(--text-secondary); margin-top: 4px; }

        /* Grid info */
        .report-grid {
            display: grid;
            grid-template-columns: 1fr 1fr;
            gap: 16px;
            margin-bottom: 24px;
        }
        .report-item {
            background: var(--bg-secondary);
            padding: 12px 16px;
            border-radius: 8px;
        }
        .report-item span { font-size: 12px; color: var(--text-secondary); display: block; }
        .report-item strong { font-size: 16px; color: var(--text-primary); font-family: var(--font-mono); }

        /* Footer */
        footer {
            background: var(--bg-secondary);
            border-top: 1px solid var(--border-color);
            padding: 16px 32px;
            text-align: center;
            font-size: 13px;
            color: var(--text-secondary);
        }
    </style>
</head>
<body>

    <!-- Instructor Login Gate Overlay (FR-1: User Authentication Module) -->
    <div id="login-overlay" style="position:fixed;inset:0;background:rgba(6,10,18,0.97);z-index:9999;display:flex;align-items:center;justify-content:center;">
        <div style="background:#111b2c;border:1px solid rgba(6,182,212,0.45);border-top:4px solid #06b6d4;border-radius:14px;padding:36px 38px;width:420px;max-width:92vw;box-shadow:0 24px 70px rgba(0,0,0,0.65);">
            <div style="display:flex;align-items:center;gap:12px;margin-bottom:8px;">
                <span class="brand-badge">CBRN VR</span>
                <span style="font-size:13px;color:var(--text-secondary);font-weight:600;">INSTRUCTOR PORTAL</span>
            </div>
            <h2 style="font-size:22px;margin:8px 0 6px;color:#fff;">Instructor Sign In</h2>
            <p style="font-size:13px;color:var(--text-secondary);margin-bottom:20px;">Authorized access to monitor trainees, scenarios, and evaluation reports.</p>
            <label style="display:block;font-size:12px;font-weight:700;color:#cbd5e1;margin-bottom:6px;">USERNAME</label>
            <input id="login-user" type="text" value="instructor01" placeholder="instructor01" style="width:100%;padding:11px 13px;border-radius:8px;border:1px solid rgba(255,255,255,0.12);background:#0b1220;color:#fff;margin-bottom:14px;font-size:14px;">
            <label style="display:block;font-size:12px;font-weight:700;color:#cbd5e1;margin-bottom:6px;">PASSWORD</label>
            <input id="login-pass" type="password" placeholder="Enter password" onkeydown="if(event.key==='Enter')doLogin()" style="width:100%;padding:11px 13px;border-radius:8px;border:1px solid rgba(255,255,255,0.12);background:#0b1220;color:#fff;margin-bottom:10px;font-size:14px;">
            <div id="login-error" style="color:#f87171;font-size:13px;min-height:20px;margin-bottom:10px;"></div>
            <button class="btn" style="width:100%;padding:12px;font-size:15px;" onclick="doLogin()">Sign In to Dashboard</button>
            <div style="font-size:11px;color:#64748b;margin-top:12px;text-align:center;">Demo credentials: <code style="color:#38bdf8;">instructor01</code> / <code style="color:#38bdf8;">admin123</code></div>
        </div>
    </div>

    <!-- Header -->
    <header>
        <div class="brand">
            <div class="brand-badge">CBRN VR</div>
            <div>
                <div class="brand-title">Virtual Reality-Based Training for CBRN Disaster Response</div>
                <div class="brand-sub">Instructor Monitoring & Performance Evaluation Dashboard (Slide 7 Architecture)</div>
            </div>
        </div>
        <div class="header-meta" style="display:flex;align-items:center;gap:16px;">
            <div>
                SSBT’s College of Engineering & Technology, Bambhori, Jalgaon<br>
                Guide: <strong id="logged-in-name">Mrs. Bhagyashree Patil</strong>
            </div>
            <button class="btn btn-outline" onclick="doLogout()" style="padding:7px 14px;font-size:12px;">Logout</button>
        </div>
    </header>

    <!-- Nav Tabs -->
    <div class="nav-tabs">
        <button class="tab-btn active" onclick="switchTab('sessions')">Live Sessions & Telemetry</button>
        <button class="tab-btn" onclick="switchTab('scenarios')">Manage Scenarios</button>
        <button class="tab-btn" onclick="switchTab('actions')">Audit Trail & Action Logs</button>
        <button class="tab-btn" onclick="switchTab('project')">Project & Architecture Info</button>
    </div>

    <!-- Main Content -->
    <main>

        <!-- Stats Overview -->
        <div class="stats-grid">
            <div class="stat-card">
                <div class="stat-label">Total Training Sessions</div>
                <div class="stat-value" id="stat-total">0</div>
                <div class="stat-sub">Persisted in SQLite / MySQL DB</div>
            </div>
            <div class="stat-card">
                <div class="stat-label">Average Trainee Score</div>
                <div class="stat-value" id="stat-score" style="color: var(--accent-cyan);">0.0 / 100</div>
                <div class="stat-sub">+20 per task, -5 error penalty</div>
            </div>
            <div class="stat-card">
                <div class="stat-label">Completed Sessions</div>
                <div class="stat-value" id="stat-completed" style="color: var(--accent-green);">0</div>
                <div class="stat-sub">Successful evacuations</div>
            </div>
            <div class="stat-card">
                <div class="stat-label">Total Recorded Errors</div>
                <div class="stat-value" id="stat-errors" style="color: var(--accent-red);">0</div>
                <div class="stat-sub">Incorrect gear / early exit</div>
            </div>
        </div>

        <!-- Live Unity Connection & Instructor Hazard Control Banner -->
        <div class="live-banner" style="flex-wrap: wrap; gap: 12px;">
            <div class="live-pulse">
                <div class="pulse-dot"></div>
                <span>FastAPI Backend Active &bull; Live Unity 3D Control Ready</span>
            </div>
            <div style="display: flex; flex-wrap: wrap; gap: 8px; align-items: center;">
                <button class="btn" style="background: #dc2626;" onclick="sendControl({power_failure: true, alert_message: 'INSTRUCTOR EVENT: POWER FAILURE! Switch to emergency protocol.'})">Trigger Power Failure</button>
                <button class="btn" style="background: #d97706;" onclick="sendControl({hazard_escalated: true, alert_message: 'INSTRUCTOR EVENT: HAZARD LEAK ESCALATED! High readings detected.'})">Escalate Hazard</button>
                <button class="btn" style="background: #059669;" onclick="sendControl({power_failure: false, hazard_escalated: false, alert_message: 'Facility restored to normal parameters.'})">Restore Normal</button>
                <button class="btn btn-outline" onclick="loadAllData()">Refresh Data</button>
            </div>
        </div>

        <!-- TAB 1: Sessions & Telemetry -->
        <div id="tab-sessions">
            <div class="content-card">
                <div class="card-header" style="flex-wrap:wrap;gap:12px;">
                    <div class="card-title">Trainee Performance Records &amp; History</div>
                    <div style="display:flex;flex-wrap:wrap;gap:8px;align-items:center;">
                        <input id="session-search" type="text" oninput="renderSessions()" placeholder="Search Name / Roll ID / Scenario..." style="padding:7px 12px;border-radius:7px;border:1px solid var(--border-color);background:#0b1220;color:#fff;font-size:13px;min-width:230px;">
                        <select id="session-status-filter" onchange="renderSessions()" style="padding:7px 10px;border-radius:7px;border:1px solid var(--border-color);background:#0b1220;color:#fff;font-size:13px;">
                            <option value="ALL">All Status</option>
                            <option value="COMPLETED">Completed</option>
                            <option value="ACTIVE">Active</option>
                        </select>
                        <span style="font-size: 12px; color: var(--text-secondary);">Auto-refresh: 3s</span>
                    </div>
                </div>
                <div class="table-responsive">
                    <table>
                        <thead>
                            <tr>
                                <th>Session ID</th>
                                <th>Trainee Name &amp; Roll/ID</th>
                                <th>Scenario</th>
                                <th>Score</th>
                                <th>Errors</th>
                                <th>Time</th>
                                <th>Rating</th>
                                <th>Status</th>
                                <th>Actions</th>
                            </tr>
                        </thead>
                        <tbody id="sessions-tbody">
                            <tr><td colspan="9" style="text-align: center; color: var(--text-secondary);">Loading sessions...</td></tr>
                        </tbody>
                    </table>
                </div>
            </div>
        </div>

        <!-- TAB 2: Manage Scenarios -->
        <div id="tab-scenarios" style="display: none;">
            <div class="content-card" style="margin-bottom:20px;">
                <div class="card-header">
                    <div class="card-title">+ Add New Training Scenario</div>
                </div>
                <div style="display:grid;grid-template-columns:repeat(auto-fit,minmax(175px,1fr));gap:10px;padding-top:4px;">
                    <input id="sc-id" placeholder="Scenario ID (e.g. CHEM-05)" style="padding:9px 11px;border-radius:7px;border:1px solid var(--border-color);background:#0b1220;color:#fff;font-size:13px;">
                    <input id="sc-title" placeholder="Scenario Title" style="padding:9px 11px;border-radius:7px;border:1px solid var(--border-color);background:#0b1220;color:#fff;font-size:13px;">
                    <select id="sc-cat" style="padding:9px 11px;border-radius:7px;border:1px solid var(--border-color);background:#0b1220;color:#fff;font-size:13px;">
                        <option>Chemical</option><option>Biological</option><option>Radiological</option><option>Nuclear</option>
                    </select>
                    <select id="sc-diff" style="padding:9px 11px;border-radius:7px;border:1px solid var(--border-color);background:#0b1220;color:#fff;font-size:13px;">
                        <option>Basic</option><option selected>Intermediate</option><option>Advanced</option>
                    </select>
                    <input id="sc-dur" type="number" min="1" value="8" placeholder="Mins" style="padding:9px 11px;border-radius:7px;border:1px solid var(--border-color);background:#0b1220;color:#fff;font-size:13px;">
                    <button class="btn" onclick="addScenario()">Add Scenario</button>
                </div>
                <div id="sc-msg" style="font-size:12px;margin-top:8px;color:var(--accent-green);"></div>
            </div>
            <div class="content-card">
                <div class="card-header">
                    <div class="card-title">Predefined CBRN Response Scenarios</div>
                </div>
                <div class="table-responsive">
                    <table>
                        <thead>
                            <tr>
                                <th>Scenario ID</th>
                                <th>Category</th>
                                <th>Title</th>
                                <th>Difficulty</th>
                                <th>Est. Duration</th>
                                <th>Max Score</th>
                                <th>Status</th>
                                <th>Manage</th>
                            </tr>
                        </thead>
                        <tbody id="scenarios-tbody">
                            <tr><td colspan="8" style="text-align: center; color: var(--text-secondary);">Loading scenarios...</td></tr>
                        </tbody>
                    </table>
                </div>
            </div>
        </div>

        <!-- TAB 3: Action Logs -->
        <div id="tab-actions" style="display: none;">
            <div class="content-card">
                <div class="card-header">
                    <div class="card-title">Detailed Trainee Action Logs (Audit Trail)</div>
                </div>
                <div class="table-responsive">
                    <table>
                        <thead>
                            <tr>
                                <th>Time</th>
                                <th>Trainee ID</th>
                                <th>Action Type</th>
                                <th>Details</th>
                            </tr>
                        </thead>
                        <tbody id="actions-tbody">
                            <tr><td colspan="4" style="text-align: center; color: var(--text-secondary);">Loading actions...</td></tr>
                        </tbody>
                    </table>
                </div>
            </div>
        </div>

        <!-- TAB 4: Project Info -->
        <div id="tab-project" style="display: none;">
            <div class="content-card">
                <div class="card-header">
                    <div class="card-title">Academic Project Architecture & Credentials</div>
                </div>
                <div style="line-height: 1.8; color: var(--text-secondary); font-size: 15px;">
                    <p><strong style="color: var(--text-primary);">Project Title:</strong> Virtual Reality-Based Training for CBRN Disaster Response</p>
                    <p><strong style="color: var(--text-primary);">Institute:</strong> SSBT's College of Engineering & Technology, Bambhori, Jalgaon - 425 001</p>
                    <p><strong style="color: var(--text-primary);">Project Guide:</strong> Mrs. Bhagyashree Patil</p>
                    <p style="margin-top: 12px;"><strong style="color: var(--text-primary);">Project Team:</strong></p>
                    <ul style="margin-left: 24px;">
                        <li>Rohit Pramod Nehete</li>
                        <li>Prapti Shravan Mali</li>
                        <li>Harshada Sunil Mali</li>
                        <li>Khush Aravind Borse</li>
                    </ul>
                    <p style="margin-top: 16px;"><strong style="color: var(--text-primary);">System Architecture Mapping (Slide 7):</strong></p>
                    <ul style="margin-left: 24px;">
                        <li><strong>VR / Desktop Simulation:</strong> Unity 3D Engine with First-Person Controls & OpenXR support</li>
                        <li><strong>Backend Server:</strong> Python 3.x with FastAPI REST API</li>
                        <li><strong>Database:</strong> SQLite / MySQL relational persistence</li>
                        <li><strong>Instructor Dashboard:</strong> Responsive HTML5 / CSS3 / JavaScript Real-time Portal</li>
                    </ul>
                </div>
            </div>
        </div>

    </main>

    <!-- Report Modal -->
    <div class="modal-overlay" id="report-modal">
        <div class="modal-card">
            <button class="modal-close" onclick="closeModal()">&times;</button>
            <div class="report-header">
                <h2>CBRN DISASTER RESPONSE TRAINING REPORT</h2>
                <p>SSBT’s College of Engineering & Technology, Bambhori, Jalgaon</p>
                <p>Official Trainee Performance Telemetry Certificate</p>
            </div>
            <div class="report-grid">
                <div class="report-item">
                    <span>Trainee ID</span>
                    <strong id="rep-trainee">TRAINEE-0149</strong>
                </div>
                <div class="report-item">
                    <span>Session ID</span>
                    <strong id="rep-session">SESS-1001</strong>
                </div>
                <div class="report-item">
                    <span>Final Score</span>
                    <strong id="rep-score" style="color: var(--accent-cyan);">100 / 100</strong>
                </div>
                <div class="report-item">
                    <span>Performance Rating</span>
                    <strong id="rep-rating" style="color: var(--accent-green);">EXCELLENT</strong>
                </div>
                <div class="report-item">
                    <span>Response Time</span>
                    <strong id="rep-time">02:45</strong>
                </div>
                <div class="report-item">
                    <span>Total Errors</span>
                    <strong id="rep-errors" style="color: var(--accent-red);">0</strong>
                </div>
            </div>
            <div style="background: var(--bg-secondary); padding: 16px; border-radius: 8px; margin-bottom: 24px;">
                <span style="font-size: 12px; color: var(--text-secondary); display: block;">Scenario Title</span>
                <strong style="color: white; font-size: 15px;" id="rep-title">Chemical Emergency Safety Training</strong>
                <p style="font-size: 13px; color: var(--text-secondary); margin-top: 6px;" id="rep-feedback">
                    Candidate adhered to safety protocols, confirmed sensor concentration of 74.2 ppm, donned rated Level-B gear, evacuated to safe zone, and logged telemetry accurately.
                </p>
            </div>
            <div style="display: flex; justify-content: space-between; align-items: center; gap: 10px; flex-wrap: wrap;">
                <span style="font-size: 12px; color: var(--text-secondary);">Guide: Mrs. Bhagyashree Patil</span>
                <div style="display: flex; gap: 8px;">
                    <button class="btn btn-outline" onclick="openCertificate()">PDF Certificate</button>
                    <button class="btn" onclick="window.print()">Print Report</button>
                </div>
            </div>
        </div>
    </div>

    <!-- Footer -->
    <footer>
        Virtual Reality-Based Training for CBRN Disaster Response &bull; SSBT's College of Engineering & Technology, Bambhori, Jalgaon &bull; 2026
    </footer>

    <script>
        function switchTab(tabName) {
            document.querySelectorAll('.nav-tabs .tab-btn').forEach(b => b.classList.remove('active'));
            document.getElementById('tab-sessions').style.display = 'none';
            document.getElementById('tab-scenarios').style.display = 'none';
            document.getElementById('tab-actions').style.display = 'none';
            document.getElementById('tab-project').style.display = 'none';

            if (tabName === 'sessions') {
                document.getElementById('tab-sessions').style.display = 'block';
                document.querySelectorAll('.nav-tabs .tab-btn')[0].classList.add('active');
            } else if (tabName === 'scenarios') {
                document.getElementById('tab-scenarios').style.display = 'block';
                document.querySelectorAll('.nav-tabs .tab-btn')[1].classList.add('active');
            } else if (tabName === 'actions') {
                document.getElementById('tab-actions').style.display = 'block';
                document.querySelectorAll('.nav-tabs .tab-btn')[2].classList.add('active');
            } else if (tabName === 'project') {
                document.getElementById('tab-project').style.display = 'block';
                document.querySelectorAll('.nav-tabs .tab-btn')[3].classList.add('active');
            }
        }

        async function loadAnalytics() {
            try {
                const res = await fetch('/api/training/analytics');
                const data = await res.json();
                document.getElementById('stat-total').innerText = data.total_sessions;
                document.getElementById('stat-score').innerText = data.average_score + ' / 100';
                document.getElementById('stat-completed').innerText = data.completed_sessions;
                document.getElementById('stat-errors').innerText = data.total_incorrect_actions;
            } catch (err) { console.error('Analytics load err:', err); }
        }

        let allSessionsCache = [];

        function renderSessions() {
            const tbody = document.getElementById('sessions-tbody');
            const q = (document.getElementById('session-search')?.value || '').trim().toLowerCase();
            const statusFilter = document.getElementById('session-status-filter')?.value || 'ALL';
            const filtered = (allSessionsCache || []).filter(s => {
                if (statusFilter !== 'ALL' && s.status !== statusFilter) return false;
                if (!q) return true;
                const hay = `${s.session_id} ${s.trainee_id} ${s.display_name || ''} ${s.trainee_name || ''} ${s.scenario_title || ''} ${s.performance_rating || ''}`.toLowerCase();
                return hay.includes(q);
            });
            if (filtered.length === 0) {
                tbody.innerHTML = '<tr><td colspan="9" style="text-align: center; color: var(--text-secondary);">No matching training records found.</td></tr>';
                return;
            }
            tbody.innerHTML = filtered.map(s => {
                let badgeClass = 'badge-info';
                if (s.performance_rating === 'EXCELLENT') badgeClass = 'badge-success';
                else if (s.performance_rating === 'GOOD') badgeClass = 'badge-info';
                else if (s.performance_rating === 'AVERAGE') badgeClass = 'badge-warning';
                else if (s.performance_rating === 'NEEDS_IMPROVEMENT') badgeClass = 'badge-danger';

                return `<tr>
                    <td style="font-family: var(--font-mono); font-weight: 600;">${s.session_id}</td>
                    <td><div style="font-weight: 700; color: #f9fafb;">${s.display_name || s.trainee_name || s.trainee_id}</div><div style="font-family: var(--font-mono); font-size: 11px; color: var(--accent-cyan);">${s.trainee_id}</div></td>
                    <td>${s.scenario_title || 'Chemical Emergency'}</td>
                    <td style="font-family: var(--font-mono); font-weight: 700; color: ${s.final_score >= 80 ? '#34d399' : '#fbbf24'};">${s.final_score} / 100</td>
                    <td style="font-family: var(--font-mono); color: ${s.total_errors > 0 ? '#f87171' : '#34d399'}; font-weight: 700;">${s.total_errors}</td>
                    <td style="font-family: var(--font-mono);">${s.response_time || '00:00'}</td>
                    <td><span class="badge ${badgeClass}">${s.performance_rating}</span></td>
                    <td><span class="badge ${s.status === 'COMPLETED' ? 'badge-success' : 'badge-warning'}">${s.status}</span></td>
                    <td><button class="btn btn-outline" onclick="openReportModal('${s.session_id}')" style="padding: 4px 10px; font-size: 12px;">View Report</button></td>
                </tr>`;
            }).join('');
        }

        async function loadSessions() {
            try {
                const res = await fetch('/api/training/sessions');
                const data = await res.json();
                allSessionsCache = data;
                renderSessions();
            } catch (err) { console.error('Sessions load err:', err); }
        }

        async function loadScenarios() {
            try {
                const res = await fetch('/api/scenarios');
                const data = await res.json();
                const tbody = document.getElementById('scenarios-tbody');
                tbody.innerHTML = data.map(sc => `<tr>
                    <td style="font-family: var(--font-mono); font-weight: 600; color: var(--accent-cyan);">${sc.scenario_id}</td>
                    <td><span class="badge badge-info">${sc.category}</span></td>
                    <td style="font-weight: 600;">${sc.title}</td>
                    <td>${sc.difficulty}</td>
                    <td>${sc.estimated_duration_min} mins</td>
                    <td style="font-family: var(--font-mono);">${sc.max_score} pts</td>
                    <td><span class="badge ${sc.is_active ? 'badge-success' : 'badge-danger'}">${sc.is_active ? 'ACTIVE' : 'INACTIVE'}</span></td>
                    <td><button class="btn btn-outline" onclick="toggleScenario('${sc.scenario_id}')" style="padding:4px 10px;font-size:12px;">${sc.is_active ? 'Disable' : 'Enable'}</button></td>
                </tr>`).join('');
            } catch (err) { console.error('Scenarios load err:', err); }
        }

        async function addScenario() {
            const msg = document.getElementById('sc-msg');
            const payload = {
                scenario_id: document.getElementById('sc-id').value.trim(),
                title: document.getElementById('sc-title').value.trim(),
                category: document.getElementById('sc-cat').value,
                difficulty: document.getElementById('sc-diff').value,
                estimated_duration_min: parseInt(document.getElementById('sc-dur').value || '8', 10),
                max_score: 100
            };
            if (!payload.scenario_id || !payload.title) {
                msg.style.color = '#f87171';
                msg.innerText = 'Please enter Scenario ID and Title.';
                return;
            }
            const res = await fetch('/api/scenarios', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify(payload)
            });
            const data = await res.json();
            if (!res.ok) {
                msg.style.color = '#f87171';
                msg.innerText = data.detail || 'Could not add scenario.';
                return;
            }
            msg.style.color = '#34d399';
            msg.innerText = 'Scenario added: ' + data.scenario_id;
            document.getElementById('sc-id').value = '';
            document.getElementById('sc-title').value = '';
            loadScenarios();
        }

        async function toggleScenario(scenarioId) {
            await fetch('/api/scenarios/' + encodeURIComponent(scenarioId) + '/toggle', { method: 'PATCH' });
            loadScenarios();
        }

        async function loadActions() {
            try {
                const res = await fetch('/api/training/actions');
                const data = await res.json();
                const tbody = document.getElementById('actions-tbody');
                if (!data || data.length === 0) {
                    tbody.innerHTML = '<tr><td colspan="4" style="text-align: center; color: var(--text-secondary);">No action logs recorded yet.</td></tr>';
                    return;
                }
                tbody.innerHTML = data.map(a => {
                    const isError = a.action_type.toLowerCase().includes('incorrect');
                    return `<tr>
                        <td style="font-family: var(--font-mono); font-size: 12px; color: var(--text-secondary);">${new Date(a.created_at).toLocaleTimeString()}</td>
                        <td style="font-family: var(--font-mono); color: var(--accent-cyan);">${a.trainee_id}</td>
                        <td><span class="badge ${isError ? 'badge-danger' : 'badge-info'}">${a.action_type}</span></td>
                        <td style="color: ${isError ? '#fca5a5' : 'var(--text-primary)'};">${a.details}</td>
                    </tr>`;
                }).join('');
            } catch (err) { console.error('Actions load err:', err); }
        }

        let activeReportSessionId = null;

        function openReportModal(sessionId) {
            const sess = allSessionsCache.find(s => s.session_id === sessionId);
            if (!sess) return;
            activeReportSessionId = sessionId;
            document.getElementById('rep-session').innerText = sess.session_id;
            document.getElementById('rep-trainee').innerText = (sess.display_name || sess.trainee_name || sess.trainee_id) + ' (' + sess.trainee_id + ')';
            document.getElementById('rep-score').innerText = sess.final_score + ' / 100';
            document.getElementById('rep-rating').innerText = sess.performance_rating;
            document.getElementById('rep-time').innerText = sess.response_time || '00:00';
            document.getElementById('rep-errors').innerText = sess.total_errors;
            document.getElementById('rep-title').innerText = sess.scenario_title || 'Chemical Emergency Safety Training';
            document.getElementById('report-modal').classList.add('active');
        }

        function openCertificate() {
            if (!activeReportSessionId) return;
            window.open('/api/training/sessions/' + encodeURIComponent(activeReportSessionId) + '/certificate', '_blank');
        }

        async function sendControl(payload) {
            try {
                await fetch('/api/control/command', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify(payload)
                });
            } catch (err) { console.error('Control cmd err:', err); }
        }

        function closeModal() {
            document.getElementById('report-modal').classList.remove('active');
        }

        function loadAllData() {
            loadAnalytics();
            loadSessions();
            loadScenarios();
            loadActions();
        }

        function checkAuthOverlay() {
            const name = sessionStorage.getItem('cbrn_instructor_name');
            const overlay = document.getElementById('login-overlay');
            if (sessionStorage.getItem('cbrn_instructor_token')) {
                overlay.style.display = 'none';
                if (name) document.getElementById('logged-in-name').innerText = name;
            } else {
                overlay.style.display = 'flex';
            }
        }

        async function doLogin() {
            const errEl = document.getElementById('login-error');
            const username = document.getElementById('login-user').value.trim();
            const password = document.getElementById('login-pass').value;
            errEl.innerText = '';
            try {
                const res = await fetch('/api/auth/login', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify({ username, password })
                });
                const data = await res.json();
                if (!res.ok) {
                    errEl.innerText = data.detail || 'Invalid credentials.';
                    return;
                }
                sessionStorage.setItem('cbrn_instructor_token', data.token || 'ok');
                sessionStorage.setItem('cbrn_instructor_name', data.full_name || data.username);
                checkAuthOverlay();
                loadAllData();
            } catch (err) {
                errEl.innerText = 'Server error — please retry.';
            }
        }

        function doLogout() {
            sessionStorage.removeItem('cbrn_instructor_token');
            sessionStorage.removeItem('cbrn_instructor_name');
            document.getElementById('login-pass').value = '';
            checkAuthOverlay();
        }

        // Initial Load & 3s auto-refresh
        checkAuthOverlay();
        loadAllData();
        setInterval(() => {
            if (!sessionStorage.getItem('cbrn_instructor_token')) return;
            loadAnalytics();
            loadSessions();
            loadActions();
        }, 3000);
    </script>
</body>
</html>
"""
    return HTMLResponse(content=html_content)


if __name__ == "__main__":
    import uvicorn
    port = int(os.getenv("PORT", "8000"))
    print("=" * 60)
    print("Virtual Reality-Based Training for CBRN Disaster Response")
    print(f"FastAPI Backend & Instructor Dashboard running on port {port}")
    print(f"Open Dashboard: http://localhost:{port}/dashboard")
    print("=" * 60)
    uvicorn.run(app, host="0.0.0.0", port=port)
