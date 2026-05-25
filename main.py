import asyncio
import csv
import json
import shutil
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

from fastapi import FastAPI, HTTPException, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse
from pydantic import BaseModel, RootModel

app = FastAPI()

DATA_DIR = Path("data")
STATIC_DIR = Path("static")
ACTIVE_COMP_FILE = DATA_DIR / "active_competition.json"

data_lock = asyncio.Lock()


# ── Competition helpers ────────────────────────────────────────────────────────

def list_competitions() -> list[str]:
    if not DATA_DIR.exists():
        return []
    return sorted(
        d.name for d in DATA_DIR.iterdir()
        if d.is_dir() and (d / "config.json").exists()
    )


def get_active_competition() -> str:
    if ACTIVE_COMP_FILE.exists():
        return json.loads(ACTIVE_COMP_FILE.read_text()).get("name", "")
    comps = list_competitions()
    return comps[0] if comps else "default"


def set_active_competition(name: str):
    DATA_DIR.mkdir(exist_ok=True)
    ACTIVE_COMP_FILE.write_text(json.dumps({"name": name}))


def comp_dir(comp: str | None = None) -> Path:
    return DATA_DIR / (comp or get_active_competition())


DATA_DIR.mkdir(exist_ok=True)


# ── Data helpers ───────────────────────────────────────────────────────────────

def load_data(comp: str | None = None) -> dict:
    f = comp_dir(comp) / "measurements.json"
    if f.exists():
        data = json.loads(f.read_text())
        data.setdefault("disqualified_ids", [])
        data.setdefault("finalized_ids", [])
        return data
    return {
        "measurements": [],
        "active_contestant_id": None,
        "active_session": None,
        "disqualified_ids": [],
        "finalized_ids": [],
    }


def save_data(data: dict, comp: str | None = None):
    (comp_dir(comp) / "measurements.json").write_text(
        json.dumps(data, indent=2, default=str)
    )


def load_contestants(comp: str | None = None) -> list[dict]:
    f = comp_dir(comp) / "contestants.csv"
    if not f.exists():
        return []
    with open(f, newline="") as cf:
        return list(csv.DictReader(cf))


def load_config(comp: str | None = None) -> dict:
    f = comp_dir(comp) / "config.json"
    if not f.exists():
        return {"measurement_buttons": []}
    return json.loads(f.read_text())


# ── WebSocket manager ──────────────────────────────────────────────────────────

class ConnectionManager:
    def __init__(self):
        self.connections: list[WebSocket] = []

    async def connect(self, ws: WebSocket):
        await ws.accept()
        self.connections.append(ws)

    def disconnect(self, ws: WebSocket):
        if ws in self.connections:
            self.connections.remove(ws)

    async def broadcast(self, msg: dict):
        dead = []
        for ws in self.connections:
            try:
                await ws.send_json(msg)
            except Exception:
                dead.append(ws)
        for ws in dead:
            self.disconnect(ws)


manager = ConnectionManager()


# ── Pages ──────────────────────────────────────────────────────────────────────

@app.get("/manifest.json")
async def manifest():
    return FileResponse(STATIC_DIR / "manifest.json", media_type="application/manifest+json")


@app.get("/judge")
async def judge_page():
    return FileResponse(STATIC_DIR / "judge.html")


@app.get("/secondary")
async def secondary_page():
    return FileResponse(STATIC_DIR / "secondary.html")


@app.get("/leaderboard")
async def leaderboard_page():
    return FileResponse(STATIC_DIR / "leaderboard.html")



# ── API ────────────────────────────────────────────────────────────────────────

@app.get("/api/competitions")
async def get_competitions():
    return {"competitions": list_competitions(), "active": get_active_competition()}


@app.post("/api/competitions")
async def create_competition(body: CreateCompetition):
    name = body.name.strip()
    if not name or any(c in name for c in '/\\.:*?"<>|'):
        raise HTTPException(400, "Invalid competition name")
    d = DATA_DIR / name
    if d.exists():
        raise HTTPException(409, "Competition already exists")
    d.mkdir()
    (d / "config.json").write_text(json.dumps({"measurement_buttons": []}, indent=2))
    (d / "contestants.csv").write_text("id,name,club\n")
    return {"name": name}


@app.delete("/api/competitions/{name}")
async def delete_competition(name: str):
    if name not in list_competitions():
        raise HTTPException(404, "Competition not found")
    if get_active_competition() == name:
        raise HTTPException(400, "Cannot delete the active competition")
    shutil.rmtree(DATA_DIR / name)
    return {"deleted": name}


@app.get("/api/competitions/{name}/config")
async def get_competition_config(name: str):
    if name not in list_competitions():
        raise HTTPException(404, "Competition not found")
    return load_config(name)


@app.put("/api/competitions/{name}/config")
async def update_competition_config(name: str, body: CompetitionConfigBody):
    if name not in list_competitions():
        raise HTTPException(404, "Competition not found")
    cfg = {"measurement_buttons": [b.model_dump() for b in body.measurement_buttons]}
    (comp_dir(name) / "config.json").write_text(json.dumps(cfg, indent=2))
    if name == get_active_competition():
        await manager.broadcast({"type": "config_changed"})
    return cfg


@app.get("/api/competitions/{name}/contestants")
async def get_competition_contestants(name: str):
    if name not in list_competitions():
        raise HTTPException(404, "Competition not found")
    return load_contestants(name)


@app.put("/api/competitions/{name}/contestants")
async def update_competition_contestants(name: str, body: ContestantsList):
    if name not in list_competitions():
        raise HTTPException(404, "Competition not found")
    f = comp_dir(name) / "contestants.csv"
    with open(f, "w", newline="") as cf:
        writer = csv.DictWriter(cf, fieldnames=["id", "name", "club"])
        writer.writeheader()
        for c in body.root:
            writer.writerow({"id": c.id, "name": c.name, "club": c.club or ""})
    if name == get_active_competition():
        await manager.broadcast({"type": "contestants_changed"})
    return [c.model_dump() for c in body.root]


@app.post("/api/competitions/{name}/activate")
async def activate_competition(name: str):
    if name not in list_competitions():
        raise HTTPException(404, "Competition not found")
    set_active_competition(name)
    await manager.broadcast({"type": "competition_changed", "competition": name})
    return {"active": name}


@app.get("/api/config")
async def get_config():
    return load_config()


@app.get("/api/contestants")
async def get_contestants():
    return load_contestants()


@app.get("/api/state")
async def get_state():
    data = load_data()
    data["active_competition"] = get_active_competition()
    return data


@app.post("/api/session/countdown")
async def countdown_start():
    await manager.broadcast({"type": "countdown_start"})
    return {}


@app.post("/api/leaderboard/reload")
async def reload_leaderboard():
    await manager.broadcast({"type": "reload_leaderboard"})
    return {}


@app.post("/api/session/start")
async def start_session():
    async with data_lock:
        data = load_data()
        if not data.get("active_contestant_id"):
            raise HTTPException(400, "No active contestant")
        data["active_session"] = {
            "start_time": datetime.now(timezone.utc).isoformat(),
            "contestant_id": data["active_contestant_id"],
        }
        save_data(data)
        session = data["active_session"]
    await manager.broadcast({"type": "session_started", "session": session})
    return session


@app.post("/api/session/stop")
async def stop_session():
    async with data_lock:
        data = load_data()
        data["active_session"] = None
        save_data(data)
    await manager.broadcast({"type": "session_stopped"})
    return {"status": "ok"}


class AddMeasurement(BaseModel):
    contestant_id: str
    label: str
    time_offset_ms: int


@app.post("/api/measurements")
async def add_measurement(body: AddMeasurement):
    measurement = {
        "id": str(uuid.uuid4()),
        "contestant_id": body.contestant_id,
        "label": body.label,
        "time_offset_ms": body.time_offset_ms,
        "created_at": datetime.now(timezone.utc).isoformat(),
        "deleted": False,
    }
    async with data_lock:
        data = load_data()
        data["measurements"].append(measurement)
        save_data(data)
    await manager.broadcast({"type": "measurement_added", "measurement": measurement})
    return measurement


class UpdateMeasurement(BaseModel):
    label: Optional[str] = None
    time_offset_ms: Optional[int] = None


class CreateCompetition(BaseModel):
    name: str


class ButtonConfig(BaseModel):
    id: str
    label: str
    points: float = 0


class CompetitionConfigBody(BaseModel):
    measurement_buttons: list[ButtonConfig]


class ContestantItem(BaseModel):
    id: str
    name: str
    club: Optional[str] = ""


class ContestantsList(RootModel[list[ContestantItem]]):
    pass


@app.put("/api/measurements/{mid}")
async def update_measurement(mid: str, body: UpdateMeasurement):
    updated = None
    async with data_lock:
        data = load_data()
        for m in data["measurements"]:
            if m["id"] == mid:
                if body.label is not None:
                    m["label"] = body.label
                if body.time_offset_ms is not None:
                    m["time_offset_ms"] = body.time_offset_ms
                save_data(data)
                updated = dict(m)
                break
    if updated is None:
        raise HTTPException(404, "Measurement not found")
    await manager.broadcast({"type": "measurement_updated", "measurement": updated})
    return updated


@app.delete("/api/measurements/{mid}")
async def delete_measurement(mid: str):
    updated = None
    async with data_lock:
        data = load_data()
        for m in data["measurements"]:
            if m["id"] == mid:
                m["deleted"] = True
                save_data(data)
                updated = dict(m)
                break
    if updated is None:
        raise HTTPException(404, "Measurement not found")
    await manager.broadcast({"type": "measurement_updated", "measurement": updated})
    return updated


@app.post("/api/measurements/{mid}/restore")
async def restore_measurement(mid: str):
    updated = None
    async with data_lock:
        data = load_data()
        for m in data["measurements"]:
            if m["id"] == mid:
                m["deleted"] = False
                save_data(data)
                updated = dict(m)
                break
    if updated is None:
        raise HTTPException(404, "Measurement not found")
    await manager.broadcast({"type": "measurement_updated", "measurement": updated})
    return updated


@app.post("/api/contestant/{cid}/disqualify")
async def disqualify_contestant(cid: str):
    async with data_lock:
        data = load_data()
        dq = data.setdefault("disqualified_ids", [])
        if cid not in dq:
            dq.append(cid)
        save_data(data)
    await manager.broadcast({"type": "contestant_disqualified", "contestant_id": cid, "disqualified": True})
    return {"contestant_id": cid, "disqualified": True}


@app.post("/api/contestant/{cid}/undisqualify")
async def undisqualify_contestant(cid: str):
    async with data_lock:
        data = load_data()
        dq = data.setdefault("disqualified_ids", [])
        if cid in dq:
            dq.remove(cid)
        save_data(data)
    await manager.broadcast({"type": "contestant_disqualified", "contestant_id": cid, "disqualified": False})
    return {"contestant_id": cid, "disqualified": False}


@app.post("/api/contestant/{cid}/finalize")
async def finalize_contestant(cid: str):
    async with data_lock:
        data = load_data()
        fin = data.setdefault("finalized_ids", [])
        if cid not in fin:
            fin.append(cid)
        save_data(data)
    await manager.broadcast({"type": "contestant_finalized", "contestant_id": cid, "finalized": True})
    return {"contestant_id": cid, "finalized": True}


@app.post("/api/contestant/{cid}/unfinalize")
async def unfinalize_contestant(cid: str):
    async with data_lock:
        data = load_data()
        fin = data.setdefault("finalized_ids", [])
        if cid in fin:
            fin.remove(cid)
        save_data(data)
    await manager.broadcast({"type": "contestant_finalized", "contestant_id": cid, "finalized": False})
    return {"contestant_id": cid, "finalized": False}


@app.post("/api/contestant/prev")
async def prev_contestant():
    contestants = load_contestants()
    if not contestants:
        raise HTTPException(400, "No contestants loaded")
    async with data_lock:
        data = load_data()
        data["active_session"] = None
        current_id = data.get("active_contestant_id")
        ids = [c["id"] for c in contestants]
        prev_id = ids[0] if current_id not in ids else ids[max(0, ids.index(current_id) - 1)]
        data["active_contestant_id"] = prev_id
        save_data(data)
    await manager.broadcast({"type": "contestant_changed", "contestant_id": prev_id, "session_stopped": True})
    return {"active_contestant_id": prev_id}


@app.post("/api/contestant/next")
async def next_contestant():
    contestants = load_contestants()
    if not contestants:
        raise HTTPException(400, "No contestants loaded")
    async with data_lock:
        data = load_data()
        data["active_session"] = None
        current_id = data.get("active_contestant_id")
        ids = [c["id"] for c in contestants]
        next_id = ids[0] if current_id not in ids else ids[(ids.index(current_id) + 1) % len(ids)]
        data["active_contestant_id"] = next_id
        save_data(data)
    await manager.broadcast({"type": "contestant_changed", "contestant_id": next_id, "session_stopped": True})
    return {"active_contestant_id": next_id}


@app.post("/api/contestant/deactivate")
async def deactivate_contestant():
    async with data_lock:
        data = load_data()
        data["active_session"] = None
        data["active_contestant_id"] = None
        save_data(data)
    await manager.broadcast({"type": "contestant_changed", "contestant_id": None, "session_stopped": True})
    return {"active_contestant_id": None}


@app.post("/api/contestant/{cid}/activate")
async def activate_contestant(cid: str):
    async with data_lock:
        data = load_data()
        data["active_session"] = None
        data["active_contestant_id"] = cid
        save_data(data)
    await manager.broadcast({"type": "contestant_changed", "contestant_id": cid, "session_stopped": True})
    return {"active_contestant_id": cid}


# ── WebSocket ──────────────────────────────────────────────────────────────────

@app.websocket("/ws")
async def websocket_endpoint(ws: WebSocket):
    await manager.connect(ws)
    try:
        while True:
            try:
                await asyncio.wait_for(ws.receive_text(), timeout=30.0)
            except asyncio.TimeoutError:
                await ws.send_json({"type": "ping"})
    except WebSocketDisconnect:
        manager.disconnect(ws)
    except Exception:
        manager.disconnect(ws)


if __name__ == "__main__":
    import uvicorn
    uvicorn.run("main:app", host="0.0.0.0", port=8000, reload=True)
