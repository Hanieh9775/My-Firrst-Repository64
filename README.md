"""
DAG Workflow Engine
Single-file FastAPI application

Features:
- Workflow definition
- DAG-based task execution
- Dependency resolution
- Task states (PENDING, RUNNING, DONE, FAILED)
- SQLite persistence
- Deterministic orchestration logic

Run:
pip install fastapi uvicorn
uvicorn app:app --reload
"""

import sqlite3
from datetime import datetime
from typing import Dict, List

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

app = FastAPI(title="Workflow Engine")
DB_PATH = "workflows.db"

# -------------------------
# Database
# -------------------------
def init_db():
    conn = sqlite3.connect(DB_PATH)
    cur = conn.cursor()

    cur.execute("""
        CREATE TABLE IF NOT EXISTS workflows (
            id TEXT PRIMARY KEY,
            created_at TEXT
        )
    """)

    cur.execute("""
        CREATE TABLE IF NOT EXISTS tasks (
            id TEXT,
            workflow_id TEXT,
            depends_on TEXT,
            status TEXT,
            PRIMARY KEY (id, workflow_id)
        )
    """)

    conn.commit()
    conn.close()

init_db()

def get_db():
    return sqlite3.connect(DB_PATH)

# -------------------------
# Models
# -------------------------
class TaskDef(BaseModel):
    id: str
    depends_on: List[str] = []

class WorkflowDef(BaseModel):
    workflow_id: str
    tasks: List[TaskDef]

# -------------------------
# Core Engine Logic
# -------------------------
def can_run(task_id: str, workflow_id: str) -> bool:
    conn = get_db()
    cur = conn.cursor()

    deps = cur.execute(
        "SELECT depends_on FROM tasks WHERE id = ? AND workflow_id = ?",
        (task_id, workflow_id)
    ).fetchone()[0]

    if not deps:
        conn.close()
        return True

    dep_ids = deps.split(",")
    for d in dep_ids:
        status = cur.execute(
            "SELECT status FROM tasks WHERE id = ? AND workflow_id = ?",
            (d, workflow_id)
        ).fetchone()[0]
        if status != "DONE":
            conn.close()
            return False

    conn.close()
    return True

def execute_task(task_id: str, workflow_id: str):
    conn = get_db()
    cur = conn.cursor()

    cur.execute(
        "UPDATE tasks SET status = 'RUNNING' WHERE id = ? AND workflow_id = ?",
        (task_id, workflow_id)
    )
    conn.commit()

    # Simulated task execution
    cur.execute(
        "UPDATE tasks SET status = 'DONE' WHERE id = ? AND workflow_id = ?",
        (task_id, workflow_id)
    )
    conn.commit()
    conn.close()

def run_workflow(workflow_id: str):
    conn = get_db()
    cur = conn.cursor()

    while True:
        rows = cur.execute(
            "SELECT id, status FROM tasks WHERE workflow_id = ?",
            (workflow_id,)
        ).fetchall()

        pending = [r[0] for r in rows if r[1] == "PENDING"]
        if not pending:
            break

        progress = False
        for task_id in pending:
            if can_run(task_id, workflow_id):
                execute_task(task_id, workflow_id)
                progress = True

        if not progress:
            raise RuntimeError("Deadlock detected in workflow")

    conn.close()

# -------------------------
# API Routes
# -------------------------
@app.post("/workflows")
def create_workflow(definition: WorkflowDef):
    conn = get_db()
    cur = conn.cursor()

    cur.execute(
        "INSERT INTO workflows VALUES (?, ?)",
        (definition.workflow_id, datetime.utcnow().isoformat())
    )

    for task in definition.tasks:
        cur.execute(
            "INSERT INTO tasks VALUES (?, ?, ?, ?)",
            (
                task.id,
                definition.workflow_id,
                ",".join(task.depends_on),
                "PENDING"
            )
        )

    conn.commit()
    conn.close()
    return {"status": "workflow_created"}

@app.post("/workflows/{workflow_id}/run")
def run(workflow_id: str):
    run_workflow(workflow_id)
    return {"status": "workflow_completed"}

@app.get("/workflows/{workflow_id}")
def get_workflow(workflow_id: str):
    conn = get_db()
    cur = conn.cursor()

    rows = cur.execute(
        "SELECT id, depends_on, status FROM tasks WHERE workflow_id = ?",
        (workflow_id,)
    ).fetchall()

    conn.close()
    return [
        {
            "task_id": r[0],
            "depends_on": r[1].split(",") if r[1] else [],
            "status": r[2]
        }
        for r in rows
    ]
