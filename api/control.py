"""Demo controls: start/stop the scorer, a test-period replay and the simulator, and reset the live state.

Runs in the API container, which has the Docker socket and the docker CLI (infra/dashboard/Dockerfile,
docker-compose.yml). Only the fixed commands below can run: no free-text shell, every argument is checked.
The dashboard's "Demo controls" page calls these endpoints.
"""

from __future__ import annotations

import os
import subprocess
import threading
import time
from pathlib import Path

from fastapi import APIRouter, HTTPException

ROOT = Path(__file__).resolve().parents[1]
LOGS = ROOT / "data" / "eval" / "logs"
ACTIVE = ROOT / "data" / "eval" / "active_model.txt"  # the scorer's current model; the dashboard reads it
MODELS = ("rf", "rf24", "xgb")
JOBS = {"scorer": "fraud_scorer.py", "replay": "generator/replay.py", "simulator": "generator/simulate.py"}
router = APIRouter(prefix="/api/control", tags=["control"])
CONTAINERS = ["fraud-kafka", "fraud-spark", "fraud-hbase", "fraud-api", "fraud-dashboard", "fraud-namenode",
              "fraud-datanode", "fraud-resourcemanager", "fraud-nodemanager", "fraud-pig", "fraud-hive"]
ON_DEMAND = {"hive": "fraud-hive", "pig": "fraud-pig"}  # batch containers, created stopped; started only when needed (memory)
_reset = {"running": False, "started": 0.0, "exit": None}
_lock = threading.Lock()


def _run(args: list[str], timeout: int = 60, env: dict | None = None) -> subprocess.CompletedProcess:
    return subprocess.run(args, cwd=ROOT, capture_output=True, text=True, timeout=timeout, env={**os.environ, **(env or {})})


def _running(job: str) -> bool:
    return _run(["docker", "exec", "fraud-spark", "pgrep", "-f", JOBS[job]]).returncode == 0


def _tail(name: str, n: int = 12) -> list[str]:
    p = LOGS / name
    return p.read_text(encoding="utf-8", errors="replace").splitlines()[-n:] if p.exists() else []


def active_model() -> str:
    m = ACTIVE.read_text().strip() if ACTIVE.exists() else os.environ.get("FRAUD_MODEL", "rf")
    return m if m in MODELS else "rf"


def _start_scorer(model: str) -> None:
    r = _run(["bash", "streaming/run_scorer.sh", "start"], env={"FRAUD_MODEL": model})
    if r.returncode:
        raise HTTPException(500, f"scorer did not start: {r.stderr[-300:]}")


def _busy() -> None:
    if _reset["running"]:
        raise HTTPException(409, "a reset is running; wait for it to finish")


def containers() -> dict[str, str]:
    """running / healthy / unhealthy / starting / exited / missing for each container of the stack."""
    r = _run(["docker", "inspect", "-f", "{{.Name}} {{.State.Status}} {{if .State.Health}}{{.State.Health.Status}}{{end}}",
              *CONTAINERS])
    out = {c: "missing" for c in CONTAINERS}
    for line in r.stdout.splitlines():
        name, status, *health = line.strip("/ ").split()
        out[name] = health[0] if status == "running" and health else status
    return out


@router.get("/status")
def status() -> dict:
    return {"model": active_model(), "reset": dict(_reset), "batch": dict(_batch), "containers": containers(),
            **{job: _running(job) for job in JOBS},
            "logs": {"scorer": _tail("scorer.log"), "replay": _tail("replay_ui.log", 4),
                     "simulator": _tail("simulate_ui.log", 4), "reset": _tail("reset_ui.log", 8)}}


@router.post("/scorer/start")
def scorer_start(model: str) -> dict:
    if model not in MODELS:
        raise HTTPException(400, f"model must be one of {MODELS}")
    _busy()
    if _running("scorer"):
        if model == active_model():
            return {"ok": True, "note": "already running"}
        _run(["bash", "streaming/run_scorer.sh", "stop"])
        time.sleep(5)
    _start_scorer(model)
    return {"ok": True}


@router.post("/scorer/stop")
def scorer_stop() -> dict:
    _run(["bash", "streaming/run_scorer.sh", "stop"])
    return {"ok": True}


@router.post("/replay/start")
def replay_start(rate: int = 200) -> dict:
    if not 10 <= rate <= 1000:
        raise HTTPException(400, "rate must be 10..1000 payments per second")
    _busy()
    if _running("replay"):
        return {"ok": True, "note": "already running"}
    _run(["docker", "exec", "-d", "fraud-spark", "bash", "-c",
          f"python3 /workspace/generator/replay.py --bootstrap kafka:29092 --source clean --from-date 2026-06-04 "
          f"--to-date 2026-09-20 --rate {rate} > /workspace/data/eval/logs/replay_ui.log 2>&1"])
    return {"ok": True}


@router.post("/simulator/start")
def simulator_start(rate: float = 2.0, fraud_share: float = 0.1) -> dict:
    if not (0.2 <= rate <= 50 and 0 <= fraud_share <= 1):
        raise HTTPException(400, "rate 0.2..50 per second, fraud_share 0..1")
    _busy()
    if _running("simulator"):
        return {"ok": True, "note": "already running"}
    _run(["docker", "exec", "-d", "fraud-spark", "bash", "-c",
          f"python3 /workspace/generator/simulate.py --bootstrap kafka:29092 --rate {rate:g} --fraud-share {fraud_share:g} "
          f"> /workspace/data/eval/logs/simulate_ui.log 2>&1"])
    return {"ok": True}


@router.post("/{job}/stop")
def job_stop(job: str) -> dict:
    if job not in ("replay", "simulator"):
        raise HTTPException(404, "unknown job")
    _run(["docker", "exec", "fraud-spark", "pkill", "-f", JOBS[job]])
    return {"ok": True}


BATCH = {  # fixed commands only; each rewrites its own HDFS output (Pig: silver, MapReduce: gold daily stats, Hive: tables)
    "pig": (["bash", "pig/run_pig_silver.sh"], {}),
    "mr": (["bash", "mapreduce/run_mr.sh"], {"SKIP_BUILD": "1"}),
    "hive": (["python3", "hive/run_hive_all.py"], {}),
}
_batch = {"job": None, "started": 0.0, "exit": {}}


def _do_batch(job: str) -> None:
    args, env = BATCH[job]
    t0 = time.time()
    if job in ON_DEMAND:
        _run(["docker", "start", ON_DEMAND[job]])  # idempotent; Hive needs ~1 min before it answers
        if job == "hive":
            for _ in range(30):
                if _run(["docker", "exec", "fraud-hive", "bash", "-c", "exec 3<>/dev/tcp/localhost/10000"]).returncode == 0:
                    break
                time.sleep(5)
    try:
        with (LOGS / f"{job}_ui.log").open("w") as log:
            code = subprocess.run(args, cwd=ROOT, stdout=log, stderr=subprocess.STDOUT, timeout=3600,
                                  env={**os.environ, "MSYS_NO_PATHCONV": "1", **env}).returncode
    except Exception as exc:
        code = f"{type(exc).__name__}: {exc}"
    _batch["exit"][job] = {"code": code, "seconds": round(time.time() - t0), "finished": time.time()}
    _batch["job"] = None


@router.post("/batch/{job}")
def batch_run(job: str, confirm: bool = False) -> dict:
    """Reruns one batch job (Pig about 8 min, MapReduce about 1 min, Hive about 5 min); one at a time."""
    if job not in BATCH:
        raise HTTPException(404, "unknown batch job")
    if not confirm:
        raise HTTPException(400, "pass confirm=true: this rewrites the job's output in HDFS")
    with _lock:
        if _batch["job"]:
            raise HTTPException(409, f"{_batch['job']} is still running")
        _batch.update(job=job, started=time.time())
    threading.Thread(target=_do_batch, args=(job,), daemon=True).start()
    return {"ok": True}


@router.post("/container/{name}/{action}")
def container_action(name: str, action: str) -> dict:
    """Starts or stops Hive or Pig (each needs about 1 GB of memory). The container must exist (infra/start.sh)."""
    if name not in ON_DEMAND or action not in ("start", "stop"):
        raise HTTPException(404, "only hive or pig, start or stop")
    r = _run(["docker", action, ON_DEMAND[name]], timeout=120)
    if r.returncode:
        raise HTTPException(500, r.stderr.strip()[-300:] or f"docker {action} failed")
    return {"ok": True}


def _do_reset(model: str) -> None:
    try:
        for job in ("simulator", "replay"):
            _run(["docker", "exec", "fraud-spark", "pkill", "-f", JOBS[job]])
        _run(["bash", "streaming/run_scorer.sh", "stop"])
        time.sleep(5)
        with (LOGS / "reset_ui.log").open("w") as log:
            _reset["exit"] = subprocess.run(["bash", "hbase/reset_state.sh"], cwd=ROOT, stdout=log, stderr=subprocess.STDOUT,
                                            timeout=1800).returncode
        if _reset["exit"] == 0:
            _start_scorer(model)
    except Exception as exc:  # shown on the page through the reset log and exit code
        _reset["exit"] = f"{type(exc).__name__}: {exc}"
    finally:
        _reset["running"] = False


@router.post("/reset")
def reset(confirm: bool = False) -> dict:
    """Clears alerts and profiles, rebuilds profiles from history before 4 Jun 2026, restarts the scorer (~7 min)."""
    if not confirm:
        raise HTTPException(400, "pass confirm=true: this clears all alerts and rebuilds the client profiles")
    with _lock:
        _busy()
        _reset.update(running=True, started=time.time(), exit=None)
    threading.Thread(target=_do_reset, args=(active_model(),), daemon=True).start()
    return {"ok": True}


def autostart() -> None:
    """When the stack comes up (start.sh or Docker Desktop), start the scorer once Spark and HBase are ready."""
    def wait_and_start() -> None:
        for _ in range(120):
            try:
                health = _run(["docker", "inspect", "-f", "{{.State.Health.Status}}", "fraud-hbase", "fraud-spark"]).stdout.split()
                if health == ["healthy", "healthy"]:
                    if not _running("scorer"):
                        _start_scorer(active_model())
                    return
            except Exception:  # docker not reachable yet: keep waiting
                pass
            time.sleep(10)
    threading.Thread(target=wait_and_start, daemon=True).start()
