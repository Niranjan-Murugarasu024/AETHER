import hmac
import json
import os
import subprocess
import sys
import threading
import uuid

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlparse


PROJECT_ROOT = Path("/workspace")
HOST = "0.0.0.0"
PORT = 8765
JOB_TIMEOUT_SECONDS = 1800

ALLOWED_JOBS = {
    "validate_connections": [
        sys.executable,
        str(PROJECT_ROOT / "scripts" / "day5" / "validate_connections.py"),
    ]
}

jobs = {}
jobs_lock = threading.Lock()


def send_json(handler, status, payload):
    body = json.dumps(payload).encode("utf-8")
    handler.send_response(status)
    handler.send_header("Content-Type", "application/json")
    handler.send_header("Content-Length", str(len(body)))
    handler.end_headers()
    handler.wfile.write(body)


def execute_job(job_id, command):
    try:
        result = subprocess.run(
            command,
            cwd=PROJECT_ROOT,
            capture_output=True,
            text=True,
            timeout=JOB_TIMEOUT_SECONDS,
            check=False,
        )

        with jobs_lock:
            jobs[job_id].update({
                "status": "SUCCEEDED" if result.returncode == 0 else "FAILED",
                "return_code": result.returncode,
                "stdout": result.stdout[-30000:],
                "stderr": result.stderr[-15000:],
            })

    except subprocess.TimeoutExpired as exc:
        with jobs_lock:
            jobs[job_id].update({
                "status": "FAILED",
                "return_code": None,
                "stdout": str(exc.stdout or "")[-30000:],
                "stderr": "Job exceeded its execution timeout.",
            })

    except Exception as exc:
        with jobs_lock:
            jobs[job_id].update({
                "status": "FAILED",
                "return_code": None,
                "stderr": f"{type(exc).__name__}: {exc}",
            })


class WorkerHandler(BaseHTTPRequestHandler):

    def log_message(self, format_string, *args):
        print("[WORKER API] " + format_string % args)

    def authenticated(self):
        expected = os.environ.get("AETHER_WORKER_API_TOKEN", "")
        supplied = self.headers.get("Authorization", "")

        if not expected:
            return False

        expected_header = f"Bearer {expected}"

        return hmac.compare_digest(supplied, expected_header)

    def do_GET(self):
        path = urlparse(self.path).path

        if path == "/health":
            send_json(self, 200, {
                "status": "healthy",
                "service": "aether-spark-worker",
            })
            return

        if not self.authenticated():
            send_json(self, 401, {"error": "Unauthorized"})
            return

        if path.startswith("/jobs/"):
            job_id = path.rsplit("/", 1)[-1]

            with jobs_lock:
                job = jobs.get(job_id)

                if job is None:
                    send_json(self, 404, {"error": "Job not found"})
                    return

                response = dict(job)

            send_json(self, 200, response)
            return

        send_json(self, 404, {"error": "Not found"})

    def do_POST(self):
        if urlparse(self.path).path != "/jobs":
            send_json(self, 404, {"error": "Not found"})
            return

        if not self.authenticated():
            send_json(self, 401, {"error": "Unauthorized"})
            return

        try:
            content_length = int(self.headers.get("Content-Length", "0"))

            if content_length < 1 or content_length > 4096:
                send_json(self, 400, {"error": "Invalid request size"})
                return

            payload = json.loads(self.rfile.read(content_length))
            job_name = payload.get("job")

            if job_name not in ALLOWED_JOBS:
                send_json(self, 400, {"error": "Job is not allowlisted"})
                return

            job_id = str(uuid.uuid4())

            with jobs_lock:
                jobs[job_id] = {
                    "job_id": job_id,
                    "job": job_name,
                    "status": "RUNNING",
                    "return_code": None,
                    "stdout": "",
                    "stderr": "",
                }

            thread = threading.Thread(
                target=execute_job,
                args=(job_id, ALLOWED_JOBS[job_name]),
                daemon=True,
            )
            thread.start()

            send_json(self, 202, {
                "job_id": job_id,
                "job": job_name,
                "status": "RUNNING",
            })

        except (ValueError, json.JSONDecodeError):
            send_json(self, 400, {"error": "Invalid JSON request"})

    def do_HEAD(self):
        if urlparse(self.path).path == "/health":
            self.send_response(200)
            self.end_headers()
            return

        self.send_error(404)


def main():
    token = os.environ.get("AETHER_WORKER_API_TOKEN", "")

    if len(token) < 32:
        raise RuntimeError(
            "AETHER_WORKER_API_TOKEN must contain at least 32 characters."
        )

    script = PROJECT_ROOT / "scripts" / "day5" / "validate_connections.py"

    if not script.is_file():
        raise RuntimeError(f"Validation script not found: {script}")

    server = ThreadingHTTPServer((HOST, PORT), WorkerHandler)

    print(f"AETHER worker API listening on {HOST}:{PORT}")
    print("Allowlisted jobs: validate_connections")

    server.serve_forever()


if __name__ == "__main__":
    main()