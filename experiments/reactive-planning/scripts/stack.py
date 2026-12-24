#!/usr/bin/env python3
"""Disposable isolated stack manager for experiments/reactive-planning.

Starts:
  1. Fresh PostgreSQL 16 instance (wal_level=logical, ephemeral port, temp data dir)
  2. Official ElectricSQL 1.8.1 sync service (ephemeral port, temp storage dir)
  3. Canopy reactive-planning Clojure HTTP server (ephemeral port)

Never touches shared PostgreSQL (5432) or any other host service.
Cleans up all child processes and temp dirs on exit.
"""

import json
import os
import secrets
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
import urllib.request
from pathlib import Path

EXP_DIR = Path(__file__).resolve().parent.parent
PG_BIN = Path(os.environ.get("PG_BIN", "/usr/lib/postgresql/16/bin"))
ELECTRIC_DIR = Path(os.environ.get("ELECTRIC_DIR", "/tmp/canopy-rp-electric"))


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def wait_http(url: str, timeout: float = 45.0, require_200: bool = False) -> None:
    deadline = time.time() + timeout
    last_err = None
    while time.time() < deadline:
        try:
            with urllib.request.urlopen(url, timeout=2) as r:
                if (r.status == 200) if require_200 else (r.status < 500):
                    return
                last_err = f"HTTP {r.status}"
        except Exception as e:
            last_err = e
        time.sleep(0.25)
    raise RuntimeError(f"Timed out waiting for {url}: {last_err}")


def wait_pg(port: int, user: str, timeout: float = 20.0) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        res = subprocess.run(
            [str(PG_BIN / "pg_isready"), "-h", "127.0.0.1", "-p", str(port), "-U", user],
            capture_output=True,
        )
        if res.returncode == 0:
            return
        time.sleep(0.2)
    raise RuntimeError(f"PostgreSQL on port {port} did not become ready")


def main():
    mode = sys.argv[1] if len(sys.argv) > 1 else "run"
    cmd_args = sys.argv[2:]

    emp_count = os.environ.get("RP_EMP_COUNT", "8000")
    vac_count = os.environ.get("RP_VAC_COUNT", "2000")

    electric_bin = ELECTRIC_DIR / "app" / "bin" / "electric"
    if not electric_bin.exists():
        subprocess.check_call(["bash", str(EXP_DIR / "scripts" / "setup-electric.sh")])
    electric_root = ELECTRIC_DIR / "app"

    tmp = Path(tempfile.mkdtemp(prefix="canopy-rp-stack-"))
    pg_data = tmp / "pgdata"
    pg_sock = tmp / "pgsock"
    pg_sock.mkdir()
    el_storage = tmp / "electric-storage"
    el_storage.mkdir()
    el_log = open(tmp / "electric.log", "w")
    srv_log = open(tmp / "server.log", "w")
    pg_log = tmp / "pg.log"

    pg_port = free_port()
    el_port = free_port()
    srv_port = free_port()
    pg_user = "rp"
    pg_pass = secrets.token_hex(16)
    pg_db = "reactive_planning"

    pg_started = False
    el_proc = None
    srv_proc = None
    child_proc = None

    def cleanup(*_args):
        if child_proc and child_proc.poll() is None:
            try:
                child_proc.terminate()
                child_proc.wait(timeout=5)
            except Exception:
                child_proc.kill()
        if srv_proc and srv_proc.poll() is None:
            try:
                os.killpg(os.getpgid(srv_proc.pid), signal.SIGTERM)
                srv_proc.wait(timeout=8)
            except Exception:
                try:
                    os.killpg(os.getpgid(srv_proc.pid), signal.SIGKILL)
                except Exception:
                    pass
        if el_proc and el_proc.poll() is None:
            try:
                os.killpg(os.getpgid(el_proc.pid), signal.SIGTERM)
                el_proc.wait(timeout=8)
            except Exception:
                try:
                    os.killpg(os.getpgid(el_proc.pid), signal.SIGKILL)
                except Exception:
                    pass
        if pg_started:
            subprocess.run(
                [str(PG_BIN / "pg_ctl"), "-D", str(pg_data), "stop", "-m", "immediate"],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
        el_log.close()
        srv_log.close()
        shutil.rmtree(tmp, ignore_errors=True)

    def handle_sig(signum, frame):
        cleanup()
        sys.exit(128 + signum)

    signal.signal(signal.SIGTERM, handle_sig)
    signal.signal(signal.SIGINT, handle_sig)

    try:
        pw_file = tmp / "pgpass.txt"
        pw_file.write_text(pg_pass)

        # PostgreSQL refuses initdb/pg_ctl as root; run as 'postgres' user when root.
        is_root = os.geteuid() == 0
        if is_root:
            os.chmod(tmp, 0o755)
            os.chmod(pg_sock, 0o777)
            shutil.chown(tmp, user="postgres", group="postgres")
            shutil.chown(pg_sock, user="postgres", group="postgres")
            pg_data.mkdir(mode=0o700)
            shutil.chown(pg_data, user="postgres", group="postgres")
            shutil.chown(pw_file, user="postgres", group="postgres")
            pg_log.touch()
            shutil.chown(pg_log, user="postgres", group="postgres")

        def pg_cmd(args):
            if is_root:
                return ["su", "-s", "/bin/sh", "postgres", "-c", " ".join(repr(a) for a in args)]
            return args

        subprocess.check_call(
            pg_cmd([
                str(PG_BIN / "initdb"),
                "-D", str(pg_data),
                "-U", pg_user,
                "--pwfile", str(pw_file),
                "-A", "scram-sha-256",
                "--no-locale",
                "-E", "UTF8",
            ]),
            stdout=subprocess.DEVNULL,
        )

        # Configure logical replication strictly inside our disposable cluster.
        with open(pg_data / "postgresql.conf", "a") as f:
            f.write(
                f"\nlisten_addresses = '127.0.0.1'\n"
                f"port = {pg_port}\n"
                f"unix_socket_directories = '{pg_sock}'\n"
                f"wal_level = logical\n"
                f"max_replication_slots = 10\n"
                f"max_wal_senders = 10\n"
                f"shared_buffers = 128MB\n"
                f"fsync = on\n"
                f"synchronous_commit = on\n"
            )

        subprocess.check_call(
            pg_cmd([str(PG_BIN / "pg_ctl"), "-D", str(pg_data), "-l", str(pg_log), "start"]),
            stdout=subprocess.DEVNULL,
        )
        pg_started = True
        wait_pg(pg_port, pg_user)

        pg_env = {**os.environ, "PGPASSWORD": pg_pass}
        subprocess.check_call(
            [str(PG_BIN / "createdb"), "-h", "127.0.0.1", "-p", str(pg_port), "-U", pg_user, pg_db],
            env=pg_env,
        )

        # Start Clojure server first so schema + publication are created before ElectricSQL connects.
        srv_env = {
            **os.environ,
            "RP_PG_URL": f"jdbc:postgresql://127.0.0.1:{pg_port}/{pg_db}",
            "RP_PG_USER": pg_user,
            "RP_PG_PASSWORD": pg_pass,
            "RP_ELECTRIC_URL": f"http://127.0.0.1:{el_port}",
            "RP_PORT": str(srv_port),
            "RP_EMP_COUNT": str(emp_count),
            "RP_VAC_COUNT": str(vac_count),
        }
        srv_proc = subprocess.Popen(
            ["clojure", "-J-Xmx1g", "-M", "-m", "rp.server"],
            cwd=str(EXP_DIR),
            env=srv_env,
            stdout=srv_log,
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )
        wait_http(f"http://127.0.0.1:{srv_port}/api/health", timeout=60.0)

        # Start ElectricSQL 1.8.1 sync service against our disposable PostgreSQL instance.
        el_env = {
            **os.environ,
            "RELEASE_ROOT": str(electric_root),
            "DATABASE_URL": f"postgresql://{pg_user}:{pg_pass}@127.0.0.1:{pg_port}/{pg_db}?sslmode=disable",
            "ELECTRIC_PORT": str(el_port),
            "ELECTRIC_INSECURE": "true",
            "ELECTRIC_STORAGE_DIR": str(el_storage),
            "ELECTRIC_REPLICATION_STREAM_ID": f"rp_{pg_port}",
            "ELECTRIC_PUBLICATION_NAME": "electric_pub",
            "ELECTRIC_LOG_LEVEL": "warning",
            "ELECTRIC_USAGE_REPORTING": "false",
            "RELEASE_NODE": f"electric_rp_{el_port}",
            "RELEASE_DISTRIBUTION": "none",
            "RELEASE_TMP": str(tmp / "el-tmp"),
            "HOME": str(tmp),
        }
        (tmp / "el-tmp").mkdir()
        el_proc = subprocess.Popen(
            [str(electric_bin), "start"],
            env=el_env,
            stdout=el_log,
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )
        wait_http(f"http://127.0.0.1:{el_port}/v1/health", timeout=60.0, require_200=True)

        info = {
            "app_url": f"http://127.0.0.1:{srv_port}",
            "electric_url": f"http://127.0.0.1:{el_port}",
            "pg_port": pg_port,
            "pg_db": pg_db,
            "emp_count": int(emp_count),
            "vac_count": int(vac_count),
            "server_pid": srv_proc.pid,
            "electric_pid": el_proc.pid,
            "tmp_dir": str(tmp),
        }

        if mode == "exec":
            child_env = {
                **os.environ,
                "RP_APP_URL": info["app_url"],
                "RP_ELECTRIC_URL": info["electric_url"],
                "RP_PG_PORT": str(pg_port),
                "RP_SERVER_PID": str(srv_proc.pid),
                "RP_ELECTRIC_PID": str(el_proc.pid),
            }
            child_proc = subprocess.Popen(cmd_args, cwd=str(EXP_DIR), env=child_env)
            rc = child_proc.wait()
            cleanup()
            sys.exit(rc)
        else:
            print(json.dumps(info, indent=2), flush=True)
            while True:
                time.sleep(1)
    except Exception as e:
        print(f"STACK ERROR: {e}", file=sys.stderr)
        if (tmp / "server.log").exists():
            print("--- server.log ---\n" + (tmp / "server.log").read_text()[-2000:], file=sys.stderr)
        if (tmp / "electric.log").exists():
            print("--- electric.log ---\n" + (tmp / "electric.log").read_text()[-2000:], file=sys.stderr)
        if pg_log.exists():
            print("--- pg.log ---\n" + pg_log.read_text()[-2000:], file=sys.stderr)
        cleanup()
        sys.exit(1)


if __name__ == "__main__":
    main()
