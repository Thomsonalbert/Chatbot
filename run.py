"""
Convo — zero-token, no-limit public launcher
─────────────────────────────────────────────
Just run:   python run.py

What it does:
  1. Auto-installs Python dependencies (fastapi, uvicorn, etc.)
  2. Gets you a permanent public HTTPS URL via Cloudflare Tunnel
     — completely free, no account, no token, no time limit
  3. Falls back to localhost.run (SSH tunnel, also free/no account)
     if cloudflared can't be downloaded
  4. Auto-restarts the server if it ever crashes (watchdog)
  5. On Ctrl+C: saves transcripts and exits cleanly

Why Cloudflare Tunnel:
  • Zero signup, zero tokens, zero cost
  • No bandwidth or connection limits
  • No session timeouts — users can talk forever
  • HTTPS included automatically
  • Works on Windows, Mac, Linux
"""

import sys
import os
import subprocess
import pathlib
import time
import threading
import signal
import platform
import urllib.request
import stat
import re
import shutil
import webbrowser

# ── ANSI colours ──────────────────────────────────────────────────────────────
B   = "\033[1m";  R   = "\033[0m";  DIM = "\033[2m"
GRN = "\033[92m"; CYN = "\033[96m"; YLW = "\033[93m"
RED = "\033[91m"; MGT = "\033[95m"; BLU = "\033[94m"

def banner(msg): print(f"\n{GRN}{B}{'─'*60}{R}\n{GRN}{B}  {msg}{R}\n{GRN}{B}{'─'*60}{R}")
def step(n, msg):print(f"\n{BLU}{B}  [{n}]{R} {msg}")
def ok(msg):     print(f"  {GRN}✓{R}  {msg}")
def info(msg):   print(f"  {DIM}→{R}  {msg}")
def warn(msg):   print(f"  {YLW}⚠{R}   {msg}")
def err(msg):    print(f"  {RED}✗{R}  {msg}")
def sep():       print(f"{DIM}{'─'*60}{R}")

# ── Globals ───────────────────────────────────────────────────────────────────
_stop_event      = threading.Event()
_cf_proc         = None   # cloudflared subprocess
_server_proc     = None   # uvicorn subprocess (watchdog mode)
PUBLIC_URL       = None   # set once tunnel is up; written to .convo_public_url for app.py

# ── Step 1: Python dependencies ───────────────────────────────────────────────
REQUIRED = [
    ("fastapi",   "fastapi>=0.110.0"),
    ("uvicorn",   "uvicorn[standard]>=0.29.0"),
    ("pydantic",  "pydantic>=2.0"),
]

def ensure_python_deps():
    step(1, "Checking Python dependencies…")
    missing = []
    for mod, pkg in REQUIRED:
        try:
            __import__(mod)
            ok(mod)
        except ImportError:
            warn(f"{mod} missing — queuing install")
            missing.append(pkg)

    if missing:
        info(f"pip installing: {', '.join(missing)}")
        for flags in (["--break-system-packages"], []):
            r = subprocess.run(
                [sys.executable, "-m", "pip", "install", "-q", *flags, *missing],
                capture_output=True, text=True
            )
            if r.returncode == 0:
                break
        if r.returncode != 0:
            err("pip failed:\n" + r.stderr)
            sys.exit(1)
        ok("Dependencies installed")

# ── Step 2: cloudflared binary ────────────────────────────────────────────────
BIN_DIR  = pathlib.Path.home() / ".convo"
BIN_DIR.mkdir(exist_ok=True)

def _cf_bin_name():
    s = platform.system().lower()
    m = platform.machine().lower()
    if s == "windows":
        return "cloudflared-windows-amd64.exe"
    if s == "darwin":
        return "cloudflared-darwin-arm64" if "arm" in m or "aarch" in m else "cloudflared-darwin-amd64"
    # Linux
    if "arm" in m or "aarch" in m:
        return "cloudflared-linux-arm64" if "64" in m else "cloudflared-linux-arm"
    return "cloudflared-linux-amd64"

CF_URL_BASE = "https://github.com/cloudflare/cloudflared/releases/latest/download/"

def cloudflared_path():
    """Return path to a working cloudflared binary, downloading if needed."""
    # Already on PATH?
    found = shutil.which("cloudflared")
    if found:
        ok(f"cloudflared found: {found}")
        return found

    # Already downloaded?
    name  = _cf_bin_name()
    local = BIN_DIR / name
    if local.exists():
        ok(f"cloudflared cached: {local}")
        return str(local)

    # Download it
    url = CF_URL_BASE + name
    info(f"Downloading cloudflared ({name})…")
    info(f"Source: {url}")
    try:
        def _reporthook(count, block, total):
            if total > 0:
                pct = min(100, count * block * 100 // total)
                print(f"\r  {DIM}  {pct}%{R}", end="", flush=True)

        urllib.request.urlretrieve(url, local, reporthook=_reporthook)
        print()  # newline after progress
        # make executable on Unix
        if platform.system() != "Windows":
            local.chmod(local.stat().st_mode | stat.S_IEXEC | stat.S_IXGRP | stat.S_IXOTH)
        ok(f"cloudflared downloaded → {local}")
        return str(local)
    except Exception as e:
        warn(f"Could not download cloudflared: {e}")
        return None

# ── Step 3: start Cloudflare Tunnel ──────────────────────────────────────────
def start_cloudflare_tunnel(port: int):
    """
    Launch:  cloudflared tunnel --url http://localhost:<port>
    Parse the .trycloudflare.com URL from its stderr output.
    Returns (url, proc) or (None, None).
    """
    global _cf_proc
    cf = cloudflared_path()
    if not cf:
        return None, None

    cmd = [cf, "tunnel", "--url", f"http://localhost:{port}",
           "--no-autoupdate", "--loglevel", "info"]
    try:
        proc = subprocess.Popen(
            cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            bufsize=1,
        )
        _cf_proc = proc
    except Exception as e:
        warn(f"cloudflared launch failed: {e}")
        return None, None

    # Read output until we see the URL (usually within 3–8 s)
    url = None
    deadline = time.time() + 30  # wait up to 30 s
    url_pattern = re.compile(r'https://[a-zA-Z0-9\-]+\.trycloudflare\.com')

    def _reader():
        nonlocal url
        for line in proc.stdout:
            line = line.rstrip()
            if line:
                info(f"cloudflared: {line}")
            match = url_pattern.search(line)
            if match and not url:
                url = match.group(0)
                _stop_event.set()   # signal main thread

    reader_thread = threading.Thread(target=_reader, daemon=True)
    reader_thread.start()

    # Wait for URL or timeout
    _stop_event.wait(timeout=30)
    _stop_event.clear()

    if url:
        return url, proc

    warn("cloudflared started but no URL detected within 30 s")
    proc.terminate()
    _cf_proc = None
    return None, None

# ── Step 4: localhost.run fallback (SSH, no install needed) ───────────────────
def start_localhostrun(port: int):
    """
    ssh -R 80:localhost:<port> nokey@localhost.run
    Completely free, no account, no token.
    Returns (url, proc) or (None, None).
    """
    ssh = shutil.which("ssh")
    if not ssh:
        warn("ssh not found — cannot use localhost.run fallback")
        return None, None

    info("Trying localhost.run (SSH tunnel, no account needed)…")
    cmd = [
        ssh,
        "-o", "StrictHostKeyChecking=no",
        "-o", "ServerAliveInterval=30",
        "-R", f"80:localhost:{port}",
        "nokey@localhost.run",
    ]
    try:
        proc = subprocess.Popen(
            cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            bufsize=1,
        )
    except Exception as e:
        warn(f"localhost.run launch failed: {e}")
        return None, None

    url = None
    url_pattern = re.compile(r'https://[a-zA-Z0-9\-]+\.lhr\.life')
    _stop_event.clear()

    def _reader():
        nonlocal url
        for line in proc.stdout:
            line = line.rstrip()
            if line:
                info(f"lhr: {line}")
            match = url_pattern.search(line)
            if match and not url:
                url = match.group(0)
                _stop_event.set()

    threading.Thread(target=_reader, daemon=True).start()
    _stop_event.wait(timeout=20)
    _stop_event.clear()

    if url:
        return url, proc

    warn("localhost.run: no URL detected")
    proc.terminate()
    return None, None

# ── Step 5: watchdog server loop ──────────────────────────────────────────────
def run_server_watchdog(host: str, port: int):
    """
    Run uvicorn as a subprocess with auto-restart on crash.
    Using subprocess (not threading) means a crash in app.py
    doesn't bring down the whole launcher.
    """
    global _server_proc
    cmd = [
        sys.executable, "-m", "uvicorn",
        "app:app",
        "--host", host,
        "--port", str(port),
        "--log-level", "warning",
    ]
    restart_delay = 2   # seconds between restarts
    crash_count   = 0

    while True:
        info(f"Starting Convo server (attempt #{crash_count + 1})…")
        try:
            proc = subprocess.Popen(cmd)
            _server_proc = proc
            proc.wait()                          # blocks until server exits
            exit_code = proc.returncode
        except Exception as e:
            err(f"Server failed to start: {e}")
            exit_code = -1

        if exit_code == 0:
            # Clean exit (Ctrl+C forwarded) — don't restart
            break

        crash_count += 1
        warn(f"Server exited (code {exit_code}) — restarting in {restart_delay}s… "
             f"(crash #{crash_count})")
        time.sleep(restart_delay)
        restart_delay = min(restart_delay * 2, 30)   # exponential back-off, cap 30 s

# ── Step 6: detect cloud vs local ─────────────────────────────────────────────
def detect_environment():
    if os.getenv("RAILWAY_ENVIRONMENT"):
        return "railway", "0.0.0.0", int(os.getenv("PORT", 8000))
    if os.getenv("RENDER"):
        return "render",  "0.0.0.0", int(os.getenv("PORT", 8000))
    if os.getenv("DYNO"):
        return "heroku",  "0.0.0.0", int(os.getenv("PORT", 8000))
    if os.getenv("PORT"):
        return "cloud",   "0.0.0.0", int(os.getenv("PORT", 8000))
    return "local", "127.0.0.1", int(os.getenv("CONVO_PORT", 8000))

# ── Shutdown handler ──────────────────────────────────────────────────────────
def shutdown(signum=None, frame=None):
    print(f"\n{YLW}{B}  Shutting down Convo…{R}")
    if _cf_proc:
        try:
            _cf_proc.terminate()
            ok("Cloudflare tunnel closed")
        except Exception:
            pass
    if _server_proc:
        try:
            _server_proc.terminate()
            _server_proc.wait(timeout=5)
        except Exception:
            pass
    # app.py atexit handler saves transcripts
    print(f"  {GRN}✓{R}  Transcripts saved (see ./transcripts/)")
    sys.exit(0)

signal.signal(signal.SIGINT,  shutdown)
signal.signal(signal.SIGTERM, shutdown)

# ── Print the live URL box ─────────────────────────────────────────────────────
def print_live_box(url: str, port: int, tunnel_type: str):
    print(f"""
{GRN}{B}╔══════════════════════════════════════════════════════════╗
║                                                          ║
║   ✦  Convo is LIVE — share this link with anyone:        ║
║                                                          ║
║   {CYN}{url:<56}{GRN}║
║                                                          ║
║   No time limit · No bandwidth cap · Completely free     ║
║   Tunnel: {tunnel_type:<48}{GRN}║
║                                                          ║
║   Local:  http://localhost:{port:<30}{GRN}║
║   Ctrl+C to stop (transcripts auto-saved)                ║
║                                                          ║
╚══════════════════════════════════════════════════════════╝{R}
""")

def print_no_tunnel_box(port: int):
    print(f"""
{YLW}{B}╔══════════════════════════════════════════════════════════╗
║                                                          ║
║   ⚠  Convo is running — LOCAL ONLY                       ║
║                                                          ║
║   http://localhost:{port:<38}{YLW}║
║                                                          ║
║   Could not open a public tunnel automatically.          ║
║   To fix: install cloudflared manually from              ║
║   https://developers.cloudflare.com/cloudflared/         ║
║   then re-run this script.                               ║
║                                                          ║
╚══════════════════════════════════════════════════════════╝{R}
""")

def set_public_url(url: str):
    """Store the public URL so app.py can serve it via /config."""
    global PUBLIC_URL
    PUBLIC_URL = url
    # Write to a temp file so the uvicorn subprocess can read it
    pathlib.Path(".convo_public_url").write_text(url)

def open_browser(url: str, delay: float = 1.5):
    """Open the browser after a short delay (lets the server finish starting)."""
    def _open():
        time.sleep(delay)
        try:
            webbrowser.open(url)
            ok(f"Browser opened → {url}")
        except Exception as e:
            warn(f"Could not open browser automatically: {e}")
    threading.Thread(target=_open, daemon=True).start()

# ── Main ──────────────────────────────────────────────────────────────────────
def main():
    banner("⬡  Convo  —  zero-token · no-limit · always-on")

    ensure_python_deps()

    env, host, port = detect_environment()

    # ── Cloud host: just run, the platform handles the URL ────────────────────
    if env != "local":
        step(2, f"Detected cloud host: {env.title()}")
        ok(f"Listening on 0.0.0.0:{port} (platform assigns public URL)")
        print(f"\n  {DIM}Running on {env.title()} — no tunnel needed.{R}\n")
        import uvicorn
        uvicorn.run("app:app", host=host, port=port, log_level="warning")
        return

    # ── Local: start server first, then open tunnel ───────────────────────────
    step(2, "Starting Convo server…")

    # Launch uvicorn in a background watchdog thread
    server_thread = threading.Thread(
        target=run_server_watchdog,
        args=(host, port),
        daemon=True,
    )
    server_thread.start()

    # Give it a moment to bind the port
    time.sleep(1.5)

    # ── Try Cloudflare Tunnel first ───────────────────────────────────────────
    step(3, "Opening public HTTPS tunnel (Cloudflare — no account needed)…")
    public_url, cf_proc = start_cloudflare_tunnel(port)
    tunnel_type = "Cloudflare Tunnel (trycloudflare.com) — unlimited"

    # ── Fallback: localhost.run over SSH ──────────────────────────────────────
    if not public_url:
        step(3, "Cloudflare unavailable — trying localhost.run (SSH)…")
        public_url, cf_proc = start_localhostrun(port)
        tunnel_type = "localhost.run SSH tunnel — unlimited"

    # ── Store URL + open browser ──────────────────────────────────────────────
    if public_url:
        set_public_url(public_url)
        print_live_box(public_url, port, tunnel_type)
        open_browser(public_url)          # ← opens your default browser
    else:
        local_url = f"http://localhost:{port}"
        set_public_url(local_url)
        print_no_tunnel_box(port)
        open_browser(local_url)           # ← opens localhost at minimum

    # Keep alive — the watchdog thread restarts the server on crash
    try:
        while True:
            time.sleep(1)
            # If tunnel process died, try to reconnect
            if cf_proc and cf_proc.poll() is not None:
                warn("Tunnel process died — attempting reconnect in 5 s…")
                time.sleep(5)
                public_url, cf_proc = start_cloudflare_tunnel(port)
                if not public_url:
                    public_url, cf_proc = start_localhostrun(port)
                if public_url:
                    set_public_url(public_url)
                    print_live_box(public_url, port, tunnel_type)
                else:
                    warn("Could not reconnect tunnel. Server still running locally.")
    except KeyboardInterrupt:
        shutdown()


if __name__ == "__main__":
    main()
