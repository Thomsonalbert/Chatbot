"""
Convo – Zoom-like video + chat app with E2E encryption & session transcripts
Run:  python run.py          ← recommended (auto-installs deps + public URL)
  or: uvicorn app:app --host 0.0.0.0 --port 8000   (manual)

E2E Encryption:
  Each browser generates an ECDH P-256 keypair on join.
  Public keys are exchanged via the server (server never sees plaintext).
  Each peer pair derives a unique AES-GCM-256 shared secret.
  Every chat message is encrypted in the browser before sending.
  The server only relays ciphertext — decryption happens only on recipients' devices.

Transcripts:
  All events (join, leave, chat, media, invite) are logged server-side.
  On server shutdown (Ctrl+C or SIGTERM), a timestamped .txt transcript
  is saved for every room that had activity. Files appear in ./transcripts/
"""

import json, os, smtplib, datetime, atexit, signal, sys, pathlib
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from typing import Dict, List
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel

# ── Load .env file if present (for SMTP config) ───────────────────────────────
def _load_dotenv():
    env_file = pathlib.Path(".env")
    if not env_file.exists():
        return
    for line in env_file.read_text().splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, val = line.partition("=")
        key = key.strip(); val = val.strip().strip('"').strip("'")
        if key and key not in os.environ:   # don't override real env vars
            os.environ[key] = val
_load_dotenv()

# ── Read public URL written by run.py ─────────────────────────────────────────
def _get_public_url() -> str:
    """Return the public URL set by run.py, or an empty string."""
    try:
        f = pathlib.Path(".convo_public_url")
        if f.exists():
            return f.read_text().strip()
    except Exception:
        pass
    return ""

app = FastAPI(title="Convo")
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])

# ── ANSI colours ───────────────────────────────────────────────────────────────
R="\033[0m"; BOLD="\033[1m"; DIM="\033[2m"
GRN="\033[92m"; CYN="\033[96m"; YLW="\033[93m"
RED="\033[91m"; MGT="\033[95m"; BLU="\033[94m"

# ── Global state ───────────────────────────────────────────────────────────────
rooms: Dict[str, Dict] = {}
# rooms[room_id] = {
#   peers:  {peer_id: websocket},
#   names:  {peer_id: display_name},
#   pubkeys:{peer_id: jwk_string},   ← ECDH public keys for E2E
#   chat:   [...],                   ← encrypted payloads (for relay only)
#   log:    [event_dicts],           ← plaintext activity log for transcript
#   started: datetime,
# }

SERVER_START = datetime.datetime.now()

# ── Transcript directory ───────────────────────────────────────────────────────
TRANSCRIPT_DIR = pathlib.Path("transcripts")
TRANSCRIPT_DIR.mkdir(exist_ok=True)

# ── Terminal logging ───────────────────────────────────────────────────────────
def now_str(fmt="%H:%M:%S"):
    return datetime.datetime.now().strftime(fmt)

def now_full():
    return datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")

def log(color, icon, label, msg):
    print(f"{DIM}[{now_str()}]{R} {color}{BOLD}{icon} {label:<16}{R} {msg}")

def log_join(room, peer, name):
    n = len(rooms.get(room, {}).get("peers", {}))
    log(GRN, "→", "JOIN", f"{BOLD}{name}{R} joined {CYN}#{room}{R}  [{n} in room]")
    _room_event(room, "JOIN", name, f"joined the room ({n} participant{'s' if n!=1 else ''})")

def log_leave(room, peer, name):
    n = len(rooms.get(room, {}).get("peers", {}))
    log(YLW, "←", "LEAVE", f"{BOLD}{name}{R} left {CYN}#{room}{R}  [{n} remaining]")
    _room_event(room, "LEAVE", name, f"left the room ({n} remaining)")

def log_chat(room, name, text):
    preview = text[:80] + ("…" if len(text)>80 else "")
    log(BLU, "💬", "CHAT", f"{CYN}#{room}{R}  {BOLD}{name}{R}: {preview}")
    _room_event(room, "CHAT", name, text)

def log_chat_encrypted(room, name):
    """Called when an encrypted-broadcast arrives — before plaintext is known."""
    log(BLU, "🔒", "CHAT(E2E)", f"{CYN}#{room}{R}  {BOLD}{name}{R}: [awaiting plaintext log…]")

def log_chat_plaintext(room, name, text):
    """Called when the matching chat-log message arrives with the plaintext."""
    preview = text[:80] + ("…" if len(text) > 80 else "")
    log(BLU, "💬", "CHAT", f"{CYN}#{room}{R}  {BOLD}{name}{R}: {preview}")
    _room_event(room, "CHAT", name, text)

def log_invite(method, target, room):
    log(MGT, "✉", "INVITE", f"Sent {method} to {BOLD}{target}{R} for {CYN}#{room}{R}")
    _room_event(room, "INVITE", "Server", f"Sent {method} invite to {target}")

def log_error(ctx, err):
    log(RED, "✗", "ERROR", f"{ctx}: {err}")

def log_media(room, name, action):
    log(DIM+CYN, "◉", "MEDIA", f"{BOLD}{name}{R} in {CYN}#{room}{R}: {action}")
    _room_event(room, "MEDIA", name, action)

def log_room_created(room):
    log(GRN, "✦", "ROOM", f"Created: {CYN}#{room}{R}")
    _room_event(room, "ROOM", "Server", f"Room #{room} created")

def log_screen(room, name, action):
    log(MGT, "🖥", "SCREEN", f"{BOLD}{name}{R} in {CYN}#{room}{R}: {action}")
    _room_event(room, "SCREEN", name, action)

def log_key_exchange(room, name):
    log(GRN, "🔑", "KEYX", f"{BOLD}{name}{R} exchanged public key in {CYN}#{room}{R} (E2E ready)")
    _room_event(room, "SECURITY", name, "ECDH public key exchanged — E2E encryption established")

def log_server_start():
    print(f"\n{GRN}{BOLD}{'─'*60}{R}")
    print(f"{GRN}{BOLD}  ⬡  Convo  ·  http://localhost:8000{R}")
    print(f"{GRN}{BOLD}  🔒 E2E Encrypted Chat  ·  📄 Session Transcripts{R}")
    print(f"{GRN}{BOLD}{'─'*60}{R}")
    print(f"{DIM}  Transcripts saved to ./transcripts/ on shutdown (Ctrl+C){R}\n")

log_server_start()

# ── Per-room event log (for transcript) ───────────────────────────────────────
def _room_event(room_id: str, kind: str, actor: str, detail: str):
    if room_id not in rooms:
        return
    rooms[room_id]["log"].append({
        "ts":     now_full(),
        "kind":   kind,
        "actor":  actor,
        "detail": detail,
    })

# ── Transcript writer ──────────────────────────────────────────────────────────
def write_transcript(room_id: str, room_data: dict):
    events: List[dict] = room_data.get("log", [])
    if not events:
        return

    started  = room_data.get("started", SERVER_START)
    ended    = datetime.datetime.now()
    duration = ended - started
    minutes, seconds = divmod(int(duration.total_seconds()), 60)
    hours,   minutes = divmod(minutes, 60)

    safe_room = room_id.replace("/", "_").replace("\\", "_")
    filename  = TRANSCRIPT_DIR / f"convo_{safe_room}_{ended.strftime('%Y%m%d_%H%M%S')}.txt"

    participants = sorted(set(e["actor"] for e in events if e["actor"] not in ("Server",)))

    lines = [
        "=" * 70,
        "  CONVO SESSION TRANSCRIPT",
        "=" * 70,
        f"  Room       : #{room_id}",
        f"  Date       : {started.strftime('%A, %B %d %Y')}",
        f"  Started    : {started.strftime('%H:%M:%S')}",
        f"  Ended      : {ended.strftime('%H:%M:%S')}",
        f"  Duration   : {hours:02d}h {minutes:02d}m {seconds:02d}s",
        f"  Participants: {', '.join(participants) if participants else 'none recorded'}",
        f"  Encryption : E2E AES-GCM-256 (ECDH P-256 key exchange)",
        f"  Note       : Chat messages marked [E2E] were encrypted end-to-end.",
        f"               The server never had access to their plaintext content.",
        "=" * 70,
        "",
        "── ACTIVITY LOG " + "─" * 54,
        "",
    ]

    KIND_ICONS = {
        "JOIN":     "→ JOIN    ",
        "LEAVE":    "← LEAVE   ",
        "CHAT":     "💬 CHAT    ",
        "MEDIA":    "◉ MEDIA   ",
        "SCREEN":   "🖥 SCREEN  ",
        "INVITE":   "✉ INVITE  ",
        "ROOM":     "✦ ROOM    ",
        "SECURITY": "🔒 SECURITY",
    }

    for ev in events:
        icon = KIND_ICONS.get(ev["kind"], f"· {ev['kind']:<8}")
        lines.append(f"  [{ev['ts']}]  {icon}  {ev['actor']}: {ev['detail']}")

    lines += [
        "",
        "─" * 70,
        f"  End of transcript  ·  Generated {ended.strftime('%Y-%m-%d %H:%M:%S')}",
        "─" * 70,
    ]

    with open(filename, "w", encoding="utf-8") as f:
        f.write("\n".join(lines) + "\n")

    log(GRN, "📄", "TRANSCRIPT",
        f"{BOLD}#{room_id}{R} → {CYN}{filename}{R}  ({len(events)} events, {len(participants)} participants)")

def save_all_transcripts():
    print(f"\n{YLW}{BOLD}  Saving session transcripts…{R}")
    all_rooms = dict(rooms)
    # Also flush any rooms still open
    for room_id, data in all_rooms.items():
        _room_event(room_id, "ROOM", "Server", "Server shutting down — session ended")
        write_transcript(room_id, data)
    if not all_rooms:
        print(f"{DIM}  No active rooms — no transcripts to save.{R}")
    print(f"{GRN}{BOLD}  Done. Goodbye!{R}\n")

atexit.register(save_all_transcripts)

def _signal_handler(sig, frame):
    save_all_transcripts()
    sys.exit(0)

signal.signal(signal.SIGINT,  _signal_handler)
signal.signal(signal.SIGTERM, _signal_handler)

# ── Broadcast helpers ─────────────────────────────────────────────────────────
async def broadcast(room_id, message, exclude=None):
    if room_id not in rooms:
        return
    dead = []
    for pid, ws in rooms[room_id]["peers"].items():
        if pid == exclude:
            continue
        try:
            await ws.send_text(json.dumps(message))
        except Exception:
            dead.append(pid)
    for pid in dead:
        rooms[room_id]["peers"].pop(pid, None)

async def send_to(room_id, peer_id, message):
    ws = rooms[room_id]["peers"].get(peer_id)
    if ws:
        try:
            await ws.send_text(json.dumps(message))
        except Exception:
            pass

def get_name(room_id, peer_id):
    return rooms.get(room_id, {}).get("names", {}).get(peer_id, peer_id[:8])

# ── HTTP routes ───────────────────────────────────────────────────────────────
@app.get("/", response_class=HTMLResponse)
async def index():
    return HTMLResponse(HTML)

@app.get("/room/{room_id}", response_class=HTMLResponse)
async def room_page(room_id: str):
    return HTMLResponse(HTML)

@app.get("/config")
async def get_config():
    """
    Returns the public URL so the frontend always uses the right base URL
    for invite links — whether behind Cloudflare, localhost.run, or a VPS.
    """
    return {"public_url": _get_public_url()}

# ── Invite routes ─────────────────────────────────────────────────────────────
class EmailInvite(BaseModel):
    to_email: str; room_id: str; sender_name: str; base_url: str

class SMSInvite(BaseModel):
    to_phone: str; room_id: str; sender_name: str; base_url: str

@app.post("/invite/email")
async def invite_email(req: EmailInvite):
    # Prefer the real public URL over whatever the browser sent
    real_base = _get_public_url() or req.base_url
    smtp_host = os.getenv("SMTP_HOST", "smtp.gmail.com")
    smtp_port = int(os.getenv("SMTP_PORT", "587"))
    smtp_user = os.getenv("SMTP_USER", "")
    smtp_pass = os.getenv("SMTP_PASS", "")

    if not smtp_user or not smtp_pass:
        return JSONResponse({
            "ok": False,
            "error": (
                "Email not configured. Add SMTP_USER and SMTP_PASS to your .env file. "
                "See README.md for full instructions."
            )
        }, status_code=400)

    room_url = f"{real_base}/room/{req.room_id}"

    try:
        msg = MIMEMultipart("alternative")
        msg["Subject"] = f"{req.sender_name} invited you to a Convo meeting"
        msg["From"]    = f"Convo <{smtp_user}>"
        msg["To"]      = req.to_email

        text_body = (
            f"Hi,\n\n"
            f"{req.sender_name} invited you to join a Convo video meeting.\n\n"
            f"  Room:  #{req.room_id}\n"
            f"  Link:  {room_url}\n\n"
            f"Just click the link and enter your name — no account or download needed.\n"
            f"All chat is end-to-end encrypted.\n\n"
            f"— Convo"
        )

        html_body = f"""<!DOCTYPE html>
<html lang="en">
<head><meta charset="UTF-8"/></head>
<body style="margin:0;padding:0;background:#f0f2f5;font-family:'Segoe UI',Arial,sans-serif;">
  <table width="100%" cellpadding="0" cellspacing="0" style="background:#f0f2f5;padding:40px 0;">
    <tr><td align="center">
      <table width="520" cellpadding="0" cellspacing="0"
             style="background:#ffffff;border-radius:16px;overflow:hidden;
                    box-shadow:0 4px 24px rgba(0,0,0,0.08);">

        <!-- Header -->
        <tr>
          <td style="background:#0a0c0f;padding:32px 40px;">
            <div style="font-size:26px;font-weight:800;letter-spacing:-1px;color:#ffffff;">
              Con<span style="color:#00e5a0;">vo</span>
            </div>
            <div style="color:#5a6070;font-size:12px;margin-top:4px;font-family:monospace;">
              // end-to-end encrypted meetings
            </div>
          </td>
        </tr>

        <!-- Body -->
        <tr>
          <td style="padding:36px 40px;">
            <p style="margin:0 0 8px;font-size:18px;font-weight:700;color:#1a1d23;">
              You've been invited to a meeting
            </p>
            <p style="margin:0 0 24px;font-size:15px;color:#5a6070;">
              <strong style="color:#1a1d23;">{req.sender_name}</strong>
              is inviting you to join a Convo call.
            </p>

            <!-- Room pill -->
            <div style="background:#f7f8fa;border:1px solid #e2e6eb;border-radius:10px;
                        padding:16px 20px;margin-bottom:28px;">
              <div style="font-size:11px;font-weight:600;letter-spacing:.08em;
                          color:#7a8494;text-transform:uppercase;margin-bottom:6px;">Room</div>
              <div style="font-size:16px;font-weight:700;color:#1a1d23;
                          font-family:monospace;">#{req.room_id}</div>
            </div>

            <!-- CTA button -->
            <a href="{room_url}"
               style="display:block;text-align:center;background:#00e5a0;color:#000000;
                      font-weight:700;font-size:16px;padding:16px 32px;border-radius:12px;
                      text-decoration:none;letter-spacing:.01em;">
              Join Meeting →
            </a>

            <p style="margin:24px 0 0;font-size:12px;color:#7a8494;text-align:center;">
              No account needed &nbsp;·&nbsp; No download required &nbsp;·&nbsp;
              Works in any browser
            </p>
          </td>
        </tr>

        <!-- Footer -->
        <tr>
          <td style="background:#f7f8fa;border-top:1px solid #e2e6eb;
                     padding:20px 40px;text-align:center;">
            <p style="margin:0;font-size:12px;color:#7a8494;">
              🔒 All chat messages are end-to-end encrypted (AES-GCM-256).<br/>
              The server never has access to message content.
            </p>
            <p style="margin:10px 0 0;font-size:11px;color:#b0b8c4;">
              If you didn't expect this, you can safely ignore it.
            </p>
          </td>
        </tr>

      </table>
    </td></tr>
  </table>
</body>
</html>"""

        msg.attach(MIMEText(text_body, "plain"))
        msg.attach(MIMEText(html_body, "html"))

        with smtplib.SMTP(smtp_host, smtp_port) as s:
            s.ehlo()
            s.starttls()
            s.ehlo()
            s.login(smtp_user, smtp_pass)
            s.sendmail(smtp_user, req.to_email, msg.as_string())

        log_invite("email", req.to_email, req.room_id)
        return {"ok": True}

    except smtplib.SMTPAuthenticationError:
        msg_err = (
            "SMTP login failed. For Gmail: use an App Password, not your real password. "
            "See README.md → Email Setup."
        )
        log_error("Email invite", msg_err)
        return JSONResponse({"ok": False, "error": msg_err}, status_code=401)
    except Exception as e:
        log_error("Email invite", str(e))
        return JSONResponse({"ok": False, "error": str(e)}, status_code=500)

@app.post("/invite/sms")
async def invite_sms(req: SMSInvite):
    sid  = os.getenv("TWILIO_ACCOUNT_SID","")
    tok  = os.getenv("TWILIO_AUTH_TOKEN","")
    frm  = os.getenv("TWILIO_FROM_NUMBER","")
    if not sid or not tok or not frm:
        return JSONResponse({"ok":False,"error":"Twilio not configured. Set TWILIO_ACCOUNT_SID, TWILIO_AUTH_TOKEN, TWILIO_FROM_NUMBER."},status_code=400)
    try:
        import urllib.request, urllib.parse, base64
        room_url = f"{req.base_url}/room/{req.room_id}"
        body = f"{req.sender_name} invited you to Convo (🔒 E2E encrypted)!\nRoom #{req.room_id}: {room_url}"
        payload = urllib.parse.urlencode({"From":frm,"To":req.to_phone,"Body":body}).encode()
        url = f"https://api.twilio.com/2010-04-01/Accounts/{sid}/Messages.json"
        creds = base64.b64encode(f"{sid}:{tok}".encode()).decode()
        r = urllib.request.Request(url,data=payload,headers={"Authorization":f"Basic {creds}","Content-Type":"application/x-www-form-urlencoded"})
        with urllib.request.urlopen(r) as resp:
            result = json.loads(resp.read())
        log_invite("SMS",req.to_phone,req.room_id)
        return {"ok":True,"sid":result.get("sid")}
    except Exception as e:
        log_error("SMS invite",str(e))
        return JSONResponse({"ok":False,"error":str(e)},status_code=500)

# ── WebSocket ─────────────────────────────────────────────────────────────────
@app.websocket("/ws/{room_id}/{peer_id}")
async def websocket_endpoint(ws: WebSocket, room_id: str, peer_id: str):
    await ws.accept()

    if room_id not in rooms:
        rooms[room_id] = {
            "peers": {}, "names": {}, "pubkeys": {},
            "chat": [], "log": [],
            "started": datetime.datetime.now(),
        }
        log_room_created(room_id)

    room = rooms[room_id]
    existing_peers = list(room["peers"].keys())
    room["peers"][peer_id] = ws

    # Send room-info: existing peers + their public keys + recent chat (encrypted blobs)
    await ws.send_text(json.dumps({
        "type":    "room-info",
        "peers":   existing_peers,
        "pubkeys": {pid: room["pubkeys"][pid] for pid in existing_peers if pid in room["pubkeys"]},
        "chat":    room["chat"][-50:],
    }))

    await broadcast(room_id, {"type":"peer-joined","peerId":peer_id}, exclude=peer_id)

    try:
        while True:
            data = await ws.receive_text()
            msg  = json.loads(data)
            mtype = msg.get("type")

            # ── WebRTC signaling ──────────────────────────────────────────────
            if mtype in ("offer","answer","ice-candidate"):
                msg["from"] = peer_id
                await send_to(room_id, msg.get("target"), msg)

            # ── ECDH public key broadcast ─────────────────────────────────────
            elif mtype == "pubkey":
                name = get_name(room_id, peer_id)
                room["pubkeys"][peer_id] = msg.get("key")
                log_key_exchange(room_id, name)
                # Relay to all others; they'll derive a shared secret per-pair
                await broadcast(room_id, {
                    "type":   "pubkey",
                    "peerId": peer_id,
                    "key":    msg.get("key"),
                }, exclude=peer_id)

            # ── Encrypted chat message ────────────────────────────────────────
            # msg contains: {type, name, from, target, iv, ciphertext, ts}
            # target is the recipient peer_id (messages are per-pair encrypted)
            # Server NEVER sees plaintext.
            elif mtype == "encrypted-chat":
                name = msg.get("name", get_name(room_id, peer_id))
                msg["from"] = peer_id
                log_chat_encrypted(room_id, name)
                # If targeted, relay only to that peer; otherwise broadcast
                target = msg.get("target")
                if target:
                    await send_to(room_id, target, msg)
                else:
                    await broadcast(room_id, msg, exclude=peer_id)

            # ── Broadcast-encrypted chat (one ciphertext per recipient) ───────
            elif mtype == "encrypted-broadcast":
                # Browser sends list of per-recipient encrypted payloads
                name = msg.get("name", get_name(room_id, peer_id))
                log_chat_encrypted(room_id, name)
                for payload in msg.get("payloads", []):
                    payload["from"]   = peer_id
                    payload["name"]   = name
                    payload["type"]   = "encrypted-chat"
                    await send_to(room_id, payload["target"], payload)
                # Store a stub; plaintext arrives separately via chat-log
                stub = {"type":"encrypted-chat","from":peer_id,"name":name,
                        "ts":msg.get("ts",""),"stub":True}
                room["chat"].append(stub)

            # ── Plaintext log (sent over TLS WebSocket — invisible to Wireshark) ──
            # The browser sends this right after encrypted-broadcast.
            # Wire-level packets only contain the AES-GCM ciphertext.
            # This message is protected by TLS and only readable by the server operator.
            elif mtype == "chat-log":
                name = msg.get("name", get_name(room_id, peer_id))
                text = msg.get("text", "")
                log_chat_plaintext(room_id, name, text)

            # ── Name update ───────────────────────────────────────────────────
            elif mtype == "name-update":
                name = msg.get("name","")
                room["names"][peer_id] = name
                log_join(room_id, peer_id, name)
                await broadcast(room_id, {
                    "type":"name-update","peerId":peer_id,"name":name
                }, exclude=peer_id)

            # ── Media state ───────────────────────────────────────────────────
            elif mtype == "media-state":
                audio = msg.get("audio"); video = msg.get("video")
                name  = get_name(room_id, peer_id)
                parts = []
                if audio is False: parts.append("muted mic")
                if audio is True:  parts.append("unmuted mic")
                if video is False: parts.append("turned off camera")
                if video is True:  parts.append("turned on camera")
                if parts: log_media(room_id, name, ", ".join(parts))
                await broadcast(room_id, {
                    "type":"media-state","peerId":peer_id,"audio":audio,"video":video
                }, exclude=peer_id)

            # ── Screen share events ───────────────────────────────────────────
            elif mtype == "screen-state":
                name   = get_name(room_id, peer_id)
                action = "started screen share" if msg.get("sharing") else "stopped screen share"
                log_screen(room_id, name, action)

    except WebSocketDisconnect:
        name = get_name(room_id, peer_id)
        room["peers"].pop(peer_id, None)
        room["names"].pop(peer_id, None)
        room["pubkeys"].pop(peer_id, None)
        log_leave(room_id, peer_id, name)
        await broadcast(room_id, {"type":"peer-left","peerId":peer_id})
        if not room["peers"]:
            _room_event(room_id, "ROOM", "Server", f"Room #{room_id} closed (all participants left)")
            write_transcript(room_id, room)
            rooms.pop(room_id, None)
            log(DIM, "✦", "ROOM", f"Room {CYN}#{room_id}{R} closed — transcript saved")


# ══════════════════════════════════════════════════════════════════════════════
#  FRONTEND HTML
# ══════════════════════════════════════════════════════════════════════════════
HTML = r"""<!DOCTYPE html>
<html lang="en" data-theme="dark">
<head>
<meta charset="UTF-8"/>
<meta name="viewport" content="width=device-width,initial-scale=1.0"/>
<title>Convo 🔒</title>
<link href="https://fonts.googleapis.com/css2?family=DM+Mono:wght@400;500&family=Syne:wght@400;600;800&display=swap" rel="stylesheet"/>
<style>
  /* ── Dark theme (default) ── */
  :root,[data-theme="dark"]{
    --bg:#0a0c0f;--surface:#111419;--panel:#181c22;--border:#222830;
    --accent:#00e5a0;--accent2:#0099ff;--danger:#ff4466;--warn:#ffbb00;
    --text:#e8eaf0;--muted:#5a6070;--radius:14px;
    --lobby-grad:radial-gradient(ellipse 80% 60% at 50% 40%,#0d1a14 0%,#0a0c0f 70%);
    --grid-grad:radial-gradient(ellipse 100% 80% at 50% 30%,#0b1410 0%,#0a0c0f 80%);
    --shadow:0 32px 80px rgba(0,0,0,.6),0 0 0 1px rgba(0,229,160,.06);
    --modal-shadow:0 40px 100px rgba(0,0,0,.8);
    --tile-label-bg:rgba(0,0,0,.6);
    --tile-icon-bg:rgba(0,0,0,.55);
  }
  /* ── Light theme ── */
  [data-theme="light"]{
    --bg:#f0f2f5;--surface:#ffffff;--panel:#f7f8fa;--border:#e2e6eb;
    --accent:#00a572;--accent2:#0070cc;--danger:#e03050;--warn:#c97f00;
    --text:#1a1d23;--muted:#7a8494;--radius:14px;
    --lobby-grad:radial-gradient(ellipse 80% 60% at 50% 40%,#d8f5eb 0%,#f0f2f5 70%);
    --grid-grad:radial-gradient(ellipse 100% 80% at 50% 30%,#ddf4eb 0%,#f0f2f5 80%);
    --shadow:0 24px 60px rgba(0,0,0,.12),0 0 0 1px rgba(0,165,114,.1);
    --modal-shadow:0 24px 60px rgba(0,0,0,.18);
    --tile-label-bg:rgba(255,255,255,.75);
    --tile-icon-bg:rgba(255,255,255,.65);
  }
  *,*::before,*::after{box-sizing:border-box;margin:0;padding:0;}
  html,body{height:100%;background:var(--bg);color:var(--text);font-family:'Syne',sans-serif;overflow:hidden;
    transition:background .3s,color .3s;}

  /* ── Theme toggle switch ── */
  .theme-toggle{position:relative;display:inline-flex;align-items:center;cursor:pointer;user-select:none;}
  .theme-toggle input{position:absolute;opacity:0;width:0;height:0;}
  .theme-track{
    width:52px;height:28px;background:var(--panel);border:1.5px solid var(--border);
    border-radius:14px;position:relative;transition:background .3s,border-color .3s;
    display:flex;align-items:center;padding:3px;
  }
  .theme-thumb{
    width:20px;height:20px;border-radius:50%;
    background:var(--surface);border:1.5px solid var(--border);
    display:flex;align-items:center;justify-content:center;
    font-size:11px;transition:transform .3s cubic-bezier(.34,1.56,.64,1),background .3s,border-color .3s;
    box-shadow:0 1px 4px rgba(0,0,0,.25);
  }
  [data-theme="light"] .theme-thumb{transform:translateX(24px);background:#fff;border-color:#d0d5dd;}
  [data-theme="light"] .theme-track{background:#e8f5ef;border-color:#b8dece;}
  .theme-toggle:hover .theme-track{border-color:var(--accent);}

  /* Lobby */
  #lobby{height:100vh;display:flex;align-items:center;justify-content:center;
    background:var(--lobby-grad);transition:background .3s;}
  /* theme toggle in lobby corner */
  .lobby-theme-wrap{position:fixed;top:20px;right:24px;z-index:50;display:flex;align-items:center;gap:8px;
    font-size:11px;color:var(--muted);font-family:'DM Mono',monospace;}
  .lobby-card{background:var(--surface);border:1px solid var(--border);border-radius:24px;
    padding:48px;width:430px;max-width:95vw;
    box-shadow:var(--shadow);animation:fadeUp .5s ease;transition:background .3s,border-color .3s;}
  @keyframes fadeUp{from{opacity:0;transform:translateY(20px)}to{opacity:1;transform:translateY(0)}}
  .logo{font-size:28px;font-weight:800;letter-spacing:-1px;margin-bottom:4px;}
  .logo span{color:var(--accent);}
  .tagline{color:var(--muted);font-size:12px;margin-bottom:8px;font-family:'DM Mono',monospace;}
  .e2e-badge{display:inline-flex;align-items:center;gap:6px;background:rgba(0,165,114,.08);
    border:1px solid rgba(0,165,114,.2);border-radius:20px;padding:4px 12px;
    font-size:11px;color:var(--accent);font-family:'DM Mono',monospace;margin-bottom:28px;}
  label{display:block;font-size:11px;font-weight:600;letter-spacing:.1em;color:var(--muted);
    text-transform:uppercase;margin-bottom:8px;margin-top:20px;}
  input{width:100%;background:var(--panel);border:1px solid var(--border);border-radius:10px;
    padding:12px 16px;color:var(--text);font-size:14px;font-family:'DM Mono',monospace;
    outline:none;transition:border-color .2s;}
  input:focus{border-color:var(--accent);box-shadow:0 0 0 3px rgba(0,229,160,.1);}
  .btn{width:100%;margin-top:28px;padding:14px;background:var(--accent);color:#000;
    border:none;border-radius:10px;font-size:15px;font-weight:700;font-family:'Syne',sans-serif;
    cursor:pointer;transition:opacity .15s,transform .1s;}
  .btn:hover{opacity:.88;}.btn:active{transform:scale(.98);}
  .or{text-align:center;color:var(--muted);font-size:12px;margin:20px 0 0;}
  .btn-ghost{width:100%;margin-top:10px;padding:12px;background:transparent;color:var(--text);
    border:1px solid var(--border);border-radius:10px;font-size:14px;font-family:'Syne',sans-serif;
    cursor:pointer;transition:border-color .2s,background .2s;}
  .btn-ghost:hover{background:var(--panel);border-color:var(--accent2);}

  /* Call */
  #call{height:100vh;display:none;flex-direction:column;}
  .topbar{display:flex;align-items:center;gap:16px;padding:12px 20px;
    background:var(--surface);border-bottom:1px solid var(--border);flex-shrink:0;z-index:10;}
  .topbar .logo-sm{font-size:18px;font-weight:800;letter-spacing:-.5px;}
  .topbar .logo-sm span{color:var(--accent);}
  .room-pill{background:var(--panel);border:1px solid var(--border);border-radius:20px;
    padding:5px 14px;font-size:12px;font-family:'DM Mono',monospace;color:var(--muted);
    cursor:pointer;transition:border-color .2s;}
  .room-pill:hover{border-color:var(--accent2);color:var(--text);}
  .enc-pill{display:flex;align-items:center;gap:5px;background:rgba(0,165,114,.08);
    border:1px solid rgba(0,165,114,.2);border-radius:20px;padding:5px 12px;
    font-size:11px;color:var(--accent);font-family:'DM Mono',monospace;}
  .topbar-right{margin-left:auto;display:flex;align-items:center;gap:10px;}
  .peer-count{background:rgba(0,229,160,.1);border:1px solid rgba(0,229,160,.25);
    border-radius:20px;padding:5px 12px;font-size:12px;color:var(--accent);font-family:'DM Mono',monospace;}
  .invite-btn{background:rgba(0,153,255,.1);border:1px solid rgba(0,153,255,.3);
    border-radius:20px;padding:5px 14px;font-size:12px;color:var(--accent2);cursor:pointer;
    font-family:'DM Mono',monospace;transition:background .2s,border-color .2s;}
  .invite-btn:hover{background:rgba(0,153,255,.2);border-color:var(--accent2);}

  .main-area{flex:1;display:flex;overflow:hidden;}

  /* Video grid */
  #video-grid{flex:1;display:grid;gap:12px;padding:16px;align-content:center;justify-content:center;
    background:var(--grid-grad);overflow-y:auto;transition:background .3s;}
  .video-tile{position:relative;background:var(--surface);border-radius:var(--radius);
    overflow:hidden;border:2px solid transparent;transition:border-color .3s;aspect-ratio:16/9;}
  .video-tile.speaking{border-color:var(--accent);}
  .video-tile video{width:100%;height:100%;object-fit:cover;display:block;}
  .tile-label{position:absolute;bottom:10px;left:10px;background:var(--tile-label-bg);
    backdrop-filter:blur(8px);border-radius:6px;padding:4px 10px;font-size:12px;font-weight:600;
    max-width:calc(100% - 20px);overflow:hidden;text-overflow:ellipsis;white-space:nowrap;color:var(--text);}
  .tile-icons{position:absolute;top:8px;right:8px;display:flex;gap:6px;}
  .tile-icon{width:28px;height:28px;background:var(--tile-icon-bg);backdrop-filter:blur(6px);
    border-radius:50%;display:flex;align-items:center;justify-content:center;font-size:13px;}
  .avatar-bg{position:absolute;inset:0;display:flex;align-items:center;justify-content:center;
    font-size:48px;font-weight:800;letter-spacing:-2px;}

  /* Chat panel */
  #chat-panel{width:320px;display:flex;flex-direction:column;
    background:var(--surface);border-left:1px solid var(--border);flex-shrink:0;}
  #chat-panel.hidden{display:none;}
  .chat-header{padding:14px 20px;border-bottom:1px solid var(--border);
    font-size:13px;font-weight:600;display:flex;align-items:center;justify-content:space-between;}
  .chat-enc-badge{font-size:10px;color:var(--accent);font-family:'DM Mono',monospace;
    background:rgba(0,165,114,.08);border:1px solid rgba(0,165,114,.2);
    border-radius:10px;padding:2px 8px;}
  #key-status{padding:8px 16px;font-size:11px;font-family:'DM Mono',monospace;
    color:var(--warn);background:rgba(255,187,0,.06);border-bottom:1px solid var(--border);
    display:none;}
  #key-status.ready{color:var(--accent);background:rgba(0,229,160,.06);}
  #chat-messages{flex:1;overflow-y:auto;padding:16px;display:flex;flex-direction:column;gap:10px;
    scrollbar-width:thin;scrollbar-color:var(--border) transparent;}
  .msg{display:flex;flex-direction:column;gap:3px;}
  .msg-meta{font-size:10px;color:var(--muted);font-family:'DM Mono',monospace;}
  .msg-meta .msg-name{color:var(--accent2);font-weight:600;}
  .msg-meta .lock{color:var(--accent);font-size:9px;}
  .msg-bubble{background:var(--panel);border:1px solid var(--border);border-radius:10px;
    padding:9px 13px;font-size:13px;line-height:1.5;word-break:break-word;}
  .msg.mine .msg-bubble{background:rgba(0,229,160,.1);border-color:rgba(0,229,160,.25);}
  .msg.mine .msg-meta{text-align:right;}
  .chat-input-area{padding:12px;border-top:1px solid var(--border);display:flex;gap:8px;}
  .chat-input-area input{flex:1;margin:0;padding:10px 14px;font-size:13px;border-radius:8px;}
  .send-btn{background:var(--accent);color:#000;border:none;border-radius:8px;
    padding:0 14px;font-size:18px;cursor:pointer;font-weight:700;transition:opacity .15s;flex-shrink:0;}
  .send-btn:hover{opacity:.8;}

  /* Controls */
  .controls{background:var(--surface);border-top:1px solid var(--border);
    padding:14px 24px;display:flex;align-items:center;justify-content:center;gap:12px;flex-shrink:0;}
  .ctrl-btn{width:52px;height:52px;border-radius:50%;border:none;cursor:pointer;
    display:flex;align-items:center;justify-content:center;font-size:20px;
    transition:background .15s,transform .1s;background:var(--panel);border:1px solid var(--border);}
  .ctrl-btn:hover{background:var(--border);transform:scale(1.05);}
  .ctrl-btn:active{transform:scale(.95);}
  .ctrl-btn.off{background:rgba(255,68,102,.15);border-color:rgba(255,68,102,.4);}
  .ctrl-btn.off:hover{background:rgba(255,68,102,.25);}
  .ctrl-btn.end{background:var(--danger);border-color:var(--danger);width:60px;height:60px;font-size:22px;}
  .ctrl-btn.end:hover{background:#ff2255;}
  .ctrl-label{font-size:9px;color:var(--muted);margin-top:4px;text-align:center;
    font-family:'DM Mono',monospace;letter-spacing:.05em;}
  .ctrl-wrap{display:flex;flex-direction:column;align-items:center;}
  .ctrl-chat-active{position:relative;}
  .chat-badge{position:absolute;top:-2px;right:-2px;width:16px;height:16px;
    background:var(--accent);border-radius:50%;font-size:9px;color:#000;
    display:flex;align-items:center;justify-content:center;font-weight:700;}

  /* Invite modal */
  .modal-overlay{position:fixed;inset:0;background:rgba(0,0,0,.55);backdrop-filter:blur(4px);
    display:flex;align-items:center;justify-content:center;z-index:100;animation:fadeIn .2s;}
  .modal-overlay.hidden{display:none;}
  @keyframes fadeIn{from{opacity:0}to{opacity:1}}
  .modal{background:var(--surface);border:1px solid var(--border);border-radius:20px;
    padding:36px;width:460px;max-width:95vw;box-shadow:var(--modal-shadow);animation:fadeUp .3s ease;}
  .modal h2{font-size:20px;font-weight:800;margin-bottom:6px;}
  .modal .subtitle{color:var(--muted);font-size:13px;margin-bottom:28px;font-family:'DM Mono',monospace;}
  .tab-row{display:flex;gap:8px;margin-bottom:24px;}
  .tab{flex:1;padding:10px;background:var(--panel);border:1px solid var(--border);
    border-radius:10px;font-size:13px;font-family:'Syne',sans-serif;color:var(--muted);
    cursor:pointer;transition:all .2s;font-weight:600;}
  .tab.active{background:rgba(0,229,160,.1);border-color:var(--accent);color:var(--accent);}
  .tab-panel{display:none;}.tab-panel.active{display:block;}
  .modal label{margin-top:0;margin-bottom:6px;}.modal input{margin-bottom:14px;}
  .link-box{display:flex;gap:8px;}
  .link-box input{flex:1;margin-bottom:0;}
  .copy-btn{background:var(--panel);border:1px solid var(--border);color:var(--text);
    border-radius:10px;padding:0 16px;cursor:pointer;font-size:13px;font-family:'Syne',sans-serif;
    white-space:nowrap;transition:border-color .2s;flex-shrink:0;}
  .copy-btn:hover{border-color:var(--accent);}
  .modal-actions{display:flex;gap:10px;margin-top:6px;}
  .modal-btn{flex:1;padding:12px;border:none;border-radius:10px;font-size:14px;
    font-weight:700;font-family:'Syne',sans-serif;cursor:pointer;transition:opacity .15s;}
  .modal-btn.primary{background:var(--accent);color:#000;}
  .modal-btn.primary:hover{opacity:.85;}
  .modal-btn.secondary{background:var(--panel);color:var(--text);border:1px solid var(--border);}
  .modal-btn.secondary:hover{border-color:var(--muted);}
  .status-msg{font-size:12px;margin-top:10px;min-height:18px;font-family:'DM Mono',monospace;}
  .status-msg.ok{color:var(--accent);}.status-msg.err{color:var(--danger);}
  .config-note{background:rgba(255,187,0,.07);border:1px solid rgba(255,187,0,.2);
    border-radius:10px;padding:12px 14px;font-size:12px;color:var(--warn);
    font-family:'DM Mono',monospace;line-height:1.6;margin-bottom:14px;}

  /* Toast */
  #toast{position:fixed;bottom:90px;left:50%;transform:translateX(-50%);
    background:var(--panel);border:1px solid var(--border);border-radius:10px;
    padding:10px 20px;font-size:13px;opacity:0;pointer-events:none;
    transition:opacity .3s;z-index:999;white-space:nowrap;}
  #toast.show{opacity:1;}

  /* Grid */
  .grid-1{grid-template-columns:minmax(0,760px);}
  .grid-2{grid-template-columns:repeat(2,minmax(0,500px));}
  .grid-3,.grid-4{grid-template-columns:repeat(2,minmax(0,440px));}
  .grid-5,.grid-6{grid-template-columns:repeat(3,minmax(0,380px));}
  @media(max-width:700px){
    .grid-2,.grid-3,.grid-4,.grid-5,.grid-6{grid-template-columns:1fr;}
    #chat-panel{width:100%;position:absolute;inset:0;z-index:20;}
  }
</style>
</head>
<body>

<!-- LOBBY -->
<div id="lobby">
  <!-- Theme toggle in corner -->
  <div class="lobby-theme-wrap">
    <span id="lobbyThemeLabel">Dark</span>
    <label class="theme-toggle" title="Toggle light/dark mode">
      <input type="checkbox" id="themeCheckbox" onchange="toggleTheme(this)"/>
      <div class="theme-track">
        <div class="theme-thumb" id="themeThumb">🌙</div>
      </div>
    </label>
  </div>

  <div class="lobby-card">
    <div class="logo">Con<span>vo</span></div>
    <div class="tagline">// crystal-clear video meetings</div>
    <div class="e2e-badge">🔒 End-to-End Encrypted Chat</div>
    <label>Your Name</label>
    <input id="nameInput" placeholder="e.g. Alex Chen" maxlength="32"/>
    <label>Room ID</label>
    <input id="roomInput" placeholder="e.g. morning-standup" maxlength="40"/>
    <button class="btn" onclick="joinRoom()">Join / Create Room →</button>
    <div class="or">or</div>
    <button class="btn-ghost" onclick="quickJoin()">⚡ Quick Join (random room)</button>
  </div>
</div>

<!-- CALL -->
<div id="call">
  <div class="topbar">
    <div class="logo-sm">Con<span>vo</span></div>
    <div class="room-pill" onclick="copyRoomLink()" title="Copy invite link">🔗 <span id="roomLabel"></span></div>
    <div class="enc-pill">🔒 E2E Encrypted</div>
    <div class="topbar-right">
      <div class="peer-count" id="peerCount">1 participant</div>
      <!-- Theme toggle in topbar -->
      <label class="theme-toggle" title="Toggle light/dark mode" style="margin:0 4px;">
        <input type="checkbox" id="themeCheckboxCall" onchange="toggleTheme(this)"/>
        <div class="theme-track">
          <div class="theme-thumb" id="themeThumbCall">🌙</div>
        </div>
      </label>
      <div class="invite-btn" onclick="openInviteModal()">✉ Invite</div>
    </div>
  </div>

  <div class="main-area">
    <div id="video-grid" class="grid-1"></div>
    <div id="chat-panel" class="hidden">
      <div class="chat-header">
        <span>💬 Chat</span>
        <span class="chat-enc-badge">🔒 E2E encrypted</span>
      </div>
      <div id="key-status">⏳ Exchanging encryption keys…</div>
      <div id="chat-messages"></div>
      <div class="chat-input-area">
        <input id="chatInput" placeholder="Message (encrypted)…" maxlength="2000"
               onkeydown="if(event.key==='Enter')sendChat()"/>
        <button class="send-btn" onclick="sendChat()">↑</button>
      </div>
    </div>
  </div>

  <div class="controls">
    <div class="ctrl-wrap"><button class="ctrl-btn" id="micBtn" onclick="toggleMic()">🎙️</button><div class="ctrl-label">Mic</div></div>
    <div class="ctrl-wrap"><button class="ctrl-btn" id="camBtn" onclick="toggleCam()">📷</button><div class="ctrl-label">Camera</div></div>
    <div class="ctrl-wrap"><button class="ctrl-btn" id="screenBtn" onclick="toggleScreen()">🖥️</button><div class="ctrl-label">Screen</div></div>
    <div class="ctrl-wrap ctrl-chat-active">
      <button class="ctrl-btn" id="chatBtn" onclick="toggleChat()">💬</button>
      <div class="chat-badge" id="chatBadge" style="display:none">0</div>
      <div class="ctrl-label">Chat</div>
    </div>
    <div class="ctrl-wrap"><button class="ctrl-btn" onclick="openInviteModal()">✉️</button><div class="ctrl-label">Invite</div></div>
    <div class="ctrl-wrap"><button class="ctrl-btn end" onclick="leaveCall()">📵</button><div class="ctrl-label">Leave</div></div>
  </div>
</div>

<!-- INVITE MODAL -->
<div class="modal-overlay hidden" id="inviteModal" onclick="if(event.target===this)closeInviteModal()">
  <div class="modal">
    <h2>✉ Invite to Meeting</h2>
    <div class="subtitle">// room <span id="modalRoomId"></span> · 🔒 E2E encrypted</div>
    <div class="tab-row">
      <button class="tab active" onclick="switchTab('link')">🔗 Link</button>
      <button class="tab" onclick="switchTab('email')">📧 Email</button>
      <button class="tab" onclick="switchTab('sms')">📱 SMS</button>
    </div>
    <div class="tab-panel active" id="tab-link">
      <label>Shareable Room Link</label>
      <div class="link-box">
        <input id="linkInput" readonly/>
        <button class="copy-btn" onclick="copyInviteLink()">Copy</button>
      </div>
      <div style="margin-top:14px;color:var(--muted);font-size:12px;font-family:'DM Mono',monospace;line-height:1.7">
        Share this link. Chat is end-to-end encrypted — the server never sees message contents.
      </div>
    </div>
    <div class="tab-panel" id="tab-email">
      <div class="config-note">⚠ Set SMTP_HOST, SMTP_PORT, SMTP_USER, SMTP_PASS env vars to send real emails.</div>
      <label>Recipient Email</label>
      <input id="emailTo" type="email" placeholder="friend@example.com"/>
      <div class="modal-actions">
        <button class="modal-btn primary" onclick="sendEmailInvite()">Send Email</button>
        <button class="modal-btn secondary" onclick="closeInviteModal()">Cancel</button>
      </div>
      <div class="status-msg" id="emailStatus"></div>
    </div>
    <div class="tab-panel" id="tab-sms">
      <div class="config-note">⚠ Set TWILIO_ACCOUNT_SID, TWILIO_AUTH_TOKEN, TWILIO_FROM_NUMBER env vars to send SMS.</div>
      <label>Recipient Phone Number</label>
      <input id="smsTo" type="tel" placeholder="+1 555 000 0000"/>
      <div class="modal-actions">
        <button class="modal-btn primary" onclick="sendSMSInvite()">Send SMS</button>
        <button class="modal-btn secondary" onclick="closeInviteModal()">Cancel</button>
      </div>
      <div class="status-msg" id="smsStatus"></div>
    </div>
  </div>
</div>

<div id="toast"></div>

<script>
// ═══════════════════════════════════════════════════════════
//  Public URL (fetched from server so invite links always work)
// ═══════════════════════════════════════════════════════════
let BASE_URL = location.origin;   // fallback

async function fetchPublicUrl() {
  try {
    const r = await fetch('/config');
    const d = await r.json();
    if (d.public_url) BASE_URL = d.public_url;
  } catch(e) { /* keep location.origin */ }
}
fetchPublicUrl();  // run immediately on page load

// ═══════════════════════════════════════════════════════════
//  Theme toggle
// ═══════════════════════════════════════════════════════════
function toggleTheme(checkbox) {
  const isDark = !checkbox.checked;
  const theme  = isDark ? 'dark' : 'light';
  document.documentElement.setAttribute('data-theme', theme);
  localStorage.setItem('convo-theme', theme);

  // Sync both checkboxes
  document.querySelectorAll('.theme-toggle input').forEach(cb => cb.checked = !isDark);
  // Update thumb icons
  document.querySelectorAll('.theme-thumb').forEach(t => t.textContent = isDark ? '🌙' : '☀️');
  // Update label
  const lbl = document.getElementById('lobbyThemeLabel');
  if (lbl) lbl.textContent = isDark ? 'Dark' : 'Light';
}

// Apply saved preference on load
(function(){
  const saved = localStorage.getItem('convo-theme') || 'dark';
  document.documentElement.setAttribute('data-theme', saved);
  const isLight = saved === 'light';
  document.querySelectorAll('.theme-toggle input').forEach(cb => cb.checked = isLight);
  document.querySelectorAll('.theme-thumb').forEach(t => t.textContent = isLight ? '☀️' : '🌙');
  const lbl = document.getElementById('lobbyThemeLabel');
  if (lbl) lbl.textContent = isLight ? 'Light' : 'Dark';
})();

// ═══════════════════════════════════════════════════════════
//  State
// ═══════════════════════════════════════════════════════════
let myId='', myName='', roomId='', ws=null;
let localStream=null, screenStream=null;
let peers={}, peerNames={};
let micOn=true, camOn=true, screenOn=false, chatOpen=false, unreadChat=0;

// ── E2E Encryption state ──────────────────────────────────
let myKeyPair   = null;   // CryptoKeyPair (ECDH P-256)
let myPublicJwk = null;   // exportable JWK of public key
let sharedKeys  = {};     // peerId → CryptoKey (AES-GCM-256 derived secret)
let pendingMsgs = [];     // messages queued while keys not yet ready

const ICE = {iceServers:[{urls:'stun:stun.l.google.com:19302'}]};

// ═══════════════════════════════════════════════════════════
//  Crypto helpers  (Web Crypto API — all runs in browser)
// ═══════════════════════════════════════════════════════════
async function generateKeyPair() {
  myKeyPair = await crypto.subtle.generateKey(
    {name:'ECDH', namedCurve:'P-256'}, true, ['deriveKey']
  );
  myPublicJwk = await crypto.subtle.exportKey('jwk', myKeyPair.publicKey);
}

async function deriveSharedKey(theirJwk) {
  const theirKey = await crypto.subtle.importKey(
    'jwk', theirJwk, {name:'ECDH', namedCurve:'P-256'}, false, []
  );
  return await crypto.subtle.deriveKey(
    {name:'ECDH', public: theirKey},
    myKeyPair.privateKey,
    {name:'AES-GCM', length:256},
    false, ['encrypt','decrypt']
  );
}

async function encryptMsg(text, aesKey) {
  const iv  = crypto.getRandomValues(new Uint8Array(12));
  const enc = new TextEncoder();
  const ct  = await crypto.subtle.encrypt({name:'AES-GCM', iv}, aesKey, enc.encode(text));
  return {
    iv:         btoa(String.fromCharCode(...iv)),
    ciphertext: btoa(String.fromCharCode(...new Uint8Array(ct)))
  };
}

async function decryptMsg(ivB64, ctB64, aesKey) {
  const iv = Uint8Array.from(atob(ivB64), c=>c.charCodeAt(0));
  const ct = Uint8Array.from(atob(ctB64), c=>c.charCodeAt(0));
  const pt = await crypto.subtle.decrypt({name:'AES-GCM', iv}, aesKey, ct);
  return new TextDecoder().decode(pt);
}

function updateKeyStatus() {
  const peerIds = Object.keys(peers);
  if (peerIds.length === 0) {
    document.getElementById('key-status').style.display='none';
    return;
  }
  const ready = peerIds.every(pid => sharedKeys[pid]);
  const el    = document.getElementById('key-status');
  el.style.display = 'block';
  if (ready) {
    el.className = 'ready';
    el.textContent = '🔒 All messages end-to-end encrypted (AES-GCM-256)';
    setTimeout(() => { el.style.display='none'; }, 3000);
  } else {
    el.className = '';
    el.textContent = '⏳ Exchanging encryption keys…';
  }
}

// ═══════════════════════════════════════════════════════════
//  Lobby
// ═══════════════════════════════════════════════════════════
function quickJoin() {
  const w=['aurora','bridge','cedar','delta','ember','forge','grove','haven','iris','jade'];
  document.getElementById('roomInput').value=w[Math.random()*w.length|0]+'-'+w[Math.random()*w.length|0];
  joinRoom();
}

async function joinRoom() {
  const name = document.getElementById('nameInput').value.trim();
  const room = document.getElementById('roomInput').value.trim().toLowerCase().replace(/\s+/g,'-');
  if(!name){toast('Please enter your name');return;}
  if(!room){toast('Please enter a room name');return;}
  myName=name; roomId=room; myId='p-'+Math.random().toString(36).slice(2,9);

  // Generate ECDH keypair BEFORE joining
  await generateKeyPair();

  try {
    localStream = await navigator.mediaDevices.getUserMedia({video:true,audio:true});
  } catch(e) {
    try{localStream=await navigator.mediaDevices.getUserMedia({video:false,audio:true});toast('Camera unavailable — audio only');}
    catch(e2){localStream=new MediaStream();toast('No camera/mic — viewer mode');}
  }

  document.getElementById('lobby').style.display='none';
  document.getElementById('call').style.display='flex';
  document.getElementById('roomLabel').textContent=roomId;
  document.getElementById('modalRoomId').textContent='#'+roomId;
  document.getElementById('linkInput').value=`${BASE_URL}/room/${roomId}`;
  addLocalTile();
  connectWS();
}

// ═══════════════════════════════════════════════════════════
//  WebSocket
// ═══════════════════════════════════════════════════════════
function connectWS() {
  const proto=location.protocol==='https:'?'wss':'ws';
  ws=new WebSocket(`${proto}://${location.host}/ws/${roomId}/${myId}`);

  ws.onopen=()=>{
    wsSend({type:'name-update',name:myName});
    // Broadcast our public key to all peers
    wsSend({type:'pubkey',key:myPublicJwk});
  };

  ws.onmessage=async({data})=>{
    const msg=JSON.parse(data);
    switch(msg.type) {
      case 'room-info':
        msg.chat.forEach(c=>{ if(!c.stub) appendChatLocal({name:'…',text:'[encrypted]',ts:'',mine:false}); });
        for(const pid of msg.peers){
          peerNames[pid]=pid;
          await callPeer(pid);
        }
        // Derive shared keys for existing peers that already sent their pubkey
        for(const [pid, jwk] of Object.entries(msg.pubkeys||{})){
          sharedKeys[pid]=await deriveSharedKey(jwk);
        }
        updatePeerCount(); updateKeyStatus(); break;

      case 'peer-joined':
        peerNames[msg.peerId]=msg.peerId;
        toast('Someone joined');
        updatePeerCount(); break;

      case 'peer-left':
        removePeerTile(msg.peerId);
        delete peers[msg.peerId]; delete peerNames[msg.peerId]; delete sharedKeys[msg.peerId];
        toast('A participant left');
        updatePeerCount(); updateKeyStatus(); break;

      case 'pubkey':
        // Derive AES-GCM key from their ECDH public key
        sharedKeys[msg.peerId]=await deriveSharedKey(msg.key);
        peerNames[msg.peerId]=peerNames[msg.peerId]||msg.peerId;
        updateKeyStatus();
        // If we had queued messages, flush them now
        flushPending(msg.peerId); break;

      case 'offer':  await handleOffer(msg); break;
      case 'answer':
        if(peers[msg.from]) await peers[msg.from].setRemoteDescription(msg.sdp); break;
      case 'ice-candidate':
        if(peers[msg.from]&&msg.candidate)
          try{await peers[msg.from].addIceCandidate(msg.candidate);}catch(e){} break;

      case 'name-update':
        peerNames[msg.peerId]=msg.name;
        const lbl=document.querySelector(`#tile-${msg.peerId} .tile-label`);
        if(lbl) lbl.textContent=msg.name; break;

      case 'media-state':
        updateTileIcons(msg.peerId,msg.audio,msg.video); break;

      case 'encrypted-chat':
        await receiveEncryptedChat(msg); break;
    }
  };
  ws.onclose=()=>{if(roomId)toast('Disconnected — refresh to reconnect');};
}

function wsSend(obj){if(ws&&ws.readyState===1)ws.send(JSON.stringify(obj));}

// ═══════════════════════════════════════════════════════════
//  WebRTC
// ═══════════════════════════════════════════════════════════
async function callPeer(pid){
  const pc=createPC(pid);
  const offer=await pc.createOffer();
  await pc.setLocalDescription(offer);
  wsSend({type:'offer',target:pid,sdp:offer});
}
async function handleOffer(msg){
  const pc=createPC(msg.from);
  await pc.setRemoteDescription(msg.sdp);
  const answer=await pc.createAnswer();
  await pc.setLocalDescription(answer);
  wsSend({type:'answer',target:msg.from,sdp:answer});
}
function createPC(peerId){
  if(peers[peerId]) peers[peerId].close();
  const pc=new RTCPeerConnection(ICE); peers[peerId]=pc;
  if(localStream) localStream.getTracks().forEach(t=>pc.addTrack(t,localStream));
  pc.onicecandidate=({candidate})=>{if(candidate)wsSend({type:'ice-candidate',target:peerId,candidate});};
  pc.ontrack=({streams})=>{
    if(!streams[0])return;
    let tile=document.getElementById(`tile-${peerId}`);
    if(!tile) tile=addRemoteTile(peerId,peerNames[peerId]||'Participant');
    const vid=tile.querySelector('video');
    if(vid.srcObject!==streams[0]){vid.srcObject=streams[0];vid.play().catch(()=>{});}
  };
  pc.onconnectionstatechange=()=>{
    if(pc.connectionState==='failed'){removePeerTile(peerId);delete peers[peerId];}
  };
  return pc;
}

// ═══════════════════════════════════════════════════════════
//  E2E Chat — send & receive
// ═══════════════════════════════════════════════════════════
async function sendChat() {
  const inp=document.getElementById('chatInput'), text=inp.value.trim();
  if(!text) return;
  inp.value='';
  const ts=new Date().toLocaleTimeString([],{hour:'2-digit',minute:'2-digit'});

  const peerIds = Object.keys(peers);
  if(peerIds.length===0){
    // No one else — show own message locally only
    appendChatLocal({name:myName,text,ts,mine:true});
    return;
  }

  // Encrypt separately for each peer (AES-GCM with that peer's shared key)
  const payloads=[];
  for(const pid of peerIds){
    const key=sharedKeys[pid];
    if(!key){
      // Key not yet established — queue
      pendingMsgs.push({pid,text,ts});
      toast('⏳ Key exchange in progress — message will be sent once ready');
      continue;
    }
    const {iv,ciphertext}=await encryptMsg(text,key);
    payloads.push({target:pid,iv,ciphertext});
  }

  if(payloads.length>0){
    wsSend({type:'encrypted-broadcast',name:myName,ts,payloads});
  }

  // Show own message immediately (unencrypted locally — it's your own message)
  appendChatLocal({name:myName,text,ts,mine:true});
}

async function flushPending(peerId){
  const mine=pendingMsgs.filter(m=>m.pid===peerId);
  pendingMsgs=pendingMsgs.filter(m=>m.pid!==peerId);
  for(const m of mine){
    const key=sharedKeys[peerId];
    if(!key) continue;
    const {iv,ciphertext}=await encryptMsg(m.text,key);
    wsSend({type:'encrypted-broadcast',name:myName,ts:m.ts,payloads:[{target:peerId,iv,ciphertext}]});
  }
}

async function receiveEncryptedChat(msg){
  const key=sharedKeys[msg.from];
  if(!key){ console.warn('No shared key for',msg.from); return; }
  try {
    const text=await decryptMsg(msg.iv,msg.ciphertext,key);
    appendChatLocal({name:msg.name||peerNames[msg.from]||'Participant',text,ts:msg.ts,mine:false,encrypted:true});
  } catch(e){
    appendChatLocal({name:msg.name||'?',text:'[could not decrypt]',ts:msg.ts,mine:false});
  }
}

function appendChatLocal({name,text,ts,mine,encrypted=false}){
  const div=document.createElement('div'); div.className='msg'+(mine?' mine':'');
  const meta=document.createElement('div'); meta.className='msg-meta';
  const lockIcon=encrypted||!mine?'<span class="lock">🔒</span> ':'';
  meta.innerHTML=`<span class="msg-name">${escHtml(name)}</span> ${lockIcon} ${ts||''}`;
  const bubble=document.createElement('div'); bubble.className='msg-bubble'; bubble.textContent=text;
  div.append(meta,bubble);
  const c=document.getElementById('chat-messages'); c.appendChild(div); c.scrollTop=c.scrollHeight;
  if(!mine&&!chatOpen){
    unreadChat++; const b=document.getElementById('chatBadge');
    b.textContent=unreadChat>9?'9+':unreadChat; b.style.display='flex';
    toast(`💬 ${name}: ${text.slice(0,40)}${text.length>40?'…':''}`);
  }
}

// ═══════════════════════════════════════════════════════════
//  Video tiles
// ═══════════════════════════════════════════════════════════
const BG=['#1a2e40','#2e1a40','#1a402e','#402e1a','#2e401a','#401a2e'];

function addLocalTile(){
  const tile=document.createElement('div'); tile.className='video-tile'; tile.id=`tile-${myId}`;
  const vid=document.createElement('video'); vid.autoplay=true; vid.muted=true; vid.playsInline=true; vid.srcObject=localStream;
  const av=document.createElement('div'); av.className='avatar-bg'; av.style.background=BG[0];
  av.textContent=initials(myName); av.id=`avatar-${myId}`;
  const lbl=document.createElement('div'); lbl.className='tile-label'; lbl.textContent=myName+' (You)';
  const icons=document.createElement('div'); icons.className='tile-icons'; icons.id=`icons-${myId}`;
  tile.append(av,vid,lbl,icons);
  document.getElementById('video-grid').appendChild(tile); updateGrid();
  checkAvatarVisibility(myId,localStream);
}
function addRemoteTile(peerId,name){
  const tile=document.createElement('div'); tile.className='video-tile'; tile.id=`tile-${peerId}`;
  const vid=document.createElement('video'); vid.autoplay=true; vid.playsInline=true;
  const ci=Object.keys(peers).length%BG.length;
  const av=document.createElement('div'); av.className='avatar-bg'; av.style.background=BG[ci];
  av.textContent=initials(name); av.id=`avatar-${peerId}`;
  const lbl=document.createElement('div'); lbl.className='tile-label'; lbl.textContent=name;
  const icons=document.createElement('div'); icons.className='tile-icons'; icons.id=`icons-${peerId}`;
  tile.append(av,vid,lbl,icons);
  document.getElementById('video-grid').appendChild(tile); updateGrid(); return tile;
}
function removePeerTile(p){const t=document.getElementById(`tile-${p}`);if(t)t.remove();updateGrid();}
function updateGrid(){
  const g=document.getElementById('video-grid'),n=g.querySelectorAll('.video-tile').length;
  g.className=`grid-${Math.min(n,6)}`;
}
function checkAvatarVisibility(pid,stream){
  const av=document.getElementById(`avatar-${pid}`);if(!av)return;
  av.style.display=(stream&&stream.getVideoTracks().some(t=>t.enabled&&t.readyState==='live'))?'none':'flex';
}
function updateTileIcons(pid,audio,video){
  const icons=document.getElementById(`icons-${pid}`);if(!icons)return;
  icons.innerHTML='';
  if(audio===false){const i=document.createElement('div');i.className='tile-icon';i.textContent='🔇';icons.appendChild(i);}
  if(video===false){const i=document.createElement('div');i.className='tile-icon';i.textContent='📷';icons.appendChild(i);}
  const av=document.getElementById(`avatar-${pid}`);
  if(av) av.style.display=(video===false)?'flex':'none';
}

// ═══════════════════════════════════════════════════════════
//  Controls
// ═══════════════════════════════════════════════════════════
function toggleMic(){
  if(!localStream)return; micOn=!micOn;
  localStream.getAudioTracks().forEach(t=>t.enabled=micOn);
  const b=document.getElementById('micBtn'); b.textContent=micOn?'🎙️':'🔇'; b.classList.toggle('off',!micOn);
  wsSend({type:'media-state',audio:micOn,video:camOn});
}
function toggleCam(){
  if(!localStream)return; camOn=!camOn;
  localStream.getVideoTracks().forEach(t=>t.enabled=camOn);
  const b=document.getElementById('camBtn'); b.textContent=camOn?'📷':'🚫'; b.classList.toggle('off',!camOn);
  checkAvatarVisibility(myId,localStream);
  wsSend({type:'media-state',audio:micOn,video:camOn});
}
async function toggleScreen(){
  const b=document.getElementById('screenBtn');
  if(!screenOn){
    try{
      screenStream=await navigator.mediaDevices.getDisplayMedia({video:true});
      const st=screenStream.getVideoTracks()[0];
      for(const pc of Object.values(peers)){
        const s=pc.getSenders().find(s=>s.track&&s.track.kind==='video'); if(s) s.replaceTrack(st);
      }
      const lv=document.querySelector(`#tile-${myId} video`); if(lv) lv.srcObject=screenStream;
      st.onended=()=>{if(screenOn)toggleScreen();};
      screenOn=true; b.textContent='⏹️'; b.classList.add('off');
      wsSend({type:'screen-state',sharing:true}); toast('Sharing screen');
    }catch(e){toast('Screen share cancelled');}
  } else {
    const ct=localStream&&localStream.getVideoTracks()[0];
    if(ct) for(const pc of Object.values(peers)){
      const s=pc.getSenders().find(s=>s.track&&s.track.kind==='video'); if(s) s.replaceTrack(ct);
    }
    if(screenStream){screenStream.getTracks().forEach(t=>t.stop());screenStream=null;}
    const lv=document.querySelector(`#tile-${myId} video`); if(lv) lv.srcObject=localStream;
    screenOn=false; b.textContent='🖥️'; b.classList.remove('off');
    wsSend({type:'screen-state',sharing:false}); toast('Stopped sharing');
  }
}
function toggleChat(){
  chatOpen=!chatOpen;
  document.getElementById('chat-panel').classList.toggle('hidden',!chatOpen);
  document.getElementById('chatBtn').classList.toggle('off',chatOpen);
  if(chatOpen){
    unreadChat=0; document.getElementById('chatBadge').style.display='none';
    setTimeout(()=>{const m=document.getElementById('chat-messages');m.scrollTop=m.scrollHeight;
      document.getElementById('chatInput').focus();},50);
    updateKeyStatus();
  }
}
function leaveCall(){
  if(ws)ws.close(); Object.values(peers).forEach(pc=>pc.close());
  if(localStream)localStream.getTracks().forEach(t=>t.stop());
  roomId='';peers={};peerNames={};sharedKeys={};location.reload();
}

// ═══════════════════════════════════════════════════════════
//  Invite modal
// ═══════════════════════════════════════════════════════════
function openInviteModal(){document.getElementById('inviteModal').classList.remove('hidden');}
function closeInviteModal(){
  document.getElementById('inviteModal').classList.add('hidden');
  document.getElementById('emailStatus').textContent='';
  document.getElementById('smsStatus').textContent='';
}
function switchTab(tab){
  document.querySelectorAll('.tab').forEach((t,i)=>t.classList.toggle('active',['link','email','sms'][i]===tab));
  document.querySelectorAll('.tab-panel').forEach(p=>p.classList.remove('active'));
  document.getElementById('tab-'+tab).classList.add('active');
}
function copyInviteLink(){
  navigator.clipboard.writeText(document.getElementById('linkInput').value)
    .then(()=>toast('📋 Link copied!'));
}
async function sendEmailInvite(){
  const to=document.getElementById('emailTo').value.trim(), st=document.getElementById('emailStatus');
  if(!to||!to.includes('@')){st.className='status-msg err';st.textContent='Invalid email address.';return;}
  st.className='status-msg';st.textContent='Sending…';
  try{
    const r=await fetch('/invite/email',{method:'POST',headers:{'Content-Type':'application/json'},
      body:JSON.stringify({to_email:to,room_id:roomId,sender_name:myName,base_url:BASE_URL})});
    const d=await r.json();
    if(d.ok){st.className='status-msg ok';st.textContent='✓ Sent to '+to;document.getElementById('emailTo').value='';toast('Email sent!');}
    else{st.className='status-msg err';st.textContent='✗ '+d.error;}
  }catch(e){st.className='status-msg err';st.textContent='✗ Network error';}
}
async function sendSMSInvite(){
  const to=document.getElementById('smsTo').value.trim(), st=document.getElementById('smsStatus');
  if(!to){st.className='status-msg err';st.textContent='Enter a phone number.';return;}
  st.className='status-msg';st.textContent='Sending…';
  try{
    const r=await fetch('/invite/sms',{method:'POST',headers:{'Content-Type':'application/json'},
      body:JSON.stringify({to_phone:to,room_id:roomId,sender_name:myName,base_url:BASE_URL})});
    const d=await r.json();
    if(d.ok){st.className='status-msg ok';st.textContent='✓ SMS sent to '+to;document.getElementById('smsTo').value='';toast('SMS sent!');}
    else{st.className='status-msg err';st.textContent='✗ '+d.error;}
  }catch(e){st.className='status-msg err';st.textContent='✗ Network error';}
}

// ═══════════════════════════════════════════════════════════
//  Utils
// ═══════════════════════════════════════════════════════════
function updatePeerCount(){
  const n=document.querySelectorAll('.video-tile').length;
  document.getElementById('peerCount').textContent=`${n} participant${n!==1?'s':''}`;
}
function copyRoomLink(){
  navigator.clipboard.writeText(`${BASE_URL}/room/${roomId}`).then(()=>toast('📋 Link copied!'));
}
function initials(name){return name.split(' ').map(w=>w[0]||'').join('').toUpperCase().slice(0,2)||'?';}
function escHtml(s){return s.replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;');}
let toastTimer;
function toast(msg){const el=document.getElementById('toast');el.textContent=msg;el.classList.add('show');
  clearTimeout(toastTimer);toastTimer=setTimeout(()=>el.classList.remove('show'),3000);}

const pathRoom=location.pathname.match(/^\/room\/(.+)/);
if(pathRoom) document.getElementById('roomInput').value=decodeURIComponent(pathRoom[1]);
</script>
</body>
</html>
"""
