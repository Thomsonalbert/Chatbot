"""
ChatLauncher.py — Web UI launcher for ChatClient / ChatServer
Usage:  python ChatLauncher.py
Opens browser at http://localhost:5000
"""

import os, sys, json, uuid, time, socket, struct, threading, subprocess, webbrowser, datetime, re, random
from flask import Flask, request, jsonify, Response

# ── Constants ─────────────────────────────────────────────────────────────────
LAUNCHER_PORT = 5000
active_port    = 5000  # updated at runtime when --port is used
MAX_MSG_SIZE  = 65536

app = Flask(__name__)
app.config['PROPAGATE_EXCEPTIONS'] = False

# Handle reverse-proxy headers (needed for tunnel to work correctly)
try:
    from werkzeug.middleware.proxy_fix import ProxyFix
    app.wsgi_app = ProxyFix(app.wsgi_app, x_for=1, x_proto=1, x_host=1, x_prefix=1)
except ImportError:
    pass

# ── Shared state ──────────────────────────────────────────────────────────────
state = {
    "connected": False, "nickname": "", "room": "lobby",
    "server_host": "", "server_port": 0,
    "messages": [], "rooms": [], "online_users": [],
    "invites_sent": [], "video_active": False, "video_session": "",
    "error": "", "sock": None, "running": [False],
    "server_proc": None, "client_id": "",
    "tunnel_proc": None, "tunnel_url": "", "tunnel_status": "",
}
state_lock = threading.Lock()

guest_sessions = {}
guest_lock = threading.Lock()

# ── Framing helpers ───────────────────────────────────────────────────────────
def send_framed(sock, obj):
    try:
        body = json.dumps(obj).encode()
        sock.sendall(struct.pack("!I", len(body)) + body)
        return True
    except:
        return False

def recv_framed(sock):
    try:
        header = b""
        while len(header) < 4:
            c = sock.recv(4 - len(header))
            if not c: return None
            header += c
        length = struct.unpack("!I", header)[0]
        if length == 0 or length > MAX_MSG_SIZE: return None
        body = b""
        while len(body) < length:
            c = sock.recv(length - len(body))
            if not c: return None
            body += c
        return json.loads(body.decode())
    except:
        return None

def now_str():
    return datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")

# ── Host receive / ping loops ─────────────────────────────────────────────────
def receive_loop():
    with state_lock:
        sock = state["sock"]
    while state["running"][0]:
        msg = recv_framed(sock)
        if msg is None:
            with state_lock:
                state["connected"]  = False
                state["running"][0] = False
            print("[Recv] Disconnected from server.", flush=True)
            break
        mtype = msg.get("type", "")
        ts    = msg.get("timestamp", now_str())
        if   mtype == "deliver":   print(f"[Recv] [{msg.get('room','?')}] {msg.get('from','?')}: {msg.get('text','').lstrip('> ')}", flush=True)
        elif mtype == "pm":        print(f"[Recv] [DM from {msg.get('from','?')}] {msg.get('text','').lstrip('> ')}", flush=True)
        elif mtype == "system":    print(f"[Recv] * {msg.get('message','')}", flush=True)
        elif mtype == "error":     print(f"[Recv] ERROR: {msg.get('message','')}", flush=True)
        entry = None
        if mtype == "deliver":
            entry = {"type":"chat","from":msg.get("from","?"),"text":msg.get("text","").lstrip("> "),"room":msg.get("room","lobby"),"timestamp":ts,"history":msg.get("history",False)}
        elif mtype == "pm":
            entry = {"type":"pm","from":msg.get("from","?"),"text":msg.get("text","").lstrip("> "),"timestamp":ts}
        elif mtype in ("system","error"):
            entry = {"type":"system","text":msg.get("message",msg.get("text","")),"timestamp":ts}
        elif mtype == "video_invite":
            entry = {"type":"video_invite","from":msg.get("from","?"),"session_id":msg.get("session_id",""),"timestamp":ts}
        elif mtype in ("roomlist","userlist"):
            with state_lock:
                if mtype == "roomlist": state["rooms"] = msg.get("rooms",[])
                else: state["online_users"] = msg.get("users",[])
        elif mtype == "join_ack":
            with state_lock: state["room"] = msg.get("room", state["room"])
        if entry:
            with state_lock: state["messages"].append(entry)

def ping_loop():
    while state["running"][0]:
        time.sleep(10)
        if not state["running"][0]: break
        with state_lock:
            sock = state["sock"]; nick = state["nickname"]; cid = state.get("client_id","")
        ok = send_framed(sock, {"type":"ping","nickname":nick,"clientID":cid,"timestamp":now_str()})
        if ok:
            print("[Ping] Sent keepalive", flush=True)
        else:
            print("[Ping] Failed — connection lost", flush=True)
            with state_lock:
                state["connected"] = False; state["running"][0] = False
            break

# ── Host connect / disconnect / send ──────────────────────────────────────────
def do_connect(host, port, nickname, client_id):
    print(f"[Connect] Connecting to {host}:{port} as '{nickname}'…", flush=True)
    try:
        ip = socket.gethostbyname(host)
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.settimeout(5); sock.connect((ip, port)); sock.settimeout(None)
    except Exception as e:
        print(f"[Connect] ERROR: {e}", flush=True)
        return False, f"Cannot connect: {e}"
    ok = send_framed(sock, {"type":"register","nickname":nickname,"clientID":client_id,"timestamp":now_str()})
    if not ok:
        sock.close(); return False, "Registration failed."
    print(f"[Connect] ✅ Registered as '{nickname}' on {ip}:{port}", flush=True)
    with state_lock:
        state.update({"sock":sock,"nickname":nickname,"client_id":client_id,
                      "server_host":host,"server_port":port,"connected":True,
                      "running":[True],"messages":[],"room":"lobby","error":""})
    threading.Thread(target=receive_loop, daemon=True).start()
    threading.Thread(target=ping_loop,   daemon=True).start()
    return True, ""

def do_disconnect():
    with state_lock:
        sock=state["sock"]; nick=state["nickname"]; cid=state.get("client_id","")
        state["running"][0]=False; state["connected"]=False
    if sock:
        try: send_framed(sock,{"type":"disconnect","nickname":nick,"clientID":cid,"timestamp":now_str()}); sock.close()
        except: pass
    with state_lock: state["sock"]=None
    print("[Disconnect] Done.", flush=True)

def do_send(text):
    with state_lock:
        if not state["connected"]: return False
        sock=state["sock"]; nick=state["nickname"]; cid=state.get("client_id",""); room=state["room"]
    print(f"[Send] [{room}] {nick}: {text}", flush=True)
    return send_framed(sock,{"type":"text","room":room,"nickname":nick,"clientID":cid,"text":text,"timestamp":now_str()})

# ── Server start ──────────────────────────────────────────────────────────────
def find_free_port():
    tried = set()
    while len(tried) < 100:
        port = random.randint(9000, 9999)
        if port in tried: continue
        tried.add(port)
        try:
            s = socket.socket(); s.bind(("127.0.0.1", port)); s.close(); return port
        except: continue
    return 9000

def start_server(port):
    script = os.path.join(os.path.dirname(os.path.abspath(__file__)), "ChatServer.py")
    if not os.path.exists(script):
        print(f"[Server] ERROR: ChatServer.py not found", flush=True)
        return None, "ChatServer.py not found"
    print(f"[Server] Starting ChatServer.py on port {port}…", flush=True)
    proc = subprocess.Popen([sys.executable, script, str(port)],
                            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    time.sleep(1.2)
    if proc.poll() is not None:
        out = proc.stdout.read()
        print(f"[Server] ERROR: {out}", flush=True)
        return None, f"Server failed: {out}"
    print(f"[Server] ✅ Running on port {port} (PID {proc.pid})", flush=True)
    def _pipe():
        for line in proc.stdout: print(f"[Server] {line.rstrip()}", flush=True)
    threading.Thread(target=_pipe, daemon=True).start()
    with state_lock:
        state["server_proc"] = proc; state["server_port"] = port
    return proc, ""

# ── Guest session bridge ──────────────────────────────────────────────────────
def guest_receive_loop(sid):
    sess = guest_sessions.get(sid)
    if not sess: return
    sock = sess["sock"]
    while sess["running"][0]:
        msg = recv_framed(sock)
        if msg is None:
            sess["running"][0] = False
            print(f"[Guest/{sid[:8]}] Disconnected.", flush=True); break
        mtype = msg.get("type","")
        ts    = msg.get("timestamp", now_str())
        entry = None
        if mtype == "deliver":
            entry = {"type":"chat","from":msg.get("from","?"),"text":msg.get("text","").lstrip("> "),"room":msg.get("room","lobby"),"timestamp":ts}
            print(f"[Guest/{sid[:8]}] [{entry['room']}] {entry['from']}: {entry['text']}", flush=True)
        elif mtype == "pm":
            entry = {"type":"pm","from":msg.get("from","?"),"text":msg.get("text","").lstrip("> "),"timestamp":ts}
        elif mtype in ("system","error"):
            entry = {"type":"system","text":msg.get("message",msg.get("text","")),"timestamp":ts}
        if entry:
            with guest_lock:
                if sid in guest_sessions: guest_sessions[sid]["messages"].append(entry)

def guest_ping_loop(sid):
    sess = guest_sessions.get(sid)
    if not sess: return
    while sess["running"][0]:
        time.sleep(10)
        if not sess["running"][0]: break
        if not send_framed(sess["sock"], {"type":"ping","nickname":sess["nickname"],"clientID":sess["client_id"],"timestamp":now_str()}):
            sess["running"][0] = False; break

def guest_connect(sid, host, port, nickname):
    try:
        ip = socket.gethostbyname(host)
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.settimeout(5); sock.connect((ip, port)); sock.settimeout(None)
    except Exception as e:
        return False, f"Cannot connect: {e}"
    cid = str(uuid.uuid4())
    if not send_framed(sock, {"type":"register","nickname":nickname,"clientID":cid,"timestamp":now_str()}):
        sock.close(); return False, "Registration failed."
    sess = {"sock":sock,"nickname":nickname,"client_id":cid,"room":"lobby","running":[True],"messages":[]}
    with guest_lock: guest_sessions[sid] = sess
    threading.Thread(target=guest_receive_loop, args=(sid,), daemon=True).start()
    threading.Thread(target=guest_ping_loop,    args=(sid,), daemon=True).start()
    print(f"[Guest/{sid[:8]}] '{nickname}' connected to {ip}:{port}", flush=True)
    return True, ""

def guest_send(sid, text):
    with guest_lock: sess = guest_sessions.get(sid)
    if not sess: return False
    return send_framed(sess["sock"], {"type":"text","room":sess["room"],"nickname":sess["nickname"],"clientID":sess["client_id"],"text":text,"timestamp":now_str()})

def guest_poll(sid):
    with guest_lock:
        sess = guest_sessions.get(sid)
        if not sess: return None, []
        msgs = list(sess["messages"]); sess["messages"] = []
        return sess["running"][0], msgs

def guest_disconnect(sid):
    with guest_lock: sess = guest_sessions.pop(sid, None)
    if sess:
        sess["running"][0] = False
        try: send_framed(sess["sock"],{"type":"disconnect","nickname":sess["nickname"],"clientID":sess["client_id"],"timestamp":now_str()}); sess["sock"].close()
        except: pass

# ── SSH Tunnel ────────────────────────────────────────────────────────────────
def _ensure_ssh_key():
    base    = os.path.dirname(os.path.abspath(__file__))
    keyfile = os.path.join(base, "chatroom_tunnel_key")
    if not os.path.exists(keyfile):
        print("[Tunnel] Generating SSH key (one-time)…", flush=True)
        try:
            subprocess.run(["ssh-keygen","-t","ed25519","-N","","-f",keyfile], check=True, capture_output=True)
            print(f"[Tunnel] Key saved: {keyfile}", flush=True)
        except Exception as e:
            print(f"[Tunnel] Key gen failed: {e}", flush=True); return None
    return keyfile

def start_tunnel():
    def _run():
        keyfile = _ensure_ssh_key()
        base = ["ssh","-o","StrictHostKeyChecking=no","-o","UserKnownHostsFile=/dev/null",
                "-o","ServerAliveInterval=15","-o","ServerAliveCountMax=4",
                "-o","ExitOnForwardFailure=yes","-o","BatchMode=yes","-o","LogLevel=ERROR"]
        if keyfile: base += ["-i", keyfile]

        port_to_forward = active_port  # use the actual running port, not the hardcoded default
        services = [
            {"name":"serveo.net",
             "cmd": base + ["-R", f"80:localhost:{port_to_forward}", "serveo.net"],
             "pat": lambda l: re.search(r'Forwarding HTTP traffic from (https?://[\w.-]+)', l)},
            {"name":"localhost.run",
             "cmd": base + ["-R", f"80:localhost:{port_to_forward}", "nokey@localhost.run"],
             "pat": lambda l: re.search(r'https?://[\w.-]+\.lhr\.life', l)},
        ]

        for svc in services:
            name = svc["name"]
            print(f"[Tunnel] Trying {name}…", flush=True)
            with state_lock: state["tunnel_status"]="starting"; state["tunnel_url"]=""
            try:
                proc = subprocess.Popen(svc["cmd"], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
                with state_lock: state["tunnel_proc"] = proc
                addr = [None]
                def make_reader(stream, pat):
                    def _r():
                        for raw in stream:
                            line = raw.strip()
                            if line: print(f"[Tunnel/{name}] {line}", flush=True)
                            if addr[0]: continue
                            m = pat(line)
                            if m:
                                if name == "localhost.run": addr[0] = m.group(0)
                                else: addr[0] = f"http://serveo.net:{m.group(1)}"
                    return _r
                for stream in (proc.stdout, proc.stderr):
                    threading.Thread(target=make_reader(stream, svc["pat"]), daemon=True).start()
                deadline = time.time() + 25
                while time.time() < deadline:
                    if addr[0] or proc.poll() is not None: break
                    time.sleep(0.3)
                if addr[0]:
                    with state_lock: state["tunnel_url"]=addr[0]; state["tunnel_status"]="active"
                    print(f"[Tunnel] ✅ Active: {addr[0]}", flush=True)
                    print(f"[Tunnel] 🔗 Guest link: {addr[0]}/chat", flush=True)
                    proc.wait()
                    with state_lock:
                        if state["tunnel_status"]=="active":
                            state["tunnel_status"]="reconnecting"; state["tunnel_url"]=""
                    print(f"[Tunnel] {name} dropped — reconnecting…", flush=True)
                    time.sleep(3)
                    # retry same service
                    for _attempt in range(5):
                        addr[0] = None
                        proc2 = subprocess.Popen(svc["cmd"], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
                        with state_lock: state["tunnel_proc"] = proc2
                        for stream in (proc2.stdout, proc2.stderr):
                            threading.Thread(target=make_reader(stream, svc["pat"]), daemon=True).start()
                        deadline2 = time.time() + 25
                        while time.time() < deadline2:
                            if addr[0] or proc2.poll() is not None: break
                            time.sleep(0.3)
                        if addr[0]:
                            with state_lock: state["tunnel_url"]=addr[0]; state["tunnel_status"]="active"
                            print(f"[Tunnel] ✅ Reconnected: {addr[0]}", flush=True)
                            proc2.wait()
                            with state_lock:
                                if state["tunnel_status"]=="active":
                                    state["tunnel_status"]="reconnecting"; state["tunnel_url"]=""
                            print(f"[Tunnel] {name} dropped again — retrying…", flush=True)
                            time.sleep(3)
                        else:
                            try: proc2.terminate()
                            except: pass
                            break
                    break
                else:
                    print(f"[Tunnel] {name} failed, trying next…", flush=True)
                    try: proc.terminate()
                    except: pass
            except FileNotFoundError:
                print("[Tunnel] ERROR: ssh not found. Install OpenSSH.", flush=True)
                with state_lock: state["tunnel_status"]="error"
                return
            except Exception as e:
                print(f"[Tunnel] ERROR: {e}", flush=True)
            with state_lock:
                if state["tunnel_url"]: break
        with state_lock:
            if not state["tunnel_url"]: state["tunnel_status"]="error"; print("[Tunnel] ❌ All services failed.", flush=True)

    threading.Thread(target=_run, daemon=True).start()

def stop_tunnel():
    with state_lock:
        proc=state.get("tunnel_proc"); state["tunnel_proc"]=None; state["tunnel_url"]=""; state["tunnel_status"]=""
    if proc:
        try: proc.terminate()
        except: pass

@app.route("/api/tunnel_restart", methods=["POST"])
def api_tunnel_restart():
    stop_tunnel()
    time.sleep(1)
    start_tunnel()
    return jsonify({"ok": True})

def get_local_ip():
    try:
        tmp = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        tmp.connect(("8.8.8.8", 80)); ip = tmp.getsockname()[0]; tmp.close(); return ip
    except: return "127.0.0.1"


# ── Flask routes ──────────────────────────────────────────────────────────────

GUEST_HTML = '<!DOCTYPE html>\n<html lang="en">\n<head>\n<meta charset="UTF-8">\n<meta name="viewport" content="width=device-width, initial-scale=1.0">\n<title>ChatRoom</title>\n<style>\n  * { box-sizing: border-box; margin: 0; padding: 0; }\n  body { font-family: system-ui, sans-serif; background: #0f1117; color: #e2e8f0; height: 100dvh; display: flex; flex-direction: column; }\n  #join-screen { display: flex; align-items: center; justify-content: center; flex: 1; padding: 24px; }\n  .join-card { background: #1e2130; border: 1px solid #2d3450; border-radius: 16px; padding: 36px; width: 100%; max-width: 380px; }\n  .join-card h1 { font-size: 1.5rem; font-weight: 700; margin-bottom: 6px; color: #a78bfa; }\n  .join-card p { color: #8892a4; font-size: 0.875rem; margin-bottom: 24px; }\n  label { display: block; font-size: 0.8rem; font-weight: 600; color: #8892a4; margin-bottom: 6px; text-transform: uppercase; letter-spacing: .05em; }\n  input { width: 100%; background: #131620; border: 1px solid #2d3450; border-radius: 8px; padding: 10px 14px; color: #e2e8f0; font-size: 1rem; outline: none; margin-bottom: 16px; }\n  input:focus { border-color: #7c3aed; }\n  .btn { width: 100%; background: #7c3aed; color: #fff; border: none; border-radius: 8px; padding: 12px; font-size: 1rem; font-weight: 600; cursor: pointer; }\n  .btn:hover { background: #6d28d9; }\n  .err { color: #f87171; font-size: 0.85rem; margin-top: -8px; margin-bottom: 12px; min-height: 20px; }\n  /* Chat */\n  #chat-screen { display: none; flex-direction: column; flex: 1; overflow: hidden; }\n  #chat-header { background: #1e2130; border-bottom: 1px solid #2d3450; padding: 12px 18px; display: flex; align-items: center; gap: 10px; }\n  #chat-header h2 { font-size: 1rem; font-weight: 700; flex: 1; }\n  #chat-header .badge { background: #7c3aed22; color: #a78bfa; border-radius: 20px; padding: 3px 10px; font-size: 0.75rem; }\n  #messages { flex: 1; overflow-y: auto; padding: 16px; display: flex; flex-direction: column; gap: 4px; }\n  .msg { max-width: 80%; padding: 8px 12px; border-radius: 12px; font-size: 0.9rem; line-height: 1.4; }\n  .msg.mine { align-self: flex-end; background: #7c3aed; color: #fff; border-bottom-right-radius: 4px; }\n  .msg.theirs { align-self: flex-start; background: #1e2130; border: 1px solid #2d3450; border-bottom-left-radius: 4px; }\n  .msg.system { align-self: center; background: none; color: #8892a4; font-size: 0.8rem; font-style: italic; }\n  .msg-sender { font-size: 0.72rem; font-weight: 700; margin-bottom: 2px; opacity: .7; }\n  #input-row { display: flex; gap: 8px; padding: 12px 16px; border-top: 1px solid #2d3450; background: #1e2130; }\n  #msg-input { flex: 1; background: #131620; border: 1px solid #2d3450; border-radius: 24px; padding: 10px 16px; color: #e2e8f0; font-size: 0.95rem; outline: none; }\n  #msg-input:focus { border-color: #7c3aed; }\n  #send-btn { background: #7c3aed; border: none; border-radius: 50%; width: 42px; height: 42px; color: #fff; font-size: 1.1rem; cursor: pointer; flex-shrink: 0; }\n  #send-btn:hover { background: #6d28d9; }\n  .connecting { text-align: center; color: #8892a4; margin-top: 12px; font-size: 0.85rem; }\n</style>\n</head>\n<body>\n\n<div id="join-screen">\n  <div class="join-card">\n    <h1>💬 ChatRoom</h1>\n    <p>You\'ve been invited to a chat. Enter a nickname to join.</p>\n    <label>Nickname</label>\n    <input id="nick-input" type="text" placeholder="e.g. Alex" maxlength="20" autofocus>\n    <div class="err" id="err-msg"></div>\n    <button class="btn" onclick="joinChat()">Join Chat →</button>\n    <div class="connecting" id="connecting-msg"></div>\n  </div>\n</div>\n\n<div id="chat-screen">\n  <div id="chat-header">\n    <h2 id="room-label">💬 lobby</h2>\n    <span class="badge" id="nick-badge"></span>\n  </div>\n  <div id="messages"></div>\n  <div id="input-row">\n    <input id="msg-input" type="text" placeholder="Type a message…" onkeydown="msgKey(event)">\n    <button id="send-btn" onclick="sendMessage()">➤</button>\n  </div>\n</div>\n\n<script>\n  let sessionId = null;\n  let myNick = \'\';\n  let pollTimer = null;\n\n  async function joinChat() {\n    const nick = document.getElementById(\'nick-input\').value.trim();\n    if (!nick) { showErr(\'Please enter a nickname.\'); return; }\n    document.getElementById(\'connecting-msg\').textContent = \'Connecting…\';\n    document.getElementById(\'err-msg\').textContent = \'\';\n\n    // Ask the launcher for the server\'s host/port\n    let info;\n    try {\n      const r = await fetch(\'/api/server_info\');\n      info = await r.json();\n    } catch(e) {\n      showErr(\'Could not reach the chat server. Is the host online?\');\n      return;\n    }\n\n    const sid = crypto.randomUUID ? crypto.randomUUID() : Date.now().toString(36);\n    const res = await fetch(\'/api/guest_connect\', {\n      method: \'POST\',\n      headers: {\'Content-Type\':\'application/json\'},\n      body: JSON.stringify({ session_id: sid, host: info.host, port: info.port, nickname: nick })\n    }).then(r => r.json()).catch(() => ({error: \'Network error\'}));\n\n    if (res.error) { showErr(res.error); document.getElementById(\'connecting-msg\').textContent = \'\'; return; }\n\n    sessionId = res.session_id || sid;\n    myNick    = nick;\n    document.getElementById(\'join-screen\').style.display  = \'none\';\n    document.getElementById(\'chat-screen\').style.display  = \'flex\';\n    document.getElementById(\'nick-badge\').textContent     = nick;\n    startPolling();\n    window.addEventListener(\'beforeunload\', () => {\n      fetch(\'/api/guest_disconnect\', { method:\'POST\', headers:{\'Content-Type\':\'application/json\'},\n        body: JSON.stringify({session_id: sessionId}), keepalive: true });\n    });\n  }\n\n  function startPolling() {\n    async function poll() {\n      if (!sessionId) return;\n      try {\n        const d = await fetch(`/api/guest_poll?sid=${sessionId}`).then(r => r.json());\n        if (d.error) return;\n        (d.messages || []).forEach(m => appendMsg(m));\n        if (!d.running) {\n          appendSystem(\'Disconnected from server.\');\n          sessionId = null;\n          return;\n        }\n      } catch(e) {}\n      pollTimer = setTimeout(poll, 800);\n    }\n    poll();\n  }\n\n  function appendMsg(m) {\n    const box  = document.getElementById(\'messages\');\n    const div  = document.createElement(\'div\');\n    if (m.type === \'system\') {\n      div.className = \'msg system\';\n      div.textContent = m.text;\n    } else if (m.type === \'chat\' || m.type === \'pm\') {\n      const isMe = m.from === myNick;\n      div.className = `msg ${isMe ? \'mine\' : \'theirs\'}`;\n      if (!isMe) {\n        const sender = document.createElement(\'div\');\n        sender.className = \'msg-sender\';\n        sender.textContent = m.from;\n        div.appendChild(sender);\n      }\n      const text = document.createElement(\'div\');\n      text.textContent = m.text;\n      div.appendChild(text);\n    }\n    box.appendChild(div);\n    box.scrollTop = box.scrollHeight;\n  }\n\n  function appendSystem(text) {\n    appendMsg({type: \'system\', text});\n  }\n\n  function sendMessage() {\n    const input = document.getElementById(\'msg-input\');\n    const text  = input.value.trim();\n    if (!text || !sessionId) return;\n    input.value = \'\';\n    // Optimistically show own message\n    appendMsg({type: \'chat\', from: myNick, text});\n    fetch(\'/api/guest_send\', {\n      method: \'POST\',\n      headers: {\'Content-Type\':\'application/json\'},\n      body: JSON.stringify({session_id: sessionId, text})\n    });\n  }\n\n  function msgKey(e) { if (e.key === \'Enter\') sendMessage(); }\n  function showErr(msg) {\n    document.getElementById(\'err-msg\').textContent = msg;\n    document.getElementById(\'connecting-msg\').textContent = \'\';\n  }\n</script>\n</body>\n</html>'
MAIN_HTML  = '<!DOCTYPE html>\n<html lang="en">\n<head>\n<meta charset="UTF-8">\n<meta name="viewport" content="width=device-width, initial-scale=1.0">\n<title>ChatRoom</title>\n<link rel="preconnect" href="https://fonts.googleapis.com">\n<link href="https://fonts.googleapis.com/css2?family=Space+Mono:ital,wght@0,400;0,700;1,400&family=Syne:wght@400;600;700;800&display=swap" rel="stylesheet">\n<style>\n  :root {\n    --bg:      #0a0a0f;\n    --surface: #12121a;\n    --card:    #1a1a26;\n    --border:  #2a2a3a;\n    --accent:  #7c6af7;\n    --accent2: #f76a6a;\n    --accent3: #6af7c4;\n    --text:    #e8e8f0;\n    --muted:   #5a5a7a;\n    --radius:  10px;\n  }\n  * { box-sizing: border-box; margin: 0; padding: 0; }\n  body {\n    background: var(--bg);\n    color: var(--text);\n    font-family: \'Syne\', sans-serif;\n    height: 100vh;\n    overflow: hidden;\n    display: flex;\n    flex-direction: column;\n  }\n\n  /* ── Top bar ── */\n  #topbar {\n    display: flex;\n    align-items: center;\n    gap: 14px;\n    padding: 12px 20px;\n    border-bottom: 1px solid var(--border);\n    background: var(--surface);\n    flex-shrink: 0;\n  }\n  #topbar .logo {\n    font-weight: 800;\n    font-size: 1.2rem;\n    letter-spacing: -0.02em;\n    color: var(--accent);\n  }\n  #topbar .logo span { color: var(--accent3); }\n  #status-dot {\n    width: 9px; height: 9px;\n    border-radius: 50%;\n    background: var(--muted);\n    flex-shrink: 0;\n    transition: background 0.3s;\n  }\n  #status-dot.online { background: var(--accent3); box-shadow: 0 0 6px var(--accent3); }\n  #status-text { font-size: 0.8rem; color: var(--muted); font-family: \'Space Mono\', monospace; }\n  .spacer { flex: 1; }\n  #room-badge {\n    background: var(--card);\n    border: 1px solid var(--border);\n    border-radius: 20px;\n    padding: 4px 14px;\n    font-size: 0.78rem;\n    font-family: \'Space Mono\', monospace;\n    color: var(--accent);\n  }\n  #video-badge {\n    background: #1a1010;\n    border: 1px solid var(--accent2);\n    border-radius: 20px;\n    padding: 4px 14px;\n    font-size: 0.78rem;\n    color: var(--accent2);\n    display: none;\n    cursor: pointer;\n  }\n  #video-badge.active { display: inline-block; animation: pulse 2s infinite; }\n  @keyframes pulse { 0%,100%{opacity:1} 50%{opacity:0.6} }\n\n  /* ── Main layout ── */\n  #main {\n    display: flex;\n    flex: 1;\n    overflow: hidden;\n  }\n\n  /* ── Sidebar ── */\n  #sidebar {\n    width: 260px;\n    min-width: 260px;\n    background: var(--surface);\n    border-right: 1px solid var(--border);\n    display: flex;\n    flex-direction: column;\n    overflow: hidden;\n  }\n  .sidebar-section {\n    padding: 16px 16px 8px;\n    font-size: 0.68rem;\n    font-weight: 700;\n    letter-spacing: 0.12em;\n    text-transform: uppercase;\n    color: var(--muted);\n  }\n  .sidebar-btn {\n    display: flex;\n    align-items: center;\n    gap: 10px;\n    padding: 9px 16px;\n    cursor: pointer;\n    border-radius: 0;\n    transition: background 0.15s;\n    font-size: 0.88rem;\n    border: none;\n    background: none;\n    color: var(--text);\n    width: 100%;\n    text-align: left;\n    font-family: \'Syne\', sans-serif;\n  }\n  .sidebar-btn:hover { background: var(--card); }\n  .sidebar-btn.active { background: var(--card); color: var(--accent); border-left: 3px solid var(--accent); }\n  .sidebar-btn .icon { width: 20px; text-align: center; opacity: 0.7; }\n  .sidebar-divider { height: 1px; background: var(--border); margin: 8px 0; }\n  #sidebar-bottom { margin-top: auto; padding: 16px; }\n\n  /* ── Panels ── */\n  #panels { flex: 1; overflow: hidden; display: flex; flex-direction: column; }\n  .panel { display: none; flex: 1; overflow: hidden; flex-direction: column; }\n  .panel.active { display: flex; }\n\n  /* ── Connect panel ── */\n  #panel-connect {\n    align-items: center;\n    justify-content: center;\n    padding: 40px;\n    overflow-y: auto;\n  }\n  .connect-card {\n    background: var(--card);\n    border: 1px solid var(--border);\n    border-radius: 16px;\n    padding: 36px 40px;\n    width: 100%;\n    max-width: 480px;\n  }\n  .connect-card h2 { font-size: 1.5rem; font-weight: 800; margin-bottom: 6px; }\n  .connect-card p { color: var(--muted); font-size: 0.85rem; margin-bottom: 24px; }\n  .tabs {\n    display: flex;\n    gap: 0;\n    margin-bottom: 22px;\n    border: 1px solid var(--border);\n    border-radius: var(--radius);\n    overflow: hidden;\n  }\n  .tab-btn {\n    flex: 1;\n    padding: 9px;\n    background: none;\n    border: none;\n    color: var(--muted);\n    cursor: pointer;\n    font-family: \'Syne\', sans-serif;\n    font-size: 0.85rem;\n    font-weight: 600;\n    transition: all 0.2s;\n  }\n  .tab-btn.active { background: var(--accent); color: #fff; }\n  .form-group { margin-bottom: 16px; }\n  label { display: block; font-size: 0.78rem; font-weight: 600; color: var(--muted); margin-bottom: 6px; letter-spacing: 0.06em; text-transform: uppercase; }\n  input[type=text], input[type=number], input[type=email] {\n    width: 100%;\n    background: var(--surface);\n    border: 1px solid var(--border);\n    border-radius: var(--radius);\n    color: var(--text);\n    padding: 10px 14px;\n    font-size: 0.9rem;\n    font-family: \'Space Mono\', monospace;\n    outline: none;\n    transition: border-color 0.2s;\n  }\n  input:focus { border-color: var(--accent); }\n  .row { display: flex; gap: 10px; }\n  .row .form-group { flex: 1; }\n  .btn {\n    width: 100%;\n    padding: 12px;\n    background: var(--accent);\n    border: none;\n    border-radius: var(--radius);\n    color: #fff;\n    font-family: \'Syne\', sans-serif;\n    font-size: 0.95rem;\n    font-weight: 700;\n    cursor: pointer;\n    transition: opacity 0.2s, transform 0.1s;\n  }\n  .btn:hover { opacity: 0.88; }\n  .btn:active { transform: scale(0.98); }\n  .btn.danger { background: var(--accent2); }\n  .btn.success { background: #3a7a5a; }\n  .btn.sm { width: auto; padding: 8px 16px; font-size: 0.82rem; }\n  .err-msg { color: var(--accent2); font-size: 0.82rem; margin-top: 10px; text-align: center; font-family: \'Space Mono\', monospace; }\n  .info-box {\n    background: var(--surface);\n    border: 1px solid var(--border);\n    border-radius: var(--radius);\n    padding: 12px 14px;\n    font-family: \'Space Mono\', monospace;\n    font-size: 0.8rem;\n    color: var(--accent3);\n    margin-bottom: 16px;\n    word-break: break-all;\n  }\n\n  /* ── Chat panel ── */\n  #panel-chat { padding: 0; }\n  #messages {\n    flex: 1;\n    overflow-y: auto;\n    padding: 20px;\n    display: flex;\n    flex-direction: column;\n    gap: 6px;\n  }\n  #messages::-webkit-scrollbar { width: 4px; }\n  #messages::-webkit-scrollbar-thumb { background: var(--border); border-radius: 2px; }\n  .msg {\n    display: flex;\n    flex-direction: column;\n    max-width: 75%;\n    animation: fadeIn 0.2s ease;\n  }\n  @keyframes fadeIn { from{opacity:0;transform:translateY(4px)} to{opacity:1;transform:none} }\n  .msg.mine { align-self: flex-end; align-items: flex-end; }\n  .msg.theirs { align-self: flex-start; align-items: flex-start; }\n  .msg.system-msg, .msg.error-msg { align-self: center; align-items: center; }\n  .msg-bubble {\n    padding: 9px 14px;\n    border-radius: 14px;\n    font-size: 0.88rem;\n    line-height: 1.5;\n    word-break: break-word;\n  }\n  .msg.mine .msg-bubble { background: var(--accent); color: #fff; border-bottom-right-radius: 4px; }\n  .msg.theirs .msg-bubble { background: var(--card); border: 1px solid var(--border); border-bottom-left-radius: 4px; }\n  .msg.system-msg .msg-bubble { background: none; color: var(--muted); font-size: 0.78rem; font-family: \'Space Mono\', monospace; text-align: center; padding: 2px 8px; }\n  .msg.error-msg .msg-bubble { background: #2a1010; border: 1px solid var(--accent2); color: var(--accent2); font-size: 0.78rem; font-family: \'Space Mono\', monospace; }\n  .msg.pm-msg .msg-bubble { background: #1a1a2a; border: 1px dashed var(--accent); font-style: italic; }\n  .msg.video-invite-msg .msg-bubble { background: #1a100a; border: 1px solid #f7a06a; color: #f7c06a; }\n  .msg-meta { font-size: 0.68rem; color: var(--muted); margin-top: 2px; font-family: \'Space Mono\', monospace; }\n  .msg-sender { font-weight: 700; color: var(--accent3); font-size: 0.75rem; margin-bottom: 2px; font-family: \'Space Mono\', monospace; }\n  #chat-input-row {\n    display: flex;\n    gap: 10px;\n    padding: 16px 20px;\n    border-top: 1px solid var(--border);\n    background: var(--surface);\n    flex-shrink: 0;\n  }\n  #chat-input {\n    flex: 1;\n    background: var(--card);\n    border: 1px solid var(--border);\n    border-radius: 24px;\n    color: var(--text);\n    padding: 10px 18px;\n    font-size: 0.9rem;\n    font-family: \'Syne\', sans-serif;\n    outline: none;\n    resize: none;\n    height: 42px;\n    transition: border-color 0.2s;\n  }\n  #chat-input:focus { border-color: var(--accent); }\n  #send-btn {\n    background: var(--accent);\n    border: none;\n    border-radius: 50%;\n    width: 42px;\n    height: 42px;\n    display: flex;\n    align-items: center;\n    justify-content: center;\n    cursor: pointer;\n    flex-shrink: 0;\n    transition: opacity 0.2s;\n    color: #fff;\n    font-size: 1.1rem;\n  }\n  #send-btn:hover { opacity: 0.85; }\n\n  /* ── Invite panel ── */\n  #panel-invite { padding: 24px 32px; overflow-y: auto; }\n  #panel-invite h2 { font-size: 1.3rem; font-weight: 800; margin-bottom: 6px; }\n  #panel-invite p { color: var(--muted); font-size: 0.85rem; margin-bottom: 24px; }\n  .invite-card {\n    background: var(--card);\n    border: 1px solid var(--border);\n    border-radius: 12px;\n    padding: 20px;\n    margin-bottom: 16px;\n  }\n  .invite-card h3 { font-size: 0.95rem; font-weight: 700; margin-bottom: 14px; display: flex; align-items: center; gap: 8px; }\n  .invite-row { display: flex; gap: 10px; align-items: flex-end; }\n  .invite-row .form-group { flex: 1; margin: 0; }\n  .sent-list { margin-top: 20px; }\n  .sent-item {\n    display: flex;\n    align-items: center;\n    gap: 10px;\n    padding: 10px 14px;\n    background: var(--surface);\n    border-radius: 8px;\n    margin-bottom: 6px;\n    font-size: 0.82rem;\n    font-family: \'Space Mono\', monospace;\n  }\n  .sent-item .badge {\n    padding: 2px 8px;\n    border-radius: 20px;\n    font-size: 0.7rem;\n    font-weight: 700;\n  }\n  .badge.email { background: #1a2a3a; color: #6ab4f7; }\n  .badge.sms   { background: #2a1a3a; color: #c46af7; }\n  .copy-link-row { display: flex; gap: 10px; align-items: center; margin-top: 10px; }\n  .link-box {\n    flex: 1;\n    background: var(--surface);\n    border: 1px solid var(--border);\n    border-radius: 8px;\n    padding: 8px 12px;\n    font-size: 0.78rem;\n    font-family: \'Space Mono\', monospace;\n    color: var(--accent3);\n    word-break: break-all;\n  }\n\n  /* ── Video panel ── */\n  #panel-video { padding: 24px 32px; overflow-y: auto; }\n  #panel-video h2 { font-size: 1.3rem; font-weight: 800; margin-bottom: 6px; }\n  #panel-video p { color: var(--muted); font-size: 0.85rem; margin-bottom: 24px; }\n  .video-card {\n    background: var(--card);\n    border: 1px solid var(--border);\n    border-radius: 12px;\n    padding: 20px;\n    margin-bottom: 16px;\n  }\n  .video-status {\n    display: flex;\n    align-items: center;\n    gap: 12px;\n    padding: 16px;\n    background: var(--surface);\n    border-radius: 10px;\n    margin-bottom: 16px;\n  }\n  .video-status .dot { width: 12px; height: 12px; border-radius: 50%; flex-shrink: 0; }\n  .video-status .dot.active { background: var(--accent3); box-shadow: 0 0 8px var(--accent3); }\n  .video-status .dot.inactive { background: var(--muted); }\n\n  /* ── Rooms panel ── */\n  #panel-rooms { padding: 24px 32px; overflow-y: auto; }\n  #panel-rooms h2 { font-size: 1.3rem; font-weight: 800; margin-bottom: 24px; }\n  .room-item {\n    display: flex;\n    align-items: center;\n    gap: 14px;\n    padding: 12px 16px;\n    background: var(--card);\n    border: 1px solid var(--border);\n    border-radius: 10px;\n    margin-bottom: 8px;\n    cursor: pointer;\n    transition: border-color 0.2s;\n  }\n  .room-item:hover { border-color: var(--accent); }\n  .room-item .room-icon { font-size: 1.2rem; }\n  .room-item .room-name { font-weight: 700; }\n  .room-item .room-sub { font-size: 0.78rem; color: var(--muted); }\n  .join-btn { margin-left: auto; background: var(--accent); border: none; border-radius: 6px; color: #fff; padding: 6px 14px; font-family: \'Syne\', sans-serif; font-size: 0.8rem; font-weight: 700; cursor: pointer; }\n\n  /* toast */\n  #toast {\n    position: fixed;\n    bottom: 24px; right: 24px;\n    background: var(--card);\n    border: 1px solid var(--accent3);\n    border-radius: 10px;\n    padding: 12px 20px;\n    color: var(--accent3);\n    font-size: 0.85rem;\n    font-family: \'Space Mono\', monospace;\n    opacity: 0;\n    transform: translateY(10px);\n    transition: all 0.3s;\n    pointer-events: none;\n    z-index: 9999;\n  }\n  #toast.show { opacity: 1; transform: none; }\n</style>\n</head>\n<body>\n\n<!-- Top Bar -->\n<div id="topbar">\n  <span class="logo">Chat<span>Room</span></span>\n  <div id="status-dot"></div>\n  <span id="status-text">Not connected</span>\n  <span class="spacer"></span>\n  <span id="room-badge" style="display:none">lobby</span>\n  <span id="video-badge" onclick="showPanel(\'video\')">🎥 Video Active</span>\n</div>\n\n<!-- Main -->\n<div id="main">\n\n  <!-- Sidebar -->\n  <div id="sidebar">\n    <div class="sidebar-section">Navigation</div>\n    <button class="sidebar-btn active" id="nav-connect" onclick="showPanel(\'connect\')">\n      <span class="icon">⚡</span> Connect\n    </button>\n    <button class="sidebar-btn" id="nav-chat" onclick="showPanel(\'chat\')">\n      <span class="icon">💬</span> Chat\n    </button>\n    <button class="sidebar-btn" id="nav-invite" onclick="showPanel(\'invite\')">\n      <span class="icon">📨</span> Invite People\n    </button>\n    <button class="sidebar-btn" id="nav-video" onclick="showPanel(\'video\')">\n      <span class="icon">🎥</span> Video Call\n    </button>\n    <button class="sidebar-btn" id="nav-rooms" onclick="showPanel(\'rooms\')">\n      <span class="icon">🏠</span> Rooms\n    </button>\n    <div id="sidebar-bottom">\n      <button class="btn danger" id="disconnect-btn" onclick="doDisconnect()" style="display:none">Disconnect</button>\n    </div>\n  </div>\n\n  <!-- Panels -->\n  <div id="panels">\n\n    <!-- Connect Panel -->\n    <div class="panel active" id="panel-connect">\n      <div class="connect-card">\n        <h2>Join a Room</h2>\n        <p>Host your own server or connect to an existing one.</p>\n        <div class="tabs">\n          <button class="tab-btn active" id="tab-join" onclick="switchTab(\'join\')">Join Server</button>\n          <button class="tab-btn" id="tab-host" onclick="switchTab(\'host\')">Host Server</button>\n        </div>\n\n        <!-- Join tab -->\n        <div id="join-form">\n          <div class="form-group">\n            <label>Your Nickname</label>\n            <input type="text" id="j-nick" placeholder="e.g. Alice" maxlength="20">\n          </div>\n          <div class="row">\n            <div class="form-group">\n              <label>Server Address</label>\n              <input type="text" id="j-host" placeholder="e.g. abc123.lhrtunnel.in">\n            </div>\n            <div class="form-group">\n              <label>Port</label>\n              <input type="number" id="j-port" placeholder="9000" value="9000" min="1" max="65535">\n            </div>\n          </div>\n          <button class="btn" onclick="doJoin()">Connect →</button>\n        </div>\n\n        <!-- Host tab -->\n        <div id="host-form" style="display:none">\n          <div class="form-group">\n            <label>Your Nickname</label>\n            <input type="text" id="h-nick" placeholder="e.g. Alice" maxlength="20">\n          </div>\n          <div class="form-group">\n            <label>Port</label>\n            <div style="display:flex;gap:8px;align-items:center">\n              <input type="number" id="h-port" placeholder="9000" value="9000" min="1" max="65535" style="margin-bottom:0;flex:1">\n              <button onclick="randomizePort()" title="Pick a random free port" style="background:var(--card);border:1px solid var(--border);border-radius:8px;padding:8px 12px;color:var(--accent);cursor:pointer;white-space:nowrap;flex-shrink:0">🎲 Random</button>\n            </div>\n          </div>\n          <div class="form-group">\n            <label style="display:flex;align-items:center;gap:8px">\n              <input type="checkbox" id="h-tunnel" style="width:auto;margin:0">\n              Enable Internet Tunnel (free, via localhost.run)\n            </label>\n            <div style="font-size:0.75rem;color:var(--muted);margin-top:4px">\n              Lets friends outside your network connect — no port-forwarding needed. Requires SSH.\n            </div>\n          </div>\n          <div id="tunnel-status-box" style="display:none" class="info-box"></div>\n          <div style="background:#1a1a10;border:1px solid #5a5a2a;border-radius:8px;padding:10px 14px;font-size:0.78rem;color:#c8c86a;margin-bottom:14px;">⚠ <strong>ChatServer.py must be in the same folder</strong> as this script for hosting to work.</div>\n          <button class="btn success" onclick="doHost()">Start Server & Connect →</button>\n        </div>\n\n        <div class="err-msg" id="connect-err"></div>\n      </div>\n    </div>\n\n    <!-- Chat Panel -->\n    <div class="panel" id="panel-chat">\n      <div id="messages"></div>\n      <div id="chat-input-row">\n        <input id="chat-input" type="text" placeholder="Type a message… (/join room, /msg nick text, /video, /rooms, /who room)" onkeydown="chatKey(event)">\n        <button id="send-btn" onclick="sendMsg()" title="Send">➤</button>\n        <button id="transcript-btn" onclick="downloadTranscript()" title="Download transcript" style="background:var(--card);border:1px solid var(--border);border-radius:50%;width:42px;height:42px;display:flex;align-items:center;justify-content:center;cursor:pointer;flex-shrink:0;color:var(--accent3);font-size:1rem;">⬇</button>\n      </div>\n    </div>\n\n    <!-- Invite Panel -->\n    <div class="panel" id="panel-invite">\n      <h2>📨 Invite People</h2>\n      <p>Share your server with friends via Gmail or SMS link — they just click to join.</p>\n\n      <div class="invite-card">\n        <h3>📧 Send via Gmail</h3>\n        <div class="invite-row">\n          <div class="form-group">\n            <label>Gmail Address</label>\n            <input type="email" id="invite-email" placeholder="friend@gmail.com">\n          </div>\n          <button class="btn sm" style="margin-bottom:0" onclick="sendEmailInvite()">Send Invite</button>\n        </div>\n      </div>\n\n      <div class="invite-card">\n        <h3>📱 Send via SMS / Phone</h3>\n        <div class="invite-row">\n          <div class="form-group">\n            <label>Phone Number</label>\n            <input type="text" id="invite-phone" placeholder="+1 555 000 1234">\n          </div>\n          <button class="btn sm" style="margin-bottom:0" onclick="sendSmsInvite()">Open SMS App</button>\n        </div>\n        <div style="margin-top:10px; font-size:0.78rem; color:var(--muted)">\n          Opens your default SMS app with a pre-filled message.\n        </div>\n      </div>\n\n      <div class="invite-card">\n        <h3>🔗 Share Join Link</h3>\n        <p style="font-size:0.8rem;color:var(--muted);margin-bottom:10px">Copy this link and paste it anywhere.</p>\n        <div class="copy-link-row">\n          <div class="link-box" id="join-link-box">Connect first to generate a link</div>\n          <button class="btn sm" onclick="copyLink()">Copy</button>\n        </div>\n      </div>\n\n      <div class="sent-list" id="sent-list-container" style="display:none">\n        <div class="sidebar-section" style="padding:0 0 8px">Invites Sent</div>\n        <div id="sent-list"></div>\n      </div>\n    </div>\n\n    <!-- Video Panel -->\n    <div class="panel" id="panel-video">\n      <h2>🎥 Video Call</h2>\n      <p>Start or join a video session. Video windows open as a separate desktop window (requires OpenCV).</p>\n\n      <div class="video-card">\n        <div class="video-status">\n          <div class="dot inactive" id="vid-dot"></div>\n          <div>\n            <div id="vid-status-text" style="font-weight:700">No active video session</div>\n            <div id="vid-session-id" style="font-size:0.75rem;color:var(--muted);font-family:Space Mono,monospace"></div>\n          </div>\n        </div>\n        <div style="display:flex;gap:10px;flex-wrap:wrap">\n          <button class="btn" style="width:auto;flex:1" onclick="doVideoCmd(\'start\')">▶ Start Session</button>\n          <button class="btn danger" style="width:auto;flex:1" id="vid-end-btn" onclick="doVideoEnd()" disabled>⏹ End / Leave</button>\n        </div>\n      </div>\n\n      <div class="video-card" id="vid-invite-card">\n        <h3 style="font-size:0.95rem;font-weight:700;margin-bottom:14px">Invite to Video Session</h3>\n        <div class="invite-row">\n          <div class="form-group">\n            <label>Nickname in Room</label>\n            <input type="text" id="vid-invite-nick" placeholder="their nickname">\n          </div>\n          <button class="btn sm" style="margin-bottom:0" onclick="doVideoInvite()">Invite</button>\n        </div>\n      </div>\n\n      <div class="video-card">\n        <h3 style="font-size:0.95rem;font-weight:700;margin-bottom:10px">⚠️ Requirements</h3>\n        <ul style="font-size:0.82rem;color:var(--muted);line-height:1.9;padding-left:18px">\n          <li>Python: <code style="color:var(--accent3)">pip install opencv-python numpy</code></li>\n          <li>Video window opens as a desktop window — press <kbd style="background:var(--border);padding:1px 5px;border-radius:4px">Q</kbd> or close it to leave</li>\n          <li>All participants must be on the same network (or use port-forwarding for internet calls)</li>\n        </ul>\n      </div>\n    </div>\n\n    <!-- Rooms Panel -->\n    <div class="panel" id="panel-rooms">\n      <h2>🏠 Rooms</h2>\n      <div style="display:flex;gap:10px;margin-bottom:16px;align-items:flex-end">\n        <div class="form-group" style="flex:1;margin:0">\n          <label>Create / Join Room</label>\n          <input type="text" id="new-room-name" placeholder="room-name (letters, digits, _ -)">\n        </div>\n        <button class="btn sm" onclick="joinRoom()">Join →</button>\n        <button class="btn sm" style="background:var(--muted)" onclick="refreshRooms()">↻ Refresh</button>\n      </div>\n      <div id="rooms-list"></div>\n    </div>\n\n  </div><!-- /panels -->\n</div><!-- /main -->\n\n<div id="toast"></div>\n\n<script>\n  let currentPanel = \'connect\';\n  let myNick = \'\';\n  let connected = false;\n  let pollInterval = null;\n  let lastMsgCount = 0;\n  let invitesSent = [];\n  let serverPort = 9000;\n  let currentRoom = \'lobby\';\n  let videoActive = false;\n  let tunnelAddress = \'\'; // set when tunnel is active\n\n  // ── Panel navigation ──────────────────────────────────────────────────────\n  function showPanel(name) {\n    document.querySelectorAll(\'.panel\').forEach(p => p.classList.remove(\'active\'));\n    document.querySelectorAll(\'.sidebar-btn\').forEach(b => b.classList.remove(\'active\'));\n    document.getElementById(\'panel-\' + name).classList.add(\'active\');\n    const nav = document.getElementById(\'nav-\' + name);\n    if (nav) nav.classList.add(\'active\');\n    currentPanel = name;\n    if (name === \'rooms\') refreshRooms();\n    if (name === \'invite\') updateInviteLink();\n  }\n\n  function switchTab(tab) {\n    document.getElementById(\'join-form\').style.display = tab === \'join\' ? \'block\' : \'none\';\n    document.getElementById(\'host-form\').style.display = tab === \'host\' ? \'block\' : \'none\';\n    document.getElementById(\'tab-join\').classList.toggle(\'active\', tab === \'join\');\n    document.getElementById(\'tab-host\').classList.toggle(\'active\', tab === \'host\');\n    if (tab === \'host\') randomizePort();\n  }\n\n  function randomizePort() {\n    fetch(\'/api/random_port\').then(r=>r.json()).then(d => {\n      document.getElementById(\'h-port\').value = d.port;\n    });\n  }\n\n  // ── Connection ────────────────────────────────────────────────────────────\n  function doJoin() {\n    const nick = document.getElementById(\'j-nick\').value.trim();\n    const host = document.getElementById(\'j-host\').value.trim();\n    const port = parseInt(document.getElementById(\'j-port\').value);\n    if (!nick || !host || !port) { showErr(\'Fill in all fields.\'); return; }\n    apiConnect(host, port, nick);\n  }\n\n  function doHost() {\n    const nick   = document.getElementById(\'h-nick\').value.trim();\n    const port   = parseInt(document.getElementById(\'h-port\').value);\n    const tunnel = document.getElementById(\'h-tunnel\').checked;\n    if (!nick || !port) { showErr(\'Fill in all fields.\'); return; }\n    fetch(\'/api/start_server\', {\n      method: \'POST\',\n      headers: {\'Content-Type\':\'application/json\'},\n      body: JSON.stringify({port, tunnel})\n    }).then(r=>r.json()).then(d => {\n      if (d.error) { showErr(d.error); toast("⚠ " + d.error); return; }\n      if (tunnel) {\n        const box = document.getElementById(\'tunnel-status-box\');\n        box.style.display = \'block\';\n        box.textContent = \'🔄 Starting tunnel… this may take a few seconds.\';\n        pollTunnelStatus();\n      }\n      setTimeout(() => apiConnect(\'127.0.0.1\', port, nick), 600);\n    });\n  }\n\n  function pollTunnelStatus() {\n    const box = document.getElementById(\'tunnel-status-box\');\n    box.style.display = \'block\';\n    let attempts = 0;\n    const iv = setInterval(() => {\n      attempts++;\n      fetch(\'/api/tunnel_status\').then(r=>r.json()).then(d => {\n        if (d.status === \'active\') {\n          clearInterval(iv);\n          tunnelAddress = d.url;\n          const chatLink = d.url.replace(/\\/$/, \'\') + \'/chat\';\n          box.innerHTML = \'✅ Tunnel active! Guest link: <strong>\' + chatLink + \'</strong>\';\n          updateInviteLink();\n          setTimeout(watchTunnel, 5000);\n        } else if (d.status === \'reconnecting\') {\n          box.textContent = \'🔄 Tunnel dropped — reconnecting automatically…\';\n        } else if (d.status === \'error\') {\n          clearInterval(iv);\n          box.innerHTML = \'⚠️ Tunnel failed. <button onclick="restartTunnel()" style="margin-left:8px;background:var(--accent);color:#fff;border:none;border-radius:6px;padding:4px 10px;cursor:pointer;font-size:0.78rem;">Restart</button>\';\n        } else if (attempts > 20) {\n          clearInterval(iv);\n          box.innerHTML = \'⚠️ Tunnel timed out. <button onclick="restartTunnel()" style="margin-left:8px;background:var(--accent);color:#fff;border:none;border-radius:6px;padding:4px 10px;cursor:pointer;font-size:0.78rem;">Retry</button>\';\n        } else {\n          box.textContent = \'🔄 Starting tunnel… (\' + (attempts * 2) + \'s)\';\n        }\n      });\n    }, 2000);\n  }\n\n  function watchTunnel() {\n    fetch(\'/api/tunnel_status\').then(r=>r.json()).then(d => {\n      const box = document.getElementById(\'tunnel-status-box\');\n      if (d.status === \'active\') {\n        tunnelAddress = d.url;\n        updateInviteLink();\n        setTimeout(watchTunnel, 5000);\n      } else if (d.status === \'reconnecting\') {\n        tunnelAddress = \'\';\n        updateInviteLink();\n        box.textContent = \'🔄 Tunnel dropped — reconnecting…\';\n        pollTunnelStatus();\n      } else {\n        tunnelAddress = \'\';\n        updateInviteLink();\n        box.innerHTML = \'⚠️ Tunnel disconnected. <button onclick="restartTunnel()" style="margin-left:8px;background:var(--accent);color:#fff;border:none;border-radius:6px;padding:4px 10px;cursor:pointer;font-size:0.78rem;">Restart</button>\';\n      }\n    }).catch(() => setTimeout(watchTunnel, 8000));\n  }\n\n  function restartTunnel() {\n    const box = document.getElementById(\'tunnel-status-box\');\n    box.style.display = \'block\';\n    box.textContent = \'🔄 Restarting tunnel…\';\n    fetch(\'/api/tunnel_restart\', {method:\'POST\'}).then(() => setTimeout(pollTunnelStatus, 1000));\n  }\n\n  function apiConnect(host, port, nick) {\n    showErr(\'\');\n    fetch(\'/api/connect\', {\n      method: \'POST\',\n      headers: {\'Content-Type\':\'application/json\'},\n      body: JSON.stringify({host, port, nickname: nick})\n    }).then(r=>r.json()).then(d => {\n      if (d.error) { showErr(d.error); return; }\n      myNick = nick;\n      serverPort = port;\n      onConnected();\n    });\n  }\n\n  function onConnected() {\n    connected = true;\n    document.getElementById(\'status-dot\').classList.add(\'online\');\n    document.getElementById(\'status-text\').textContent = `${myNick} · connected`;\n    document.getElementById(\'room-badge\').style.display = \'inline-block\';\n    document.getElementById(\'disconnect-btn\').style.display = \'block\';\n    startPolling();\n    showPanel(\'chat\');\n    updateInviteLink();\n    toast(\'Connected! Welcome, \' + myNick);\n  }\n\n  function doDisconnect() {\n    fetch(\'/api/disconnect\', {method:\'POST\'}).then(()=>{\n      connected = false;\n      stopPolling();\n      document.getElementById(\'status-dot\').classList.remove(\'online\');\n      document.getElementById(\'status-text\').textContent = \'Not connected\';\n      document.getElementById(\'room-badge\').style.display = \'none\';\n      document.getElementById(\'disconnect-btn\').style.display = \'none\';\n      document.getElementById(\'video-badge\').classList.remove(\'active\');\n      showPanel(\'connect\');\n      toast(\'Disconnected.\');\n    });\n  }\n\n  // ── Polling for state ─────────────────────────────────────────────────────\n  function startPolling() {\n    if (pollInterval) clearInterval(pollInterval);\n    pollInterval = setInterval(pollState, 800);\n  }\n  function stopPolling() {\n    if (pollInterval) clearInterval(pollInterval);\n    pollInterval = null;\n  }\n\n  function pollState() {\n    fetch(\'/api/state\').then(r=>r.json()).then(s => {\n      if (!s.connected && connected) { doDisconnect(); return; }\n      currentRoom = s.room || \'lobby\';\n      document.getElementById(\'room-badge\').textContent = \'# \' + currentRoom;\n      videoActive = s.video_active;\n      document.getElementById(\'video-badge\').classList.toggle(\'active\', videoActive);\n      document.getElementById(\'vid-dot\').className = \'dot \' + (videoActive ? \'active\' : \'inactive\');\n      document.getElementById(\'vid-status-text\').textContent = videoActive\n        ? \'Video session active\' : \'No active video session\';\n      document.getElementById(\'vid-session-id\').textContent = s.video_session || \'\';\n      document.getElementById(\'vid-end-btn\').disabled = !videoActive;\n\n      // render new messages\n      if (s.messages.length !== lastMsgCount) {\n        renderMessages(s.messages);\n        lastMsgCount = s.messages.length;\n      }\n    });\n  }\n\n  // ── Messages ──────────────────────────────────────────────────────────────\n  function renderMessages(msgs) {\n    const el = document.getElementById(\'messages\');\n    el.innerHTML = \'\';\n    msgs.forEach(m => {\n      const div = document.createElement(\'div\');\n      div.className = \'msg\';\n      if (m.type === \'chat\') {\n        const isMine = m.from === myNick;\n        div.classList.add(isMine ? \'mine\' : \'theirs\');\n        if (m.history) div.style.opacity = \'0.6\';\n        if (!isMine) div.innerHTML = `<div class="msg-sender">${esc(m.from)}</div>`;\n        div.innerHTML += `<div class="msg-bubble">${esc(m.text)}</div>\n          <div class="msg-meta">${esc(m.timestamp)}</div>`;\n      } else if (m.type === \'pm\') {\n        div.classList.add(\'pm-msg\');\n        div.innerHTML = `<div class="msg-sender">DM from ${esc(m.from)}</div>\n          <div class="msg-bubble">${esc(m.text)}</div>\n          <div class="msg-meta">${esc(m.timestamp)}</div>`;\n      } else if (m.type === \'system\') {\n        div.classList.add(\'system-msg\');\n        div.innerHTML = `<div class="msg-bubble">${esc(m.text)}</div>`;\n      } else if (m.type === \'error\') {\n        div.classList.add(\'error-msg\');\n        div.innerHTML = `<div class="msg-bubble">⚠ ${esc(m.text)}</div>`;\n      } else if (m.type === \'video_invite\') {\n        div.classList.add(\'video-invite-msg\');\n        div.innerHTML = `<div class="msg-bubble">\n          🎥 ${esc(m.text)}<br>\n          <button class="btn sm" style="margin-top:8px;width:auto" onclick="sendCmd(\'/video join ${esc(m.session_id)}\')">Accept Call</button>\n          &nbsp;\n          <button class="btn sm danger" style="margin-top:8px;width:auto" onclick="sendCmd(\'/video decline ${esc(m.session_id)}\')">Decline</button>\n        </div>`;\n      }\n      el.appendChild(div);\n    });\n    el.scrollTop = el.scrollHeight;\n  }\n\n  function esc(s) {\n    if (!s) return \'\';\n    return String(s).replace(/&/g,\'&amp;\').replace(/</g,\'&lt;\').replace(/>/g,\'&gt;\');\n  }\n\n  // ── Chat input ────────────────────────────────────────────────────────────\n  function chatKey(e) { if (e.key === \'Enter\' && !e.shiftKey) { e.preventDefault(); sendMsg(); } }\n\n  function sendMsg() {\n    const inp = document.getElementById(\'chat-input\');\n    const text = inp.value.trim();\n    if (!text || !connected) return;\n    inp.value = \'\';\n    fetch(\'/api/send\', {\n      method: \'POST\',\n      headers: {\'Content-Type\':\'application/json\'},\n      body: JSON.stringify({text})\n    });\n    // optimistically add to messages if it\'s a normal chat (server will echo back via room)\n    if (!text.startsWith(\'/\')) {\n      // will appear via polling\n    }\n  }\n\n  function sendCmd(cmd) {\n    fetch(\'/api/send\', {\n      method: \'POST\',\n      headers: {\'Content-Type\':\'application/json\'},\n      body: JSON.stringify({text: cmd})\n    });\n  }\n\n  // ── Rooms ─────────────────────────────────────────────────────────────────\n  function refreshRooms() {\n    sendCmd(\'/rooms\');\n    setTimeout(() => {\n      fetch(\'/api/state\').then(r=>r.json()).then(s => {\n        // parse room list from system messages\n        const msgs = s.messages || [];\n        const roomMsg = [...msgs].reverse().find(m => m.type === \'system\' && m.text.startsWith(\'Active rooms:\'));\n        const el = document.getElementById(\'rooms-list\');\n        if (roomMsg) {\n          const roomPart = roomMsg.text.replace(\'Active rooms:\', \'\').trim();\n          const roomNames = roomPart === \'(none)\' ? [] : roomPart.split(\',\').map(r => r.trim());\n          el.innerHTML = \'\';\n          if (!roomNames.length) { el.innerHTML = \'<div style="color:var(--muted);font-size:0.85rem">No active rooms yet.</div>\'; return; }\n          roomNames.forEach(r => {\n            const div = document.createElement(\'div\');\n            div.className = \'room-item\';\n            div.innerHTML = `<span class="room-icon">${r===\'lobby\'?\'🏛\':\'💬\'}</span>\n              <div><div class="room-name">${esc(r)}</div>\n              <div class="room-sub">${r === currentRoom ? \'You are here\' : \'Click to join\'}</div></div>\n              <button class="join-btn" onclick="sendCmd(\'/join ${r}\');showPanel(\'chat\')">${r===currentRoom?\'Current\':\'Join\'}</button>`;\n            el.appendChild(div);\n          });\n        } else {\n          el.innerHTML = \'<div style="color:var(--muted);font-size:0.85rem">Loading rooms…</div>\';\n        }\n      });\n    }, 600);\n  }\n\n  function joinRoom() {\n    const name = document.getElementById(\'new-room-name\').value.trim();\n    if (!name) return;\n    sendCmd(\'/join \' + name);\n    showPanel(\'chat\');\n  }\n\n  // ── Video ─────────────────────────────────────────────────────────────────\n  function doVideoCmd(sub) {\n    if (!connected) { toast(\'Connect to a server first.\'); return; }\n    sendCmd(\'/video \' + sub);\n    showPanel(\'chat\');\n  }\n\n  function doVideoInvite() {\n    const nick = document.getElementById(\'vid-invite-nick\').value.trim();\n    if (!nick) return;\n    sendCmd(\'/video invite \' + nick);\n    toast(\'Invite sent to \' + nick);\n  }\n\n  function doVideoEnd() {\n    sendCmd(videoActive ? \'/video end\' : \'/video leave\');\n  }\n\n  // ── Invites ───────────────────────────────────────────────────────────────\n  function getJoinLink() {\n    if (!tunnelAddress) return null;\n    // tunnelAddress is a full http(s):// URL to the web UI\n    return tunnelAddress.replace(/\\/$/, \'\') + \'/chat\';\n  }\n\n  function updateInviteLink() {\n    const box  = document.getElementById(\'join-link-box\');\n    const link = getJoinLink();\n    if (link) {\n      box.textContent = link;\n    } else if (connected) {\n      box.textContent = \'Enable the Internet Tunnel when hosting to get a shareable link.\';\n    } else {\n      box.textContent = \'Connect first to generate a link\';\n    }\n  }\n\n  function copyLink() {\n    const link = getJoinLink();\n    if (!link) { toast(\'No tunnel active — enable the tunnel when hosting.\'); return; }\n    navigator.clipboard.writeText(link).then(() => toast(\'Link copied!\'));\n  }\n\n  function sendEmailInvite() {\n    const email = document.getElementById(\'invite-email\').value.trim();\n    if (!email) return;\n    if (!connected) { toast(\'Connect to a server first.\'); return; }\n    const link = getJoinLink();\n    const subject = encodeURIComponent(\'Join my ChatRoom!\');\n    const body = encodeURIComponent(link\n      ? `Hey!\\n\\nJoin my chat room — just click this link and enter a nickname, that\'s it:\\n\\n${link}\\n\\nNo downloads needed. See you there!`\n      : `Hey!\\n\\nI\'d like you to join my chat room, but the invite link isn\'t ready yet. Ask me for it!`\n    );\n    window.open(`https://mail.google.com/mail/?view=cm&to=${encodeURIComponent(email)}&su=${subject}&body=${body}`, \'_blank\');\n    addSentInvite(email, \'email\');\n    document.getElementById(\'invite-email\').value = \'\';\n    toast(\'Gmail compose opened!\');\n  }\n\n  function sendSmsInvite() {\n    const phone = document.getElementById(\'invite-phone\').value.trim().replace(/\\s/g,\'\');\n    if (!phone) return;\n    const link = getJoinLink();\n    const msg = encodeURIComponent(link\n      ? `Join my ChatRoom — click the link and enter a nickname, that\'s it: ${link}`\n      : `Join my ChatRoom! (Ask me for the link — tunnel isn\'t active yet.)`\n    );\n    window.location.href = `sms:${phone}?body=${msg}`;\n    addSentInvite(phone, \'sms\');\n    document.getElementById(\'invite-phone\').value = \'\';\n  }\n\n  function addSentInvite(contact, method) {\n    invitesSent.unshift({contact, method, timestamp: new Date().toLocaleTimeString()});\n    renderSentList();\n  }\n\n  function renderSentList() {\n    if (!invitesSent.length) return;\n    document.getElementById(\'sent-list-container\').style.display = \'block\';\n    const el = document.getElementById(\'sent-list\');\n    el.innerHTML = invitesSent.map(i => `\n      <div class="sent-item">\n        <span class="badge ${i.method}">${i.method.toUpperCase()}</span>\n        <span>${esc(i.contact)}</span>\n        <span style="margin-left:auto;color:var(--muted)">${esc(i.timestamp)}</span>\n      </div>`).join(\'\');\n  }\n\n  // ── Transcript download ───────────────────────────────────────────────────\n  function downloadTranscript() {\n    fetch(\'/api/transcript\').then(r => r.blob()).then(blob => {\n      const url  = URL.createObjectURL(blob);\n      const a    = document.createElement(\'a\');\n      a.href     = url;\n      a.download = `chat_transcript_${new Date().toISOString().slice(0,19).replace(/[:T]/g,\'-\')}.txt`;\n      a.click();\n      URL.revokeObjectURL(url);\n      toast(\'Transcript downloaded!\');\n    });\n  }\n\n  // ── Utilities ─────────────────────────────────────────────────────────────\n  function showErr(msg) {\n    document.getElementById(\'connect-err\').textContent = msg;\n  }\n\n  function toast(msg) {\n    const t = document.getElementById(\'toast\');\n    t.textContent = msg;\n    t.classList.add(\'show\');\n    setTimeout(() => t.classList.remove(\'show\'), 2800);\n  }\n\n  // ── Auto-fill join form from URL params (?server=...&port=...) ───────────\n  (function autoFillFromUrl() {\n    const params = new URLSearchParams(window.location.search);\n    const server = params.get(\'server\');\n    const port   = params.get(\'port\');\n    if (server) {\n      switchTab(\'join\');\n      document.getElementById(\'j-host\').value = server;\n      if (port) document.getElementById(\'j-port\').value = port;\n      // Highlight the nickname field so the user knows what to fill in\n      document.getElementById(\'j-nick\').focus();\n      toast(\'Server pre-filled — just enter your nickname and connect!\');\n    }\n  })();\n\n  // Initial load\n  updateInviteLink();\n</script>\n</body>\n</html>'

@app.route("/")
def index():
    return Response(MAIN_HTML, mimetype="text/html")

@app.route("/chat")
def chat():
    return Response(GUEST_HTML, mimetype="text/html")

@app.route("/api/state")
def api_state():
    with state_lock:
        return jsonify({"connected":state["connected"],"nickname":state["nickname"],
                        "room":state["room"],"messages":list(state["messages"]),
                        "video_active":state["video_active"],"video_session":state["video_session"],
                        "error":state["error"]})

@app.route("/api/random_port")
def api_random_port():
    return jsonify({"port": find_free_port()})

@app.route("/api/tunnel_status")
def api_tunnel_status():
    with state_lock:
        return jsonify({"status":state["tunnel_status"],"url":state["tunnel_url"]})

@app.route("/api/server_info")
def api_server_info():
    with state_lock:
        return jsonify({"host":state.get("server_host","127.0.0.1"),
                        "port":state.get("server_port",9000),
                        "running":state.get("server_proc") is not None})

@app.route("/api/local_ip")
def api_local_ip():
    return jsonify({"ip": get_local_ip()})

@app.route("/api/guest_poll")
def api_guest_poll():
    sid = request.args.get("sid","")
    running, msgs = guest_poll(sid)
    if running is None: return jsonify({"error":"session not found"})
    return jsonify({"running":running,"messages":msgs})

@app.route("/api/transcript")
def api_transcript():
    with state_lock:
        msgs=list(state["messages"]); nick=state["nickname"]; room=state["room"]
    lines=["ChatRoom Transcript",f"Generated : {now_str()}",f"Nickname  : {nick}",f"Room      : {room}","="*60,""]
    for m in msgs:
        ts=m.get("timestamp","")
        if m["type"]=="chat":
            lines.append(f"[{ts}] [{m.get('room','?')}] {'(history) ' if m.get('history') else ''}{m.get('from','?')}: {m.get('text','')}")
        elif m["type"]=="pm":    lines.append(f"[{ts}] [DM from {m.get('from','?')}] {m.get('text','')}")
        elif m["type"]=="system": lines.append(f"[{ts}] * {m.get('text','')}")
    body = "\n".join(lines).encode()
    return Response(body, mimetype="text/plain",
                    headers={"Content-Disposition":'attachment; filename="transcript.txt"'})

@app.route("/api/connect", methods=["POST"])
def api_connect():
    d = request.get_json(force=True)
    ok, err = do_connect(d.get("host","127.0.0.1"), int(d.get("port",9000)), d.get("nickname",""), str(uuid.uuid4())[:8])
    return jsonify({"ok":ok,"error":err})

@app.route("/api/disconnect", methods=["POST"])
def api_disconnect():
    do_disconnect(); return jsonify({"ok":True})

@app.route("/api/send", methods=["POST"])
def api_send():
    d = request.get_json(force=True)
    ok = do_send(d.get("text",""))
    return jsonify({"ok":ok})

@app.route("/api/start_server", methods=["POST"])
def api_start_server():
    d      = request.get_json(force=True)
    port   = int(d.get("port", 9000))
    tunnel = bool(d.get("tunnel", False))
    proc, err = start_server(port)
    if not proc: return jsonify({"error":err})
    if tunnel: start_tunnel()
    return jsonify({"ok":True})

@app.route("/api/guest_connect", methods=["POST"])
def api_guest_connect():
    d    = request.get_json(force=True)
    sid  = d.get("session_id", str(uuid.uuid4()))
    ok, err = guest_connect(sid, d.get("host","127.0.0.1"), int(d.get("port",9000)), d.get("nickname","Guest"))
    return jsonify({"ok":ok,"session_id":sid,"error":err})

@app.route("/api/guest_send", methods=["POST"])
def api_guest_send():
    d = request.get_json(force=True)
    return jsonify({"ok": guest_send(d.get("session_id",""), d.get("text",""))})

@app.route("/api/guest_disconnect", methods=["POST"])
def api_guest_disconnect():
    d = request.get_json(force=True)
    guest_disconnect(d.get("session_id",""))
    return jsonify({"ok":True})

# ── Main ──────────────────────────────────────────────────────────────────────
def main():
    import argparse
    parser = argparse.ArgumentParser(description="ChatRoom Launcher")
    parser.add_argument(
        "--port", "-p",
        type=int,
        default=LAUNCHER_PORT,
        help=f"Port to run the web UI on (default: {LAUNCHER_PORT})"
    )
    args = parser.parse_args()
    port = args.port

    print("", flush=True)
    print("╔══════════════════════════════════════════╗", flush=True)
    print("║           ChatRoom Launcher              ║", flush=True)
    print("╚══════════════════════════════════════════╝", flush=True)
    print(f"[Launcher] Web UI → http://localhost:{port}", flush=True)
    print(f"[Launcher] ChatServer.py must be in the same folder.", flush=True)
    print(f"[Launcher] Press Ctrl+C to stop.\n", flush=True)
    global active_port
    active_port = port  # make the actual port available to start_tunnel()
    threading.Timer(1.0, lambda: webbrowser.open(f"http://localhost:{port}")).start()

    # Use waitress (production WSGI) if available — handles tunnels/proxies correctly.
    # Flask dev server drops connections through reverse proxies (ERR_EMPTY_RESPONSE).
    try:
        from waitress import serve
        print(f"[Launcher] Using waitress WSGI server (tunnel-compatible)", flush=True)
        serve(app, host="0.0.0.0", port=port, threads=8,
              channel_timeout=120, cleanup_interval=30,
              connection_limit=200)
    except ImportError:
        print(f"[Launcher] waitress not found — using Flask dev server.", flush=True)
        print(f"[Launcher] Install waitress for better tunnel support: pip install waitress", flush=True)
        app.run(host="0.0.0.0", port=port, debug=False, threaded=True, use_reloader=False)

if __name__ == "__main__":
    main()
