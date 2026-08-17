
import socket              # provides networking functionality for TCP connections
import threading           # allows concurrent execution using threads
import json                # used to serialize and deserialize messages
import struct              # used for packing/unpacking binary data (message framing)
import sys                 # provides access to command-line arguments and exit
import time                # used for delays (ping interval)
import datetime            # used for timestamps
import re                  # used for pattern matching (e.g., detecting room joins)
import multiprocessing     # spawns video window in its own process (required for OpenCV GUI on Windows)
import queue               # used for inter-process communication with the video window

# ── Optional video imports ─────────────────────────────────────────────────────
try:
    import cv2
    import numpy as np
    VIDEO_AVAILABLE = True
except ImportError:
    VIDEO_AVAILABLE = False  # chat still works; /video will warn the user

MAX_MSG_SIZE   = 65536  # maximum allowed message size (must match server)
PING_INTERVAL  = 10     # time interval (seconds) between heartbeat pings

# ── Video constants ────────────────────────────────────────────────────────────
VIDEO_FPS     = 15      # target frames per second
VIDEO_JPEG_Q  = 55      # JPEG quality for UDP frames (0-100)
VIDEO_MAX_PKT = 65000   # max UDP packet payload bytes
WINDOW_W      = 800     # video window width
WINDOW_H      = 500     # video window height
PIP_W         = 200     # picture-in-picture (self-view) width
PIP_H         = 150     # picture-in-picture height
PIP_MARGIN    = 10      # pixels from bottom-right corner
STATUS_H      = 40      # status bar height at bottom of window

# ══════════════════════════════════════════════════════════════════════════════
#  VIDEO WINDOW  –  runs inside its own Process so OpenCV owns the main thread
# ══════════════════════════════════════════════════════════════════════════════

def _video_window_process(cmd_queue, evt_queue, udp_port_out,
                          session_id, my_nick):
    """
    Entry point for the video window child process.

    cmd_queue  : multiprocessing.Queue – receives dicts from the chat client
                 {"cmd": "add_peer",    "nick": str, "ip": str, "udp_port": int}
                 {"cmd": "remove_peer", "nick": str}
                 {"cmd": "quit"}
    evt_queue  : multiprocessing.Queue – sends events back to chat client
                 {"event": "closed"}   – user closed the window / pressed Q
    udp_port_out: multiprocessing.Value('i') – written once with our UDP port
    """
    import socket, struct, threading, time, json
    import cv2, numpy as np

    import os
    os.environ.setdefault("OPENCV_VIDEOIO_PRIORITY_MSMF", "0")  # prefer DirectShow on Windows

    # ── Shared state inside this process ──────────────────────────────────────
    peer_frames = {}            # nick -> latest BGR frame (numpy array)
    peer_lock   = threading.Lock()
    my_frame    = [None]        # [0] = latest local webcam frame
    my_lock     = threading.Lock()
    running     = [True]        # [0] = False shuts everything down
    peers_info  = {}            # nick -> {"ip": str, "udp_port": int}

    FPS_DELAY = 1.0 / VIDEO_FPS

    # ── Bind UDP receive socket ────────────────────────────────────────────────
    udp_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    udp_sock.bind(("", 0))                  # OS picks a free port
    udp_sock.settimeout(0.5)
    my_udp_port = udp_sock.getsockname()[1]
    udp_port_out.value = my_udp_port        # tell parent what port we got

    # ── Thread: read commands from chat client ─────────────────────────────────
    def cmd_reader():
        while running[0]:
            try:
                cmd = cmd_queue.get(timeout=0.5)
            except Exception:
                continue
            kind = cmd.get("cmd", "")
            if kind == "add_peer":
                with peer_lock:
                    peers_info[cmd["nick"]] = {
                        "ip":       cmd["ip"],
                        "udp_port": int(cmd["udp_port"]),
                    }
            elif kind == "remove_peer":
                with peer_lock:
                    peers_info.pop(cmd.get("nick", ""), None)
                    peer_frames.pop(cmd.get("nick", ""), None)
            elif kind == "quit":
                running[0] = False
                break

    threading.Thread(target=cmd_reader, daemon=True).start()

    # ── Thread: receive UDP frames from peers ──────────────────────────────────
    def udp_recv():
        while running[0]:
            try:
                data, (src_ip, _) = udp_sock.recvfrom(VIDEO_MAX_PKT + 8)
            except socket.timeout:
                continue
            except Exception:
                break
            if len(data) < 8:
                continue
            total_len = struct.unpack("!I", data[:4])[0]
            payload   = data[8:]
            if len(payload) < total_len:
                continue
            arr   = np.frombuffer(payload[:total_len], dtype=np.uint8)
            frame = cv2.imdecode(arr, cv2.IMREAD_COLOR)
            if frame is None:
                continue
            # match sender IP to a known peer nick
            sender = src_ip
            with peer_lock:
                for nick, info in peers_info.items():
                    if info["ip"] == src_ip:
                        sender = nick
                        break
                peer_frames[sender] = frame

    threading.Thread(target=udp_recv, daemon=True).start()

    # ── Thread: capture webcam and send frames to all peers ───────────────────
    def udp_send():
        cap = cv2.VideoCapture(0, cv2.CAP_DSHOW)   # DirectShow avoids MSMF spam
        if not cap.isOpened():
            cap = cv2.VideoCapture(0)              # fallback
        if not cap.isOpened():
            print("[Video] ERROR: Cannot open webcam.", flush=True)
            return

        cap.set(cv2.CAP_PROP_FRAME_WIDTH,  640)
        cap.set(cv2.CAP_PROP_FRAME_HEIGHT, 480)
        cap.set(cv2.CAP_PROP_FPS, VIDEO_FPS)

        send_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        fail = 0

        while running[0]:
            t0 = time.time()
            ok, frame = cap.read()
            if not ok:
                fail += 1
                if fail > 30:
                    print("[Video] ERROR: Webcam stopped.", flush=True)
                    break
                time.sleep(0.05)
                continue
            fail = 0

            with my_lock:
                my_frame[0] = frame.copy()          # store for PiP display

            # encode and broadcast
            _, buf = cv2.imencode(".jpg", frame,
                                  [cv2.IMWRITE_JPEG_QUALITY, VIDEO_JPEG_Q])
            payload = buf.tobytes()
            header  = struct.pack("!II", len(payload), 0)
            pkt     = header + payload

            with peer_lock:
                targets = list(peers_info.values())
            for info in targets:
                try:
                    send_sock.sendto(pkt, (info["ip"], info["udp_port"]))
                except Exception:
                    pass

            wait = FPS_DELAY - (time.time() - t0)
            if wait > 0:
                time.sleep(wait)

        cap.release()
        send_sock.close()

    threading.Thread(target=udp_send, daemon=True).start()

    # ── Helper: build the composite display frame ─────────────────────────────
    def build_frame():
        video_h = WINDOW_H - STATUS_H
        canvas  = np.zeros((WINDOW_H, WINDOW_W, 3), dtype=np.uint8)

        # peer tiles
        with peer_lock:
            frames = list(peer_frames.values())
            nicks  = list(peer_frames.keys())

        if frames:
            n      = len(frames)
            tile_w = WINDOW_W // n
            for i, f in enumerate(frames):
                resized = cv2.resize(f, (tile_w, video_h))
                canvas[:video_h, i * tile_w:(i + 1) * tile_w] = resized
                cv2.putText(canvas, nicks[i],
                            (i * tile_w + 8, 28),
                            cv2.FONT_HERSHEY_SIMPLEX, 0.7,
                            (255, 255, 255), 2, cv2.LINE_AA)
        else:
            cv2.putText(canvas, "Waiting for peers to connect...",
                        (WINDOW_W // 2 - 190, video_h // 2),
                        cv2.FONT_HERSHEY_SIMPLEX, 0.7,
                        (180, 180, 180), 1, cv2.LINE_AA)

        # picture-in-picture (self-view)
        with my_lock:
            local = my_frame[0]
        if local is not None:
            pip = cv2.resize(local, (PIP_W, PIP_H))
            x0  = WINDOW_W - PIP_W - PIP_MARGIN
            y0  = video_h  - PIP_H - PIP_MARGIN
            cv2.rectangle(canvas,
                          (x0 - 2, y0 - 2),
                          (x0 + PIP_W + 2, y0 + PIP_H + 2),
                          (255, 255, 255), 2)
            canvas[y0:y0 + PIP_H, x0:x0 + PIP_W] = pip
            cv2.putText(canvas, my_nick,
                        (x0 + 4, y0 + PIP_H - 6),
                        cv2.FONT_HERSHEY_SIMPLEX, 0.45,
                        (200, 200, 200), 1, cv2.LINE_AA)

        # status bar
        cv2.rectangle(canvas, (0, video_h), (WINDOW_W, WINDOW_H),
                      (40, 40, 40), -1)
        status = (f"Session: {session_id}   |   You: {my_nick}   |   "
                  f"Peers: {len(frames)}   |   Press Q or close window to leave")
        cv2.putText(canvas, status,
                    (10, video_h + 26),
                    cv2.FONT_HERSHEY_SIMPLEX, 0.5,
                    (200, 200, 200), 1, cv2.LINE_AA)
        return canvas

    # ── Main loop: OpenCV window (MUST be on this process's main thread) ───────
    win_name = f"Video Call - {session_id}"
    cv2.namedWindow(win_name, cv2.WINDOW_NORMAL)
    cv2.resizeWindow(win_name, WINDOW_W, WINDOW_H)

    wait_ms = max(1, int(FPS_DELAY * 1000))

    while running[0]:
        canvas = build_frame()
        cv2.imshow(win_name, canvas)

        key = cv2.waitKey(wait_ms) & 0xFF
        if key in (ord('q'), ord('Q'), 27):     # Q or Escape = leave
            running[0] = False
            break

        try:
            if cv2.getWindowProperty(win_name, cv2.WND_PROP_VISIBLE) < 1:
                running[0] = False
                break
        except Exception:
            running[0] = False
            break

    cv2.destroyAllWindows()
    udp_sock.close()
    try:
        evt_queue.put_nowait({"event": "closed"})   # tell chat client we exited
    except Exception:
        pass


# ══════════════════════════════════════════════════════════════════════════════
#  CHAT CLIENT  –  everything below is the original chat client logic
# ══════════════════════════════════════════════════════════════════════════════

class Stats:  # track session statistics for summary report
    def __init__(self):
        self.rooms_joined = 0   # counts room join/leave operations
        self.chat_sent    = 0   # counts chat messages sent
        self.chat_rcv     = 0   # counts chat messages received
        self.pm_sent      = 0   # counts private messages sent
        self.pm_rcv       = 0   # counts private messages received
        self.char_sent    = 0   # counts characters sent in chat
        self.char_rcv     = 0   # counts characters received in chat

# ── Video process handles (one active call at a time) ─────────────────────────
_vid_proc      = None                        # multiprocessing.Process handle
_vid_cmd_q     = None                        # Queue: chat client → video window
_vid_evt_q     = None                        # Queue: video window → chat client
_vid_udp_port  = None                        # multiprocessing.Value holding UDP port
_vid_lock      = threading.Lock()            # protects the above four globals

# ── Framing helpers ────────────────────────────────────────────────────────────
def send_framed(sock, obj):
    try:
        body   = json.dumps(obj).encode("utf-8")   # convert object to JSON bytes
        header = struct.pack("!I", len(body))      # pack message length (4 bytes, big-endian)
        sock.sendall(header + body)                # send header + body over socket
        return True                               # indicate success
    except Exception:
        return False                              # indicate failure

def recv_framed(sock):
    header = b""                                  # buffer for 4-byte header
    while len(header) < 4:                        # ensure full header is read
        chunk = sock.recv(4 - len(header))        # receive remaining bytes
        if not chunk:                             # connection closed
            return None
        header += chunk                           # append received bytes

    length = struct.unpack("!I", header)[0]       # unpack message length

    if length == 0 or length > MAX_MSG_SIZE:      # validate message size
        return None

    body = b""                                   # buffer for message body
    while len(body) < length:                     # read full message body
        chunk = sock.recv(length - len(body))     # receive remaining bytes
        if not chunk:                             # connection closed
            return None
        body += chunk                             # append data

    try:
        return json.loads(body.decode("utf-8"))   # decode JSON into dict
    except Exception:
        return None                               # return None on decode failure

# ── Display helpers ────────────────────────────────────────────────────────────
def now_str():
    return datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")  # current timestamp string

def print_chat(room, sender, text):
    print(f"\r> {now_str()} :: [{room}] {sender}: {text}")        # print room message

def print_pm(sender, text):
    print(f"\r> {now_str()} :: [PM from {sender}] {text}")        # print private message

def print_system(message):
    print(f"\r> {now_str()} :: * {message}")                      # print system message

# ── Video window management ────────────────────────────────────────────────────
def _send_to_video(cmd_dict):
    """Send a command dict to the video window process."""
    with _vid_lock:
        q = _vid_cmd_q
    if q is not None:
        try:
            q.put_nowait(cmd_dict)
        except Exception:
            pass

def launch_video_window(session_id, my_nick):
    """Spawn the video window as a separate process and return its UDP port."""
    global _vid_proc, _vid_cmd_q, _vid_evt_q, _vid_udp_port

    if not VIDEO_AVAILABLE:
        print_system("OpenCV not installed. Run: pip install opencv-python numpy")
        return 0

    cmd_q     = multiprocessing.Queue()
    evt_q     = multiprocessing.Queue()
    udp_val   = multiprocessing.Value('i', 0)   # child writes its UDP port here

    proc = multiprocessing.Process(
        target=_video_window_process,
        args=(cmd_q, evt_q, udp_val, session_id, my_nick),
        daemon=True,
    )
    proc.start()

    # Wait up to 3 s for the child to bind its UDP socket and report the port
    deadline = time.time() + 3.0
    while time.time() < deadline:
        if udp_val.value != 0:
            break
        time.sleep(0.05)

    with _vid_lock:
        _vid_proc     = proc
        _vid_cmd_q    = cmd_q
        _vid_evt_q    = evt_q
        _vid_udp_port = udp_val

    return udp_val.value    # the UDP port the video window is listening on

def stop_video_window():
    """Shut down the video window process."""
    global _vid_proc, _vid_cmd_q, _vid_evt_q, _vid_udp_port
    with _vid_lock:
        proc  = _vid_proc
        cmd_q = _vid_cmd_q
        _vid_proc     = None
        _vid_cmd_q    = None
        _vid_evt_q    = None
        _vid_udp_port = None
    if proc is not None:
        try:
            cmd_q.put_nowait({"cmd": "quit"})
        except Exception:
            pass
        proc.join(timeout=2)
        if proc.is_alive():
            proc.terminate()

def video_evt_watcher(sock, nickname, client_id, current_room, running):
    """
    Background thread: watches for the 'closed' event from the video window
    (user clicked X or pressed Q) and automatically sends /video leave to server.
    """
    while running[0]:
        with _vid_lock:
            q = _vid_evt_q
        if q is None:
            time.sleep(0.2)
            continue
        try:
            evt = q.get(timeout=0.3)
            if evt.get("event") == "closed":
                print_system("Video window closed – leaving video session.")
                send_framed(sock, {
                    "type":      "text",
                    "room":      current_room[0],
                    "nickname":  nickname,
                    "clientID":  client_id,
                    "text":      "/video leave",
                    "timestamp": now_str(),
                })
        except Exception:
            pass    # queue empty or timeout – keep looping

# ── Receive thread ─────────────────────────────────────────────────────────────
def receive_thread(sock, stats, current_room, running, nickname):
    while running[0]:                              # loop while client is active
        msg = recv_framed(sock)                   # receive next message from server
        if msg is None:
            if running[0]:
                print_system("Disconnected from server.")
            running[0] = False
            break

        msg_type = msg.get("type", "")

        if msg_type == "deliver":                 # room chat message
            room   = msg.get("room", current_room[0])
            sender = msg.get("from", "?")
            text   = msg.get("text", "")
            print_chat(room, sender, text)
            stats.chat_rcv += 1
            stats.char_rcv += len(text)

        elif msg_type == "pm":                    # private message
            sender = msg.get("from", "?")
            text   = msg.get("text", "")
            print_pm(sender, text)
            stats.pm_rcv += 1

        elif msg_type == "system":                # system notification
            message = msg.get("message", "")
            print_system(message)
            m = re.match(r"joined room (\S+)", message)
            if m:
                current_room[0] = m.group(1)
                stats.rooms_joined += 1

        elif msg_type == "history":               # room history
            room     = msg.get("room", current_room[0])
            messages = msg.get("messages", [])
            if messages:
                print_system(f"--- History for {room} ---")
                for entry in messages:
                    print_chat(room, entry.get("from", "?"), entry.get("text", ""))
                print_system(f"--- End of history ---")

        elif msg_type == "ok":
            current_room[0] = msg.get("room", "lobby")

        elif msg_type == "error":
            print_system(f"ERROR: {msg.get('message', '')}")

        # ── Video session messages ─────────────────────────────────────────────

        elif msg_type == "video_started":
            # We are the host – open the video window (shows "Waiting..." until guests join)
            sid = msg.get("session_id", "?")
            print_system(msg.get("message", f"Video session {sid} started."))
            udp_port = launch_video_window(sid, nickname)
            if udp_port:
                send_framed(sock, {
                "type": "video_udp_ready",
                "udp_port": udp_port})

        elif msg_type == "video_invite":
            sid = msg.get("session_id", "?")
            frm = msg.get("from", "?")
            print_system(msg.get("message",
                f"{frm} invites you to a video call ({sid}). "
                f"Type /video join {sid} to accept or /video decline {sid} to decline."))

        elif msg_type == "video_joined":
            # We joined a session – open window and register existing peers
            sid   = msg.get("session_id", "?")
            peers = msg.get("peers", {})
            print_system(msg.get("message", f"Joined video session {sid}."))
            udp_port = launch_video_window(sid, nickname)
            if udp_port:
                send_framed(sock, {
                    "type": "video_udp_ready",
                    "udp_port": udp_port
                    })
                for peer_nick, info in peers.items():
                    _send_to_video({
                    "cmd": "add_peer",
                    "nick": peer_nick,
                    "ip": info["ip"],
                    "udp_port": info["udp_port"]
                    })

        elif msg_type == "video_peer_joined":
            nick     = msg.get("nickname", "?")
            peer_ip  = msg.get("ip", "")
            peer_udp = msg.get("udp_port", 0)   # ✅ GET PEER PORT FROM SERVER

            print_system(msg.get("message", f"{nick} joined the video call."))
            _send_to_video({
                "cmd": "add_peer",
                  "nick": nick,
                    "ip": peer_ip,
                    "udp_port": peer_udp})

        elif msg_type == "video_moved":
            print_system(msg.get("message", "You were moved to another room."))
            stop_video_window()

        elif msg_type == "video_kicked":
            print_system(msg.get("message", "You were removed from the video session."))
            stop_video_window()

        elif msg_type == "video_ended":
            print_system(msg.get("message", "Video session ended."))
            stop_video_window()

# ── Ping thread ────────────────────────────────────────────────────────────────
def ping_thread(sock, nickname, client_id, running):  # sends periodic pings to keep connection alive
    while running[0]:
        time.sleep(PING_INTERVAL)
        if not running[0]:
            break
        ping = {
            "type":      "ping",
            "nickname":  nickname,
            "clientID":  client_id,
            "timestamp": now_str()
        }
        if not send_framed(sock, ping):
            running[0] = False
            break

# ── Main ───────────────────────────────────────────────────────────────────────
def main():
    args = sys.argv[1:]                          # extract command-line arguments

    if len(args) < 1 or not args[0]:
        print("ERR - arg 1"); sys.exit(1)        # validate hostname
    if len(args) < 2:
        print("ERR - arg 2"); sys.exit(1)        # validate port
    if len(args) < 3 or not args[2]:
        print("ERR - arg 3"); sys.exit(1)        # validate nickname
    if len(args) < 4 or not args[3]:
        print("ERR - arg 4"); sys.exit(1)        # validate client ID

    hostname  = args[0]                          # assign hostname
    port_str  = args[1]                          # assign port string
    nickname  = args[2]                          # assign nickname
    client_id = args[3]                          # assign client ID

    try:
        port = int(port_str)
        if port <= 0 or port >= 65536:
            raise ValueError
    except ValueError:
        print("ERR - arg 2"); sys.exit(1)

    try:
        server_ip = socket.gethostbyname(hostname)
    except socket.gaierror:
        print("ERR - arg 1"); sys.exit(1)

    start_time = datetime.datetime.now()
    print(f"ChatClient started with server IP: {server_ip}, port: {port}, "
          f"nickname: {nickname}, client ID: {client_id}, "
          f"Date/Time: {start_time.strftime('%Y-%m-%d %H:%M:%S')}")

    try:
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)  # create TCP socket
        sock.connect((server_ip, port))
    except Exception as e:
        print(f"ERR - cannot connect to server: {e}")
        sys.exit(1)

    reg = {                                       # registration message
        "type":      "register",
        "nickname":  nickname,
        "clientID":  client_id,
        "timestamp": now_str()
    }
    if not send_framed(sock, reg):
        print("ERR - failed to send registration")
        sys.exit(1)

    stats        = Stats()
    current_room = ["lobby"]                     # mutable so threads can update it
    running      = [True]                        # mutable running flag

    # receive thread – handles all incoming server messages
    rx = threading.Thread(target=receive_thread,
                          args=(sock, stats, current_room, running, nickname),
                          daemon=True)
    rx.start()

    # ping thread – sends keepalive pings every PING_INTERVAL seconds
    pg = threading.Thread(target=ping_thread,
                          args=(sock, nickname, client_id, running),
                          daemon=True)
    pg.start()

    # video event watcher – detects when user closes the video window
    vw = threading.Thread(target=video_evt_watcher,
                          args=(sock, nickname, client_id, current_room, running),
                          daemon=True)
    vw.start()

    try:
        while running[0]:                        # main input loop
            try:
                line = input("> ")              # show > prompt; video lives in its own process
            except EOFError:
                break

            if not running[0]:
                break

            text = line.strip()
            if not text:
                continue

            out_msg = {                          # default outgoing message
                "type":      "text",
                "room":      current_room[0],
                "nickname":  nickname,
                "clientID":  client_id,
                "text":      text,
                "timestamp": now_str()
            }

            if text.startswith("/"):             # command handling
                parts = text.split()
                cmd   = parts[0].lower()

                if cmd == "/disconnect":
                    disc = {
                        "type":      "disconnect",
                        "nickname":  nickname,
                        "clientID":  client_id,
                        "timestamp": now_str()
                    }
                    send_framed(sock, disc)
                    running[0] = False
                    break

                if cmd == "/msg" and len(parts) >= 3:
                    stats.pm_sent += 1           # track private message sent

                if cmd == "/video":
                    sub = parts[1].lower() if len(parts) > 1 else "start"
                    if sub in ("start", "video", "join") and not VIDEO_AVAILABLE:
                        print_system("WARNING: OpenCV not installed. "
                                     "Run: pip install opencv-python")

                send_framed(sock, out_msg)

            else:
                stats.chat_sent += 1
                stats.char_sent += len(text)
                send_framed(sock, out_msg)

    except KeyboardInterrupt:
        pass

    running[0] = False
    stop_video_window()                          # shut down video process if running

    try:
        disc = {                                 # graceful disconnect
            "type":      "disconnect",
            "nickname":  nickname,
            "clientID":  client_id,
            "timestamp": now_str()
        }
        send_framed(sock, disc)
    except Exception:
        pass

    try:
        sock.close()
    except Exception:
        pass

    end_time = datetime.datetime.now()
    print(
        f"Summary: "
        f"start:{start_time.strftime('%Y-%m-%d %H:%M:%S')}, "
        f"end:{end_time.strftime('%Y-%m-%d %H:%M:%S')}, "
        f"room:{current_room[0]}, "
        f"rooms joined:{stats.rooms_joined}, "
        f"chat sent:{stats.chat_sent}, "
        f"chat rcv:{stats.chat_rcv}, "
        f"pm sent:{stats.pm_sent}, "
        f"pm rcv:{stats.pm_rcv}, "
        f"char sent:{stats.char_sent}, "
        f"char rcv:{stats.char_rcv}"
    )

if __name__ == "__main__":
    multiprocessing.freeze_support()             # required for Windows if ever packaged as .exe
    main()
