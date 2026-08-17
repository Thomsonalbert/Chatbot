# Albert Thomson
# CMSC 440 Programming Assignment 1
# ChatServer.py


import socket              # provides networking functionality for TCP connections
import threading           # allows concurrent execution using threads
import json                # used to serialize and deserialize messages
import struct              # used for packing/unpacking binary data (message framing)
import sys                 # provides access to command-line arguments and exit
import time                # used for delays (ping interval)
import datetime            # used for timestamps
import re                  # used for pattern matching (detecting room joins)

MAX_MSG_SIZE      = 65536   # maximum allowed message body size in bytes
HISTORY_LIMIT     = 20      # number of past messages to keep per room
HEARTBEAT_TIMEOUT = 30      # seconds of silence before a client is timed out
DEFAULT_ROOM      = "lobby" # every client starts in this room

def now_str():
    return datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S") # return current time as a formatted string

def send_framed(sock, obj):
    try:
        body = json.dumps(obj).encode("utf-8")          # serialize the object to a UTF-8 JSON byte string
        sock.sendall(struct.pack("!I", len(body)) + body) # prepend 4-byte length header and send all bytes
        return True  # report success
    except Exception:
        return False # report failure (e.g. broken connection)

def recv_framed(sock):
    header = b""                        # accumulator for the 4-byte length header
    while len(header) < 4:             # keep reading until we have all 4 header bytes
        chunk = sock.recv(4 - len(header)) # read however many bytes are still missing
        if not chunk:                  # empty read means the connection was closed
            return None
        header += chunk                # append the received bytes to the header

    length = struct.unpack("!I", header)[0]    # decode the 4-byte big-endian integer to get body length
    if length == 0 or length > MAX_MSG_SIZE:   # reject empty or oversized messages
        return None

    body = b""                          # accumulator for the message body
    while len(body) < length:          # keep reading until we have the full body
        chunk = sock.recv(length - len(body)) # read only as many bytes as are still missing
        if not chunk:                  # empty read means the connection was closed
            return None
        body += chunk                  # append received bytes to the body

    try:
        return json.loads(body.decode("utf-8")) # decode body bytes and parse JSON into a dict
    except Exception:
        return None # return None if JSON parsing fails

def make_system(text):
    # build a system notification message dict with a > prefix
    return {"type": "system", "message": f"> {text}", "timestamp": now_str()}

def make_error(text):
    # build an error message dict with a > prefix
    return {"type": "error", "message": f"> {text}", "timestamp": now_str()}

def make_deliver(room, from_nick, text, timestamp):
    # build a chat delivery message dict with a > prefix on the text
    return {"type": "deliver", "room": room, "from": from_nick,
            "text": f"> {text}", "timestamp": timestamp}

def make_history(room, messages):
    # build a history payload; prefix each stored message text with >
    prefixed = [
        {**m, "text": f"> {m['text']}"} if "text" in m else m  # add > to text field if present
        for m in messages
    ]
    return {"type": "history", "room": room,
            "messages": prefixed, "timestamp": now_str()}

lock         = threading.Lock()            # global mutex protecting all shared state below
clients      = {}                          # nickname -> ClientInfo; tracks every connected client
rooms        = {DEFAULT_ROOM: []}          # room_name -> [nickname, ...]; tracks room membership
room_history = {DEFAULT_ROOM: []}         # room_name -> [{from,text,timestamp}]; per-room message history

# ── Video session state ────────────────────────────────────────────────────────
# video_sessions: session_id -> {host, room, participants: [nick,...], invited: [nick,...]}
video_sessions = {}                        # active video call sessions
nick_to_session = {}                       # nickname -> session_id (reverse lookup)
_vid_counter    = 0                        # monotonic counter for unique session IDs

def _new_session_id():
    global _vid_counter
    _vid_counter += 1
    return f"vid{_vid_counter}"

class ClientInfo:
    def __init__(self, sock, addr, nickname, client_id):
        self.sock           = sock          # the client's TCP socket
        self.addr           = addr          # (ip, port) tuple of the client
        self.nickname       = nickname      # the client's chosen display name
        self.client_id      = client_id     # unique ID string provided at registration
        self.room           = DEFAULT_ROOM  # current room; starts in lobby
        self.last_seen      = time.time()   # timestamp of last received message, used for heartbeat
        self.udp_video_port = 0             # real UDP port for video streaming (set via video_udp_ready)

def ensure_room(name):
    if name not in rooms:              # only create if the room doesn't already exist
        rooms[name]        = []        # initialise empty member list for the new room
        room_history[name] = []        # initialise empty history list for the new room

def add_to_room(nick, room):
    ensure_room(room)                 # create room if it doesn't exist yet
    if nick not in rooms[room]:        # avoid duplicate entries
        rooms[room].append(nick)       # add nickname to the room's member list

def remove_from_room(nick, room):
    if room in rooms and nick in rooms[room]: # only remove if the room and member both exist
        rooms[room].remove(nick)              # remove nickname from the room's member list

def append_history(room, from_nick, text, timestamp):
    ensure_room(room)                                                        # ensure room exists before appending
    room_history[room].append({"from": from_nick, "text": text, "timestamp": timestamp}) # store the new message
    if len(room_history[room]) > HISTORY_LIMIT:                              # trim history if it exceeds the cap
        room_history[room] = room_history[room][-HISTORY_LIMIT:]             # keep only the most recent messages

def collect_sockets(room, exclude_nick=None):
    result = []
    for nick in list(rooms.get(room, [])):   # iterate a snapshot of the room's member list
        if nick == exclude_nick:             # skip the excluded nickname (e.g. the sender)
            continue
        info = clients.get(nick)            # look up the ClientInfo for this nickname
        if info:
            result.append((nick, info.sock)) # collect the (nickname, socket) pair
    return result

def disconnect_client(nickname, reason="disconnected"):
    """
    Remove client from state, then (outside the lock) notify room and close socket.
    Safe to call from any thread, with or without the lock NOT held.
    """
    with lock:
        info = clients.pop(nickname, None)  # remove the client from the registry; None if already gone
        if info is None:
            return                          # client was already removed, nothing to do
        old_room = info.room                # remember which room the client was in
        remove_from_room(nickname, old_room) # remove the client from that room's member list
        notify_targets = collect_sockets(old_room) # gather remaining roommates to notify

        # ── Video session cleanup on disconnect ────────────────────────────────
        vid_sid        = nick_to_session.pop(nickname, None)
        video_end_data = None
        if vid_sid and vid_sid in video_sessions:
            sess = video_sessions[vid_sid]
            if nickname in sess["participants"]:
                sess["participants"].remove(nickname)
            if sess["host"] == nickname:
                # host left → end the entire session, return everyone else to lobby
                participants = list(sess["participants"])
                vid_room     = sess["room"]
                for nick in participants:
                    nick_to_session.pop(nick, None)
                    remove_from_room(nick, vid_room)
                    add_to_room(nick, DEFAULT_ROOM)
                    if nick in clients:
                        clients[nick].room = DEFAULT_ROOM
                del video_sessions[vid_sid]
                lob_history  = list(room_history.get(DEFAULT_ROOM, []))
                vid_sockets  = [(n, clients[n].sock) for n in participants if n in clients]
                video_end_data = (participants, vid_sockets, lob_history, vid_sid)
            elif not sess["participants"]:
                del video_sessions[vid_sid]   # empty session – clean up

    note = make_system(f"{nickname} has left the room.") # build the departure notification
    for _, s in notify_targets:
        send_framed(s, note)               # send departure notice to every remaining roommate

    # Notify video session members if host disconnected
    if video_end_data:
        participants, vid_sockets, lob_history, vid_sid = video_end_data
        end_msg = {
            "type":    "video_ended",
            "message": f"Video session {vid_sid} ended because the host ({nickname}) disconnected. "
                       "Returning to lobby.",
            "timestamp": now_str(),
        }
        for nick, s in vid_sockets:
            send_framed(s, end_msg)
            send_framed(s, make_system(f"joined room {DEFAULT_ROOM}"))
            send_framed(s, {"type": "history", "room": DEFAULT_ROOM,
                            "messages": lob_history, "timestamp": now_str()})

    print(f"> {now_str()} :: {nickname}: {reason}.") # log the disconnection server-side
    try:
        info.sock.close()                  # close the client's socket to free the resource
    except Exception:
        pass                               # ignore errors if the socket is already closed

def handle_join(info, parts):
    if len(parts) < 2:                     # /join requires a room name argument
        send_framed(info.sock, make_error("Usage: /join <room>"))
        return

    new_room = parts[1]                    # extract the target room name from the command
    if not re.match(r'^[A-Za-z0-9_\-]{1,20}$', new_room): # validate room name format
        send_framed(info.sock, make_error(
            "Invalid room name. Use 1-20 chars: letters, digits, _ or -."))
        return

    with lock:
        old_room = info.room               # remember the client's current room
        if old_room == new_room:
            already = True                 # client is already in the requested room
        else:
            already = False
            remove_from_room(info.nickname, old_room) # leave the old room
            ensure_room(new_room)                     # create the new room if needed
            add_to_room(info.nickname, new_room)      # add client to the new room
            info.room        = new_room                # update client's current room
            old_targets      = collect_sockets(old_room)                        # who to notify in old room
            new_targets      = collect_sockets(new_room, exclude_nick=info.nickname) # who to notify in new room
            history          = list(room_history.get(new_room, []))              # snapshot of new room's history

    if already:
        send_framed(info.sock, make_system(f"You are already in room {new_room}.")) # inform client they're already here
        return

    for _, s in old_targets:
        send_framed(s, make_system(f"{info.nickname} has left the room.")) # notify old room of departure
    for _, s in new_targets:
        send_framed(s, make_system(f"{info.nickname} has joined the room.")) # notify new room of arrival

    send_framed(info.sock, make_system(f"joined room {new_room}"))    # confirm room join to the client
    send_framed(info.sock, make_history(new_room, history))            # send the new room's message history

    print(f"> {now_str()} :: {info.nickname}: joined room {new_room}.")
    print(f"> HistoryDelivered: Room:{new_room}, To:{info.nickname}, Count:{len(history)}")

def handle_leave(info):
    with lock:
        old_room = info.room               # remember the client's current room
        if old_room == DEFAULT_ROOM:
            already = True                 # client is already in the lobby; nothing to leave
        else:
            already = False
            remove_from_room(info.nickname, old_room) # leave the current room
            add_to_room(info.nickname, DEFAULT_ROOM)  # move client back to the lobby
            info.room    = DEFAULT_ROOM                # update client's room to lobby
            old_targets  = collect_sockets(old_room)                            # who to notify in old room
            lob_targets  = collect_sockets(DEFAULT_ROOM, exclude_nick=info.nickname) # who to notify in lobby
            history      = list(room_history.get(DEFAULT_ROOM, []))              # snapshot of lobby history

    if already:
        send_framed(info.sock, make_system("You are already in lobby.")) # inform client they're already in lobby
        return

    for _, s in old_targets:
        send_framed(s, make_system(f"{info.nickname} has left the room.")) # notify old room of departure
    for _, s in lob_targets:
        send_framed(s, make_system(f"{info.nickname} has joined the room.")) # notify lobby of arrival

    send_framed(info.sock, make_system(f"joined room {DEFAULT_ROOM}"))  # confirm lobby join to the client
    send_framed(info.sock, make_history(DEFAULT_ROOM, history))          # send lobby message history

    print(f"> {now_str()} :: {info.nickname}: joined room {DEFAULT_ROOM}.")
    print(f"> HistoryDelivered: Room:{DEFAULT_ROOM}, To:{info.nickname}, Count:{len(history)}")

def handle_rooms(info):
    with lock:
        active = [r for r, members in rooms.items() if members] # collect only rooms that have at least one member
    send_framed(info.sock, make_system(
        "Active rooms: " + (", ".join(active) if active else "(none)"))) # send the room list to the client

def handle_who(info, parts):
    if len(parts) < 2:                     # /who requires a room name argument
        send_framed(info.sock, make_error("Usage: /who <room>"))
        return
    target_room = parts[1]                 # extract the target room name from the command
    with lock:
        members = list(rooms.get(target_room, [])) # snapshot of the room's current member list
    if members:
        send_framed(info.sock, make_system(f"Users in {target_room}: {', '.join(members)}")) # list members
    else:
        send_framed(info.sock, make_system(f"Room '{target_room}' is empty or does not exist.")) # room not found or empty

def handle_msg(info, parts, full_text):
    if len(parts) < 3:                     # /msg requires both a target nickname and message text
        send_framed(info.sock, make_error("Usage: /msg <nickname> <text>"))
        return

    target_nick = parts[1]                 # the recipient's nickname
    prefix = f"/msg {target_nick} "
    text   = full_text[len(prefix):] if full_text.startswith(prefix) else " ".join(parts[2:]) # extract just the message text

    with lock:
        target      = clients.get(target_nick)        # look up the recipient's ClientInfo
        target_sock = target.sock if target else None  # get the recipient's socket if they exist

    if target_sock is None:
        send_framed(info.sock, make_error(f"User '{target_nick}' not found.")) # recipient is not connected
        return

    pm = {"type": "pm", "from": info.nickname, "text": f"> {text}", "timestamp": now_str()} # build PM with > prefix
    ok = send_framed(target_sock, pm)      # attempt to deliver the private message

    if ok:
        print(f"> PrivateDelivered: From:{info.nickname}, To:{target_nick}, "
              f"Date/Time:{now_str()}, Msg-Size:{len(text.encode('utf-8'))}") # log successful PM delivery
        send_framed(info.sock, make_system(f"PM sent to {target_nick}.")) # confirm delivery to sender
    else:
        send_framed(info.sock, make_error("Failed to deliver PM.")) # inform sender that delivery failed

def handle_nick(info, parts):
    if len(parts) < 2:                     # /nick requires a new nickname argument
        send_framed(info.sock, make_error("Usage: /nick <newnick>"))
        return

    new_nick = parts[1]                    # the desired new nickname
    with lock:
        if new_nick in clients:
            taken = True                   # the new nickname is already in use
        else:
            taken    = False
            old_nick = info.nickname       # remember the old nickname for logging and notification
            room     = info.room           # current room, needed to notify roommates
            clients[new_nick] = clients.pop(old_nick) # re-key the client registry entry under the new nickname
            info.nickname     = new_nick   # update the ClientInfo object
            if old_nick in rooms.get(room, []):
                idx = rooms[room].index(old_nick)  # find the old nickname's position in the room list
                rooms[room][idx] = new_nick         # replace it with the new nickname in-place
            room_targets = collect_sockets(room)  # gather all roommates to notify of the change

    if taken:
        send_framed(info.sock, make_error(f"Nickname '{new_nick}' is already taken.")) # reject duplicate nickname
        return

    note = make_system(f"{old_nick} is now known as {new_nick}.") # build the rename notification
    for _, s in room_targets:
        send_framed(s, note)               # broadcast rename to all roommates

    print(f"> {now_str()} :: {old_nick}: changed nickname to {new_nick}.") # log the nickname change server-side
    send_framed(info.sock, make_system(f"Nickname changed to {new_nick}.")) # confirm rename to the client


def handle_video(info, parts):
    """
    /video                        – start a new video session (host)
    /video invite <nick>          – invite someone to your active session
    /video join <session_id>      – accept an invitation
    /video decline <session_id>   – decline an invitation
    /video move <nick> <room>     – host moves a participant to another room
    /video kick <nick>            – host removes a participant from the session
    /video end                    – host ends the entire session
    /video leave                  – leave a session you are in (non-host)
    /video list                   – list active video sessions
    """
    sub = parts[1].lower() if len(parts) > 1 else "start"

    # ── /video  or  /video start ───────────────────────────────────────────────
    if sub in ("start", "video"):
        with lock:
            if info.nickname in nick_to_session:
                sid = nick_to_session[info.nickname]
                send_framed(info.sock,
                    make_error(f"You are already in video session {sid}. Use /video end or /video leave first."))
                return
            sid      = _new_session_id()
            vid_room = f"video-{sid}"
            ensure_room(vid_room)
            session  = {
                "host":         info.nickname,
                "room":         vid_room,
                "participants": [info.nickname],
                "invited":      [],
            }
            video_sessions[sid]               = session
            nick_to_session[info.nickname]    = sid
            # move host into the video room
            remove_from_room(info.nickname, info.room)
            old_targets = collect_sockets(info.room)
            add_to_room(info.nickname, vid_room)
            old_room   = info.room
            info.room  = vid_room
            new_history = list(room_history.get(vid_room, []))

        for _, s in old_targets:
            send_framed(s, make_system(f"{info.nickname} has left the room to start a video session."))
        send_framed(info.sock, make_system(f"joined room {vid_room}"))
        send_framed(info.sock, make_history(vid_room, new_history))
        send_framed(info.sock, {
            "type":       "video_started",
            "session_id": sid,
            "room":       vid_room,
            "message":    f"Video session {sid} started. You are the host. "
                          f"Use /video invite <nick> to invite others.",
            "timestamp":  now_str(),
        })
        print(f"> {now_str()} :: {info.nickname}: started video session {sid} in room {vid_room}.")
        return

    # ── /video list ────────────────────────────────────────────────────────────
    if sub == "list":
        with lock:
            if not video_sessions:
                send_framed(info.sock, make_system("No active video sessions."))
                return
            lines = []
            for sid, sess in video_sessions.items():
                p_list = ", ".join(sess["participants"])
                lines.append(f"{sid} (host: {sess['host']}, room: {sess['room']}, participants: {p_list})")
        send_framed(info.sock, make_system("Active video sessions:\n" + "\n".join(lines)))
        return

    # ── /video invite <nick> ───────────────────────────────────────────────────
    if sub == "invite":
        if len(parts) < 3:
            send_framed(info.sock, make_error("Usage: /video invite <nickname>"))
            return
        target_nick = parts[2]
        with lock:
            sid = nick_to_session.get(info.nickname)
            if sid is None:
                send_framed(info.sock, make_error("You are not in a video session. Use /video to start one."))
                return
            sess = video_sessions[sid]
            if sess["host"] != info.nickname:
                send_framed(info.sock, make_error("Only the host can invite others."))
                return
            target = clients.get(target_nick)
            if target is None:
                send_framed(info.sock, make_error(f"User '{target_nick}' not found."))
                return
            if target_nick in sess["participants"]:
                send_framed(info.sock, make_error(f"{target_nick} is already in the session."))
                return
            if target_nick in sess["invited"]:
                send_framed(info.sock, make_error(f"{target_nick} has already been invited."))
                return
            sess["invited"].append(target_nick)
            target_sock = target.sock

        send_framed(target_sock, {
            "type":       "video_invite",
            "session_id": sid,
            "from":       info.nickname,
            "room":       sess["room"],
            "message":    f"{info.nickname} invites you to a video session ({sid}). "
                          f"Type /video join {sid} to accept or /video decline {sid} to decline.",
            "timestamp":  now_str(),
        })
        send_framed(info.sock, make_system(f"Invitation sent to {target_nick}."))
        print(f"> {now_str()} :: {info.nickname}: invited {target_nick} to video session {sid}.")
        return

    # ── /video join <session_id> ───────────────────────────────────────────────
    if sub == "join":
        if len(parts) < 3:
            send_framed(info.sock, make_error("Usage: /video join <session_id>"))
            return
        sid = parts[2]
        with lock:
            if info.nickname in nick_to_session:
                send_framed(info.sock,
                    make_error(f"You are already in a video session. Leave it first with /video leave."))
                return
            sess = video_sessions.get(sid)
            if sess is None:
                send_framed(info.sock, make_error(f"Video session '{sid}' not found."))
                return
            if info.nickname not in sess["invited"]:
                send_framed(info.sock, make_error("You have not been invited to this session."))
                return
            sess["invited"].remove(info.nickname)
            sess["participants"].append(info.nickname)
            nick_to_session[info.nickname] = sid
            vid_room    = sess["room"]
            old_room    = info.room
            old_targets = collect_sockets(old_room)
            new_targets = collect_sockets(vid_room, exclude_nick=info.nickname)
            remove_from_room(info.nickname, old_room)
            add_to_room(info.nickname, vid_room)
            info.room   = vid_room
            history     = list(room_history.get(vid_room, []))
            host_sock   = clients[sess["host"]].sock if sess["host"] in clients else None
            peer_ips = {
                nick: {
                    "ip": clients[nick].addr[0],
                    "udp_port": clients[nick].udp_video_port,
                    }
                    for nick in sess["participants"]
                    if nick in clients
                    and nick != info.nickname
                    and clients[nick].udp_video_port > 0   # ✅ ADD THIS
                    }

        for _, s in old_targets:
            send_framed(s, make_system(f"{info.nickname} has left the room to join a video session."))
        for _, s in new_targets:
            send_framed(s, make_system(f"{info.nickname} has joined the video session."))
        send_framed(info.sock, make_system(f"joined room {vid_room}"))
        send_framed(info.sock, make_history(vid_room, history))
        send_framed(info.sock, {
            "type":       "video_joined",
            "session_id": sid,
            "room":       vid_room,
            "peers":      peer_ips,
            "message":    f"You joined video session {sid}. Peers: {list(peer_ips.keys())}",
            "timestamp":  now_str(),
        })
        # notify ALL existing participants (not just host)
        with lock:
            participants = list(sess["participants"])
            
            for nick in participants:
                if nick == info.nickname:
                    continue  # skip the joining user
                
                peer = clients.get(nick)
                if peer:
                    send_framed(peer.sock, {
                        "type": "video_peer_joined",
                        "session_id": sid,
                        "nickname": info.nickname,
                        "ip": info.addr[0],
                        "udp_port": info.udp_video_port,
                        "message": f"{info.nickname} joined the video session.",
                        "timestamp": now_str(),
                        })
        print(f"> {now_str()} :: {info.nickname}: joined video session {sid}.")
        return

    # ── /video decline <session_id> ───────────────────────────────────────────
    if sub == "decline":
        if len(parts) < 3:
            send_framed(info.sock, make_error("Usage: /video decline <session_id>"))
            return
        sid = parts[2]
        with lock:
            sess = video_sessions.get(sid)
            if sess is None:
                send_framed(info.sock, make_error(f"Session '{sid}' not found."))
                return
            if info.nickname in sess["invited"]:
                sess["invited"].remove(info.nickname)
            host_sock = clients[sess["host"]].sock if sess["host"] in clients else None

        if host_sock:
            send_framed(host_sock, make_system(f"{info.nickname} declined your video invitation."))
        send_framed(info.sock, make_system(f"You declined the invitation to session {sid}."))
        return

    # ── /video move <nick> <room> ──────────────────────────────────────────────
    if sub == "move":
        if len(parts) < 4:
            send_framed(info.sock, make_error("Usage: /video move <nickname> <room>"))
            return
        target_nick = parts[2]
        dest_room   = parts[3]
        with lock:
            sid = nick_to_session.get(info.nickname)
            if sid is None:
                send_framed(info.sock, make_error("You are not in a video session."))
                return
            sess = video_sessions[sid]
            if sess["host"] != info.nickname:
                send_framed(info.sock, make_error("Only the host can move participants."))
                return
            if target_nick not in sess["participants"]:
                send_framed(info.sock, make_error(f"{target_nick} is not in your video session."))
                return
            if target_nick == info.nickname:
                send_framed(info.sock, make_error("You cannot move yourself; use /video end or /video leave."))
                return
            if not re.match(r'^[A-Za-z0-9_\-]{1,20}$', dest_room):
                send_framed(info.sock, make_error("Invalid room name."))
                return
            target     = clients.get(target_nick)
            if target is None:
                send_framed(info.sock, make_error(f"User '{target_nick}' not found."))
                return
            vid_room   = sess["room"]
            sess["participants"].remove(target_nick)
            del nick_to_session[target_nick]
            old_targets = collect_sockets(vid_room)
            remove_from_room(target_nick, vid_room)
            ensure_room(dest_room)
            add_to_room(target_nick, dest_room)
            target.room = dest_room
            dest_targets = collect_sockets(dest_room, exclude_nick=target_nick)
            dest_history = list(room_history.get(dest_room, []))
            target_sock  = target.sock

        for _, s in old_targets:
            send_framed(s, make_system(f"{target_nick} was moved out of the video session by the host."))
        for _, s in dest_targets:
            send_framed(s, make_system(f"{target_nick} has joined the room."))
        send_framed(target_sock, make_system(f"joined room {dest_room}"))
        send_framed(target_sock, make_history(dest_room, dest_history))
        send_framed(target_sock, {
            "type":    "video_moved",
            "room":    dest_room,
            "message": f"The host moved you to room {dest_room}.",
            "timestamp": now_str(),
        })
        send_framed(info.sock, make_system(f"Moved {target_nick} to room {dest_room}."))
        print(f"> {now_str()} :: {info.nickname}: moved {target_nick} to room {dest_room} (video session {sid}).")
        return

    # ── /video kick <nick> ────────────────────────────────────────────────────
    if sub == "kick":
        if len(parts) < 3:
            send_framed(info.sock, make_error("Usage: /video kick <nickname>"))
            return
        target_nick = parts[2]
        with lock:
            sid = nick_to_session.get(info.nickname)
            if sid is None:
                send_framed(info.sock, make_error("You are not in a video session."))
                return
            sess = video_sessions[sid]
            if sess["host"] != info.nickname:
                send_framed(info.sock, make_error("Only the host can kick participants."))
                return
            if target_nick not in sess["participants"] or target_nick == info.nickname:
                send_framed(info.sock, make_error(f"{target_nick} is not a participant you can kick."))
                return
            target  = clients.get(target_nick)
            vid_room = sess["room"]
            sess["participants"].remove(target_nick)
            del nick_to_session[target_nick]
            old_targets = collect_sockets(vid_room)
            remove_from_room(target_nick, vid_room)
            add_to_room(target_nick, DEFAULT_ROOM)
            lob_targets = collect_sockets(DEFAULT_ROOM, exclude_nick=target_nick)
            lob_history = list(room_history.get(DEFAULT_ROOM, []))
            if target:
                target.room = DEFAULT_ROOM
                target_sock = target.sock
            else:
                target_sock = None

        for _, s in old_targets:
            send_framed(s, make_system(f"{target_nick} was removed from the video session."))
        if target_sock:
            for _, s in lob_targets:
                send_framed(s, make_system(f"{target_nick} has joined the room."))
            send_framed(target_sock, make_system(f"joined room {DEFAULT_ROOM}"))
            send_framed(target_sock, make_history(DEFAULT_ROOM, lob_history))
            send_framed(target_sock, {
                "type":    "video_kicked",
                "message": "You were removed from the video session by the host.",
                "timestamp": now_str(),
            })
        send_framed(info.sock, make_system(f"{target_nick} was removed from the session."))
        print(f"> {now_str()} :: {info.nickname}: kicked {target_nick} from video session {sid}.")
        return

    # ── /video leave ───────────────────────────────────────────────────────────
    if sub == "leave":
        with lock:
            sid = nick_to_session.get(info.nickname)
            if sid is None:
                send_framed(info.sock, make_error("You are not in a video session."))
                return
            sess = video_sessions[sid]
            if sess["host"] == info.nickname:
                send_framed(info.sock,
                    make_error("You are the host. Use /video end to close the session, "
                               "or /video kick others first."))
                return
            vid_room = sess["room"]
            sess["participants"].remove(info.nickname)
            del nick_to_session[info.nickname]
            old_targets = collect_sockets(vid_room)
            remove_from_room(info.nickname, vid_room)
            add_to_room(info.nickname, DEFAULT_ROOM)
            lob_targets = collect_sockets(DEFAULT_ROOM, exclude_nick=info.nickname)
            lob_history = list(room_history.get(DEFAULT_ROOM, []))
            info.room   = DEFAULT_ROOM

        for _, s in old_targets:
            send_framed(s, make_system(f"{info.nickname} has left the video session."))
        for _, s in lob_targets:
            send_framed(s, make_system(f"{info.nickname} has joined the room."))
        send_framed(info.sock, make_system(f"joined room {DEFAULT_ROOM}"))
        send_framed(info.sock, make_history(DEFAULT_ROOM, lob_history))
        send_framed(info.sock, make_system("You left the video session and returned to lobby."))
        print(f"> {now_str()} :: {info.nickname}: left video session {sid}.")
        return

    # ── /video end ─────────────────────────────────────────────────────────────
    if sub == "end":
        with lock:
            sid = nick_to_session.get(info.nickname)
            if sid is None:
                send_framed(info.sock, make_error("You are not in a video session."))
                return
            sess = video_sessions[sid]
            if sess["host"] != info.nickname:
                send_framed(info.sock, make_error("Only the host can end the session. Use /video leave instead."))
                return
            participants = list(sess["participants"])
            vid_room     = sess["room"]
            # clean up session state
            for nick in participants:
                nick_to_session.pop(nick, None)
            del video_sessions[sid]
            # move everyone (including host) back to lobby
            vid_targets = collect_sockets(vid_room)
            for nick in participants:
                remove_from_room(nick, vid_room)
                add_to_room(nick, DEFAULT_ROOM)
                if nick in clients:
                    clients[nick].room = DEFAULT_ROOM
            lob_history = list(room_history.get(DEFAULT_ROOM, []))

        end_msg = {
            "type":    "video_ended",
            "message": f"Video session {sid} ended by the host. Returning to lobby.",
            "timestamp": now_str(),
        }
        for nick in participants:
            c = clients.get(nick)
            if c:
                send_framed(c.sock, end_msg)
                send_framed(c.sock, make_system(f"joined room {DEFAULT_ROOM}"))
                send_framed(c.sock, make_history(DEFAULT_ROOM, lob_history))
        send_framed(info.sock, make_system(f"Video session {sid} ended. Everyone returned to lobby."))
        print(f"> {now_str()} :: {info.nickname}: ended video session {sid}. "
              f"Participants: {', '.join(participants)}.")
        return

    # ── unknown sub-command ────────────────────────────────────────────────────
    send_framed(info.sock, make_error(
        "Unknown /video sub-command. Options: start | list | invite <nick> | "
        "join <id> | decline <id> | move <nick> <room> | kick <nick> | leave | end"))


def handle_chat(info, text, timestamp):
    with lock:
        room = info.room                                              # get the sender's current room
        append_history(room, info.nickname, text, timestamp)        # persist message to room history
        targets = collect_sockets(room, exclude_nick=info.nickname) # collect recipients (everyone but sender)

    msg = make_deliver(room, info.nickname, text, timestamp) # build the delivery packet (includes > prefix)
    recipients = []
    for nick, s in targets:
        if send_framed(s, msg):            # attempt to send to each recipient
            recipients.append(nick)        # track who actually received it

    ip, port = info.addr
    print(f"> Received: IP:{ip}, Port:{port}, Client-Nickname:{info.nickname}, "
          f"ClientID:{info.client_id}, Room:{room}, Date/Time:{now_str()}, "
          f"Msg-Size:{len(text.encode('utf-8'))}") # log the incoming chat message details
    print(f"> Delivered(Room={room}): " +
          (", ".join(recipients) if recipients else "(none)")) # log who received the message

def client_thread(sock, addr):
    ip, port = addr  # unpack the client's IP address and port number
    info     = None  # ClientInfo is None until registration succeeds

    try:
        msg = recv_framed(sock)                        # wait for the first message from the client
        if msg is None or msg.get("type") != "register": # first message must be a register packet
            sock.close()
            return

        nickname  = msg.get("nickname", "").strip()   # extract and clean the requested nickname
        client_id = msg.get("clientID",  "").strip()  # extract and clean the client ID
        if not nickname or not client_id:             # both fields are required
            send_framed(sock, make_error("Invalid registration."))
            sock.close()
            return

        with lock:
            if nickname in clients:
                dup = True                            # nickname is already taken by another client
            else:
                dup           = False
                info          = ClientInfo(sock, addr, nickname, client_id) # create the client's state object
                clients[nickname] = info              # register the client in the global registry
                add_to_room(nickname, DEFAULT_ROOM)  # place the new client in the lobby
                lobby_targets = collect_sockets(DEFAULT_ROOM, exclude_nick=nickname) # collect lobby members to notify
                history       = list(room_history.get(DEFAULT_ROOM, []))              # snapshot of lobby history

        if dup:
            send_framed(sock, make_error(f"Nickname '{nickname}' is already taken.")) # reject duplicate nickname
            sock.close()
            return

        send_framed(sock, {"type": "ok", "message": "registered",
                           "room": DEFAULT_ROOM, "timestamp": now_str()}) # confirm successful registration
        print(f"> {now_str()} :: {nickname}: connected. (ClientID={client_id})") # log the new connection

        for _, s in lobby_targets:
            send_framed(s, make_system(f"{nickname} has joined the room.")) # notify existing lobby members

        send_framed(sock, make_system(f"joined room {DEFAULT_ROOM}")) # tell the new client they're in the lobby
        send_framed(sock, make_history(DEFAULT_ROOM, history))         # send the lobby's message history
        print(f"> {now_str()} :: {nickname}: joined room {DEFAULT_ROOM}.")
        print(f"> HistoryDelivered: Room:{DEFAULT_ROOM}, To:{nickname}, Count:{len(history)}")

        while True:
            msg = recv_framed(sock)  # block until the next message arrives
            if msg is None:
                break                # None means the connection was lost; exit the loop

            info.last_seen = time.time()       # update the heartbeat timestamp on every received message
            msg_type = msg.get("type", "")     # extract the message type field

            if msg_type == "ping":
                continue                        # ping is just a keepalive; no response needed

            if msg_type == "disconnect":
                disconnect_client(info.nickname) # client requested a clean disconnect
                return

            if msg_type == "video_udp_ready":
                # client reports its real video UDP port after launching the video window
                udp_port = int(msg.get("udp_port", 0))
                if udp_port:
                    info.udp_video_port = udp_port   # store for use in video_peer_joined messages
                    sid = nick_to_session.get(info.nickname)
                    if sid and sid in video_sessions:
                        sess = video_sessions[sid]
                        for nick in sess["participants"]:
                            if nick == info.nickname:
                                continue 
                            peer = clients.get(nick)
                            if peer:
                                send_framed(peer.sock, {
                                    "type": "video_peer_joined",
                                    "session_id": sid,
                                    "nickname": info.nickname,
                                    "ip": info.addr[0],
                                    "udp_port": info.udp_video_port,
                                    "message": f"{info.nickname} is ready for video.",
                                    "timestamp": now_str(),
                                    })
                                print(f"> {now_str()} :: {info.nickname}: video UDP port set to {udp_port}.")
                                continue

            if msg_type == "text":
                text      = msg.get("text", "")             # extract the message text
                timestamp = msg.get("timestamp", now_str()) # use client timestamp or fall back to server time

                parts = text.split() if text else []                                      # split into tokens for command parsing
                cmd   = parts[0].lower() if parts and text.startswith("/") else ""        # detect slash commands

                # Log Received for commands (handle_chat logs it for chat)
                if cmd:
                    with lock:
                        room = info.room       # fetch current room while holding the lock
                    print(f"> Received: IP:{ip}, Port:{port}, "
                          f"Client-Nickname:{info.nickname}, ClientID:{info.client_id}, "
                          f"Room:{room}, Date/Time:{now_str()}, "
                          f"Msg-Size:{len(text.encode('utf-8'))}") # log the incoming command

                if cmd == "/join":
                    handle_join(info, parts)      # process room-join request
                elif cmd == "/leave":
                    handle_leave(info)            # process room-leave request (return to lobby)
                elif cmd == "/rooms":
                    handle_rooms(info)            # process request to list active rooms
                elif cmd == "/who":
                    handle_who(info, parts)       # process request to list members of a room
                elif cmd == "/msg":
                    handle_msg(info, parts, text) # process private message request
                elif cmd == "/nick":
                    handle_nick(info, parts)      # process nickname-change request
                elif cmd == "/video":
                    handle_video(info, parts)         # process video session command
                elif cmd == "/disconnect":
                    disconnect_client(info.nickname) # process explicit disconnect command
                    return
                elif cmd:
                    # unknown command
                    send_framed(sock, make_error(f"Unknown command: {cmd}")) # reject unrecognised command
                    with lock:
                        room = info.room           # fetch current room for logging
                    print(f"> Delivered(Room={room}): (none)")
                else:
                    # plain chat message
                    handle_chat(info, text, timestamp) # broadcast message to the room

    except Exception:
        pass # silently absorb unexpected errors to prevent the thread from crashing noisily

    finally:
        if info is not None:
            disconnect_client(info.nickname) # clean up a fully registered client on exit
        else:
            try:
                sock.close()  # close the socket if registration never completed
            except Exception:
                pass
                
def heartbeat_monitor():
    while True:
        time.sleep(5)          # check every 5 seconds
        now = time.time()
        with lock:
            timed_out = [nick for nick, info in clients.items()
                         if now - info.last_seen > HEARTBEAT_TIMEOUT] # collect clients that have been silent too long
        for nick in timed_out:
            disconnect_client(nick, reason="disconnected (timeout)") # forcibly disconnect timed-out clients

def main():
    if len(sys.argv) != 2:                 # exactly one argument (the port) is required
        print("ERR - arg 1"); sys.exit(1)

    try:
        port = int(sys.argv[1])            # parse the port number from the command-line argument
        if port <= 0 or port >= 65536:     # valid port range is 1-65535
            raise ValueError
    except ValueError:
        print("ERR - arg 1"); sys.exit(1)  # exit if the port is not a valid integer in range

    try:
        server_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM) # create a TCP socket
        server_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1) # allow reuse of the port immediately after restart
        server_sock.bind(("", port))       # bind to all interfaces on the specified port
        server_sock.listen(50)             # allow up to 50 queued incoming connections
    except Exception:
        print(f"ERR - cannot create ChatServer socket using port number {port}")
        sys.exit(1)

    try:
        tmp = socket.socket(socket.AF_INET, socket.SOCK_DGRAM) # temporary UDP socket used to determine the outbound IP
        tmp.connect(("8.8.8.8", 80))       # connect to an external address to resolve the local IP
        server_ip = tmp.getsockname()[0]   # read the local IP address that the OS selected
        tmp.close()                        # close the temporary socket immediately
    except Exception:
        server_ip = "127.0.0.1"            # fall back to loopback if IP detection fails

    print(f"> ChatServer started with server IP: {server_ip}, port: {port}, Date/Time: {now_str()}")
    threading.Thread(target=heartbeat_monitor, daemon=True).start() # start background thread to evict silent clients

    while True:
        try:
            client_sock, addr = server_sock.accept()  # block until a new client connects
            threading.Thread(target=client_thread,
                             args=(client_sock, addr), daemon=True).start() # spawn a dedicated thread for the new client
        except KeyboardInterrupt:
            print("\n> Server shutting down.")  # graceful exit on Ctrl+C
            break
        except Exception:
            continue                          # ignore other accept errors and keep listening
if __name__ == "__main__":
    main()