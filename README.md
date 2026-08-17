# Convo 🎥🔒

A Zoom-like video calling app with end-to-end encrypted chat, screen sharing,
email/SMS invites, and automatic session transcripts.

Built in pure Python. One command starts everything.

---

## Quick Start

```bash
python run.py
```

That's it. The script will:

1. Install all Python dependencies automatically
2. Start the Convo server
3. Open a **free public HTTPS link** via Cloudflare Tunnel (no account needed)
4. Open the link in your browser automatically
5. Print the shareable URL in your terminal

Share the printed URL with anyone — they can join from any browser,
on any device, anywhere in the world.

---

## Files

| File | Purpose |
|---|---|
| `run.py` | The launcher — run this |
| `app.py` | The server (FastAPI + WebSockets + WebRTC signaling) |
| `requirements.txt` | Python dependencies |
| `.env` | Your private config (email credentials etc.) — create this |
| `.env.example` | Template showing every available option |
| `transcripts/` | Session transcripts saved here automatically |

---

## Email Invites (Setup)

Email works out of the box once you add your credentials to a `.env` file.

### Step 1 — Create your `.env` file

Copy the example:

```bash
cp .env.example .env
```

Then open `.env` in any text editor and fill in your details.

### Step 2 — Get a Gmail App Password (recommended)

Regular Gmail passwords won't work. You need an **App Password**:

1. Make sure **2-Step Verification** is on for your Google account
   → https://myaccount.google.com/security
2. Go to **App Passwords**
   → https://myaccount.google.com/apppasswords
3. Click **Create**, name it `Convo`, click **Create**
4. Copy the 16-character password Google shows you

### Step 3 — Fill in `.env`

```
SMTP_HOST=smtp.gmail.com
SMTP_PORT=587
SMTP_USER=you@gmail.com
SMTP_PASS=xxxx xxxx xxxx xxxx
```

Spaces in the App Password are fine — paste it exactly as shown.

### Step 4 — Restart and test

```bash
python run.py
```

Join a room → click **✉ Invite** → **Email** tab → enter an address → Send.

The recipient gets a branded HTML email with a one-click join link that
goes directly to your public Convo URL.

### Other email providers

```
# Outlook / Hotmail
SMTP_HOST=smtp-mail.outlook.com
SMTP_PORT=587

# Yahoo Mail
SMTP_HOST=smtp.mail.yahoo.com
SMTP_PORT=587
```

---

## SMS Invites (Optional)

SMS uses Twilio. Free trial accounts work fine.

1. Sign up at https://twilio.com
2. Get a phone number (free on trial)
3. Copy your credentials from the Twilio Console
4. Add to `.env`:

```
TWILIO_ACCOUNT_SID=ACxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
TWILIO_AUTH_TOKEN=your_auth_token
TWILIO_FROM_NUMBER=+15550000000
```

---

## Features

### Video Calling
- Real peer-to-peer video via WebRTC (no video data touches the server)
- Mute / unmute microphone
- Camera on / off (shows avatar initials when camera is off)
- Screen sharing (one click, stops automatically when you close the share dialog)
- Multi-participant grid (auto-resizes from 1 to 6 tiles)

### Chat
- Real-time group messaging
- **End-to-end encrypted** — AES-GCM-256 with ECDH P-256 key exchange
- The server never sees message plaintext
- Messages are encrypted separately for each recipient
- 🔒 lock icon on every received message confirms encryption

### Invites
- **Link** — one-click copy of the shareable room URL
- **Email** — sends a branded HTML email with a join button
- **SMS** — sends a text via Twilio

### Light / Dark Mode
- Toggle switch (sun/moon) in the top-right corner
- Your preference is saved and remembered between visits

### Session Transcripts
- Saved automatically to `./transcripts/` when:
  - All participants leave a room, or
  - You press Ctrl+C to stop the server
- Filename format: `convo_<room>_<date>_<time>.txt`
- Logs: join/leave, media changes, screen share, invites sent, security events
- Chat entries record **who sent a message and when** (not the content,
  because the server never had access to it — that's what E2E means)

---

## How the Public Link Works

`run.py` uses **Cloudflare Tunnel** (`trycloudflare.com`) — a free,
no-account service that gives your local server a real HTTPS address:

```
https://purple-forest-abc123.trycloudflare.com
```

- No sign-up, no token, no bandwidth limit, no time limit
- The `cloudflared` binary (~30 MB) is downloaded automatically on first run
  and cached in `~/.convo/` — never downloaded again
- If Cloudflare is unavailable, falls back to **localhost.run** (SSH tunnel,
  also free, also zero account needed)
- If the tunnel dies, the launcher reconnects automatically

**The link changes every time you restart.** If you need a permanent URL,
deploy to a VPS (see below).

---

## Keeping It Running 24/7 (VPS Deployment)

For an always-on permanent URL, run on a cheap VPS:

### DigitalOcean / Linode / Vultr ($4–6/month)

```bash
# On your VPS (Ubuntu/Debian):
git clone <your-repo> convo
cd convo
pip3 install -r requirements.txt

# Run permanently with systemd:
sudo nano /etc/systemd/system/convo.service
```

Paste into the file:

```ini
[Unit]
Description=Convo video calling server
After=network.target

[Service]
WorkingDirectory=/home/ubuntu/convo
ExecStart=/usr/bin/python3 run.py
Restart=always
RestartSec=5
User=ubuntu

[Install]
WantedBy=multi-user.target
```

Then:

```bash
sudo systemctl daemon-reload
sudo systemctl enable convo
sudo systemctl start convo
```

With a VPS you get a permanent IP. Point a domain at it and add a
free SSL certificate with Certbot for a clean permanent URL.

---

## How E2E Encryption Works

Chat is encrypted entirely in the browser using the Web Crypto API:

1. **Key generation** — each browser generates an ECDH P-256 keypair when joining
2. **Key exchange** — public keys are broadcast through the server (safe to expose)
3. **Shared secret** — each pair of participants independently derives a unique
   AES-GCM-256 key via ECDH; the server cannot derive this without both private keys
4. **Encryption** — every message is encrypted with a fresh random IV before sending
5. **Decryption** — happens only on the recipient's device

The server sees: who sent a message, when, and ciphertext. Never the content.
A network sniffer (Wireshark) would see only TLS-encrypted WebSocket traffic —
the AES-GCM ciphertext is nested inside TLS, making interception doubly useless.

---

## Troubleshooting

**Browser didn't open automatically**
The URL is printed in your terminal. Copy and paste it.

**Cloudflare tunnel failed**
The script falls back to localhost.run automatically. If both fail, it runs
on localhost — useful for testing on your own machine.

**Email not sending**
- Check your `.env` file exists and has the right values
- For Gmail, confirm you used an App Password (not your real password)
- Make sure 2-Step Verification is enabled on your Google account
- Check the error message shown in the invite modal for specifics

**Camera/mic not working**
Browsers require HTTPS for camera/mic access (except on localhost).
When using the Cloudflare tunnel URL, HTTPS is automatic.
If you see a "not secure" warning, camera access may be blocked.

**Video not connecting between participants**
WebRTC is peer-to-peer. Most firewalls allow it. If someone behind a
very strict corporate firewall can't connect, add a TURN server:
sign up free at https://metered.ca and add the ICE config to `app.py`.

---

## Requirements

- Python 3.9+
- Works on Windows, macOS, Linux
- No Docker required
- No cloud account required
- Internet connection (for Cloudflare tunnel)
