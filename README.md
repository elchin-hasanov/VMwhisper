# Live Whisper Transcript (macOS)

Local “live transcript” app that captures audio from a **Loopback** virtual input device (CoreAudio), transcribes with **faster-whisper**, and streams results live to a browser via **FastAPI + WebSocket**.

- URL: http://127.0.0.1:8000
- Backend: Python 3.10+, FastAPI, WebSocket
- Audio capture: `sounddevice` (PortAudio/CoreAudio)
- Transcription: `faster-whisper`

## Setup

### 1) Create a venv + install dependencies

```bash
cd /Users/elchinhasanov/Desktop/whisper
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

Notes:
- `faster-whisper` will download the selected model on first run.
- On Apple Silicon, Whisper will still run fine on CPU; for maximum speed you can later switch to a larger model or different compute types.

### 2) Grant microphone permission

Your terminal (or the Python interpreter) may need microphone permission:
- **System Settings → Privacy & Security → Microphone**
- Allow your terminal app (e.g. iTerm2 / Terminal) or VS Code.

## Finding the Loopback device index

On startup, the server prints all **input-capable** devices with their **index**.

In `app.py`:
- Set `DEVICE_INDEX = <int>` to force a specific device.
- Or leave `DEVICE_INDEX = None` and the app will auto-pick the first input device whose name contains **“Loopback”** (case-insensitive).

If no Loopback device is found, it falls back to the default input device and prints a warning.

## Running

```bash
uvicorn app:app --reload
```

Then open:
- http://127.0.0.1:8000

## Using Loopback with Parallels / Google Meet (example)

1. In **Parallels / Windows**, join Google Meet.
2. In **Loopback (Rogue Amoeba)** create a new virtual device.
3. Add an audio source:
   - **System Audio** (common), or
   - the Parallels/Windows app audio if you route it specifically.
4. Ensure the **Loopback virtual device** is available as an audio input device on macOS.
5. Run this app and select that Loopback device (via `DEVICE_INDEX` or auto-pick).

## Controls / API

- Web UI buttons:
  - **Copy All**: copies the full transcript to clipboard.
  - **Download .txt**: downloads transcript as a timestamped text file.
  - **Clear**: clears server buffer and UI.

- API:
  - `GET /transcript` → `{ "lines": [{"ts": "HH:MM:SS", "text": "..."}, ...] }`
  - `POST /clear` → `{ "ok": true }`

## Troubleshooting

- **No audio / empty transcript**
  - Confirm Google Meet audio is actually routed into Loopback.
  - Confirm the Loopback device shows up in the startup device list.
  - Make sure your terminal has microphone permission.

- **Audio device disappears**
  - The server will log an error and retry starting the stream every ~2 seconds.

- **Performance**
  - Try `MODEL_NAME = "tiny"` if you need faster CPU transcription.
  - Increase `CHUNK_SECONDS` if CPU usage is high (at the cost of latency).
