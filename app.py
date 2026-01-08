import asyncio
import json
import logging
import queue
import threading
import time
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, Optional

import numpy as np
import sounddevice as sd
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse, HTMLResponse
from fastapi.staticfiles import StaticFiles

# --- Configuration ---
MODEL_NAME = "small"  # e.g. "tiny", "base", "small", "medium", "large-v2"
COMPUTE_TYPE = "int8"

# Set to an int to force a device index, or None to auto-pick “Loopback”.
DEVICE_INDEX: Optional[int] = None

SAMPLE_RATE = 16000
CHANNELS = 1
DTYPE = "float32"  # sounddevice callback dtype

CHUNK_SECONDS = 4.0          # transcription chunk size
QUEUE_MAX_CHUNKS = 40        # backpressure: drop audio if overwhelmed

# If True, send the last N lines to new websocket clients.
SEND_TAIL_ON_CONNECT = True
TAIL_LINES = 20

# --- Logging ---
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)
log = logging.getLogger("live-whisper")


@dataclass
class TranscriptLine:
    ts: str
    text: str


@dataclass
class TranscriptTimestamp:
    ts: str  # "HH:MM"


class ConnectionManager:
    def __init__(self) -> None:
        self._lock = asyncio.Lock()
        self._clients: set[WebSocket] = set()

    async def connect(self, ws: WebSocket) -> None:
        await ws.accept()
        async with self._lock:
            self._clients.add(ws)

    async def disconnect(self, ws: WebSocket) -> None:
        async with self._lock:
            self._clients.discard(ws)

    async def broadcast(self, payload: dict[str, Any]) -> None:
        msg = json.dumps(payload, ensure_ascii=False)
        async with self._lock:
            clients = list(self._clients)
        if not clients:
            return

        dead: list[WebSocket] = []
        for ws in clients:
            try:
                await ws.send_text(msg)
            except Exception:
                dead.append(ws)
        if dead:
            async with self._lock:
                for ws in dead:
                    self._clients.discard(ws)


app = FastAPI(title="Live Whisper Transcript")

static_dir = Path(__file__).parent / "static"
app.mount("/static", StaticFiles(directory=str(static_dir)), name="static")

manager = ConnectionManager()
transcript_lock = threading.Lock()
transcript: list[Any] = []  # TranscriptLine | TranscriptTimestamp

# Paragraph accumulator (per-minute paragraph)
_current_paragraph_lock = threading.Lock()
_current_paragraph_minute: str = ""
_current_paragraph_text: str = ""

# Audio pipeline
_audio_q: "queue.Queue[np.ndarray]" = queue.Queue(maxsize=QUEUE_MAX_CHUNKS)
_audio_stream_lock = threading.Lock()
_audio_stream: Optional[sd.InputStream] = None
_audio_thread: Optional[threading.Thread] = None
_stop_event = threading.Event()

# Duplicate suppression
_last_text_lock = threading.Lock()
_last_text: str = ""

# Whisper model (loaded lazily)
_model_lock = threading.Lock()
_model = None


def list_input_devices() -> None:
    devices = sd.query_devices()
    log.info("Available audio devices (inputs):")
    for i, d in enumerate(devices):
        if int(d.get("max_input_channels", 0)) > 0:
            log.info("  [%s] %s (in=%s)", i, d.get("name"), d.get("max_input_channels"))


def pick_device_index() -> Optional[int]:
    global DEVICE_INDEX

    if DEVICE_INDEX is not None:
        return DEVICE_INDEX

    try:
        devices = sd.query_devices()
    except Exception as e:
        log.error("Failed to query audio devices: %s", e)
        return None

    loopback_matches: list[int] = []
    for i, d in enumerate(devices):
        if int(d.get("max_input_channels", 0)) <= 0:
            continue
        name = str(d.get("name", ""))
        if "loopback" in name.lower():
            loopback_matches.append(i)

    if loopback_matches:
        idx = loopback_matches[0]
        log.info("Auto-picked Loopback-ish input device index=%s (%s)", idx, devices[idx].get("name"))
        return idx

    log.warning("No input device name contained 'Loopback'. Falling back to default input device.")
    return None


def now_hms() -> str:
    return datetime.now().strftime("%H:%M:%S")


def now_hm() -> str:
    return datetime.now().strftime("%H:%M")


def _ensure_model():
    global _model
    with _model_lock:
        if _model is not None:
            return _model
        from faster_whisper import WhisperModel

        log.info("Loading faster-whisper model '%s' (compute_type=%s)…", MODEL_NAME, COMPUTE_TYPE)
        _model = WhisperModel(MODEL_NAME, compute_type=COMPUTE_TYPE)
        log.info("Model loaded.")
        return _model


def _audio_callback(indata: np.ndarray, frames: int, time_info: Any, status: sd.CallbackFlags) -> None:
    # IMPORTANT: must not block.
    if status:
        # CallbackFlags has a nice str() and is safe to read.
        log.warning("Audio callback status: %s", status)

    if _stop_event.is_set():
        return

    # indata shape: (frames, channels)
    try:
        mono = indata[:, 0].copy()  # copy to detach from sounddevice buffer
    except Exception:
        return

    try:
        _audio_q.put_nowait(mono)
    except queue.Full:
        # Drop audio when overloaded.
        pass


def _start_audio_stream() -> None:
    global _audio_stream
    device_index = pick_device_index()

    stream = sd.InputStream(
        samplerate=SAMPLE_RATE,
        channels=CHANNELS,
        dtype=DTYPE,
        callback=_audio_callback,
        device=device_index,
        blocksize=0,  # let PortAudio choose
    )

    stream.start()
    _audio_stream = stream

    dev = sd.query_devices(device_index if device_index is not None else sd.default.device[0])
    log.info("Audio stream started (device=%s, sr=%s)", dev.get("name"), SAMPLE_RATE)


def _stop_audio_stream() -> None:
    global _audio_stream
    if _audio_stream is None:
        return
    try:
        _audio_stream.stop()
    except Exception:
        pass
    try:
        _audio_stream.close()
    except Exception:
        pass
    _audio_stream = None


async def _broadcast_info(text: str) -> None:
    await manager.broadcast({"type": "info", "text": text})


_last_minute_lock = threading.Lock()
_last_minute: str = ""


async def _broadcast_minute_stamp_if_needed() -> None:
    """Broadcasts a timestamp header at most once per minute."""
    global _last_minute
    minute = now_hm()
    with _last_minute_lock:
        if minute == _last_minute:
            return
        _last_minute = minute

    stamp = TranscriptTimestamp(ts=minute)
    with transcript_lock:
        transcript.append(stamp)

    await manager.broadcast({"type": "ts", "ts": minute})


def _append_to_paragraph(minute: str, text: str) -> tuple[bool, str]:
    """Append text to the current minute paragraph.

    Returns (created_new_paragraph, full_paragraph_text).
    """
    global _current_paragraph_minute, _current_paragraph_text

    cleaned = " ".join(text.strip().split())
    if not cleaned:
        return (False, "")

    with _current_paragraph_lock:
        if _current_paragraph_minute != minute:
            _current_paragraph_minute = minute
            _current_paragraph_text = cleaned
            return (True, _current_paragraph_text)

        # Append with a space separator.
        if _current_paragraph_text:
            _current_paragraph_text = f"{_current_paragraph_text} {cleaned}".strip()
        else:
            _current_paragraph_text = cleaned

        return (False, _current_paragraph_text)


async def _broadcast_line(text: str) -> None:
    # Ensure we also emit a minute header periodically.
    # This keeps the UI clean: a timestamp appears once per minute.
    # (We don't include per-line timestamps in the payload.)
    #
    # Note: called from the event loop.
    await _broadcast_minute_stamp_if_needed()

    minute = now_hm()
    created, full = _append_to_paragraph(minute, text)
    if not full:
        return

    # Keep transcript buffer in sync:
    # - if created, append a new TranscriptLine for the minute
    # - else, update the last TranscriptLine if it's the current minute
    with transcript_lock:
        if created or not transcript or not isinstance(transcript[-1], TranscriptLine) or transcript[-1].ts != minute:
            transcript.append(TranscriptLine(ts=minute, text=full))
        else:
            transcript[-1].text = full

    # WebSocket: paragraph updates
    if created:
        await manager.broadcast({"type": "para", "ts": minute, "text": full})
    else:
        await manager.broadcast({"type": "para_update", "ts": minute, "text": full})


def _suppress_duplicate(text: str) -> bool:
    norm = " ".join(text.strip().split())
    if not norm:
        return True

    with _last_text_lock:
        global _last_text
        if norm == _last_text:
            return True
        _last_text = norm
        return False


async def transcription_worker() -> None:
    # Runs in the event loop; pulls audio from a thread-safe queue via to_thread.
    samples_per_chunk = int(SAMPLE_RATE * CHUNK_SECONDS)
    buf = np.zeros((0,), dtype=np.float32)

    await _broadcast_info("Transcriber starting…")

    # small backoff when stream isn't running
    idle_sleep = 0.05

    while not _stop_event.is_set():
        try:
            arr = await asyncio.to_thread(_audio_q.get, True, 0.2)
        except Exception:
            await asyncio.sleep(idle_sleep)
            continue

        if arr is None:
            continue

        # Ensure float32 mono
        a = np.asarray(arr, dtype=np.float32).reshape(-1)
        if a.size == 0:
            continue

        buf = np.concatenate([buf, a])

        # Process as many full chunks as we have.
        while buf.size >= samples_per_chunk:
            chunk = buf[:samples_per_chunk]
            buf = buf[samples_per_chunk:]

            # Run whisper in a worker thread (CPU heavy)
            try:
                text = await asyncio.to_thread(transcribe_chunk, chunk)
            except Exception as e:
                log.exception("Transcription error: %s", e)
                await _broadcast_info(f"Transcription error: {e}")
                continue

            if text and not _suppress_duplicate(text):
                await _broadcast_line(text)


def transcribe_chunk(audio: np.ndarray) -> str:
    # audio: float32 in [-1, 1], 16kHz mono
    model = _ensure_model()

    # faster-whisper expects float32 numpy array is OK.
    segments, info = model.transcribe(
        audio,
        language=None,
        vad_filter=True,
        vad_parameters={"min_silence_duration_ms": 500},
        beam_size=5,
    )

    parts: list[str] = []
    for seg in segments:
        t = (seg.text or "").strip()
        if t:
            parts.append(t)

    return " ".join(parts).strip()


async def audio_supervisor() -> None:
    """Keeps audio capture alive; restarts on errors/disconnects."""
    await _broadcast_info("Audio supervisor starting…")

    # list devices once
    list_input_devices()

    while not _stop_event.is_set():
        try:
            with _audio_stream_lock:
                if _audio_stream is None:
                    _start_audio_stream()

            # Announce
            device_index = pick_device_index()
            dev = sd.query_devices(device_index if device_index is not None else sd.default.device[0])
            await _broadcast_info(f"Connected. Listening… (device={dev.get('name')}, sr={SAMPLE_RATE})")

            # Keep running; periodically check stream health.
            while not _stop_event.is_set():
                await asyncio.sleep(1.0)
                with _audio_stream_lock:
                    s = _audio_stream
                if s is None:
                    break
                # If PortAudio stream had an error, it may stop.
                if not s.active:
                    raise RuntimeError("Audio stream became inactive")

        except Exception as e:
            log.exception("Audio supervisor: %s", e)
            await _broadcast_info(f"Audio device error: {e}. Retrying in 2s…")
            with _audio_stream_lock:
                _stop_audio_stream()
            # Drain queue a bit (avoid stale backlog)
            try:
                while True:
                    _audio_q.get_nowait()
            except queue.Empty:
                pass
            await asyncio.sleep(2.0)


@app.on_event("startup")
async def on_startup() -> None:
    # Start background tasks
    _stop_event.clear()
    asyncio.create_task(audio_supervisor())
    asyncio.create_task(transcription_worker())


@app.on_event("shutdown")
async def on_shutdown() -> None:
    _stop_event.set()
    with _audio_stream_lock:
        _stop_audio_stream()


@app.get("/", response_class=HTMLResponse)
async def index() -> FileResponse:
    return FileResponse(str(static_dir / "index.html"))


@app.get("/transcript")
async def get_transcript() -> dict[str, Any]:
    with transcript_lock:
        out: list[dict[str, Any]] = []
        for item in transcript:
            if isinstance(item, TranscriptTimestamp):
                out.append({"type": "ts", "ts": item.ts})
            else:
                out.append({"type": "para", "ts": item.ts, "text": item.text})
    return {"items": out}


@app.post("/clear")
async def clear_transcript() -> dict[str, Any]:
    with transcript_lock:
        transcript.clear()
    with _last_text_lock:
        global _last_text
        _last_text = ""
    with _last_minute_lock:
        global _last_minute
        _last_minute = ""
    with _current_paragraph_lock:
        global _current_paragraph_minute, _current_paragraph_text
        _current_paragraph_minute = ""
        _current_paragraph_text = ""
    await manager.broadcast({"type": "info", "text": "Transcript cleared."})
    return {"ok": True}


@app.websocket("/ws")
async def ws_endpoint(ws: WebSocket) -> None:
    await manager.connect(ws)
    try:
        # On connect: info + tail
        device_index = pick_device_index()
        try:
            dev = sd.query_devices(device_index if device_index is not None else sd.default.device[0])
            dev_name = dev.get("name")
        except Exception:
            dev_name = "(unknown)"

        await ws.send_text(json.dumps({"type": "info", "text": f"Connected. Listening… (device={dev_name})"}, ensure_ascii=False))

        if SEND_TAIL_ON_CONNECT:
            with transcript_lock:
                tail = transcript[-TAIL_LINES:]
            for item in tail:
                if isinstance(item, TranscriptTimestamp):
                    await ws.send_text(json.dumps({"type": "ts", "ts": item.ts}, ensure_ascii=False))
                else:
                    await ws.send_text(json.dumps({"type": "para", "ts": item.ts, "text": item.text}, ensure_ascii=False))

        # Keep alive - this server is push-only, but we’ll accept pings.
        while True:
            await ws.receive_text()

    except WebSocketDisconnect:
        pass
    except Exception:
        log.exception("WebSocket error")
    finally:
        await manager.disconnect(ws)
