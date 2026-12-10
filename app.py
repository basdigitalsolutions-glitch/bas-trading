import os
import threading
import time
from pathlib import Path

import requests
from fastapi import FastAPI, Header, HTTPException
from fastapi.responses import HTMLResponse

from bot import Bot, run_forever

app = FastAPI(title="BAS Trading")
bot = Bot()
ADMIN_TOKEN = os.environ.get("ADMIN_TOKEN", "")
HTML = (Path(__file__).parent / "dashboard.html").read_text()


def keep_awake():
    """Render's free tier sleeps after 15 min without traffic; ping our own URL."""
    url = os.environ.get("RENDER_EXTERNAL_URL")
    if not url:
        return
    while True:
        time.sleep(600)
        try:
            requests.get(f"{url}/health", timeout=10)
        except Exception:
            pass


@app.on_event("startup")
def start():
    threading.Thread(target=run_forever, args=(bot,), daemon=True).start()
    threading.Thread(target=keep_awake, daemon=True).start()


@app.get("/", response_class=HTMLResponse)
def home():
    return HTML


@app.get("/health")
def health():
    return {"ok": True}


@app.get("/api/state")
def state():
    return bot.view()


def _auth(token):
    if ADMIN_TOKEN and token != ADMIN_TOKEN:
        raise HTTPException(401, "bad token")


@app.post("/api/pause")
def pause(x_token: str = Header(default="")):
    _auth(x_token)
    with bot.lock:
        bot.st["paused"] = not bot.st["paused"]
        bot.log("info", "-", "paused by you" if bot.st["paused"] else "resumed by you")
        bot.save()
    return {"paused": bot.st["paused"]}


@app.post("/api/reset")
def reset(x_token: str = Header(default="")):
    _auth(x_token)
    bot.reset()
    return {"ok": True}
