import asyncio
import itertools
import json
import logging
import os
import random
import re
import time
import urllib.error
import urllib.request
from collections import defaultdict
from html import escape as esc
from typing import Dict, List, Optional

import psutil
from dotenv import load_dotenv
from pyrogram import Client, filters, idle
from pyrogram.enums import ChatMemberStatus, ChatMembersFilter, ChatType, ParseMode
from pyrogram.errors import (
    FloodWait,
    MessageNotModified,
    PasswordHashInvalid,
    PhoneCodeExpired,
    PhoneCodeInvalid,
    PhoneNumberInvalid,
    SessionPasswordNeeded,
    UserAlreadyParticipant,
)
from pyrogram.types import (
    ChatPermissions,
    InlineKeyboardButton as IKB,
    InlineKeyboardMarkup as IKM,
    Message,
)
from pytgcalls import PyTgCalls
from pytgcalls import filters as fl
from pytgcalls.types import AudioQuality, MediaStream, Update, VideoQuality
from yt_dlp import YoutubeDL

load_dotenv()

# ───────────────────────── CONFIG ─────────────────────────
API_ID = int(os.getenv("API_ID", "0"))
API_HASH = os.getenv("API_HASH", "")
BOT_TOKEN = os.getenv("BOT_TOKEN", "")
OWNER_ID = int(os.getenv("OWNER_ID", "0"))
MUSIC_API_BASE = os.getenv(
    "MUSIC_API_BASE", "https://host-repository.vercel.app/api"
).rstrip("/")
MUSIC_API_KEY = os.getenv("MUSIC_API_KEY", "")
COOKIES_FILE = os.getenv("COOKIES_FILE", "")
DATA_DIR = os.getenv("DATA_DIR", ".")
LOG_GROUP_ID = int(os.getenv("LOG_GROUP_ID", "0") or 0)
ENV_SESSION = os.getenv("SESSION_STRING", "").strip()
os.makedirs(DATA_DIR, exist_ok=True)
SESSION_FILE = os.path.join(DATA_DIR, "assistant_session.json")
LOG_FILE = os.path.join(DATA_DIR, "log.txt")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
    handlers=[logging.StreamHandler(), logging.FileHandler(LOG_FILE)],
)
log = logging.getLogger("MusicBot")

if not (API_ID and API_HASH and BOT_TOKEN and OWNER_ID):
    raise SystemExit("❌ API_ID, API_HASH, BOT_TOKEN, OWNER_ID set karo!")

SUDO = {OWNER_ID} | {
    int(x)
    for x in os.getenv("SUDO_USERS", "").replace(",", " ").split()
    if x.lstrip("-").isdigit()
}

OWNER_URL = "https://t.me/ll_YOUR_NAGUMO_ll"
WEBSITE_URL = "https://ashish-intro-web.netlify.app/"
SUPPORT_URL = "https://t.me/ll_NAGUMO_lll"
NETWORK_URL = "https://t.me/ll_YOUR_ASHISH"
HOME_URL = "https://t.me/+gCQ4kgEvubliYzA1"
START_TIME = time.time()
UA = {"User-Agent": "Mozilla/5.0 (X11; Linux x86_64) MusicBot/1.0"}
YT_ID_RE = re.compile(r"(?:v=|youtu\.be/|/live/|/shorts/|/embed/)([A-Za-z0-9_-]{11})")
BOT_NAME = "Music Bot"
BOT_USER = ""


# ───────────────────────── STORE (JSON) ─────────────────────────
class Store:
    SETS = ("bl_chats", "bl_users", "gbanned", "chats", "users")

    def __init__(self, path: str):
        self.path = path
        d = {}
        try:
            with open(path) as f:
                d = json.load(f)
        except Exception:
            pass
        for k in self.SETS:
            setattr(self, k, set(d.get(k, [])))
        self.auth = {int(k): set(v) for k, v in d.get("auth", {}).items()}
        self.cplay = {int(k): v for k, v in d.get("cplay", {}).items()}
        self.photo = d.get("photo", "")
        self.maintenance = d.get("maintenance", False)
        self.logger = d.get("logger", False)

    def save(self):
        d = {k: list(getattr(self, k)) for k in self.SETS}
        d["auth"] = {str(k): list(v) for k, v in self.auth.items()}
        d["cplay"] = {str(k): v for k, v in self.cplay.items()}
        d["photo"] = self.photo
        d["maintenance"] = self.maintenance
        d["logger"] = self.logger
        tmp = self.path + ".tmp"
        with open(tmp, "w") as f:
            json.dump(d, f)
        os.replace(tmp, self.path)


store = Store(os.path.join(DATA_DIR, "store.json"))

# ───────────────────────── CLIENTS / STATE ─────────────────────────
bot = Client(
    "music_bot",
    api_id=API_ID,
    api_hash=API_HASH,
    bot_token=BOT_TOKEN,
    parse_mode=ParseMode.HTML,
)
assistant: Optional[Client] = None
calls: Optional[PyTgCalls] = None

queues: Dict[int, List[dict]] = {}
notify: Dict[int, int] = {}  # vc chat -> chat jaha message bhejna hai
loops: Dict[int, int] = {}
speeds: Dict[int, float] = {}
login_state: Dict[int, dict] = {}
watchers: Dict[int, asyncio.Task] = {}
last_wd: Dict[int, float] = {}
locks = defaultdict(asyncio.Lock)
TID = itertools.count(1)


# ───────────────────────── SMALL HELPERS ─────────────────────────
MONO = str.maketrans("0123456789", "𝟶𝟷𝟸𝟹𝟺𝟻𝟼𝟽𝟾𝟿")


def mono(x) -> str:
    return str(x).translate(MONO)


def qt(text: str) -> str:
    return f"<blockquote expandable>{text}</blockquote>"


def mention(u) -> str:
    if not u:
        return "ᴜsᴇʀ"
    return f'<a href="tg://user?id={u.id}">{esc(u.first_name or "User")}</a>'


def fmt_duration(sec) -> str:
    if not sec:
        return "0:00"
    sec = int(sec)
    m, s = divmod(sec, 60)
    h, m = divmod(m, 60)
    return f"{h}:{m:02d}:{s:02d}" if h else f"{m}:{s:02d}"


def run(fn, *a):
    return asyncio.get_running_loop().run_in_executor(None, fn, *a)


def _bot_api(method: str, payload: dict) -> dict:
    req = urllib.request.Request(
        f"https://api.telegram.org/bot{BOT_TOKEN}/{method}",
        data=json.dumps(payload).encode(),
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=20) as r:
            return json.loads(r.read())
    except urllib.error.HTTPError as e:
        try:
            return json.loads(e.read() or b"{}")
        except Exception:
            return {"ok": False}
    except Exception as e:
        return {"ok": False, "description": str(e)}


async def send_colored(chat_id: int, text: str, rows: list, reply_to: int = None):
    """Coloured (red/danger) inline buttons Bot API se. Na chale to normal buttons."""
    payload = {
        "chat_id": chat_id, "text": text, "parse_mode": "HTML",
        "link_preview_options": {"is_disabled": True},
        "reply_markup": {"inline_keyboard": rows},
    }
    if reply_to:
        payload["reply_parameters"] = {"message_id": reply_to, "allow_sending_without_reply": True}
    r = await run(_bot_api, "sendMessage", payload)
    if not r.get("ok"):
        log.warning("colored send fail: %s", r)
        for row in rows:
            for b in row:
                b.pop("style", None)
        r = await run(_bot_api, "sendMessage", payload)
    if not r.get("ok"):
        kb = IKM([[IKB(b["text"], callback_data=b["callback_data"]) for b in row] for row in rows])
        return await bot.send_message(chat_id, text, reply_markup=kb,
                                      disable_web_page_preview=True)
    return r


async def safe_delete(msg):
    try:
        await msg.delete()
    except Exception:
        pass


P, S, D = "primary", "success", "danger"  # blue, green, red
NOPREVIEW = {"is_disabled": True}


async def bapi(method: str, **payload):
    res = await run(_bot_api, method, payload)
    if not res.get("ok"):
        raise RuntimeError(res.get("description", "Bot API error"))
    return res["result"]


def B(text: str, url: str = None, cb: str = None, style: str = None) -> dict:
    d = {"text": text}
    if url:
        d["url"] = url
    if cb:
        d["callback_data"] = cb
    if style:
        d["style"] = style
    return d


def KB(rows: list) -> dict:
    return {"inline_keyboard": rows}


def sys_stats() -> str:
    up = int(time.time() - START_TIME)
    h, rem = divmod(up, 3600)
    m, s = divmod(rem, 60)
    return (
        f"ᴜᴘᴛɪᴍᴇ: {mono(h)}ʜ:{mono(m)}ᴍ:{mono(s)}\n"
        f"sᴇʀᴠᴇʀ sᴛᴏʀᴀɢᴇ: {mono(psutil.disk_usage('/').percent)}%\n"
        f"ᴄᴘᴜ ʟᴏᴀᴅ: {mono(psutil.cpu_percent())}%\n"
        f"ʀᴀᴍ ᴄᴏɴsᴜᴍᴘᴛɪᴏɴ: {mono(psutil.virtual_memory().percent)}%"
    )


def save_session(session: str) -> None:
    with open(SESSION_FILE, "w") as f:
        json.dump({"session": session}, f)


def load_session() -> Optional[str]:
    if ENV_SESSION:
        return ENV_SESSION
    if os.path.exists(SESSION_FILE):
        with open(SESSION_FILE) as f:
            return json.load(f).get("session")
    return None


async def log_event(text: str):
    log.info(text)
    if not store.logger:
        return
    try:
        await bot.send_message(LOG_GROUP_ID or OWNER_ID, f"📝 {text}")
    except Exception:
        pass


def assistant_ready() -> bool:
    return assistant is not None and calls is not None


# ───────────────────────── MUSIC API / YT-DLP ─────────────────────────
def _ydl_opts(**extra) -> dict:
    o = {"quiet": True, "no_warnings": True, "noplaylist": True, "skip_download": True}
    if COOKIES_FILE and os.path.exists(COOKIES_FILE):
        o["cookiefile"] = COOKIES_FILE
    o.update(extra)
    return o


def _meta(query: str) -> dict:
    m = YT_ID_RE.search(query)
    target = query if query.startswith("http") else f"ytsearch1:{query}"
    try:
        with YoutubeDL(_ydl_opts(extract_flat=True)) as ydl:
            info = ydl.extract_info(target, download=False)
            if "entries" in info:
                info = info["entries"][0]
        vid = info.get("id") or (m.group(1) if m else None)
        title = info.get("title") or vid
        dur = info.get("duration")
    except Exception:
        if not m:
            raise
        vid, title, dur = m.group(1), m.group(1), None
    return {
        "vid": vid,
        "title": title,
        "duration": dur,
        "link": f"https://youtu.be/{vid}",
        "thumb": f"https://i.ytimg.com/vi/{vid}/hqdefault.jpg",
    }


def _find_url(obj) -> Optional[str]:
    keys = ("url", "stream_url", "streamUrl", "stream", "audio_url", "audioUrl",
            "video_url", "videoUrl", "audio", "video", "link", "download_url",
            "downloadUrl", "src")
    if isinstance(obj, str):
        return obj if obj.startswith("http") else None
    if isinstance(obj, dict):
        for k in keys:
            if k in obj:
                u = _find_url(obj[k])
                if u:
                    return u
        for v in obj.values():
            u = _find_url(v)
            if u:
                return u
    if isinstance(obj, list):
        for v in obj:
            u = _find_url(v)
            if u:
                return u
    return None


def _api_stream(kind: str, vid: str) -> str:
    """kind = audio | video | live"""
    if not MUSIC_API_KEY:
        raise RuntimeError("MUSIC_API_KEY set nahi hai")
    req = urllib.request.Request(
        f"{MUSIC_API_BASE}/{kind}/{vid}?key={MUSIC_API_KEY}", headers=UA
    )
    with urllib.request.urlopen(req, timeout=25) as resp:
        ctype = resp.headers.get("Content-Type", "").lower()
        if "json" in ctype or "text" in ctype:
            body = resp.read(1_000_000).decode("utf-8", "ignore")
            try:
                url = _find_url(json.loads(body))
            except ValueError:
                url = body.strip() if body.strip().startswith("http") else None
            if not url:
                raise RuntimeError(f"API response me URL nahi: {body[:150]}")
            return url
        return resp.geturl()


def _ytdlp_stream(vid: str, video: bool) -> str:
    fmt = "best[height<=720]/best" if video else "bestaudio/best"
    with YoutubeDL(_ydl_opts(format=fmt)) as ydl:
        return ydl.extract_info(f"https://youtu.be/{vid}", download=False)["url"]


def _resolve(track: dict) -> str:
    kind = "live" if track["live"] else ("video" if track["video"] else "audio")
    try:
        return _api_stream(kind, track["vid"])
    except Exception as e:
        log.warning("API fail (%s): %s -> yt-dlp fallback", track["vid"], e)
        return _ytdlp_stream(track["vid"], track["video"])


def _download(url: str, kind: str, vid: str) -> str:
    folder = os.path.join(DATA_DIR, "dl")
    os.makedirs(folder, exist_ok=True)
    req = urllib.request.Request(url, headers=UA)
    with urllib.request.urlopen(req, timeout=60) as r:
        ct = r.headers.get("Content-Type", "").split(";")[0].lower()
        ext = {"audio/mpeg": ".mp3", "audio/mp4": ".m4a", "audio/webm": ".webm",
               "video/webm": ".webm"}.get(ct, ".mp3" if kind == "audio" else ".mp4")
        path = os.path.join(folder, f"{vid}{ext}")
        size = 0
        with open(path, "wb") as f:
            while True:
                chunk = r.read(1 << 16)
                if not chunk:
                    break
                size += len(chunk)
                if size > 49 * 1024 * 1024:
                    raise RuntimeError("File 50MB se badi hai")
                f.write(chunk)
    return path


# ───────────────────────── ASSISTANT / CALLS ─────────────────────────
async def start_assistant(session: str) -> None:
    global assistant, calls
    if assistant:
        try:
            await assistant.stop()
        except Exception:
            pass
    assistant = Client(
        "assistant", api_id=API_ID, api_hash=API_HASH,
        session_string=session, in_memory=True,
    )
    await assistant.start()
    calls = PyTgCalls(assistant)

    flt = fl.stream_end
    if isinstance(flt, type):
        flt = flt()

    @calls.on_update(flt)
    async def _on_end(_, update: Update):
        try:
            t = update.chat_id
            if time.time() - last_wd.get(t, 0) < 12:
                return  # watchdog already next track chala chuka
            qu = queues.get(t)
            # seek/speed fail hua (stream turant khatam) -> normal play pe wapas
            if qu and qu[0].get("special") and time.time() - qu[0].get("started", 0) < 4:
                qu[0]["special"] = False
                speeds[t] = 1.0
                await bot.send_message(
                    notify.get(t, t),
                    "⚠️ sᴇᴇᴋ/sᴘᴇᴇᴅ ᴘᴀʀᴀᴍᴇᴛᴇʀ ᴋᴀᴀᴍ ɴᴀʜɪ ᴋᴀʀ ʀᴀʜᴇ, ɴᴏʀᴍᴀʟ ᴘʟᴀʏ ᴘᴇ ᴡᴀᴘᴀs.",
                )
                return await begin(t, qu[0])
            await advance(t, from_end=True)
        except Exception as e:
            log.error("stream_end handler error: %s", e)

    await calls.start()
    me = await assistant.get_me()
    log.info("✅ Assistant: %s (%s)", me.first_name, me.id)


async def assistant_in_chat(target: int) -> bool:
    try:
        await assistant.get_chat_member(target, "me")
        return True
    except Exception:
        return False


async def join_assistant(target: int) -> bool:
    try:
        link = await bot.export_chat_invite_link(target)
        await assistant.join_chat(link)
        return True
    except UserAlreadyParticipant:
        return True
    except Exception as e:
        log.warning("invite link join fail: %s", e)
    try:
        chat = await bot.get_chat(target)
        if chat.username:
            await assistant.join_chat(chat.username)
            return True
    except UserAlreadyParticipant:
        return True
    except Exception as e:
        log.warning("username join fail: %s", e)
    return False


# ───────────────────────── PERMISSIONS ─────────────────────────
async def is_auth(chat_id: int, uid: int) -> bool:
    if uid in SUDO or uid in store.auth.get(chat_id, set()):
        return True
    try:
        mem = await bot.get_chat_member(chat_id, uid)
        return mem.status in (ChatMemberStatus.ADMINISTRATOR, ChatMemberStatus.OWNER)
    except Exception:
        return False


async def is_chat_admin(chat_id: int, uid: int) -> bool:
    if uid in SUDO:
        return True
    try:
        mem = await bot.get_chat_member(chat_id, uid)
        return mem.status in (ChatMemberStatus.ADMINISTRATOR, ChatMemberStatus.OWNER)
    except Exception:
        return False


async def check_m(m: Message) -> bool:
    if not m.from_user:  # anonymous admin
        return bool(m.sender_chat and m.sender_chat.id == m.chat.id)
    return await is_auth(m.chat.id, m.from_user.id)


async def get_target_user(m: Message):
    if m.reply_to_message and m.reply_to_message.from_user:
        return m.reply_to_message.from_user
    if len(m.command) > 1:
        arg = m.command[1].lstrip("@")
        try:
            return await bot.get_users(int(arg) if arg.lstrip("-").isdigit() else arg)
        except Exception:
            return None
    return None


# ───────────────────────── UI TEXTS ─────────────────────────
STYLE_NAME = "𓍼 ໋݊♩ 𝛢 𝐒 𝐇 𝐈 𝐒 𝐇‌ ᯤ‌™"
DEV_NAME = "\u3164\u3164" + STYLE_NAME

POWERED = (
    "•──────────────────────•\n"
    f'⌯ ᴩᴏᴡєʀєᴅ ʙʏ »  <a href="{OWNER_URL}">{STYLE_NAME}</a>\n'
    "•──────────────────────•"
)


def start_caption(user) -> str:
    return (
        qt(f"<b>ʜᴇʏ ʙᴀʙʏ ♡ {mention(user)}</b>") + "\n"
        + qt(
            f"<b>⊙ ɪ'ᴍ {esc(BOT_NAME)} ~ ꜰᴀsᴛ &amp; ᴘᴏᴡᴇʀꜰᴜʟ ᴠᴄ ᴍᴜsɪᴄ ʙᴏᴛ ꜰᴏʀ ᴛᴇʟᴇɢʀᴀᴍ.\n"
            "⊙ ᴄʀʏsᴛᴀʟ ᴄʟᴇᴀʀ ǫᴜᴀʟɪᴛʏ • ᴢᴇʀᴏ ʟᴀɢ • ɴᴏɴ-sᴛᴏᴘ ᴍᴜsɪᴄ ꜰʟᴏᴡ.\n"
            "⊙ ᴘᴏᴡᴇʀᴇᴅ ʙʏ ʟɪɢʜᴛɴɪɴɢ-ꜰᴀsᴛ ʏᴏᴜᴛᴜʙᴇ ᴀᴘɪ.\n"
            "•—— ··· ———— ·· ———— ··· ——•</b>"
        ) + "\n"
        + qt(f"<b>{sys_stats()}</b>") + "\n"
        + POWERED + "\n"
        + qt(
            "<b>⊙ ᴛᴀᴘ ᴛʜᴇ ʜᴇʟᴘ ʙᴜᴛᴛᴏɴ ᴛᴏ ᴇxᴘʟᴏʀᴇ ᴀʟʟ ᴍʏ ᴍᴏᴅᴜʟᴇs ᴀɴᴅ ᴄᴏᴍᴍᴀɴᴅs.</b>"
        )
    )


def start_markup() -> dict:
    add = (f"https://t.me/{BOT_USER}?startgroup=true"
           "&admin=invite_users+manage_video_chats+delete_messages+pin_messages")
    return KB([
        [B("「ᴛᴀᴘ ᴛᴏ sᴇᴇ ᴍᴀɢɪᴄ」", url=add, style=P)],
        [B("「ᴡɛʙsɪᴛɛ」", url=WEBSITE_URL, style=P), B("「sᴜᴘᴘᴏʀᴛ」", url=SUPPORT_URL, style=P)],
        [B("「ηᴇᴛᴡᴏʀᴋ」", url=NETWORK_URL), B("「ᴍʏ ʜᴏᴍᴇ」", url=HOME_URL)],
        [B("「ʜᴇʟᴘ ᴀηᴅ ᴄᴏᴍᴍᴀηᴅs」", cb="help:main")],
        [B("「ᴍʏ ᴍᴀsᴛᴇʀ」", url=OWNER_URL, style=D)],
    ])


HELP_MAIN = (
    "Chose The Category For Which You Wanna Get Help .\n"
    f'Ask Your Doubts At <a href="{SUPPORT_URL}">Support Chat</a>\n\n'
    "All Commands Can Be Used With : /"
)

HELP_BTNS = [
    ("ᴀᴅᴍɪɴ", "admin"), ("ᴀᴜᴛʜ", "auth"), ("ɢ-ᴄᴀsᴛ", "gcast"),
    ("ʙʟ-ᴄʜᴀᴛ", "blchat"), ("ʙʟ-ᴜsᴇʀs", "bluser"), ("ᴄ-ᴘʟᴀʏ", "cplay"),
    ("ɢ-ʙᴀɴ", "gban"), ("ʟᴏᴏᴘ", "loop"), ("ʟᴏɢ", "log"),
    ("ᴘɪɴɢ", "ping"), ("ᴘʟᴀʏ", "play"), ("sʜᴜғғʟᴇ", "shuffle"),
    ("sᴇᴇᴋ", "seek"), ("sᴏɴɢ", "song"), ("sᴘᴇᴇᴅ", "speed"),
]


def help_markup() -> dict:
    rows = []
    for i in range(0, len(HELP_BTNS), 3):
        rows.append([B(n, cb=f"help:{k}") for n, k in HELP_BTNS[i:i + 3]])
    rows.append([B("ᴍᴀss ᴀᴄᴛɪᴏɴ", cb="help:mass"), B("ᴏᴡɴᴇʀ", url=OWNER_URL)])
    rows.append([B("◉ ʙᴀᴄᴋ ◉", cb="help:back")])
    return KB(rows)


def back_markup() -> dict:
    return KB([[B("◉ ʙᴀᴄᴋ ◉", cb="help:main")]])


HELP = {
"admin": """<b>ᴀᴅᴍɪɴ ᴄᴏᴍᴍᴀɴᴅs :</b>

ᴊᴜsᴛ ᴀᴅᴅ ᴄ ɪɴ ᴛʜᴇ sᴛᴀʀᴛɪɴɢ ᴏғ ᴛʜᴇ ᴄᴏᴍᴍᴀɴᴅs ᴛᴏ ᴜsᴇ ᴛʜᴇᴍ ғᴏʀ ᴄʜᴀɴɴᴇʟ.

/pause : ᴩᴀᴜsᴇ ᴛʜᴇ ᴄᴜʀʀᴇɴᴛ ᴩʟᴀʏɪɴɢ sᴛʀᴇᴀᴍ.

/resume : ʀᴇsᴜᴍᴇ ᴛʜᴇ ᴩᴀᴜsᴇᴅ sᴛʀᴇᴀᴍ.

/skip : sᴋɪᴩ ᴛʜᴇ ᴄᴜʀʀᴇɴᴛ ᴩʟᴀʏɪɴɢ sᴛʀᴇᴀᴍ ᴀɴᴅ sᴛᴀʀᴛ sᴛʀᴇᴀᴍɪɴɢ ᴛʜᴇ ɴᴇxᴛ ᴛʀᴀᴄᴋ ɪɴ ǫᴜᴇᴜᴇ.

/end ᴏʀ /stop : ᴄʟᴇᴀʀs ᴛʜᴇ ǫᴜᴇᴜᴇ ᴀɴᴅ ᴇɴᴅ ᴛʜᴇ ᴄᴜʀʀᴇɴᴛ ᴩʟᴀʏɪɴɢ sᴛʀᴇᴀᴍ.

/player : ɢᴇᴛ ᴀ ɪɴᴛᴇʀᴀᴄᴛɪᴠᴇ ᴩʟᴀʏᴇʀ ᴩᴀɴᴇʟ.

/queue : sʜᴏᴡs ᴛʜᴇ ǫᴜᴇᴜᴇᴅ ᴛʀᴀᴄᴋs ʟɪsᴛ.""",
"auth": """<b>ᴀᴜᴛʜ ᴜsᴇʀs :</b>

ᴀᴜᴛʜ ᴜsᴇʀs ᴄᴀɴ ᴜsᴇ ᴀᴅᴍɪɴ ʀɪɢʜᴛs ɪɴ ᴛʜᴇ ʙᴏᴛ ᴡɪᴛʜᴏᴜᴛ ᴀᴅᴍɪɴ ʀɪɢʜᴛs ɪɴ ᴛʜᴇ ᴄʜᴀᴛ.

/auth [ᴜsᴇʀɴᴀᴍᴇ/ᴜsᴇʀ_ɪᴅ] : ᴀᴅᴅ ᴀ ᴜsᴇʀ ᴛᴏ ᴀᴜᴛʜ ʟɪsᴛ ᴏғ ᴛʜᴇ ʙᴏᴛ.
/unauth [ᴜsᴇʀɴᴀᴍᴇ/ᴜsᴇʀ_ɪᴅ] : ʀᴇᴍᴏᴠᴇ ᴀ ᴀᴜᴛʜ ᴜsᴇʀs ғʀᴏᴍ ᴛʜᴇ ᴀᴜᴛʜ ᴜsᴇʀs ʟɪsᴛ.
/authusers : sʜᴏᴡs ᴛʜᴇ ʟɪsᴛ ᴏғ ᴀᴜᴛʜ ᴜsᴇʀs ᴏғ ᴛʜᴇ ɢʀᴏᴜᴩ.""",
"gcast": """<b>ʙʀᴏᴀᴅᴄᴀsᴛ ғᴇᴀᴛᴜʀᴇ [ᴏɴʟʏ ғᴏʀ sᴜᴅᴏᴇʀs] :</b>

/broadcast [ᴍᴇssᴀɢᴇ ᴏʀ ʀᴇᴩʟʏ ᴛᴏ ᴀ ᴍᴇssᴀɢᴇ] : ʙʀᴏᴀᴅᴄᴀsᴛ ᴀ ᴍᴇssᴀɢᴇ ᴛᴏ sᴇʀᴠᴇᴅ ᴄʜᴀᴛs ᴏғ ᴛʜᴇ ʙᴏᴛ.

<b>ʙʀᴏᴀᴅᴄᴀsᴛɪɴɢ ᴍᴏᴅᴇs :</b>
-pin : ᴩɪɴs ʏᴏᴜʀ ʙʀᴏᴀᴅᴄᴀsᴛᴇᴅ ᴍᴇssᴀɢᴇs ɪɴ sᴇʀᴠᴇᴅ ᴄʜᴀᴛs.
-pinloud : ᴩɪɴs ʏᴏᴜʀ ʙʀᴏᴀᴅᴄᴀsᴛᴇᴅ ᴍᴇssᴀɢᴇ ɪɴ sᴇʀᴠᴇᴅ ᴄʜᴀᴛs ᴀɴᴅ sᴇɴᴅ ɴᴏᴛɪғɪᴄᴀᴛɪᴏɴ ᴛᴏ ᴛʜᴇ ᴍᴇᴍʙᴇʀs.
-user : ʙʀᴏᴀᴅᴄᴀsᴛs ᴛʜᴇ ᴍᴇssᴀɢᴇ ᴛᴏ ᴛʜᴇ ᴜsᴇʀs ᴡʜᴏ ʜᴀᴠᴇ sᴛᴀʀᴛᴇᴅ ʏᴏᴜʀ ʙᴏᴛ.
-assistant : ʙʀᴏᴀᴅᴄᴀsᴛ ʏᴏᴜʀ ᴍᴇssᴀɢᴇ ғʀᴏᴍ ᴛʜᴇ ᴀssɪᴛᴀɴᴛ ᴀᴄᴄᴏᴜɴᴛ ᴏғ ᴛʜᴇ ʙᴏᴛ.
-nobot : ғᴏʀᴄᴇs ᴛʜᴇ ʙᴏᴛ ᴛᴏ ɴᴏᴛ ʙʀᴏᴀᴅᴄᴀsᴛ ᴛʜᴇ ᴍᴇssᴀɢᴇ..

<b>ᴇxᴀᴍᴩʟᴇ:</b> /broadcast -user -assistant -pin ᴛᴇsᴛɪɴɢ ʙʀᴏᴀᴅᴄᴀsᴛ""",
"blchat": """<b>ᴄʜᴀᴛ ʙʟᴀᴄᴋʟɪsᴛ ғᴇᴀᴛᴜʀᴇ : [ᴏɴʟʏ ғᴏʀ sᴜᴅᴏᴇʀs]</b>

ʀᴇsᴛʀɪᴄᴛ sʜɪᴛ ᴄʜᴀᴛs ᴛᴏ ᴜsᴇ ᴏᴜʀ ᴘʀᴇᴄɪᴏᴜs ʙᴏᴛ.

/blacklistchat [ᴄʜᴀᴛ ɪᴅ] : ʙʟᴀᴄᴋʟɪsᴛ ᴀ ᴄʜᴀᴛ ғʀᴏᴍ ᴜsɪɴɢ ᴛʜᴇ ʙᴏᴛ.
/whitelistchat [ᴄʜᴀᴛ ɪᴅ] : ᴡʜɪᴛᴇʟɪsᴛ ᴛʜᴇ ʙʟᴀᴄᴋʟɪsᴛᴇᴅ ᴄʜᴀᴛ.
/blacklistedchat : sʜᴏᴡs ᴛʜᴇ ʟɪsᴛ ᴏғ ʙʟᴀᴄᴋʟɪsᴛᴇᴅ ᴄʜᴀᴛs.""",
"bluser": """<b>ʙʟᴏᴄᴋ ᴜsᴇʀs: [ᴏɴʟʏ ғᴏʀ sᴜᴅᴏᴇʀs]</b>

sᴛᴀʀᴛs ɪɢɴᴏʀɪɴɢ ᴛʜᴇ ʙʟᴀᴄᴋʟɪsᴛᴇᴅ ᴜsᴇʀ, sᴏ ᴛʜᴀᴛ ʜᴇ ᴄᴀɴ'ᴛ ᴜsᴇ ʙᴏᴛ ᴄᴏᴍᴍᴀɴᴅs.

/block [ᴜsᴇʀɴᴀᴍᴇ ᴏʀ ʀᴇᴩʟʏ ᴛᴏ ᴀ ᴜsᴇʀ] : ʙʟᴏᴄᴋ ᴛʜᴇ ᴜsᴇʀ ғʀᴏᴍ ᴏᴜʀ ʙᴏᴛ.
/unblock [ᴜsᴇʀɴᴀᴍᴇ ᴏʀ ʀᴇᴩʟʏ ᴛᴏ ᴀ ᴜsᴇʀ] : ᴜɴʙʟᴏᴄᴋs ᴛʜᴇ ʙʟᴏᴄᴋᴇᴅ ᴜsᴇʀ.
/blockedusers : sʜᴏᴡs ᴛʜᴇ ʟɪsᴛ ᴏғ ʙʟᴏᴄᴋᴇᴅ ᴜsᴇʀs.""",
"cplay": """<b>ᴄʜᴀɴɴᴇʟ ᴩʟᴀʏ ᴄᴏᴍᴍᴀɴᴅs:</b>

ʏᴏᴜ ᴄᴀɴ sᴛʀᴇᴀᴍ ᴀᴜᴅɪᴏ/ᴠɪᴅᴇᴏ ɪɴ ᴄʜᴀɴɴᴇʟ.

/cplay : sᴛᴀʀᴛs sᴛʀᴇᴀᴍɪɴɢ ᴛʜᴇ ʀᴇǫᴜᴇsᴛᴇᴅ ᴀᴜᴅɪᴏ ᴛʀᴀᴄᴋ ᴏɴ ᴄʜᴀɴɴᴇʟ's ᴠɪᴅᴇᴏᴄʜᴀᴛ.
/cvplay : sᴛᴀʀᴛs sᴛʀᴇᴀᴍɪɴɢ ᴛʜᴇ ʀᴇǫᴜᴇsᴛᴇᴅ ᴠɪᴅᴇᴏ ᴛʀᴀᴄᴋ ᴏɴ ᴄʜᴀɴɴᴇʟ's ᴠɪᴅᴇᴏᴄʜᴀᴛ.
/cplayforce or /cvplayforce : sᴛᴏᴩs ᴛʜᴇ ᴏɴɢᴏɪɴɢ sᴛʀᴇᴀᴍ ᴀɴᴅ sᴛᴀʀᴛs sᴛʀᴇᴀᴍɪɴɢ ᴛʜᴇ ʀᴇǫᴜᴇsᴛᴇᴅ ᴛʀᴀᴄᴋ.

/channelplay [ᴄʜᴀᴛ ᴜsᴇʀɴᴀᴍᴇ ᴏʀ ɪᴅ] ᴏʀ [ᴅɪsᴀʙʟᴇ] : ᴄᴏɴɴᴇᴄᴛ ᴄʜᴀɴɴᴇʟ ᴛᴏ ᴀ ɢʀᴏᴜᴩ ᴀɴᴅ sᴛᴀʀᴛs sᴛʀᴇᴀᴍɪɴɢ ᴛʀᴀᴄᴋs ʙʏ ᴛʜᴇ ʜᴇʟᴩ ᴏғ ᴄᴏᴍᴍᴀɴᴅs sᴇɴᴛ ɪɴ ɢʀᴏᴜᴩ.""",
"gban": """<b>ɢʟᴏʙᴀʟ ʙᴀɴ ғᴇᴀᴛᴜʀᴇ [ᴏɴʟʏ ғᴏʀ sᴜᴅᴏᴇʀs] :</b>

/gban [ᴜsᴇʀɴᴀᴍᴇ ᴏʀ ʀᴇᴩʟʏ ᴛᴏ ᴀ ᴜsᴇʀ] : ɢʟᴏʙᴀʟʟʏ ʙᴀɴs ᴛʜᴇ ᴜsᴇʀ ғʀᴏᴍ ᴀʟʟ ᴛʜᴇ sᴇʀᴠᴇᴅ ᴄʜᴀᴛs ᴀɴᴅ ʙʟᴀᴄᴋʟɪsᴛ ʜɪᴍ ғʀᴏᴍ ᴜsɪɴɢ ᴛʜᴇ ʙᴏᴛ.
/ungban [ᴜsᴇʀɴᴀᴍᴇ ᴏʀ ʀᴇᴩʟʏ ᴛᴏ ᴀ ᴜsᴇʀ] : ɢʟᴏʙᴀʟʟʏ ᴜɴʙᴀɴs ᴛʜᴇ ɢʟᴏʙᴀʟʟʏ ʙᴀɴɴᴇᴅ ᴜsᴇʀ.
/gbannedusers : sʜᴏᴡs ᴛʜᴇ ʟɪsᴛ ᴏғ ɢʟᴏʙᴀʟʟʏ ʙᴀɴɴᴇᴅ ᴜsᴇʀs.""",
"loop": """<b>ʟᴏᴏᴘ sᴛʀᴇᴀᴍ :</b>

sᴛᴀʀᴛs sᴛʀᴇᴀᴍɪɴɢ ᴛʜᴇ ᴏɴɢᴏɪɴɢ sᴛʀᴇᴀᴍ ɪɴ ʟᴏᴏᴘ

/loop [enable/disable] : ᴇɴᴀʙʟᴇs/ᴅɪsᴀʙʟᴇs ʟᴏᴏᴘ ғᴏʀ ᴛʜᴇ ᴏɴɢᴏɪɴɢ sᴛʀᴇᴀᴍ
/loop [1, 2, 3, ...] : ᴇɴᴀʙʟᴇs ᴛʜᴇ ʟᴏᴏᴘ ғᴏʀ ᴛʜᴇ ɢɪᴠᴇɴ ᴠᴀʟᴜᴇ.""",
"log": """<b>ᴍᴀɪɴᴛᴇɴᴀɴᴄᴇ ᴍᴏᴅᴇ [ᴏɴʟʏ ғᴏʀ sᴜᴅᴏᴇʀs] :</b>

/logs : ɢᴇᴛ ʟᴏɢs ᴏғ ᴛʜᴇ ʙᴏᴛ.

/logger [ᴇɴᴀʙʟᴇ/ᴅɪsᴀʙʟᴇ] : ʙᴏᴛ ᴡɪʟʟ sᴛᴀʀᴛ ʟᴏɢɢɪɴɢ ᴛʜᴇ ᴀᴄᴛɪᴠɪᴛɪᴇs ʜᴀᴩᴩᴇɴ ᴏɴ ʙᴏᴛ.

/maintenance [ᴇɴᴀʙʟᴇ/ᴅɪsᴀʙʟᴇ] : ᴇɴᴀʙʟᴇ ᴏʀ ᴅɪsᴀʙʟᴇ ᴛʜᴇ ᴍᴀɪɴᴛᴇɴᴀɴᴄᴇ ᴍᴏᴅᴇ ᴏғ ʏᴏᴜʀ ʙᴏᴛ.""",
"ping": """<b>ᴘɪɴɢ &amp; sᴛᴀᴛs :</b>

/start : sᴛᴀʀᴛs ᴛʜᴇ ᴍᴜsɪᴄ ʙᴏᴛ.
/help : ɢᴇᴛ ʜᴇʟᴩ ᴍᴇɴᴜ ᴡɪᴛʜ ᴇxᴩʟᴀɴᴀᴛɪᴏɴ ᴏғ ᴄᴏᴍᴍᴀɴᴅs.

/ping : sʜᴏᴡs ᴛʜᴇ ᴩɪɴɢ ᴀɴᴅ sʏsᴛᴇᴍ sᴛᴀᴛs ᴏғ ᴛʜᴇ ʙᴏᴛ.

/stats : sʜᴏᴡs ᴛʜᴇ ᴏᴠᴇʀᴀʟʟ sᴛᴀᴛs ᴏғ ᴛʜᴇ ʙᴏᴛ.""",
"play": """<b>ᴩʟᴀʏ ᴄᴏᴍᴍᴀɴᴅs :</b>

v : sᴛᴀɴᴅs ғᴏʀ ᴠɪᴅᴇᴏ ᴩʟᴀʏ.
force : sᴛᴀɴᴅs ғᴏʀ ғᴏʀᴄᴇ ᴩʟᴀʏ.

/play ᴏʀ /vplay : sᴛᴀʀᴛs sᴛʀᴇᴀᴍɪɴɢ ᴛʜᴇ ʀᴇǫᴜᴇsᴛᴇᴅ ᴛʀᴀᴄᴋ ᴏɴ ᴠɪᴅᴇᴏᴄʜᴀᴛ.

/playforce ᴏʀ /vplayforce : sᴛᴏᴩs ᴛʜᴇ ᴏɴɢᴏɪɴɢ sᴛʀᴇᴀᴍ ᴀɴᴅ sᴛᴀʀᴛs sᴛʀᴇᴀᴍɪɴɢ ᴛʜᴇ ʀᴇǫᴜᴇsᴛᴇᴅ ᴛʀᴀᴄᴋ.""",
"shuffle": """<b>sʜᴜғғʟᴇ ǫᴜᴇᴜᴇ :</b>

/shuffle : sʜᴜғғʟᴇ's ᴛʜᴇ ǫᴜᴇᴜᴇ.
/queue : sʜᴏᴡs ᴛʜᴇ sʜᴜғғʟᴇᴅ ǫᴜᴇᴜᴇ.""",
"seek": """<b>sᴇᴇᴋ sᴛʀᴇᴀᴍ :</b>

/seek [ᴅᴜʀᴀᴛɪᴏɴ ɪɴ sᴇᴄᴏɴᴅs] : sᴇᴇᴋ ᴛʜᴇ sᴛʀᴇᴀᴍ ᴛᴏ ᴛʜᴇ ɢɪᴠᴇɴ ᴅᴜʀᴀᴛɪᴏɴ.
/seekback [ᴅᴜʀᴀᴛɪᴏɴ ɪɴ sᴇᴄᴏɴᴅs] : ʙᴀᴄᴋᴡᴀʀᴅ sᴇᴇᴋ ᴛʜᴇ sᴛʀᴇᴀᴍ ᴛᴏ ᴛʜᴇ ɢɪᴠᴇɴ ᴅᴜʀᴀᴛɪᴏɴ.""",
"song": """<b>sᴏɴɢ ᴅᴏᴡɴʟᴏᴀᴅ</b>

/song [sᴏɴɢ ɴᴀᴍᴇ/ʏᴛ ᴜʀʟ] : ᴅᴏᴡɴʟᴏᴀᴅ ᴀɴʏ ᴛʀᴀᴄᴋ ғʀᴏᴍ ʏᴏᴜᴛᴜʙᴇ ɪɴ ᴍᴘ3 ᴏʀ ᴍᴘ4 ғᴏʀᴍᴀᴛs.""",
"speed": """<b>sᴘᴇᴇᴅ ᴄᴏᴍᴍᴀɴᴅs :</b>

ʏᴏᴜ ᴄᴀɴ ᴄᴏɴᴛʀᴏʟ ᴛʜᴇ ᴘʟᴀʏʙᴀᴄᴋ sᴘᴇᴇᴅ ᴏғ ᴛʜᴇ ᴏɴɢᴏɪɴɢ sᴛʀᴇᴀᴍ. [ᴀᴅᴍɪɴs ᴏɴʟʏ]

/speed or /playback : ғᴏʀ ᴀᴅᴊᴜsᴛɪɴɢ ᴛʜᴇ ᴀᴜᴅɪᴏ ᴘʟᴀʏʙᴀᴄᴋ sᴘᴇᴇᴅ ɪɴ ɢʀᴏᴜᴘ.
/cspeed or /cplayback : ғᴏʀ ᴀᴅᴊᴜsᴛɪɴɢ ᴛʜᴇ ᴀᴜᴅɪᴏ ᴘʟᴀʏʙᴀᴄᴋ sᴘᴇᴇᴅ ɪɴ ᴄʜᴀɴɴᴇʟ.""",
"mass": """<b>ᴍᴀꜱꜱ ᴀᴄᴛɪᴏɴ ᴄᴏᴍᴍᴀɴᴅs :</b>

ɴᴏᴛᴇ : ᴍᴀꜱꜱ ᴀᴄᴛɪᴏɴ ᴏɴʟʏ ᴄᴀɴ ᴜꜱᴇ ɢʀᴏᴜᴘ ᴏᴡɴᴇʀ.

/banall : ʙᴀɴ ᴀʟʟ ɢʀᴏᴜᴘ ᴍᴇᴍʙᴇʀꜱ.
/unbanall : ᴜɴʙᴀɴ ᴀʟʟ ʙᴀɴɴᴇᴅ ɢʀᴏᴜᴘ ᴍᴇᴍʙᴇʀꜱ.
/muteall : ᴍᴜᴛᴇ ᴀʟʟ ɢʀᴏᴜᴘ ᴍᴇᴍʙᴇʀꜱ.
/unmuteall : ᴜɴᴍᴜᴛᴇ ᴀʟʟ ᴍᴜᴛᴇᴅ ɢʀᴏᴜᴘ ᴍᴇᴍʙᴇʀꜱ.
/kickall : ᴋɪᴄᴋ ᴀʟʟ ɢʀᴏᴜᴘ ᴍᴇᴍʙᴇʀꜱ.
/unpinall : ᴜɴᴘɪɴᴅ ᴀʟʟ ᴘɪɴɴᴇᴅ ᴍᴇꜱꜱᴇɢᴇꜱ ɪɴ ɢʀᴏᴜᴘ.""",
}


# ───────────────────────── PANEL SENDER ─────────────────────────
def plain_len(text: str) -> int:
    return len(re.sub(r"<[^>]+>", "", text))


async def send_panel(chat_id: int, text: str, markup: dict):
    base = {"chat_id": chat_id, "parse_mode": "HTML", "reply_markup": markup}
    if store.photo and plain_len(text) <= 1024:
        try:
            return await bapi("sendPhoto", photo=store.photo, caption=text, **base)
        except Exception as e:
            log.warning("panel photo fail: %s", e)
    return await bapi("sendMessage", text=text, link_preview_options=NOPREVIEW, **base)


async def show_panel(cq, text: str, markup: dict):
    msg = cq.message
    want_photo = bool(store.photo) and plain_len(text) <= 1024
    base = {"chat_id": msg.chat.id, "message_id": msg.id,
            "parse_mode": "HTML", "reply_markup": markup}
    try:
        if msg.photo and want_photo:
            await bapi("editMessageCaption", caption=text, **base)
        elif (not msg.photo) and not want_photo:
            await bapi("editMessageText", text=text, link_preview_options=NOPREVIEW, **base)
        else:
            await msg.delete()
            await send_panel(msg.chat.id, text, markup)
    except RuntimeError as e:
        if "not modified" not in str(e).lower():
            raise


# ───────────────────────── GUARD (blacklist / maintenance) ─────────────────────────
@bot.on_message(filters.incoming, group=-1)
async def guard(_, m: Message):
    uid = m.from_user.id if m.from_user else 0
    if m.chat.type in (ChatType.GROUP, ChatType.SUPERGROUP):
        if m.chat.id not in store.chats:
            store.chats.add(m.chat.id)
            store.save()
    elif m.chat.type == ChatType.PRIVATE and uid not in store.users:
        store.users.add(uid)
        store.save()
    if uid in SUDO:
        return
    if m.chat.id in store.bl_chats:
        try:
            await bot.leave_chat(m.chat.id)
        except Exception:
            pass
        m.stop_propagation()
    if uid in store.bl_users or uid in store.gbanned:
        m.stop_propagation()
    if store.maintenance and (m.text or "").startswith("/"):
        await m.reply_text("🛠 ʙᴏᴛ ɪs ᴜɴᴅᴇʀ ᴍᴀɪɴᴛᴇɴᴀɴᴄᴇ, ᴘʟᴇᴀsᴇ ᴛʀʏ ʟᴀᴛᴇʀ.")
        m.stop_propagation()


@bot.on_callback_query(group=-1)
async def cb_guard(_, cq):
    uid = cq.from_user.id
    if uid in SUDO:
        return
    if uid in store.bl_users or uid in store.gbanned:
        await cq.answer("❌ ʏᴏᴜ ᴀʀᴇ ʙʟᴏᴄᴋᴇᴅ.", show_alert=True)
        cq.stop_propagation()


@bot.on_message(filters.new_chat_members)
async def new_members(_, m: Message):
    me = await bot.get_me()
    for u in m.new_chat_members:
        if u.id == me.id:
            await log_event(f"Bot added to {m.chat.title} ({m.chat.id})")
        elif u.id in store.gbanned:
            try:
                await bot.ban_chat_member(m.chat.id, u.id)
            except Exception:
                pass


# ───────────────────────── START / HELP ─────────────────────────
@bot.on_message(filters.command("start"))
async def start_cmd(_, m: Message):
    await send_panel(m.chat.id, start_caption(m.from_user), start_markup())


@bot.on_message(filters.command("help"))
async def help_cmd(_, m: Message):
    await send_panel(m.chat.id, HELP_MAIN, help_markup())


@bot.on_callback_query(filters.regex(r"^help:"))
async def help_cb(_, cq):
    key = cq.data.split(":", 1)[1]
    if key == "main":
        await show_panel(cq, HELP_MAIN, help_markup())
    elif key == "back":
        await show_panel(cq, start_caption(cq.from_user), start_markup())
    elif key in HELP:
        await show_panel(cq, HELP[key], back_markup())
    await cq.answer()


@bot.on_message(filters.command("add_photo") & filters.user(list(SUDO)))
async def add_photo(_, m: Message):
    src = m if m.photo else m.reply_to_message
    if not src or not src.photo:
        return await m.reply_text("❌ ᴋɪsɪ ᴘʜᴏᴛᴏ ᴘᴇ ʀᴇᴘʟʏ ᴋᴀʀᴋᴇ <code>/add_photo</code> ʙʜᴇᴊᴏ, ʏᴀ ᴘʜᴏᴛᴏ ᴋᴇ ᴄᴀᴘᴛɪᴏɴ ᴍᴇ ʟɪᴋʜᴏ.")
    store.photo = src.photo.file_id
    store.save()
    await m.reply_text("✅ sᴛᴀʀᴛ ᴘʜᴏᴛᴏ sᴇᴛ ʜᴏ ɢᴀʏɪ.")


@bot.on_message(filters.command("ping"))
async def ping_cmd(_, m: Message):
    t0 = time.time()
    r = await m.reply_text("🏓 ...")
    ms = round((time.time() - t0) * 1000)
    await r.edit_text(qt(f"🏓 <b>ᴘɪɴɢ:</b> {mono(ms)} ᴍs") + "\n" + qt(sys_stats()))


@bot.on_message(filters.command("stats"))
async def stats_cmd(_, m: Message):
    await m.reply_text(
        qt(
            f"<b>ᴄʜᴀᴛs:</b> {mono(len(store.chats))}\n"
            f"<b>ᴜsᴇʀs:</b> {mono(len(store.users))}\n"
            f"<b>ᴀᴄᴛɪᴠᴇ sᴛʀᴇᴀᴍs:</b> {mono(len(queues))}\n"
            f"<b>ʙʟᴀᴄᴋʟɪsᴛᴇᴅ ᴄʜᴀᴛs:</b> {mono(len(store.bl_chats))}\n"
            f"<b>ʙʟᴏᴄᴋᴇᴅ ᴜsᴇʀs:</b> {mono(len(store.bl_users))}\n"
            f"<b>ɢʙᴀɴɴᴇᴅ ᴜsᴇʀs:</b> {mono(len(store.gbanned))}"
        ) + "\n" + qt(sys_stats())
    )


# ───────────────────────── PLAYER CORE ─────────────────────────
def played(t: dict, spd: float = 1.0) -> float:
    if t.get("paused") or not t.get("t0"):
        return t.get("pos", 0)
    return t.get("pos", 0) + (time.time() - t["t0"]) * spd


def track_ended(t: dict, spd: float = 1.0) -> bool:
    if t.get("live") or not t.get("duration") or t.get("paused"):
        return False
    return played(t, spd) >= t["duration"] + 8


async def _watch(target: int, track: dict):
    """stream_end event miss ho jaye to bhi gaana khatam hote hi queue aage badhe."""
    try:
        while True:
            await asyncio.sleep(3)
            qu = queues.get(target)
            if not qu or qu[0] is not track:
                return
            if track_ended(track, speeds.get(target, 1.0)):
                break
        last_wd[target] = time.time()
        await advance(target, from_end=True)
    except asyncio.CancelledError:
        pass
    except Exception as e:
        log.error("watchdog error: %s", e)


def cancel_watch(target: int):
    w = watchers.pop(target, None)
    if w and w is not asyncio.current_task():
        w.cancel()


def schedule_watch(target: int, track: dict):
    cancel_watch(target)
    if track.get("live") or not track.get("duration"):
        return
    watchers[target] = asyncio.create_task(_watch(target, track))


def card_text(t: dict) -> str:
    dur = "ʟɪᴠᴇ" if t.get("live") else f"{fmt_duration(t['duration'])} ᴍɪɴᴜᴛᴇs"
    return (
        qt("▣ <b>sᴛᴀʀᴛᴇᴅ sᴛʀᴇᴀᴍɪɴɢ♪</b>") + "\n"
        + qt(
            f'⊙ <b>ᴛɪᴛʟᴇ:</b> <a href="{t["link"]}">{esc(t["title"])}</a>\n'
            f"⊙ <b>ᴅᴜʀᴀᴛɪᴏɴ:</b> {dur}\n"
            f"⊙ <b>ʀᴇǫᴜᴇsᴛᴇᴅ ʙʏ:</b> {t['by']}"
        ) + "\n"
        + qt(f'❖ <b>ᴅᴇᴠᴇʟᴏᴘᴇʀ »</b> <a href="{OWNER_URL}">{DEV_NAME}</a>')
    )


def player_markup(target: int) -> dict:
    return KB([
        [
            B("▷", cb=f"ply:resume:{target}"),
            B("II", cb=f"ply:pause:{target}"),
            B("↻", cb=f"ply:replay:{target}"),
            B("▷I", cb=f"ply:skip:{target}"),
            B("▢", cb=f"ply:stop:{target}"),
        ],
        [B("「 ᴍʏ ʜᴏᴍᴇ 」", url=HOME_URL, style=P), B("「 ᴍʏ ᴍᴀsᴛᴇʀ 」", url=OWNER_URL, style=D)],
        [B("◉ ᴄʟᴏsᴇ ◉", cb=f"ply:close:{target}", style=D)],
    ])


async def send_card(target: int, t: dict):
    base = {"chat_id": notify.get(target, target), "parse_mode": "HTML",
            "reply_markup": player_markup(target)}
    try:
        await bapi("sendPhoto", photo=t["thumb"], caption=card_text(t), **base)
    except Exception as e:
        log.warning("card photo fail: %s", e)
        await bapi("sendMessage", text=card_text(t), link_preview_options=NOPREVIEW, **base)


async def start_track(target: int, track: dict, seek: int = 0):
    if not track.get("stream"):
        track["stream"] = await run(_resolve, track)
    spd = speeds.get(target, 1.0)
    params = []
    if seek:
        params.append(f"-ss {int(seek)}")
    if spd != 1.0:
        params.append(f"-filter:a atempo={spd}")
        if track["video"]:
            params.append(f"-filter:v setpts={round(1 / spd, 3)}*PTS")
    fp = " ".join(params) or None
    if track["video"]:
        ms = MediaStream(track["stream"], audio_parameters=AudioQuality.HIGH,
                         video_parameters=VideoQuality.HD_720p, ffmpeg_parameters=fp)
    else:
        ms = MediaStream(track["stream"], audio_parameters=AudioQuality.HIGH,
                         video_flags=MediaStream.Flags.IGNORE, ffmpeg_parameters=fp)
    await calls.play(target, ms)
    now = time.time()
    track.update(pos=seek, t0=now, paused=False, special=bool(fp), started=now)
    schedule_watch(target, track)


async def stop_call(target: int):
    cancel_watch(target)
    queues.pop(target, None)
    loops.pop(target, None)
    speeds.pop(target, None)
    try:
        await calls.leave_call(target)
    except Exception:
        pass


async def begin(target: int, track: dict):
    try:
        await start_track(target, track)
    except Exception as e:
        log.error("play error: %s", e)
        chat = notify.get(target, target)
        if "GroupCall" in type(e).__name__:
            await bot.send_message(
                chat, "❌ ᴠᴏɪᴄᴇ ᴄʜᴀᴛ ᴀᴄᴛɪᴠᴇ ɴᴀʜɪ ʜᴀɪ. ᴘᴇʜʟᴇ ᴠᴏɪᴄᴇ ᴄʜᴀᴛ sᴛᴀʀᴛ ᴋᴀʀᴏ, ᴘʜɪʀ /play ᴋᴀʀᴏ."
            )
            return await stop_call(target)
        await bot.send_message(chat, f"❌ ᴘʟᴀʏ ᴇʀʀᴏʀ: <code>{esc(str(e)[:200])}</code>")
        return await advance(target)
    await send_card(target, track)
    await log_event(f"Playing '{track['title']}' in {target}")


async def advance(target: int, from_end: bool = False):
    qu = queues.get(target)
    if not qu:
        return await stop_call(target)
    if from_end and loops.get(target, 0) > 0:
        loops[target] -= 1
        return await begin(target, qu[0])
    qu.pop(0)
    if not qu:
        return await stop_call(target)
    await begin(target, qu[0])


# ───────────────────────── PLAY COMMANDS ─────────────────────────
PLAY_CMDS = ["play", "vplay", "playforce", "vplayforce",
             "cplay", "cvplay", "cplayforce", "cvplayforce", "live"]


@bot.on_message(filters.command(PLAY_CMDS) & filters.group)
async def play_cmd(_, m: Message):
    if not assistant_ready():
        return await m.reply_text("⚠️ ᴀssɪsᴛᴀɴᴛ ᴀᴅᴅ ɴᴀʜɪ ʜᴀɪ. ᴏᴡɴᴇʀ <code>/add_assistant</code> ᴋᴀʀᴇ.")
    cmd = m.command[0].lower()
    live = cmd == "live"
    channel = cmd.startswith("c") and not live
    base = cmd[1:] if channel else cmd
    video = base.startswith("v")
    force = base.endswith("force")

    target = m.chat.id
    if channel:
        target = store.cplay.get(m.chat.id)
        if not target:
            return await m.reply_text("❌ ᴄʜᴀɴɴᴇʟ ʟɪɴᴋ ɴᴀʜɪ ʜᴀɪ. ᴘᴇʜʟᴇ <code>/channelplay [ᴄʜᴀɴɴᴇʟ ɪᴅ/ᴜsᴇʀɴᴀᴍᴇ]</code> ᴋᴀʀᴏ.")
    if force and not await check_m(m):
        return await m.reply_text("❌ ғᴏʀᴄᴇ ᴘʟᴀʏ ꜱɪʀғ ᴀᴅᴍɪɴs/ᴀᴜᴛʜ ᴜsᴇʀs ᴋᴇ ʟɪʏᴇ ʜᴀɪ.")

    query = " ".join(m.command[1:])
    if not query and m.reply_to_message:
        query = m.reply_to_message.text or m.reply_to_message.caption or ""
    if not query:
        return await m.reply_text("❌ Usage: <code>/play song name ya YouTube link</code>")

    if not await assistant_in_chat(target):
        st = await m.reply_text(
            f"ᴘʟᴇᴀsᴇ ᴡᴀɪᴛ...\n\nɪɴᴠɪᴛɪɴɢ {esc(BOT_NAME)} ᴀssɪsᴛᴀɴᴛ ᴛᴏ ʏᴏᴜʀ ᴄʜᴀᴛ..."
        )
        if not await join_assistant(target):
            return await st.edit_text(
                "❌ ᴀssɪsᴛᴀɴᴛ ᴊᴏɪɴ ɴᴀʜɪ ʜᴏ ᴘᴀʏᴀ.\nʙᴏᴛ ᴋᴏ <b>Invite Users via Link</b> ᴀᴅᴍɪɴ ʀɪɢʜᴛ ᴅᴏ, "
                "ʏᴀ ᴀssɪsᴛᴀɴᴛ ᴋᴏ ᴍᴀɴᴜᴀʟʟʏ ᴀᴅᴅ ᴋᴀʀᴏ."
            )
        await st.edit_text("🔍 ᴘʀᴏᴄᴇssɪɴɢ, ᴘʟᴇᴀsᴇ ᴡᴀɪᴛ...")
    else:
        st = await m.reply_text("🔍 ᴘʀᴏᴄᴇssɪɴɢ, ᴘʟᴇᴀsᴇ ᴡᴀɪᴛ...")

    try:
        meta = await run(_meta, query)
    except Exception as e:
        log.error("meta error: %s", e)
        return await st.edit_text("❌ ɢᴀᴀɴᴀ ɴᴀʜɪ ᴍɪʟᴀ / sᴇᴀʀᴄʜ ᴇʀʀᴏʀ.")

    track = {**meta, "video": video, "live": live, "tid": next(TID),
             "by": mention(m.from_user) if m.from_user else "ᴀᴅᴍɪɴ",
             "by_id": m.from_user.id if m.from_user else 0}
    notify[target] = m.chat.id
    async with locks[target]:
        cur = queues.get(target)
        if cur and track_ended(cur[0], speeds.get(target, 1.0)):
            await advance(target)  # khatam ho chuka purana gaana hatao
        qu = queues.setdefault(target, [])
        if force:
            queues[target] = [track]
            await safe_delete(st)
            return await begin(target, track)
        qu.append(track)
        pos = len(qu) - 1
        if pos == 0:
            await safe_delete(st)
            return await begin(target, track)
    await safe_delete(st)
    text = (
        qt(f"⚡ <b>ᴀᴅᴅᴇᴅ ᴛᴏ ǫᴜᴇᴜᴇ ᴀᴛ #{mono(pos)}</b>") + "\n"
        + qt(
            f'≡ <a href="{track["link"]}">{esc(track["title"])}</a>\n'
            f"⊙ <b>ᴅᴜʀᴀᴛɪᴏɴ:</b> {fmt_duration(track['duration'])}\n"
            f"⊙ <b>ʀᴇǫᴜᴇsᴛᴇᴅ ʙʏ:</b> {track['by']}"
        )
    )
    rows = [
        [
            {"text": "▷ ᴘʟᴀʏ", "callback_data": f"qnext:{target}:{track['tid']}", "style": "danger"},
            {"text": "⚡ ᴘʟᴀʏ ɴᴏᴡ", "callback_data": f"qnow:{target}:{track['tid']}", "style": "danger"},
        ],
        [{"text": "◉ ᴄʟᴏsᴇ ◉", "callback_data": "cls:x", "style": "danger"}],
    ]
    await send_colored(m.chat.id, text, rows, reply_to=m.id)


@bot.on_callback_query(filters.regex(r"^qnow:"))
async def qnow_cb(_, cq):
    _, tgt, tid = cq.data.split(":")
    target, tid = int(tgt), int(tid)
    if not await is_auth(cq.message.chat.id, cq.from_user.id):
        return await cq.answer("❌ ꜱɪʀғ ᴀᴅᴍɪɴs / ᴀᴜᴛʜ ᴜsᴇʀs.", show_alert=True)
    async with locks[target]:
        qu = queues.get(target) or []
        track = next((x for x in qu if x.get("tid") == tid), None)
        if not track:
            return await cq.answer("❌ ʏᴇ ɢᴀᴀɴᴀ ᴀʙ ǫᴜᴇᴜᴇ ᴍᴇ ɴᴀʜɪ ʜᴀɪ.", show_alert=True)
        if qu[0] is track:
            return await cq.answer("▶️ ᴀʟʀᴇᴀᴅʏ ᴘʟᴀʏɪɴɢ.", show_alert=True)
        qu.remove(track)
        qu[0] = track  # abhi wala gaana replace, baaki queue same
        await cq.answer("▶️ ᴘʟᴀʏɪɴɢ ɴᴏᴡ")
        try:
            await cq.message.edit_text(
                f"▷ <b>ᴘʟᴀʏɪɴɢ ɴᴏᴡ:</b> {esc(track['title'])}", disable_web_page_preview=True
            )
        except Exception:
            pass
        await begin(target, track)


@bot.on_callback_query(filters.regex(r"^qnext:"))
async def qnext_cb(_, cq):
    _, tgt, tid = cq.data.split(":")
    target, tid = int(tgt), int(tid)
    async with locks[target]:
        qu = queues.get(target) or []
        track = next((x for x in qu if x.get("tid") == tid), None)
        if not track:
            return await cq.answer("❌ ʏᴇ ɢᴀᴀɴᴀ ᴀʙ ǫᴜᴇᴜᴇ ᴍᴇ ɴᴀʜɪ ʜᴀɪ.", show_alert=True)
        if cq.from_user.id not in SUDO and cq.from_user.id != track.get("by_id") and not await is_auth(
            cq.message.chat.id, cq.from_user.id
        ):
            return await cq.answer("❌ ꜱɪʀғ ʀᴇǫᴜᴇsᴛᴇʀ ʏᴀ ᴀᴅᴍɪɴs.", show_alert=True)
        if qu[0] is track:
            return await cq.answer("▶️ ᴀʟʀᴇᴀᴅʏ ᴘʟᴀʏɪɴɢ.", show_alert=True)
        qu.remove(track)
        qu.insert(1, track)
        await cq.answer("✅ ᴀʙ ʏᴇ ɴᴇxᴛ ᴘʟᴀʏ ʜᴏɢᴀ")
        try:
            await cq.message.edit_text(
                f"⏭ <b>ɴᴇxᴛ ᴘʟᴀʏɪɴɢ:</b> {esc(track['title'])}", disable_web_page_preview=True
            )
        except Exception:
            pass


@bot.on_callback_query(filters.regex(r"^cls:"))
async def close_cb(_, cq):
    await safe_delete(cq.message)
    await cq.answer()


# ───────────────────────── CONTROL COMMANDS ─────────────────────────
CTRL = {"pause", "resume", "skip", "end", "stop", "queue", "player",
        "shuffle", "loop", "seek", "seekback", "speed", "playback"}
CTRL_CMDS = list(CTRL) + ["c" + c for c in CTRL]
SPEEDS = [0.5, 0.75, 1.0, 1.5, 2.0]


@bot.on_message(filters.command(CTRL_CMDS) & filters.group)
async def ctrl_cmd(_, m: Message):
    try:
        await _ctrl_impl(m)
    except Exception as e:
        log.error("ctrl error: %s", e)
        await m.reply_text(f"❌ ᴇʀʀᴏʀ: <code>{esc(str(e)[:150])}</code>")


async def _ctrl_impl(m: Message):
    if not assistant_ready():
        return await m.reply_text("⚠️ ᴀssɪsᴛᴀɴᴛ ᴀᴅᴅ ɴᴀʜɪ ʜᴀɪ.")
    cmd = m.command[0].lower()
    target = m.chat.id
    if cmd not in CTRL and cmd[1:] in CTRL:
        cmd = cmd[1:]
        target = store.cplay.get(m.chat.id)
        if not target:
            return await m.reply_text("❌ ᴄʜᴀɴɴᴇʟ ʟɪɴᴋ ɴᴀʜɪ ʜᴀɪ. <code>/channelplay</code> ᴋᴀʀᴏ.")
    qu = queues.get(target)

    if cmd not in ("queue", "player") and not await check_m(m):
        return await m.reply_text("❌ ꜱɪʀғ ᴀᴅᴍɪɴs / ᴀᴜᴛʜ ᴜsᴇʀs ᴋᴇ ʟɪʏᴇ.")
    if not qu:
        return await m.reply_text("❌ ᴋᴜᴄʜ ᴘʟᴀʏ ɴᴀʜɪ ʜᴏ ʀᴀʜᴀ.")
    t = qu[0]
    spd = speeds.get(target, 1.0)
    who = mention(m.from_user) if m.from_user else "ᴀᴅᴍɪɴ"

    if cmd == "queue":
        text = f"🎶 <b>ɴᴏᴡ:</b> {esc(t['title'])}\n"
        if len(qu) > 1:
            text += "\n📜 <b>ᴜᴘ ɴᴇxᴛ:</b>\n"
            for i, x in enumerate(qu[1:16], 1):
                text += f"{mono(i)}. {esc(x['title'])} ({fmt_duration(x['duration'])})\n"
        return await m.reply_text(qt(text))
    if cmd == "player":
        return await send_card(target, t)
    if cmd == "pause":
        await calls.pause(target)
        t.update(pos=played(t, spd), t0=None, paused=True)
        return await m.reply_text(f"⏸ ᴘᴀᴜsᴇᴅ ʙʏ {who}")
    if cmd == "resume":
        await calls.resume(target)
        t.update(t0=time.time(), paused=False)
        return await m.reply_text(f"▶️ ʀᴇsᴜᴍᴇᴅ ʙʏ {who}")
    if cmd == "skip":
        await m.reply_text(f"⏭ sᴋɪᴘᴘᴇᴅ ʙʏ {who}")
        return await advance(target)
    if cmd in ("end", "stop"):
        await stop_call(target)
        return await m.reply_text(f"⏹ sᴛʀᴇᴀᴍ ᴇɴᴅᴇᴅ ʙʏ {who}")
    if cmd == "shuffle":
        if len(qu) < 3:
            return await m.reply_text("❌ sʜᴜғғʟᴇ ᴋᴇ ʟɪʏᴇ ǫᴜᴇᴜᴇ ᴍᴇ ᴋᴀᴍ sᴇ ᴋᴀᴍ 2 ɢᴀᴀɴᴇ ʜᴏɴᴇ ᴄʜᴀʜɪʏᴇ.")
        rest = qu[1:]
        random.shuffle(rest)
        queues[target] = [qu[0]] + rest
        return await m.reply_text("🔀 ǫᴜᴇᴜᴇ sʜᴜғғʟᴇᴅ. /queue sᴇ ᴅᴇᴋʜᴏ.")
    if cmd == "loop":
        arg = m.command[1].lower() if len(m.command) > 1 else ""
        if arg == "enable":
            n = 10
        elif arg == "disable":
            n = 0
        elif arg.isdigit() and 0 <= int(arg) <= 10:
            n = int(arg)
        else:
            return await m.reply_text("❌ Usage: <code>/loop enable|disable|1-10</code>")
        loops[target] = n
        return await m.reply_text(f"🔁 ʟᴏᴏᴘ: {mono(n)}" if n else "🔁 ʟᴏᴏᴘ ᴅɪsᴀʙʟᴇᴅ.")
    if cmd in ("seek", "seekback"):
        if t["live"] or not t["duration"]:
            return await m.reply_text("❌ ʟɪᴠᴇ sᴛʀᴇᴀᴍ ᴍᴇ sᴇᴇᴋ ɴᴀʜɪ ʜᴏᴛᴀ.")
        if len(m.command) < 2 or not m.command[1].isdigit():
            return await m.reply_text(f"❌ Usage: <code>/{cmd} 30</code> (seconds)")
        n = int(m.command[1])
        cur = played(t, spd)
        new = cur + n if cmd == "seek" else max(0, cur - n)
        if new > t["duration"] - 10:
            return await m.reply_text("❌ ᴅᴜʀᴀᴛɪᴏɴ ᴋᴇ ʙᴀᴀʜᴀʀ sᴇᴇᴋ ɴᴀʜɪ ʜᴏ sᴀᴋᴛᴀ.")
        try:
            await start_track(target, t, seek=int(new))
        except Exception as e:
            return await m.reply_text(f"❌ sᴇᴇᴋ ᴇʀʀᴏʀ: <code>{esc(str(e)[:150])}</code>")
        return await m.reply_text(f"⏩ sᴇᴇᴋᴇᴅ ᴛᴏ {fmt_duration(new)} ʙʏ {who}")
    if cmd in ("speed", "playback"):
        if t["live"]:
            return await m.reply_text("❌ ʟɪᴠᴇ sᴛʀᴇᴀᴍ ᴍᴇ sᴘᴇᴇᴅ ɴᴀʜɪ ʙᴀᴅʟᴀ ᴊᴀ sᴀᴋᴛᴀ.")
        row = [IKB(("✅ " if v == spd else "") + f"{v}x", callback_data=f"spd:{target}:{v}")
               for v in SPEEDS]
        return await m.reply_text(
            f"⚡ <b>sᴘᴇᴇᴅ sᴇʟᴇᴄᴛ ᴋᴀʀᴏ</b> (ᴄᴜʀʀᴇɴᴛ: {spd}x)", reply_markup=IKM([row])
        )


@bot.on_callback_query(filters.regex(r"^spd:"))
async def speed_cb(_, cq):
    _, tgt, val = cq.data.split(":")
    target, val = int(tgt), float(val)
    if not await is_auth(cq.message.chat.id, cq.from_user.id):
        return await cq.answer("❌ ᴀᴅᴍɪɴs ᴏɴʟʏ.", show_alert=True)
    qu = queues.get(target)
    if not qu:
        return await cq.answer("❌ ᴋᴜᴄʜ ᴘʟᴀʏ ɴᴀʜɪ ʜᴏ ʀᴀʜᴀ.", show_alert=True)
    t = qu[0]
    cur = played(t, speeds.get(target, 1.0))
    speeds[target] = val
    try:
        await start_track(target, t, seek=int(cur))
    except Exception as e:
        speeds[target] = 1.0
        return await cq.answer(f"Error: {str(e)[:150]}", show_alert=True)
    await cq.answer(f"✅ Speed {val}x")
    await cq.message.edit_text(f"⚡ <b>sᴘᴇᴇᴅ:</b> {val}x")


@bot.on_callback_query(filters.regex(r"^ply:"))
async def player_cb(_, cq):
    _, act, tgt = cq.data.split(":")
    target = int(tgt)
    if not await is_auth(cq.message.chat.id, cq.from_user.id):
        return await cq.answer("❌ ꜱɪʀғ ᴀᴅᴍɪɴs / ᴀᴜᴛʜ ᴜsᴇʀs.", show_alert=True)
    if act == "close":
        await cq.message.delete()
        return
    qu = queues.get(target)
    if not qu:
        return await cq.answer("❌ ᴋᴜᴄʜ ᴘʟᴀʏ ɴᴀʜɪ ʜᴏ ʀᴀʜᴀ.", show_alert=True)
    t = qu[0]
    try:
        if act == "pause":
            await calls.pause(target)
            t.update(pos=played(t, speeds.get(target, 1.0)), t0=None, paused=True)
        elif act == "resume":
            await calls.resume(target)
            t.update(t0=time.time(), paused=False)
        elif act == "replay":
            t.pop("stream", None)
            await start_track(target, t)
        elif act == "skip":
            await advance(target)
        elif act == "stop":
            await stop_call(target)
            await bot.send_message(cq.message.chat.id, f"⏹ sᴛʀᴇᴀᴍ ᴇɴᴅᴇᴅ ʙʏ {mention(cq.from_user)}")
    except Exception as e:
        return await cq.answer(f"Error: {str(e)[:150]}", show_alert=True)
    await cq.answer("✅")


# ───────────────────────── CHANNEL PLAY ─────────────────────────
@bot.on_message(filters.command("channelplay") & filters.group)
async def channelplay_cmd(_, m: Message):
    if not await is_chat_admin(m.chat.id, m.from_user.id if m.from_user else 0):
        return await m.reply_text("❌ ꜱɪʀғ ᴀᴅᴍɪɴs.")
    if len(m.command) < 2:
        return await m.reply_text("❌ Usage: <code>/channelplay [channel id/username]</code> ʏᴀ <code>disable</code>")
    arg = m.command[1].lstrip("@")
    if arg.lower() == "disable":
        store.cplay.pop(m.chat.id, None)
        store.save()
        return await m.reply_text("✅ ᴄʜᴀɴɴᴇʟ ᴘʟᴀʏ ᴅɪsᴀʙʟᴇᴅ.")
    try:
        ch = await bot.get_chat(int(arg) if arg.lstrip("-").isdigit() else arg)
    except Exception:
        return await m.reply_text("❌ ᴄʜᴀɴɴᴇʟ ɴᴀʜɪ ᴍɪʟᴀ. ʙᴏᴛ ᴋᴏ ᴄʜᴀɴɴᴇʟ ᴍᴇ ᴀᴅᴍɪɴ ʙᴀɴᴀᴏ.")
    if ch.type != ChatType.CHANNEL:
        return await m.reply_text("❌ ʏᴇ ᴄʜᴀɴɴᴇʟ ɴᴀʜɪ ʜᴀɪ.")
    store.cplay[m.chat.id] = ch.id
    store.save()
    await m.reply_text(f"✅ ᴄʜᴀɴɴᴇʟ ᴘʟᴀʏ ᴄᴏɴɴᴇᴄᴛᴇᴅ: <b>{esc(ch.title)}</b>")


# ───────────────────────── AUTH USERS ─────────────────────────
@bot.on_message(filters.command(["auth", "unauth", "authusers"]) & filters.group)
async def auth_cmd(_, m: Message):
    cmd = m.command[0].lower()
    uid = m.from_user.id if m.from_user else 0
    if cmd == "authusers":
        ids = store.auth.get(m.chat.id, set())
        if not ids:
            return await m.reply_text("📭 ᴋᴏɪ ᴀᴜᴛʜ ᴜsᴇʀ ɴᴀʜɪ ʜᴀɪ.")
        return await m.reply_text(qt("<b>ᴀᴜᴛʜ ᴜsᴇʀs:</b>\n" + "\n".join(
            f'• <a href="tg://user?id={i}">{i}</a>' for i in ids)))
    if not await is_chat_admin(m.chat.id, uid):
        return await m.reply_text("❌ ꜱɪʀғ ᴀᴅᴍɪɴs.")
    user = await get_target_user(m)
    if not user:
        return await m.reply_text(f"❌ Usage: <code>/{cmd} [username/user_id]</code> ʏᴀ ʀᴇᴘʟʏ ᴋᴀʀᴏ.")
    s = store.auth.setdefault(m.chat.id, set())
    if cmd == "auth":
        s.add(user.id)
        txt = f"✅ {mention(user)} ᴀᴜᴛʜ ʟɪsᴛ ᴍᴇ ᴀᴅᴅ ʜᴏ ɢᴀʏᴀ."
    else:
        s.discard(user.id)
        txt = f"✅ {mention(user)} ᴀᴜᴛʜ ʟɪsᴛ sᴇ ʜᴀᴛ ɢᴀʏᴀ."
    store.save()
    await m.reply_text(txt)


# ───────────────────────── SUDO: BLACKLIST / BLOCK / GBAN ─────────────────────────
SUDO_F = filters.user(list(SUDO))


@bot.on_message(filters.command(["blacklistchat", "whitelistchat"]) & SUDO_F)
async def blchat_cmd(_, m: Message):
    if len(m.command) < 2 or not m.command[1].lstrip("-").isdigit():
        return await m.reply_text("❌ Usage: <code>/blacklistchat [chat id]</code>")
    cid = int(m.command[1])
    if m.command[0].lower() == "blacklistchat":
        store.bl_chats.add(cid)
        txt = f"🚫 <code>{cid}</code> ʙʟᴀᴄᴋʟɪsᴛᴇᴅ."
    else:
        store.bl_chats.discard(cid)
        txt = f"✅ <code>{cid}</code> ᴡʜɪᴛᴇʟɪsᴛᴇᴅ."
    store.save()
    await m.reply_text(txt)


@bot.on_message(filters.command("blacklistedchat") & SUDO_F)
async def blchats_cmd(_, m: Message):
    if not store.bl_chats:
        return await m.reply_text("📭 ᴋᴏɪ ʙʟᴀᴄᴋʟɪsᴛᴇᴅ ᴄʜᴀᴛ ɴᴀʜɪ.")
    await m.reply_text(qt("\n".join(f"• <code>{c}</code>" for c in store.bl_chats)))


@bot.on_message(filters.command(["block", "unblock"]) & SUDO_F)
async def block_cmd(_, m: Message):
    user = await get_target_user(m)
    if not user:
        return await m.reply_text("❌ Usage: <code>/block [username/id]</code> ʏᴀ ʀᴇᴘʟʏ.")
    if m.command[0].lower() == "block":
        if user.id in SUDO:
            return await m.reply_text("❌ sᴜᴅᴏ ᴋᴏ ʙʟᴏᴄᴋ ɴᴀʜɪ ᴋᴀʀ sᴀᴋᴛᴇ.")
        store.bl_users.add(user.id)
        txt = f"🚫 {mention(user)} ʙʟᴏᴄᴋᴇᴅ."
    else:
        store.bl_users.discard(user.id)
        txt = f"✅ {mention(user)} ᴜɴʙʟᴏᴄᴋᴇᴅ."
    store.save()
    await m.reply_text(txt)


@bot.on_message(filters.command("blockedusers") & SUDO_F)
async def blocked_cmd(_, m: Message):
    if not store.bl_users:
        return await m.reply_text("📭 ᴋᴏɪ ʙʟᴏᴄᴋᴇᴅ ᴜsᴇʀ ɴᴀʜɪ.")
    await m.reply_text(qt("\n".join(
        f'• <a href="tg://user?id={u}">{u}</a>' for u in store.bl_users)))


@bot.on_message(filters.command(["gban", "ungban"]) & SUDO_F)
async def gban_cmd(_, m: Message):
    user = await get_target_user(m)
    if not user:
        return await m.reply_text("❌ Usage: <code>/gban [username/id]</code> ʏᴀ ʀᴇᴘʟʏ.")
    ban = m.command[0].lower() == "gban"
    if ban and user.id in SUDO:
        return await m.reply_text("❌ sᴜᴅᴏ ᴋᴏ ɢʙᴀɴ ɴᴀʜɪ ᴋᴀʀ sᴀᴋᴛᴇ.")
    st = await m.reply_text("⏳ ᴘʀᴏᴄᴇssɪɴɢ...")
    (store.gbanned.add if ban else store.gbanned.discard)(user.id)
    store.save()
    done = 0
    for cid in list(store.chats):
        try:
            if ban:
                await bot.ban_chat_member(cid, user.id)
            else:
                await bot.unban_chat_member(cid, user.id)
            done += 1
        except FloodWait as e:
            await asyncio.sleep(e.value)
        except Exception:
            pass
        await asyncio.sleep(0.2)
    word = "ɢʙᴀɴɴᴇᴅ" if ban else "ᴜɴɢʙᴀɴɴᴇᴅ"
    await st.edit_text(f"✅ {mention(user)} {word} ɪɴ {mono(done)} ᴄʜᴀᴛs.")


@bot.on_message(filters.command("gbannedusers") & SUDO_F)
async def gbanned_cmd(_, m: Message):
    if not store.gbanned:
        return await m.reply_text("📭 ᴋᴏɪ ɢʙᴀɴɴᴇᴅ ᴜsᴇʀ ɴᴀʜɪ.")
    await m.reply_text(qt("\n".join(
        f'• <a href="tg://user?id={u}">{u}</a>' for u in store.gbanned)))


# ───────────────────────── SUDO: LOGS / LOGGER / MAINTENANCE ─────────────────────────
@bot.on_message(filters.command("logs") & SUDO_F)
async def logs_cmd(_, m: Message):
    if os.path.exists(LOG_FILE):
        await m.reply_document(LOG_FILE, caption="📄 ʙᴏᴛ ʟᴏɢs")
    else:
        await m.reply_text("❌ ʟᴏɢ ғɪʟᴇ ɴᴀʜɪ ᴍɪʟɪ.")


@bot.on_message(filters.command(["logger", "maintenance"]) & SUDO_F)
async def toggle_cmd(_, m: Message):
    name = m.command[0].lower()
    arg = m.command[1].lower() if len(m.command) > 1 else ""
    if arg not in ("enable", "disable"):
        return await m.reply_text(f"❌ Usage: <code>/{name} enable|disable</code>")
    setattr(store, "logger" if name == "logger" else "maintenance", arg == "enable")
    store.save()
    await m.reply_text(f"✅ {name} {arg}d.")


# ───────────────────────── SUDO: BROADCAST ─────────────────────────
FLAG_RE = re.compile(r"(?<!\S)-(pinloud|pin|user|assistant|nobot)\b")


@bot.on_message(filters.command("broadcast") & SUDO_F)
async def broadcast_cmd(_, m: Message):
    raw = " ".join(m.command[1:])
    flags = set(FLAG_RE.findall(raw))
    text = FLAG_RE.sub("", raw).strip()
    rep = m.reply_to_message
    if not text and not rep:
        return await m.reply_text("❌ Usage: <code>/broadcast [-pin -pinloud -user -assistant -nobot] message</code> ʏᴀ ʀᴇᴘʟʏ ᴋᴀʀᴏ.")
    st = await m.reply_text("📢 ʙʀᴏᴀᴅᴄᴀsᴛ sᴛᴀʀᴛᴇᴅ...")
    sent = pinned = failed = 0

    async def send_one(chat_id, pin=False):
        nonlocal sent, pinned, failed
        try:
            msg = await (rep.copy(chat_id) if rep else bot.send_message(chat_id, text))
            sent += 1
            if pin:
                try:
                    await msg.pin(disable_notification="pinloud" not in flags)
                    pinned += 1
                except Exception:
                    pass
        except FloodWait as e:
            await asyncio.sleep(e.value)
        except Exception:
            failed += 1
        await asyncio.sleep(0.3)

    if "nobot" not in flags:
        for cid in list(store.chats):
            await send_one(cid, pin=bool(flags & {"pin", "pinloud"}))
    if "user" in flags:
        for uid in list(store.users):
            await send_one(uid)
    if "assistant" in flags and assistant_ready():
        body = text or (rep.text or rep.caption or "" if rep else "")
        async for d in assistant.get_dialogs():
            if d.chat.type in (ChatType.GROUP, ChatType.SUPERGROUP, ChatType.CHANNEL):
                try:
                    await assistant.send_message(d.chat.id, body)
                    sent += 1
                except FloodWait as e:
                    await asyncio.sleep(e.value)
                except Exception:
                    failed += 1
                await asyncio.sleep(0.3)
    await st.edit_text(
        f"✅ ʙʀᴏᴀᴅᴄᴀsᴛ ᴅᴏɴᴇ\nsᴇɴᴛ: {mono(sent)} | ᴘɪɴɴᴇᴅ: {mono(pinned)} | ғᴀɪʟᴇᴅ: {mono(failed)}"
    )


# ───────────────────────── MASS ACTION (GROUP OWNER) ─────────────────────────
MASS = ["banall", "unbanall", "muteall", "unmuteall", "kickall", "unpinall"]


@bot.on_message(filters.command(MASS) & filters.group)
async def mass_cmd(_, m: Message):
    if not m.from_user:
        return
    try:
        mem = await bot.get_chat_member(m.chat.id, m.from_user.id)
    except Exception:
        return
    if mem.status != ChatMemberStatus.OWNER:
        return await m.reply_text("❌ ꜱɪʀғ ɢʀᴏᴜᴘ ᴏᴡɴᴇʀ ʜɪ ᴜsᴇ ᴋᴀʀ sᴀᴋᴛᴀ ʜᴀɪ.")
    cmd = m.command[0].lower()
    await m.reply_text(
        f"⚠️ <b>/{cmd}</b> — ᴋʏᴀ ᴛᴜᴍ sᴜʀᴇ ʜᴏ?",
        reply_markup=IKM([[
            IKB("✅ ʏᴇs", callback_data=f"mass:{cmd}:{m.from_user.id}"),
            IKB("❌ ɴᴏ", callback_data=f"mass:no:{m.from_user.id}"),
        ]]),
    )


@bot.on_callback_query(filters.regex(r"^mass:"))
async def mass_cb(_, cq):
    _, act, uid = cq.data.split(":")
    if cq.from_user.id != int(uid):
        return await cq.answer("❌ ʏᴇ ᴛᴜᴍʜᴀʀᴇ ʟɪʏᴇ ɴᴀʜɪ.", show_alert=True)
    if act == "no":
        return await cq.message.edit_text("❎ ᴄᴀɴᴄᴇʟʟᴇᴅ.")
    chat_id = cq.message.chat.id
    await cq.message.edit_text("⏳ ᴘʀᴏᴄᴇssɪɴɢ, ᴘʟᴇᴀsᴇ ᴡᴀɪᴛ...")
    me = (await bot.get_me()).id
    count = 0
    try:
        if act == "unpinall":
            await bot.unpin_all_chat_messages(chat_id)
            return await cq.message.edit_text("✅ ᴀʟʟ ᴍᴇssᴀɢᴇs ᴜɴᴘɪɴɴᴇᴅ.")
        flt = {"unbanall": ChatMembersFilter.BANNED,
               "unmuteall": ChatMembersFilter.RESTRICTED}.get(act, ChatMembersFilter.SEARCH)
        perms = (await bot.get_chat(chat_id)).permissions
        async for mem in bot.get_chat_members(chat_id, filter=flt):
            u = mem.user
            if not u or u.id == me or u.id == int(uid):
                continue
            if act in ("banall", "kickall", "muteall") and mem.status in (
                ChatMemberStatus.ADMINISTRATOR, ChatMemberStatus.OWNER
            ):
                continue
            for attempt in range(2):
                try:
                    if act == "banall":
                        await bot.ban_chat_member(chat_id, u.id)
                    elif act == "kickall":
                        await bot.ban_chat_member(chat_id, u.id)
                        await bot.unban_chat_member(chat_id, u.id)
                    elif act == "unbanall":
                        await bot.unban_chat_member(chat_id, u.id)
                    elif act == "muteall":
                        await bot.restrict_chat_member(chat_id, u.id, ChatPermissions())
                    elif act == "unmuteall":
                        await bot.restrict_chat_member(chat_id, u.id, perms)
                    count += 1
                    break
                except FloodWait as e:
                    await asyncio.sleep(e.value)
                except Exception:
                    break
            await asyncio.sleep(0.1)
    except Exception as e:
        return await cq.message.edit_text(f"❌ ᴇʀʀᴏʀ: <code>{esc(str(e)[:200])}</code>\nʙᴏᴛ ᴋᴏ ᴀᴅᴍɪɴ ʀɪɢʜᴛs ᴄʜᴇᴄᴋ ᴋᴀʀᴏ.")
    await cq.message.edit_text(f"✅ <b>{act}</b> ᴅᴏɴᴇ ғᴏʀ {mono(count)} ᴍᴇᴍʙᴇʀs.")


# ───────────────────────── SONG DOWNLOAD ─────────────────────────
@bot.on_message(filters.command("song"))
async def song_cmd(_, m: Message):
    query = " ".join(m.command[1:]) or (m.reply_to_message.text if m.reply_to_message else "")
    if not query:
        return await m.reply_text("❌ Usage: <code>/song song name ya YouTube link</code>")
    st = await m.reply_text("🔍 ᴘʀᴏᴄᴇssɪɴɢ, ᴘʟᴇᴀsᴇ ᴡᴀɪᴛ...")
    try:
        meta = await run(_meta, query)
    except Exception:
        return await st.edit_text("❌ ɢᴀᴀɴᴀ ɴᴀʜɪ ᴍɪʟᴀ.")
    await st.delete()
    caption = f"{meta['title']}\n⏱ {fmt_duration(meta['duration'])}"
    kb = IKM([[IKB("🎧 ᴍᴘ3", callback_data=f"sng:mp3:{meta['vid']}"),
               IKB("🎬 ᴍᴘ4", callback_data=f"sng:mp4:{meta['vid']}")],
              [IKB("◉ ᴄʟᴏsᴇ ◉", callback_data="cls:x")]])
    try:
        await m.reply_photo(meta["thumb"], caption=esc(caption), reply_markup=kb)
    except Exception:
        await m.reply_text(esc(caption), reply_markup=kb)


@bot.on_callback_query(filters.regex(r"^sng:"))
async def song_cb(_, cq):
    _, kind, vid = cq.data.split(":")
    await cq.answer("⬇️ Downloading...")
    title = ((cq.message.caption or cq.message.text or vid).splitlines() or [vid])[0]
    st = await cq.message.reply_text("⬇️ ᴅᴏᴡɴʟᴏᴀᴅɪɴɢ, ᴘʟᴇᴀsᴇ ᴡᴀɪᴛ...")
    path = None
    try:
        video = kind == "mp4"
        url = await run(_api_stream, "video" if video else "audio", vid)
        path = await run(_download, url, "video" if video else "audio", vid)
        cap = f"🎶 {esc(title)}\n\n❖ ᴅᴇᴠᴇʟᴏᴘᴇʀ » {STYLE_NAME}"
        if video:
            await cq.message.reply_video(path, caption=cap)
        else:
            await cq.message.reply_audio(path, caption=cap, title=title)
        await st.delete()
    except Exception as e:
        log.error("song dl error: %s", e)
        await st.edit_text(f"❌ ᴅᴏᴡɴʟᴏᴀᴅ ᴇʀʀᴏʀ: <code>{esc(str(e)[:150])}</code>")
    finally:
        if path and os.path.exists(path):
            os.remove(path)


# ───────────────────────── ASSISTANT LOGIN (OWNER) ─────────────────────────
@bot.on_message(filters.command("add_assistant") & filters.private & filters.user(OWNER_ID))
async def add_assistant_cmd(_, m: Message):
    login_state[m.from_user.id] = {"step": "phone"}
    await m.reply_text(
        "📱 <b>Assistant Login</b>\n\nAssistant account ka phone number bhejo "
        "country code ke saath.\nExample: <code>+919876543210</code>\n\n"
        "Cancel: /cancel"
    )


@bot.on_message(filters.command("remove_assistant") & filters.private & filters.user(OWNER_ID))
async def remove_assistant_cmd(_, m: Message):
    global assistant, calls
    if assistant:
        try:
            await assistant.stop()
        except Exception:
            pass
    assistant, calls = None, None
    queues.clear()
    if os.path.exists(SESSION_FILE):
        os.remove(SESSION_FILE)
    await m.reply_text("🗑 Assistant remove ho gaya.")


@bot.on_message(filters.command("cancel") & filters.private & filters.user(OWNER_ID))
async def cancel_cmd(_, m: Message):
    st = login_state.pop(m.from_user.id, None)
    if st and st.get("client"):
        try:
            await st["client"].disconnect()
        except Exception:
            pass
    await m.reply_text("❎ Cancelled.")


@bot.on_message(
    filters.private & filters.user(OWNER_ID) & filters.text & ~filters.regex(r"^/")
)
async def login_flow(_, m: Message):
    uid = m.from_user.id
    st = login_state.get(uid)
    if not st:
        return
    text = m.text.strip()

    if st["step"] == "phone":
        client = Client(f"login_{uid}", api_id=API_ID, api_hash=API_HASH, in_memory=True)
        try:
            await client.connect()
            sent = await client.send_code(text)
        except PhoneNumberInvalid:
            return await m.reply_text("❌ Number galat hai. Dubara bhejo.")
        except Exception as e:
            return await m.reply_text(f"❌ Error: <code>{esc(str(e))}</code>")
        st.update(step="code", client=client, phone=text, hash=sent.phone_code_hash)
        return await m.reply_text(
            "📩 Telegram ne OTP bheja hai.\n\n⚠️ OTP <b>spaces ke saath</b> bhejo, "
            "jaise <code>1 2 3 4 5</code>."
        )

    if st["step"] == "code":
        client: Client = st["client"]
        try:
            await client.sign_in(st["phone"], st["hash"], text.replace(" ", ""))
        except SessionPasswordNeeded:
            st["step"] = "password"
            return await m.reply_text("🔐 2-Step Verification password bhejo.")
        except PhoneCodeInvalid:
            return await m.reply_text("❌ OTP galat hai. Dubara bhejo.")
        except PhoneCodeExpired:
            login_state.pop(uid, None)
            await client.disconnect()
            return await m.reply_text("⌛ OTP expire. /add_assistant dubara karo.")
        except Exception as e:
            return await m.reply_text(f"❌ Error: <code>{esc(str(e))}</code>")
        return await finish_login(m, uid, client)

    if st["step"] == "password":
        client = st["client"]
        try:
            await client.check_password(text)
        except PasswordHashInvalid:
            return await m.reply_text("❌ Password galat. Dubara bhejo.")
        except Exception as e:
            return await m.reply_text(f"❌ Error: <code>{esc(str(e))}</code>")
        return await finish_login(m, uid, client)


async def finish_login(m: Message, uid: int, client: Client) -> None:
    session = await client.export_session_string()
    await client.disconnect()
    login_state.pop(uid, None)
    save_session(session)
    try:
        await start_assistant(session)
        me = await assistant.get_me()
        await m.reply_text(
            f"✅ <b>Assistant login ho gaya!</b>\n👤 {esc(me.first_name)} (<code>{me.id}</code>)"
        )
        await m.reply_text(
            "🔑 <b>SESSION_STRING</b> (Railway Variables me save kar lo, phir ye message delete kar do):\n\n"
            f"<code>{session}</code>\n\n⚠️ Ye password jaisa hai, kisi ko mat dikhana."
        )
    except Exception as e:
        await m.reply_text(f"❌ Assistant start nahi hua: <code>{esc(str(e))}</code>")


# ───────────────────────── MAIN ─────────────────────────
async def main():
    global BOT_NAME, BOT_USER
    await bot.start()
    me = await bot.get_me()
    BOT_NAME, BOT_USER = me.first_name, me.username
    psutil.cpu_percent()  # prime
    log.info("🤖 Bot started: @%s", BOT_USER)

    session = load_session()
    if session:
        try:
            await start_assistant(session)
        except Exception as e:
            log.error("Saved session fail: %s", e)
    else:
        log.info("Assistant nahi hai — owner /add_assistant kare.")

    await idle()
    await bot.stop()


if __name__ == "__main__":
    asyncio.get_event_loop().run_until_complete(main())
