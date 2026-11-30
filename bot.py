import asyncio
import json
import logging
import os
import re
import urllib.request
from typing import Dict, List, Optional

from dotenv import load_dotenv
from pyrogram import Client, filters, idle
from pyrogram.enums import ChatMemberStatus
from pyrogram.errors import (
    PasswordHashInvalid,
    PhoneCodeExpired,
    PhoneCodeInvalid,
    PhoneNumberInvalid,
    SessionPasswordNeeded,
    UserAlreadyParticipant,
)
from pyrogram.types import Message
from pytgcalls import PyTgCalls
from pytgcalls import filters as fl
from pytgcalls.types import AudioQuality, MediaStream, Update
from yt_dlp import YoutubeDL

load_dotenv()
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
log = logging.getLogger("MusicBot")

# ───────────────────────── CONFIG ─────────────────────────
API_ID = int(os.getenv("API_ID", "0"))
API_HASH = os.getenv("API_HASH", "")
BOT_TOKEN = os.getenv("BOT_TOKEN", "")
OWNER_ID = int(os.getenv("OWNER_ID", "0"))
MUSIC_API_BASE = os.getenv(
    "MUSIC_API_BASE", "https://host-repository.vercel.app/api"
).rstrip("/")
MUSIC_API_KEY = os.getenv("MUSIC_API_KEY", "")
COOKIES_FILE = os.getenv("COOKIES_FILE", "")  # optional (YouTube cookies.txt)
DATA_DIR = os.getenv("DATA_DIR", ".")  # Railway Volume ka mount path (e.g. /data)
os.makedirs(DATA_DIR, exist_ok=True)
SESSION_FILE = os.path.join(DATA_DIR, "assistant_session.json")
ENV_SESSION = os.getenv("SESSION_STRING", "").strip()  # optional

if not (API_ID and API_HASH and BOT_TOKEN and OWNER_ID):
    raise SystemExit("❌ .env me API_ID, API_HASH, BOT_TOKEN, OWNER_ID bharo!")

# ───────────────────────── CLIENTS ─────────────────────────
bot = Client("music_bot", api_id=API_ID, api_hash=API_HASH, bot_token=BOT_TOKEN)

assistant: Optional[Client] = None
calls: Optional[PyTgCalls] = None

queues: Dict[int, List[dict]] = {}
login_state: Dict[int, dict] = {}  # owner login flow state


# ───────────────────────── HELPERS ─────────────────────────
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


def fmt_duration(sec) -> str:
    if not sec:
        return "Live"
    sec = int(sec)
    m, s = divmod(sec, 60)
    h, m = divmod(m, 60)
    return f"{h}:{m:02d}:{s:02d}" if h else f"{m}:{s:02d}"


YT_ID_RE = re.compile(r"(?:v=|youtu\.be/|/live/|/shorts/|/embed/)([A-Za-z0-9_-]{11})")
UA = {"User-Agent": "Mozilla/5.0 (X11; Linux x86_64) MusicBot/1.0"}


def _ydl_opts(**extra) -> dict:
    opts = {"quiet": True, "no_warnings": True, "noplaylist": True, "skip_download": True}
    if COOKIES_FILE and os.path.exists(COOKIES_FILE):
        opts["cookiefile"] = COOKIES_FILE
    opts.update(extra)
    return opts


def _meta(query: str) -> dict:
    """Search / link se video_id + title nikalta hai (stream URL nahi)."""
    m = YT_ID_RE.search(query)
    target = query if query.startswith("http") else f"ytsearch1:{query}"
    try:
        with YoutubeDL(_ydl_opts(extract_flat=True)) as ydl:
            info = ydl.extract_info(target, download=False)
            if "entries" in info:
                info = info["entries"][0]
        vid = info.get("id") or (m.group(1) if m else None)
        return {
            "id": vid,
            "title": info.get("title") or vid,
            "duration": info.get("duration"),
            "link": f"https://youtu.be/{vid}",
        }
    except Exception:
        if m:  # link diya tha, metadata fail -> bhi chalega
            vid = m.group(1)
            return {"id": vid, "title": vid, "duration": None, "link": f"https://youtu.be/{vid}"}
        raise


def _find_url(obj) -> Optional[str]:
    """JSON response me se stream URL dhundta hai."""
    keys = ("url", "stream_url", "streamUrl", "stream", "audio_url", "audioUrl",
            "audio", "link", "download_url", "downloadUrl", "src")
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
    """Tumhari music API se stream URL leta hai. kind = 'audio' | 'live'."""
    if not MUSIC_API_KEY:
        raise RuntimeError("MUSIC_API_KEY set nahi hai")
    api_url = f"{MUSIC_API_BASE}/{kind}/{vid}?key={MUSIC_API_KEY}"
    req = urllib.request.Request(api_url, headers=UA)
    with urllib.request.urlopen(req, timeout=25) as resp:
        ctype = resp.headers.get("Content-Type", "").lower()
        if "json" in ctype or "text" in ctype:
            body = resp.read(1_000_000).decode("utf-8", "ignore")
            try:
                url = _find_url(json.loads(body))
            except ValueError:
                url = body.strip() if body.strip().startswith("http") else None
            if not url:
                raise RuntimeError(f"API response me stream URL nahi mila: {body[:200]}")
            return url
        # audio direct / redirect -> final URL hi stream hai
        return resp.geturl()


def _ytdlp_stream(vid: str) -> str:
    with YoutubeDL(_ydl_opts(format="bestaudio/best")) as ydl:
        info = ydl.extract_info(f"https://youtu.be/{vid}", download=False)
        return info["url"]


def _extract(query: str, live: bool = False) -> dict:
    meta = _meta(query)
    vid = meta["id"]
    kind = "live" if live else "audio"
    try:
        stream = _api_stream(kind, vid)
        log.info("API stream OK (%s): %s", kind, vid)
    except Exception as e:
        log.warning("API fail (%s), yt-dlp fallback: %s", vid, e)
        stream = _ytdlp_stream(vid)
    if live:
        meta["duration"] = None
    meta["stream"] = stream
    return meta


async def fetch_track(query: str, live: bool = False) -> dict:
    loop = asyncio.get_running_loop()
    return await loop.run_in_executor(None, _extract, query, live)


async def start_assistant(session: str) -> None:
    """Assistant client + PyTgCalls start karta hai."""
    global assistant, calls
    if calls:
        try:
            await calls.stop() if hasattr(calls, "stop") else None
        except Exception:
            pass
    if assistant:
        try:
            await assistant.stop()
        except Exception:
            pass

    assistant = Client(
        "assistant",
        api_id=API_ID,
        api_hash=API_HASH,
        session_string=session,
        in_memory=True,
    )
    await assistant.start()
    calls = PyTgCalls(assistant)

    @calls.on_update(fl.stream_end)
    async def _on_end(_, update: Update):
        await play_next(update.chat_id, skip_current=True)

    await calls.start()
    me = await assistant.get_me()
    log.info("✅ Assistant started: %s (%s)", me.first_name, me.id)


async def is_admin(chat_id: int, user_id: int) -> bool:
    if user_id == OWNER_ID:
        return True
    try:
        m = await bot.get_chat_member(chat_id, user_id)
        return m.status in (ChatMemberStatus.ADMINISTRATOR, ChatMemberStatus.OWNER)
    except Exception:
        return False


async def ensure_assistant_in_chat(chat_id: int) -> bool:
    """Assistant group me nahi hai to invite link se join karwata hai."""
    try:
        await assistant.get_chat_member(chat_id, "me")
        return True
    except Exception:
        pass
    try:
        link = await bot.export_chat_invite_link(chat_id)
        await assistant.join_chat(link)
        return True
    except UserAlreadyParticipant:
        return True
    except Exception as e:
        log.warning("Assistant join failed: %s", e)
        return False


async def play_next(chat_id: int, skip_current: bool = False) -> None:
    q = queues.get(chat_id, [])
    if skip_current and q:
        q.pop(0)
    if not q:
        queues.pop(chat_id, None)
        try:
            await calls.leave_call(chat_id)
        except Exception:
            pass
        return
    track = q[0]
    try:
        await calls.play(
            chat_id,
            MediaStream(
                track["stream"],
                audio_parameters=AudioQuality.HIGH,
                video_flags=MediaStream.Flags.IGNORE,
            ),
        )
        await bot.send_message(
            chat_id,
            f"🎶 **Now Playing**\n\n"
            f"📀 [{track['title']}]({track['link']})\n"
            f"⏱ `{fmt_duration(track['duration'])}`\n"
            f"👤 {track['by']}",
            disable_web_page_preview=True,
        )
    except Exception as e:
        log.error("play error: %s", e)
        await bot.send_message(chat_id, f"❌ Play error: `{e}`")
        q.pop(0)
        await play_next(chat_id)


def assistant_ready() -> bool:
    return assistant is not None and calls is not None


# ───────────────────────── GENERAL COMMANDS ─────────────────────────
@bot.on_message(filters.command("start"))
async def start_cmd(_, m: Message):
    await m.reply_text(
        "🎧 **VC Music Bot**\n\n"
        "Group ke Voice Chat me gaane bajata hu.\n\n"
        "**Commands:**\n"
        "▶️ `/play <naam ya link>` – gaana bajao\n"
        "🔴 `/live <link>` – live stream bajao\n"
        "⏸ `/pause` – roko\n"
        "⏯ `/resume` – chalu karo\n"
        "⏭ `/skip` – next gaana\n"
        "⏹ `/stop` – band + queue clear\n"
        "📜 `/queue` – queue dekho\n\n"
        "👑 **Owner:** `/add_assistant`, `/remove_assistant`"
    )


@bot.on_message(filters.command("play") & filters.group)
async def play_cmd(_, m: Message):
    await do_play(m, live=False)


@bot.on_message(filters.command("live") & filters.group)
async def live_cmd(_, m: Message):
    await do_play(m, live=True)


async def do_play(m: Message, live: bool = False):
    if not assistant_ready():
        return await m.reply_text(
            "⚠️ Assistant add nahi hai. Owner `/add_assistant` use kare."
        )
    query = " ".join(m.command[1:])
    if not query and m.reply_to_message and m.reply_to_message.text:
        query = m.reply_to_message.text
    if not query:
        return await m.reply_text("❌ Usage: `/play song name ya YouTube link` (live ke liye `/live link`)")

    status = await m.reply_text("🔎 Searching...")
    if not await ensure_assistant_in_chat(m.chat.id):
        return await status.edit_text(
            "❌ Assistant group me join nahi ho paya.\n"
            "Bot ko **Invite Users via Link** admin right do, "
            "ya assistant ko manually add karo."
        )
    try:
        track = await fetch_track(query, live)
    except Exception as e:
        log.error("extract error: %s", e)
        return await status.edit_text("❌ Gaana nahi mila / download error.")

    track["by"] = m.from_user.mention if m.from_user else "Unknown"
    q = queues.setdefault(m.chat.id, [])
    q.append(track)

    if len(q) == 1:
        await status.delete()
        await play_next(m.chat.id)
    else:
        await status.edit_text(
            f"➕ **Queue me add hua** (#{len(q) - 1})\n"
            f"📀 {track['title']}\n⏱ `{fmt_duration(track['duration'])}`"
        )


@bot.on_message(filters.command("pause") & filters.group)
async def pause_cmd(_, m: Message):
    if not assistant_ready() or not await is_admin(m.chat.id, m.from_user.id):
        return await m.reply_text("❌ Sirf admins.")
    try:
        await calls.pause(m.chat.id)
        await m.reply_text("⏸ Paused.")
    except Exception:
        await m.reply_text("❌ Kuch play nahi ho raha.")


@bot.on_message(filters.command("resume") & filters.group)
async def resume_cmd(_, m: Message):
    if not assistant_ready() or not await is_admin(m.chat.id, m.from_user.id):
        return await m.reply_text("❌ Sirf admins.")
    try:
        await calls.resume(m.chat.id)
        await m.reply_text("▶️ Resumed.")
    except Exception:
        await m.reply_text("❌ Kuch play nahi ho raha.")


@bot.on_message(filters.command("skip") & filters.group)
async def skip_cmd(_, m: Message):
    if not assistant_ready() or not await is_admin(m.chat.id, m.from_user.id):
        return await m.reply_text("❌ Sirf admins.")
    if not queues.get(m.chat.id):
        return await m.reply_text("❌ Queue khali hai.")
    await m.reply_text("⏭ Skipped.")
    await play_next(m.chat.id, skip_current=True)


@bot.on_message(filters.command(["stop", "end"]) & filters.group)
async def stop_cmd(_, m: Message):
    if not assistant_ready() or not await is_admin(m.chat.id, m.from_user.id):
        return await m.reply_text("❌ Sirf admins.")
    queues.pop(m.chat.id, None)
    try:
        await calls.leave_call(m.chat.id)
    except Exception:
        pass
    await m.reply_text("⏹ Stopped & queue cleared.")


@bot.on_message(filters.command("queue") & filters.group)
async def queue_cmd(_, m: Message):
    q = queues.get(m.chat.id)
    if not q:
        return await m.reply_text("📭 Queue khali hai.")
    text = f"🎶 **Now:** {q[0]['title']}\n\n"
    if len(q) > 1:
        text += "📜 **Up Next:**\n"
        for i, t in enumerate(q[1:11], 1):
            text += f"`{i}.` {t['title']} ({fmt_duration(t['duration'])})\n"
    await m.reply_text(text)


# ───────────────────────── ASSISTANT LOGIN (OWNER) ─────────────────────────
@bot.on_message(filters.command("add_assistant") & filters.private & filters.user(OWNER_ID))
async def add_assistant_cmd(_, m: Message):
    login_state[m.from_user.id] = {"step": "phone"}
    await m.reply_text(
        "📱 **Assistant Login**\n\n"
        "Assistant account ka phone number bhejo country code ke saath.\n"
        "Example: `+919876543210`\n\n"
        "Cancel karne ke liye `/cancel`."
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
    filters.private
    & filters.user(OWNER_ID)
    & filters.text
    & ~filters.command(["start", "add_assistant", "remove_assistant", "cancel"])
)
async def login_flow(_, m: Message):
    uid = m.from_user.id
    st = login_state.get(uid)
    if not st:
        return
    text = m.text.strip()

    # STEP 1: phone number
    if st["step"] == "phone":
        client = Client(
            f"login_{uid}", api_id=API_ID, api_hash=API_HASH, in_memory=True
        )
        try:
            await client.connect()
            sent = await client.send_code(text)
        except PhoneNumberInvalid:
            return await m.reply_text("❌ Number galat hai. Dubara bhejo.")
        except Exception as e:
            return await m.reply_text(f"❌ Error: `{e}`")
        st.update(
            step="code", client=client, phone=text, hash=sent.phone_code_hash
        )
        return await m.reply_text(
            "📩 Telegram ne OTP bheja hai.\n\n"
            "⚠️ OTP ko **spaces ke saath** bhejo, jaise `1 2 3 4 5` "
            "(warna Telegram block kar deta hai)."
        )

    # STEP 2: OTP
    if st["step"] == "code":
        code = text.replace(" ", "")
        client: Client = st["client"]
        try:
            await client.sign_in(st["phone"], st["hash"], code)
        except SessionPasswordNeeded:
            st["step"] = "password"
            return await m.reply_text("🔐 2-Step Verification password bhejo.")
        except PhoneCodeInvalid:
            return await m.reply_text("❌ OTP galat hai. Dubara bhejo.")
        except PhoneCodeExpired:
            login_state.pop(uid, None)
            await client.disconnect()
            return await m.reply_text("⌛ OTP expire. `/add_assistant` dubara karo.")
        except Exception as e:
            return await m.reply_text(f"❌ Error: `{e}`")
        return await finish_login(m, uid, client)

    # STEP 3: 2FA password
    if st["step"] == "password":
        client = st["client"]
        try:
            await client.check_password(text)
        except PasswordHashInvalid:
            return await m.reply_text("❌ Password galat. Dubara bhejo.")
        except Exception as e:
            return await m.reply_text(f"❌ Error: `{e}`")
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
            f"✅ **Assistant login ho gaya!**\n👤 {me.first_name} (`{me.id}`)\n\n"
            "Ab group me bot ko admin banao (Invite Users right ke saath) "
            "aur VC start karke `/play` use karo."
        )
        await m.reply_text(
            "🔑 **SESSION_STRING** (Railway Variables me daal do, "
            "taaki redeploy pe dobara login na karna pade):\n\n"
            f"`{session}`\n\n"
            "⚠️ Ye password jaisa hai. Variable me daalne ke baad is message "
            "ko **delete** kar do aur kisi ko mat dikhao."
        )
    except Exception as e:
        await m.reply_text(f"❌ Assistant start nahi hua: `{e}`")


# ───────────────────────── MAIN ─────────────────────────
async def main():
    await bot.start()
    me = await bot.get_me()
    log.info("🤖 Bot started: @%s", me.username)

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
