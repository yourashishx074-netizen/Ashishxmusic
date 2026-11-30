# VC Music Bot (Railway Ready)

## Railway Deploy
1. Is folder ko GitHub repo me push karo (private rakhna)
2. Railway -> New Project -> Deploy from GitHub repo
3. Variables me daalo: API_ID, API_HASH, BOT_TOKEN, OWNER_ID, MUSIC_API_KEY
4. (Recommended) Volume add karo, mount path `/data`, aur variable `DATA_DIR=/data`
5. Deploy hone ke baad bot ko private me `/add_assistant` bhejo -> login karo
6. Bot jo SESSION_STRING dega use Variables me `SESSION_STRING` naam se save kar do
7. Group me bot ko admin banao (Invite Users right), VC start karo, `/play song`

## Local
pip install -r requirements.txt, .env banao, python3 bot.py (ffmpeg chahiye)
