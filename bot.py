#!/usr/bin/env python3
"""
Muse-Discord 改良版 bot.py

同原版一樣：Discord 即時連線，喺指定頻道見到 @ Bot 或 !muse 開頭，
就叫 Muse API（OpenAI-compatible /v1/chat/completions）並回覆。

改良咗嘅地方：
  1. 用戶白名單：預設只處理 lovetaxi 一個人，其他人 @ 都唔會觸發、
     唔會燒 token（ALLOWED_USER_IDS 可改，逗號分隔；設為 * 代表所有人）
  2. 所有 Bot 訊息一律忽略（唔止自己），防 agent 之間互相觸發
  3. 回覆用 threaded reply 覆返原訊息，超過 2000 字自動分段，唔截斷
  4. 短期對話記憶：記住最近幾輪問答（HISTORY_TURNS，預設 10 輪，
     存喺記憶體，重新部署會清空；!muse reset 可即時清除）
  5. 偵測到即加 👀 反應，處理完換 ✅，失敗換 ❌
  6. 同一訊息只處理一次（防重連重複派送）
  7. 環境變數唔齊會喺 log 講明缺邊樣，唔會靜默死機

Railway Variables：
  DISCORD_TOKEN     必填。Bot Token（亦接受 DISCORD_BOT_TOKEN）
  MUSE_API_KEY      必填。Muse API key
  MUSE_API_BASE     必填。API base URL，例如 https://xxx/v1
                    （程式會 POST 去 {MUSE_API_BASE}/chat/completions，
                    如果你填嘅已經包埋 /v1/chat/completions 都得）
  CHANNEL_ID        預設 總指揮部 1581322198784680127
  ALLOWED_USER_IDS  預設 lovetaxi 387225093249433600
  MUSE_MODEL        預設 Muse
  SYSTEM_PROMPT     可選。自訂 system prompt
  HISTORY_TURNS     預設 10，設 0 關閉記憶
  API_TIMEOUT       預設 120 秒
"""

import asyncio
import os
import sys
from collections import deque

import aiohttp
import discord

# ---------- 設定 ----------
DISCORD_TOKEN = (
    os.environ.get("DISCORD_TOKEN") or os.environ.get("DISCORD_BOT_TOKEN") or ""
).strip()
if DISCORD_TOKEN.lower().startswith("bot "):
    DISCORD_TOKEN = DISCORD_TOKEN[4:].strip()

MUSE_API_KEY = os.environ.get("MUSE_API_KEY", "").strip()
MUSE_API_BASE = os.environ.get("MUSE_API_BASE", "").strip().rstrip("/")
MUSE_MODEL = os.environ.get("MUSE_MODEL", "Muse").strip()
CHANNEL_ID = int(os.environ.get("CHANNEL_ID", "1581322198784680127"))
HISTORY_TURNS = int(os.environ.get("HISTORY_TURNS", "10"))
API_TIMEOUT = int(os.environ.get("API_TIMEOUT", "120"))
SYSTEM_PROMPT = os.environ.get(
    "SYSTEM_PROMPT",
    "你係 lovetaxi 嘅 AI 助手，喺 Discord 總指揮部同佢傾偈。"
    "用繁體中文（廣東話口吻）簡潔直接咁回覆，唔好講廢話。",
)

_allowed_raw = os.environ.get("ALLOWED_USER_IDS", "387225093249433600").strip()
ALLOW_ALL = _allowed_raw == "*"
ALLOWED_USER_IDS = {
    int(u) for u in _allowed_raw.split(",") if u.strip().isdigit()
}

missing = [
    name
    for name, value in [
        ("DISCORD_TOKEN", DISCORD_TOKEN),
        ("MUSE_API_KEY", MUSE_API_KEY),
        ("MUSE_API_BASE", MUSE_API_BASE),
    ]
    if not value
]
if missing:
    print(f"錯誤：未設定環境變數 {', '.join(missing)}，請喺 Railway Variables 補返。",
          file=sys.stderr, flush=True)
    sys.exit(1)

API_URL = (
    MUSE_API_BASE
    if MUSE_API_BASE.endswith("/chat/completions")
    else f"{MUSE_API_BASE}/chat/completions"
)

# ---------- 狀態 ----------
history: deque = deque(maxlen=max(0, HISTORY_TURNS) * 2)
seen_message_ids: deque = deque(maxlen=500)
seen_set: set = set()


def remember(message_id: int) -> bool:
    """True = 新訊息；False = 處理過，唔好重複。"""
    if message_id in seen_set:
        return False
    if len(seen_message_ids) == seen_message_ids.maxlen:
        seen_set.discard(seen_message_ids[0])
    seen_message_ids.append(message_id)
    seen_set.add(message_id)
    return True


def split_chunks(text: str, limit: int = 1900) -> list:
    """將長回覆切做 Discord 容許嘅長度，盡量喺換行位切。"""
    chunks = []
    while len(text) > limit:
        cut = text.rfind("\n", 0, limit)
        if cut < limit // 2:
            cut = limit
        chunks.append(text[:cut].rstrip())
        text = text[cut:].lstrip("\n")
    if text:
        chunks.append(text)
    return chunks or ["（冇回覆內容）"]


def extract_prompt(message: discord.Message, bot_user) -> str | None:
    """係觸發訊息就回傳問題內容，唔係就回傳 None。"""
    if message.author.bot:
        return None
    if message.channel.id != CHANNEL_ID:
        return None
    if not ALLOW_ALL and message.author.id not in ALLOWED_USER_IDS:
        return None
    content = message.content or ""
    mentioned = any(m.id == bot_user.id for m in message.mentions)
    prefixed = content.strip().lower().startswith("!muse")
    if not (mentioned or prefixed):
        return None
    text = content.replace(f"<@{bot_user.id}>", "").replace(f"<@!{bot_user.id}>", "")
    text = text.strip()
    if text.lower().startswith("!muse"):
        text = text[len("!muse"):].strip()
    return text


async def ask_muse(prompt: str) -> str:
    messages = [{"role": "system", "content": SYSTEM_PROMPT}]
    messages.extend(history)
    messages.append({"role": "user", "content": prompt})
    headers = {
        "Authorization": f"Bearer {MUSE_API_KEY}",
        "Content-Type": "application/json",
    }
    payload = {"model": MUSE_MODEL, "messages": messages}
    timeout = aiohttp.ClientTimeout(total=API_TIMEOUT)
    async with aiohttp.ClientSession(timeout=timeout) as session:
        async with session.post(API_URL, json=payload, headers=headers) as resp:
            data = await resp.json(content_type=None)
            if resp.status != 200:
                raise RuntimeError(f"API 回覆 HTTP {resp.status}：{str(data)[:300]}")
    try:
        return data["choices"][0]["message"]["content"].strip()
    except (KeyError, IndexError, TypeError, AttributeError) as e:
        raise RuntimeError(f"API 回覆格式唔啱：{str(data)[:300]}") from e


intents = discord.Intents.default()
intents.message_content = True
client = discord.Client(intents=intents)


@client.event
async def on_ready():
    print(f"已登入 Discord：{client.user}（{client.user.id}）", flush=True)
    print(f"監聽頻道 {CHANNEL_ID}，白名單用戶 "
          f"{'所有人' if ALLOW_ALL else sorted(ALLOWED_USER_IDS)}，"
          f"記憶 {HISTORY_TURNS} 輪", flush=True)


@client.event
async def on_message(message: discord.Message):
    prompt = extract_prompt(message, client.user)
    if prompt is None or not remember(message.id):
        return

    if prompt.lower() in ("reset", "清除記憶", "忘記晒"):
        history.clear()
        await message.reply("好，記憶清除咗，由頭開始。", mention_author=False)
        return
    if not prompt:
        await message.reply("你 @ 我想問咩？直接打問題就得。", mention_author=False)
        return

    try:
        await message.add_reaction("👀")
    except discord.HTTPException:
        pass

    try:
        async with message.channel.typing():
            answer = await ask_muse(prompt)
    except Exception as e:  # noqa: BLE001
        print(f"處理失敗：{e}", file=sys.stderr, flush=True)
        try:
            await message.remove_reaction("👀", client.user)
            await message.add_reaction("❌")
        except discord.HTTPException:
            pass
        await message.reply(f"處理失敗：{e}", mention_author=False)
        return

    if HISTORY_TURNS > 0:
        history.append({"role": "user", "content": prompt})
        history.append({"role": "assistant", "content": answer})

    chunks = split_chunks(answer)
    await message.reply(chunks[0], mention_author=False)
    for chunk in chunks[1:]:
        await message.channel.send(chunk)

    try:
        await message.remove_reaction("👀", client.user)
        await message.add_reaction("✅")
    except discord.HTTPException:
        pass


if __name__ == "__main__":
    client.run(DISCORD_TOKEN)
