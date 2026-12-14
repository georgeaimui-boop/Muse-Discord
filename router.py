#!/usr/bin/env python3
"""
Discord AI Server 路由器（零 token 即時監聽）

設計鐵律：監聽、路由、狀態反應全部零 LLM token。
只有被指派嘅 agent 處理任務嗰陣，先可能用 token。

做法：一個 Railway service 同時登入所有 agent bot，
每個 bot 用 Discord Gateway 長連線即時收訊息（唔輪詢）。
用戶 mention 邊個 bot，任務就路由俾邊個 agent 嘅大腦：
  - forward_url：POST 事件 JSON 去 agent 系統，回傳 {"reply": "..."}
  - agent_cmd：執行指令，stdout 做回覆
  - 冇大腦（訊號模式）：只留 /signal 訊號叫醒外部 agent 做嘢，
    回覆「收到，處理中」同加 👀，唔加 ✅——✅ 要等真正答完先出現，
    唔好俾人誤會任務已經完成。零 token。

Railway Variables：
  AGENTS_JSON   必填。JSON 陣列，每個 agent 一項：
                [{"name":"M01","token":"...","channels":["頻道ID"],
                  "forward_url":"http://..."}]
                channels 空陣列 = 所有頻道都聽
                token 只放 Variables，唔好入 GitHub
  OWNER_ID      預設 lovetaxi 387225093249433600，只認佢指派
  TASK_TIMEOUT  預設 300 秒
"""

import asyncio
import json
import os
import shlex
import sys
from collections import deque

import aiohttp
import aiohttp.web
import discord

OWNER_ID = int(os.environ.get("OWNER_ID", "387225093249433600"))
TASK_TIMEOUT = int(os.environ.get("TASK_TIMEOUT", "300"))

try:
    AGENTS = json.loads(os.environ.get("AGENTS_JSON", "[]"))
except ValueError as e:
    print(f"錯誤：AGENTS_JSON 唔係有效 JSON：{e}", file=sys.stderr, flush=True)
    sys.exit(1)
if not AGENTS:
    print("錯誤：未設定 AGENTS_JSON。", file=sys.stderr, flush=True)
    sys.exit(1)

seen = deque(maxlen=1000)
last_signal = {"id": 0, "at": "", "agent": "", "channel": ""}
signals = deque(maxlen=50)      # 訊號隊列：多個 agent 同時有任務唔會互相覆蓋
pending = []                    # 接力等候：等前一個 agent 正式回覆先放行
agent_ids = {}                  # agent 名 -> bot id（登入後填）
relay_seen = set()              # 已處理接力安排嘅訊息，避免每個 client 重複排
seen_set = set()


def already_seen(agent_name, message_id):
    # 按 agent 分開計：同一訊息 mention 多個 agent 時，
    # 每個被 mention 嘅 agent 都要收到任務，唔可以俾第一個食晒。
    key = (agent_name, message_id)
    if key in seen_set:
        return True
    if len(seen) == seen.maxlen:
        seen_set.discard(seen[0])
    seen.append(key)
    seen_set.add(key)
    return False


def split_chunks(text, limit=1900):
    chunks = []
    while len(text) > limit:
        cut = text.rfind("\n", 0, limit)
        if cut < limit // 2:
            cut = limit
        chunks.append(text[:cut])
        text = text[cut:].lstrip("\n")
    if text:
        chunks.append(text)
    return chunks or ["（冇回覆內容）"]


async def run_brain(agent, prompt, message):
    """唯一可能用 token 嘅地方：agent 大腦處理任務。"""
    if agent.get("forward_url"):
        payload = {
            "type": "discord_task",
            "agent": agent["name"],
            "content": prompt,
            "author_id": str(message.author.id),
            "author_name": message.author.name,
            "channel_id": str(message.channel.id),
            "message_id": str(message.id),
        }
        headers = {"Content-Type": "application/json"}
        if agent.get("forward_secret"):
            headers["X-Forward-Secret"] = agent["forward_secret"]
        timeout = aiohttp.ClientTimeout(total=TASK_TIMEOUT)
        async with aiohttp.ClientSession(timeout=timeout) as session:
            async with session.post(agent["forward_url"], json=payload,
                                    headers=headers) as resp:
                text = (await resp.text()).strip()
                if resp.status != 200:
                    raise RuntimeError(f"agent 系統回覆 HTTP {resp.status}：{text[:300]}")
        if text.startswith("{"):
            try:
                data = json.loads(text)
                for key in ("reply", "content", "message", "answer"):
                    if data.get(key):
                        return str(data[key]).strip()
            except ValueError:
                pass
        if not text:
            raise RuntimeError("agent 系統冇回覆內容")
        return text

    if agent.get("agent_cmd"):
        cmd = agent["agent_cmd"]
        if "{content}" in cmd:
            cmd = cmd.format(content=shlex.quote(prompt))
            stdin_data = None
        else:
            stdin_data = prompt.encode("utf-8")
        proc = await asyncio.create_subprocess_shell(
            cmd,
            stdin=asyncio.subprocess.PIPE if stdin_data else None,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        try:
            out, err = await asyncio.wait_for(proc.communicate(stdin_data),
                                              TASK_TIMEOUT)
        except asyncio.TimeoutError:
            proc.kill()
            raise RuntimeError(f"agent 指令逾時（{TASK_TIMEOUT} 秒）")
        if proc.returncode != 0:
            raise RuntimeError(
                f"agent 指令失敗（exit {proc.returncode}）："
                f"{err.decode('utf-8', 'replace')[:300]}")
        answer = out.decode("utf-8", "replace").strip()
        if not answer:
            raise RuntimeError("agent 指令冇輸出")
        return answer

    # echo 測試大腦：零 token
    return f"收到任務：{prompt}"


def make_client(agent):
    intents = discord.Intents.default()
    intents.message_content = True
    client = discord.Client(intents=intents)
    channels = {str(c) for c in agent.get("channels", [])}

    @client.event
    async def on_ready():
        agent_ids[agent["name"]] = client.user.id
        print(f"[{agent['name']}] 已登入 {client.user}，即時監聽中",
              flush=True)

    def emit_signal(name, message):
        sig = {"id": message.id, "at": message.created_at.isoformat(),
               "agent": name, "channel": str(message.channel.id)}
        signals.append(sig)
        last_signal.update(sig)
        print(f"[signal] {name} 任務 {message.id}", flush=True)

    @client.event
    async def on_message(message):
        # 以下全部係零 token 嘅過濾同路由，唔叫 AI
        if message.author.bot:
            # agent 正式回覆（唔係「收到，處理中」）出現：
            # 放行等緊佢嘅接力任務
            if message.content.startswith("收到，處理中"):
                return
            for name, bid in list(agent_ids.items()):
                if message.author.id == bid:
                    for item in list(pending):
                        if (item["wait_for"] == name and
                                item["channel"] == str(message.channel.id)):
                            pending.remove(item)
                            sig = {"id": item["id"], "at": item["at"],
                                   "agent": item["agent"],
                                   "channel": item["channel"]}
                            signals.append(sig)
                            last_signal.update(sig)
                            print(f"[relay] 放行 {item['agent']} 任務 {item['id']}",
                                  flush=True)
            return
        if message.author.id != OWNER_ID:
            return
        if channels and str(message.channel.id) not in channels:
            return
        if client.user is None or client.user.id not in {
                m.id for m in message.mentions}:
            return
        if already_seen(agent["name"], message.id):
            return

        prompt = message.content
        for mention in (f"<@{client.user.id}>", f"<@!{client.user.id}>"):
            prompt = prompt.replace(mention, "")
        prompt = prompt.strip() or "（冇任務內容）"

        # 訊號要寫明邊個 agent 被 mention：多個 agent 共用同一條
        # /signal 時，各自嘅檢查程式先可以只叫醒自己嗰個，
        # 唔會俾其他 agent 嘅任務白白叫醒、用 token。
        # 接力安排（只安排一次）：同一訊息 mention 多個 agent，
        # 第一個即刻開工，其餘等前一個正式回覆先放行；
        # 單一 mention 但寫明等其他 agent 回覆，亦排隊等。
        mentioned = [n for n, bid in agent_ids.items()
                     if bid in {m.id for m in message.mentions}]
        mentioned.sort(key=lambda n: message.content.find(str(agent_ids[n])))
        if message.id not in relay_seen:
            relay_seen.add(message.id)
            if len(mentioned) > 1:
                for prev, cur in zip(mentioned, mentioned[1:]):
                    pending.append({"id": message.id,
                                    "at": message.created_at.isoformat(),
                                    "agent": cur, "wait_for": prev,
                                    "channel": str(message.channel.id)})
            elif len(mentioned) == 1 and any(
                    k in message.content for k in
                    ("回覆後", "答完", "根據上面", "等佢", "等M", "等 M")):
                others = [n for n in agent_ids if n != mentioned[0] and
                          (n in message.content or n[-3:] in message.content)]
                if others:
                    pending.append({"id": message.id,
                                    "at": message.created_at.isoformat(),
                                    "agent": mentioned[0],
                                    "wait_for": others[0],
                                    "channel": str(message.channel.id)})
        if any(i["id"] == message.id and i["agent"] == agent["name"]
               for i in pending):
            print(f"[relay] {agent['name']} 任務 {message.id} 等候接力",
                  flush=True)
        else:
            emit_signal(agent["name"], message)
        try:
            await message.add_reaction("👀")
        except discord.HTTPException:
            pass
        if not (agent.get("forward_url") or agent.get("agent_cmd")):
            # 訊號模式：真正做嘢嘅係外部 agent（例如 Muse），
            # router 只負責叫醒佢。呢度唔可以加 ✅，因為任務
            # 未完成；完成嘅標誌係外部 agent 嘅正式回覆。
            try:
                await message.reply("收到，處理中…完成後會喺呢度回覆。")
            except discord.HTTPException:
                pass
            return
        try:
            async with message.channel.typing():
                answer = await run_brain(agent, prompt, message)
            first = True
            for chunk in split_chunks(answer):
                if first:
                    await message.reply(chunk)
                    first = False
                else:
                    await message.channel.send(chunk)
            try:
                await message.add_reaction("✅")
            except discord.HTTPException:
                pass
        except Exception as e:
            try:
                await message.reply(f"❌ 處理失敗：{e}")
                await message.add_reaction("❌")
            except discord.HTTPException:
                pass

    return client


async def start_agent(client, agent):
    try:
        await client.start(agent["token"])
    except Exception as e:
        print(f"[{agent['name']}] 登入失敗：{type(e).__name__}: {e}",
              file=sys.stderr, flush=True)
        raise


async def signal_handler(request):
    out = dict(last_signal)
    out["signals"] = list(signals)
    out["pending"] = [{"id": i["id"], "agent": i["agent"],
                       "wait_for": i["wait_for"]} for i in pending]
    return aiohttp.web.json_response(out)


async def main():
    clients = [make_client(a) for a in AGENTS]
    app = aiohttp.web.Application()
    app.router.add_get("/signal", signal_handler)
    runner = aiohttp.web.AppRunner(app)
    await runner.setup()
    port = 8080
    await aiohttp.web.TCPSite(runner, "0.0.0.0", port).start()
    print(f"訊號端點已開：/signal port {port}", flush=True)
    await asyncio.gather(*(
        start_agent(c, a) for c, a in zip(clients, AGENTS)))


if __name__ == "__main__":
    asyncio.run(main())
