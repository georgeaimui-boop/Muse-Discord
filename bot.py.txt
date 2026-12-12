import json
import os
from datetime import datetime, timezone
import discord

DISCORD_TOKEN = os.environ["DISCORD_TOKEN"]
ALLOWED_USER_IDS = {
    int(x.strip())
    for x in os.environ.get("ALLOWED_USER_IDS", "").split(",")
    if x.strip().isdigit()
}
ACCOUNTS = [
    x.strip().lower()
    for x in os.environ.get("ACCOUNTS", "m01,m02,m03").split(",")
    if x.strip()
]
QUEUE_FILE = os.environ.get("QUEUE_FILE", "queue.json")

intents = discord.Intents.default()
intents.message_content = True
client = discord.Client(intents=intents)


def load_queue() -> list[dict]:
    if not os.path.exists(QUEUE_FILE):
        return []
    with open(QUEUE_FILE, "r", encoding="utf-8") as f:
        return json.load(f)


def save_queue(data: list[dict]) -> None:
    with open(QUEUE_FILE, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)


def enqueue_command(target: str, prompt: str, author_name: str) -> dict:
    queue = load_queue()
    item = {
        "id": len(queue) + 1,
        "target": target,
        "prompt": prompt,
        "author": author_name,
        "status": "pending",
        "created_at": datetime.now(timezone.utc).isoformat(),
    }
    queue.append(item)
    save_queue(queue)
    return item


@client.event
async def on_ready():
    print(f"Railway 指揮 Bot 已上線：{client.user} | 帳號清單：{ACCOUNTS}")


@client.event
async def on_message(message: discord.Message):
    if message.author.bot:
        return
    if ALLOWED_USER_IDS and message.author.id not in ALLOWED_USER_IDS:
        return

    content = message.content.strip()
    if not (content.startswith("!") or content.startswith("@")):
        return

    cmd_body = content[1:].strip()
    if cmd_body.lower() == "list":
        queue = load_queue()[-10:]
        if not queue:
            await message.reply("目前沒有指令紀錄。")
            return
        lines = [
            f"`#{item['id']}` [{item['target'].upper()}] ({item['status']}) {item['prompt'][:60]}"
            for item in queue
        ]
        await message.reply("\n".join(lines))
        return

    parts = cmd_body.split(maxsplit=1)
    if len(parts) < 2:
        await message.reply("格式：`!m01 指令內容` 或 `!all 指令內容`")
        return

    target = parts[0].lower()
    prompt = parts[1].strip()

    if target == "all":
        created = [enqueue_command(acc, prompt, str(message.author)) for acc in ACCOUNTS]
        ids = ", ".join(f"#{c['id']}({c['target'].upper()})" for c in created)
        await message.add_reaction("📣")
        await message.reply(f"已廣播指令至全部帳號：{ids}")
        return

    if target not in ACCOUNTS:
        await message.reply(f"不認得代號 `{target}`，目前設定為：`{', '.join(ACCOUNTS)}`")
        return

    item = enqueue_command(target, prompt, str(message.author))
    await message.add_reaction("✅")
    await message.reply(f"已記錄指令 `#{item['id']}` 給 **{target.upper()}**")


client.run(DISCORD_TOKEN)
