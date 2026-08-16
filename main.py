import asyncio
import logging
import os
import re
import sys
import time
from typing import Dict, Any, List, Optional

import aiosqlite
from telethon import TelegramClient, events, Button
from telethon.tl.types import Channel
from telethon.tl.functions.channels import GetParticipantRequest
from telethon.errors import FloodWaitError, MessageDeleteForbiddenError, ChatAdminRequiredError

# ==========================================
# 1. CREDENTIALS & CONFIGURATION
# ==========================================
API_ID = 30453013
API_HASH = "7b2d0b34ba6c05d2a36d9ccdad66b210"
BOT_TOKEN = "8518755147:AAEsoCeWD6S0ZyBTCf10LWUDoCVL7UrzLVs"
OWNER_ID = 7669893393

DATABASE_PATH = "bot.db"
DEFAULT_DELETE_DELAY = 1800  # 30 daqiiqaa (sekondii)
SCHEDULER_INTERVAL = 10     # Sekondii 10'n deebisee ilaala

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s : %(message)s")
logger = logging.getLogger("AutoDeleteBot")

ADMIN_STATES: Dict[int, Dict[str, Any]] = {}

# ==========================================
# 2. DATABASE SYSTEM (SQLite)
# ==========================================
class Database:
    def __init__(self, db_path: str):
        self.db_path = db_path

    async def init_db(self) -> None:
        async with aiosqlite.connect(self.db_path) as db:
            await db.execute("PRAGMA journal_mode=WAL;")
            await db.execute("PRAGMA synchronous=NORMAL;")
            
            await db.execute("""
                CREATE TABLE IF NOT EXISTS channels (
                    channel_id INTEGER PRIMARY KEY,
                    title TEXT NOT NULL,
                    username TEXT,
                    is_active INTEGER DEFAULT 1,
                    delete_delay INTEGER DEFAULT 1800,
                    added_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                );
            """)

            await db.execute("""
                CREATE TABLE IF NOT EXISTS scheduled_messages (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    channel_id INTEGER NOT NULL,
                    message_id INTEGER NOT NULL,
                    posted_at INTEGER NOT NULL,
                    delete_at INTEGER NOT NULL,
                    status TEXT DEFAULT 'pending',
                    retry_count INTEGER DEFAULT 0,
                    FOREIGN KEY (channel_id) REFERENCES channels (channel_id) ON DELETE CASCADE,
                    UNIQUE(channel_id, message_id)
                );
            """)

            await db.execute("""
                CREATE INDEX IF NOT EXISTS idx_pending_delete 
                ON scheduled_messages (status, delete_at);
            """)
            await db.commit()

    async def add_or_update_channel(self, channel_id: int, title: str, username: Optional[str] = None, delete_delay: int = 1800) -> None:
        async with aiosqlite.connect(self.db_path) as db:
            await db.execute("""
                INSERT INTO channels (channel_id, title, username, is_active, delete_delay)
                VALUES (?, ?, ?, 1, ?)
                ON CONFLICT(channel_id) DO UPDATE SET
                    title=excluded.title,
                    username=excluded.username,
                    is_active=1;
            """, (channel_id, title, username, delete_delay))
            await db.commit()

    async def remove_channel(self, channel_id: int) -> bool:
        async with aiosqlite.connect(self.db_path) as db:
            cursor = await db.execute("DELETE FROM channels WHERE channel_id = ?;", (channel_id,))
            await db.commit()
            return cursor.rowcount > 0

    async def get_channel(self, channel_id: int) -> Optional[Dict[str, Any]]:
        async with aiosqlite.connect(self.db_path) as db:
            db.row_factory = aiosqlite.Row
            async with db.execute("SELECT * FROM channels WHERE channel_id = ?;", (channel_id,)) as cursor:
                row = await cursor.fetchone()
                return dict(row) if row else None

    async def get_all_channels(self) -> List[Dict[str, Any]]:
        async with aiosqlite.connect(self.db_path) as db:
            db.row_factory = aiosqlite.Row
            async with db.execute("SELECT * FROM channels ORDER BY added_at DESC;") as cursor:
                rows = await cursor.fetchall()
                return [dict(r) for r in rows]

    async def set_channel_status(self, channel_id: int, is_active: bool) -> bool:
        async with aiosqlite.connect(self.db_path) as db:
            cursor = await db.execute(
                "UPDATE channels SET is_active = ? WHERE channel_id = ?;",
                (1 if is_active else 0, channel_id)
            )
            await db.commit()
            return cursor.rowcount > 0

    async def set_channel_delay(self, channel_id: int, delete_delay: int) -> bool:
        async with aiosqlite.connect(self.db_path) as db:
            cursor = await db.execute(
                "UPDATE channels SET delete_delay = ? WHERE channel_id = ?;",
                (delete_delay, channel_id)
            )
            await db.commit()
            return cursor.rowcount > 0

    async def schedule_message(self, channel_id: int, message_id: int, posted_at: int, delete_at: int) -> bool:
        async with aiosqlite.connect(self.db_path) as db:
            try:
                await db.execute("""
                    INSERT INTO scheduled_messages (channel_id, message_id, posted_at, delete_at, status)
                    VALUES (?, ?, ?, ?, 'pending')
                    ON CONFLICT(channel_id, message_id) DO UPDATE SET
                        delete_at=excluded.delete_at,
                        status='pending';
                """, (channel_id, message_id, posted_at, delete_at))
                await db.commit()
                return True
            except Exception as e:
                logger.error(f"Schedule error: {e}")
                return False

    async def get_due_messages(self, current_timestamp: int, limit: int = 100) -> List[Dict[str, Any]]:
        async with aiosqlite.connect(self.db_path) as db:
            db.row_factory = aiosqlite.Row
            async with db.execute("""
                SELECT sm.id, sm.channel_id, sm.message_id, sm.retry_count
                FROM scheduled_messages sm
                JOIN channels c ON sm.channel_id = c.channel_id
                WHERE sm.status = 'pending' 
                  AND sm.delete_at <= ?
                  AND c.is_active = 1
                ORDER BY sm.delete_at ASC
                LIMIT ?;
            """, (current_timestamp, limit)) as cursor:
                rows = await cursor.fetchall()
                return [dict(r) for r in rows]

    async def mark_message_deleted(self, record_id: int) -> None:
        async with aiosqlite.connect(self.db_path) as db:
            await db.execute("UPDATE scheduled_messages SET status = 'deleted' WHERE id = ?;", (record_id,))
            await db.commit()

    async def mark_message_failed(self, record_id: int, permanent: bool = False) -> None:
        async with aiosqlite.connect(self.db_path) as db:
            if permanent:
                await db.execute("UPDATE scheduled_messages SET status = 'failed' WHERE id = ?;", (record_id,))
            else:
                await db.execute("""
                    UPDATE scheduled_messages 
                    SET retry_count = retry_count + 1,
                        delete_at = delete_at + 60
                    WHERE id = ?;
                """, (record_id,))
            await db.commit()

    async def get_stats(self) -> Dict[str, int]:
        async with aiosqlite.connect(self.db_path) as db:
            async with db.execute("SELECT COUNT(*) FROM channels;") as cur:
                total_channels = (await cur.fetchone())[0]
            async with db.execute("SELECT COUNT(*) FROM channels WHERE is_active = 1;") as cur:
                active_channels = (await cur.fetchone())[0]
            async with db.execute("SELECT COUNT(*) FROM scheduled_messages WHERE status = 'pending';") as cur:
                pending_deletions = (await cur.fetchone())[0]
            async with db.execute("SELECT COUNT(*) FROM scheduled_messages WHERE status = 'deleted';") as cur:
                total_deleted = (await cur.fetchone())[0]
                
            return {
                "total_channels": total_channels,
                "active_channels": active_channels,
                "pending_deletions": pending_deletions,
                "total_deleted": total_deleted
            }

# ==========================================
# 3. BACKGROUND SCHEDULER
# ==========================================
class AutoDeleteScheduler:
    def __init__(self, client: TelegramClient, db: Database, check_interval: int = 10):
        self.client = client
        self.db = db
        self.check_interval = check_interval
        self._is_running = False
        self._task = None

    def start(self) -> None:
        if not self._is_running:
            self._is_running = True
            self._task = asyncio.create_task(self._run_loop())

    def stop(self) -> None:
        self._is_running = False
        if self._task and not self._task.done():
            self._task.cancel()

    async def _run_loop(self) -> None:
        while self._is_running:
            try:
                await self._process_pending_deletions()
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(f"Scheduler loop error: {e}")
            await asyncio.sleep(self.check_interval)

    async def _process_pending_deletions(self) -> None:
        now = int(time.time())
        due_items = await self.db.get_due_messages(current_timestamp=now, limit=100)
        
        for item in due_items:
            record_id = item["id"]
            channel_id = item["channel_id"]
            msg_id = item["message_id"]

            if item["retry_count"] >= 5:
                await self.db.mark_message_failed(record_id, permanent=True)
                continue

            try:
                await self.client.delete_messages(entity=channel_id, message_ids=[msg_id])
                await self.db.mark_message_deleted(record_id)
                print(f"[+] Post #{msg_id} haqameera (Channel: {channel_id})")

            except FloodWaitError as fwe:
                await asyncio.sleep(fwe.seconds + 1)
                await self.db.mark_message_failed(record_id, permanent=False)

            except (MessageDeleteForbiddenError, ChatAdminRequiredError):
                await self.db.mark_message_failed(record_id, permanent=True)

            except Exception as ex:
                if "MESSAGE_ID_INVALID" in str(ex) or "message not found" in str(ex).lower():
                    await self.db.mark_message_deleted(record_id)
                else:
                    await self.db.mark_message_failed(record_id, permanent=False)

# ==========================================
# 4. BOT CLIENT & HANDLERS
# ==========================================
db = Database(DATABASE_PATH)
client = TelegramClient("bot_session", API_ID, API_HASH)

def is_owner(user_id: int) -> bool:
    return user_id == OWNER_ID

def format_delay(seconds: int) -> str:
    if seconds < 60:
        return f"{seconds}s"
    if seconds < 3600:
        return f"{seconds // 60}m"
    if seconds < 86400:
        return f"{seconds // 3600}h"
    return f"{seconds // 86400}d"

def parse_time_string(time_str: str):
    match = re.match(r"^(\d+)([smhd])$", time_str.strip().lower())
    if not match:
        return None
    val, unit = int(match.group(1)), match.group(2)
    multipliers = {"s": 1, "m": 60, "h": 3600, "d": 86400}
    return val * multipliers[unit]

def main_menu_keyboard():
    return [
        [Button.inline("➕ Add Channel", b"menu_add_channel"), Button.inline("📋 My Channels", b"menu_list_channels")],
        [Button.inline("📊 Status", b"menu_status"), Button.inline("❓ Help", b"menu_help")]
    ]

@client.on(events.NewMessage(pattern="/start"))
async def start_handler(event):
    if not is_owner(event.sender_id):
        await event.reply("⛔ Bot kana to'achuuf heyyama hin qabdu.")
        return
    await event.reply("🤖 **Auto-Delete Bot Control Panel**\nFilannoo kee filadhu:", buttons=main_menu_keyboard())

@client.on(events.NewMessage(pattern="/help"))
async def help_cmd(event):
    if not is_owner(event.sender_id):
        return
    await event.reply("📖 **Qajeelfama:**\n1. Bot channel kee irratti Admin godhi.\n2. '➕ Add Channel' tuquun channel galchi.\n3. Timer barbaadde filadhu.")

@client.on(events.NewMessage(pattern=r"^/setdelete\s*(.*)"))
async def setdelete_cmd(event):
    if not is_owner(event.sender_id):
        return
    arg = event.pattern_match.group(1).strip()
    seconds = parse_time_string(arg)
    if not seconds:
        await event.reply("⚠️ Format dogoggora. Fakkeenya: `/setdelete 30m` ykn `/setdelete 1h`")
        return
    channels = await db.get_all_channels()
    for ch in channels:
        await db.set_channel_delay(ch["channel_id"], seconds)
    await event.reply(f"✅ Timer channel hundaaf gara `{arg}` tti jijjiirameera.")

@client.on(events.NewMessage)
async def text_input_dispatcher(event):
    if not event.is_private or not is_owner(event.sender_id) or event.raw_text.startswith("/"):
        return
    
    state = ADMIN_STATES.get(event.sender_id)
    if state and state.get("action") == "awaiting_channel_identifier":
        input_text = event.raw_text.strip()
        target = int(input_text) if input_text.lstrip("-").isdigit() else input_text

        try:
            entity = await client.get_entity(target)
            bot_user = await client.get_me()
            participant = await client(GetParticipantRequest(channel=entity, participant=bot_user.id))
            
            normalized_id = entity.id if str(entity.id).startswith("-100") else int(f"-100{entity.id}")
            await db.add_or_update_channel(normalized_id, entity.title, entity.username, DEFAULT_DELETE_DELAY)
            
            ADMIN_STATES.pop(event.sender_id, None)
            await event.reply(f"✅ Channel **{entity.title}** milkaa'inaan dabalameera!", buttons=main_menu_keyboard())
        except Exception as e:
            await event.reply(f"❌ Dogoggora: Bot-ichi channel sana irratti Admin ta'uu isaa fi 'Delete Messages' mirga qabaachuu mirkaneeffadhu.\n({e})")

@client.on(events.CallbackQuery)
async def callback_dispatcher(event):
    if not is_owner(event.sender_id):
        return
    data = event.data

    if data == b"menu_main":
        ADMIN_STATES.pop(event.sender_id, None)
        await event.edit("🤖 **Auto-Delete Bot Control Panel**", buttons=main_menu_keyboard())

    elif data == b"menu_add_channel":
        ADMIN_STATES[event.sender_id] = {"action": "awaiting_channel_identifier"}
        await event.edit("✍️ Channel `@username` ykn `ID` isaa ergi:", buttons=[[Button.inline("❌ Cancel", b"menu_main")]])

    elif data == b"menu_list_channels":
        channels = await db.get_all_channels()
        if not channels:
            await event.edit("📋 Channel tokkoyyuu hin galmoofne.", buttons=[[Button.inline("➕ Add Channel", b"menu_add_channel")], [Button.inline("« Back", b"menu_main")]])
            return
        buttons = [[Button.inline(f"{'🟢' if ch['is_active'] else '🔴'} {ch['title']}", f"view_{ch['channel_id']}".encode())] for ch in channels]
        buttons.append([Button.inline("« Back", b"menu_main")])
        await event.edit("📋 **Channel kee filadhu:**", buttons=buttons)

    elif data.startswith(b"view_"):
        cid = int(data.decode().split("_")[1])
        ch = await db.get_channel(cid)
        if ch:
            st = "🟢 Active" if ch["is_active"] else "🔴 Disabled"
            txt = f"📢 **{ch['title']}**\nStatus: {st}\nDelete Timer: {format_delay(ch['delete_delay'])}"
            btns = [
                [Button.inline("⏱ Set Time", f"time_{cid}".encode()), Button.inline("Toggle Status", f"tog_{cid}".encode())],
                [Button.inline("❌ Remove", f"del_{cid}".encode()), Button.inline("« Back", b"menu_list_channels")]
            ]
            await event.edit(txt, buttons=btns)

    elif data.startswith(b"tog_"):
        cid = int(data.decode().split("_")[1])
        ch = await db.get_channel(cid)
        if ch:
            await db.set_channel_status(cid, not bool(ch["is_active"]))
            await event.answer("Status jijjiirameera!")
            await event.edit("🤖 Status haaromeera.", buttons=[[Button.inline("« Back to Channels", b"menu_list_channels")]])

    elif data.startswith(b"time_"):
        cid = int(data.decode().split("_")[1])
        btns = [
            [Button.inline("1 Min (Test)", f"st_{cid}_60".encode()), Button.inline("5 Min", f"st_{cid}_300".encode())],
            [Button.inline("30 Min", f"st_{cid}_1800".encode()), Button.inline("1 Hour", f"st_{cid}_3600".encode())],
            [Button.inline("« Back", f"view_{cid}".encode())]
        ]
        await event.edit("⏱ Yeroo filadhu:", buttons=btns)

    elif data.startswith(b"st_"):
        _, cid, sec = data.decode().split("_")
        await db.set_channel_delay(int(cid), int(sec))
        await event.answer(f"Timer {format_delay(int(sec))} godhameera! ✅")
        await event.edit("✅ Timer haaromeera.", buttons=[[Button.inline("« Back to Channels", b"menu_list_channels")]])

    elif data.startswith(b"del_"):
        cid = int(data.decode().split("_")[1])
        await db.remove_channel(cid)
        await event.answer("Channel haqameera! 🗑️")
        await event.edit("✅ Channel haqameera.", buttons=[[Button.inline("« Back", b"menu_list_channels")]])

    elif data == b"menu_status":
        stats = await db.get_stats()
        txt = f"📊 **Stats:**\nChannels: {stats['total_channels']}\nActive: {stats['active_channels']}\nQueue: {stats['pending_deletions']}\nDeleted: {stats['total_deleted']}"
        await event.edit(txt, buttons=[[Button.inline("« Back", b"menu_main")]])

    elif data == b"menu_help":
        await event.edit("📖 Postiiwwan haaraan yeroo ati filatte keessatti ofumaan ni haqamu.", buttons=[[Button.inline("« Back", b"menu_main")]])

@client.on(events.NewMessage)
async def channel_post_listener(event):
    if event.is_private:
        return
    ch = await db.get_channel(event.chat_id)
    if ch and ch["is_active"]:
        now = int(time.time())
        await db.schedule_message(event.chat_id, event.id, now, now + ch["delete_delay"])
        print(f"[*] Post haaraan #{event.id} galmaa'eera ({ch['title']})")

# ==========================================
# 5. ENTRY POINT
# ==========================================
async def main():
    print("[*] Database qophaa'aa jira...")
    await db.init_db()

    print("[*] Bot Telethon waliin wal-qabachaa jira...")
    await client.start(bot_token=BOT_TOKEN)

    scheduler = AutoDeleteScheduler(client, db, check_interval=SCHEDULER_INTERVAL)
    scheduler.start()

    print("[+] Bot-ichi hojii eegaleera! Telegram irratti /start jedhii yaali.")
    try:
        await client.run_until_disconnected()
    finally:
        scheduler.stop()

if __name__ == "__main__":
    asyncio.run(main())
