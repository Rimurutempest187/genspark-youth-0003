from __future__ import annotations

import os
import json
import math
import random
import asyncio
import logging
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Optional, Dict, Any, List, Tuple

import aiosqlite
from telegram import (
    Update,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    InputFile,
)
from telegram.constants import ParseMode
from telegram.ext import (
    Application,
    CommandHandler,
    CallbackQueryHandler,
    MessageHandler,
    ContextTypes,
    ConversationHandler,
    filters,
    Defaults,
)
from dotenv import load_dotenv

load_dotenv()
TOKEN = os.getenv("BOT_TOKEN")
ADMIN_IDS = [int(x) for x in os.getenv("ADMIN_IDS", "").split(",") if x.strip().isdigit()]
DB_PATH = os.getenv("DATABASE_PATH", "learning_language_bot.sqlite3")

# ----------------------------
# Logging
# ----------------------------
logging.basicConfig(
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
    level=logging.INFO,
)
logger = logging.getLogger("LearningLanguageBot")


# ----------------------------
# Config
# ----------------------------
@dataclass(frozen=True)
class Config:
    token: str
    admin_ids: List[int]
    db_path: str = "learning_language_bot.sqlite3"


def _parse_admin_ids(raw: str) -> List[int]:
    ids: List[int] = []
    for part in (raw or "").split(","):
        part = part.strip()
        if not part:
            continue
        if part.isdigit():
            ids.append(int(part))
    return ids


def utcnow_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


# ----------------------------
# Database
# ----------------------------
class Database:
    def __init__(self, db_path: str):
        self.db_path = db_path

    async def init(self) -> None:
        async with aiosqlite.connect(self.db_path) as db:
            await db.execute("PRAGMA journal_mode=WAL;")
            await db.execute("PRAGMA foreign_keys=ON;")

            await db.execute(
                """
                CREATE TABLE IF NOT EXISTS users (
                    user_id INTEGER PRIMARY KEY,
                    username TEXT,
                    first_name TEXT,
                    selected_language TEXT DEFAULT 'EN',
                    exp INTEGER DEFAULT 0,
                    level INTEGER DEFAULT 1,
                    quiz_difficulty TEXT DEFAULT 'Basic',
                    created_at TEXT,
                    last_active TEXT
                );
                """
            )

            await db.execute(
                """
                CREATE TABLE IF NOT EXISTS content (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    language TEXT NOT NULL,
                    type TEXT NOT NULL,                 -- AandV | Voca | Gram
                    level INTEGER DEFAULT 1,
                    category TEXT,                      -- optional (Numbers, Colors, etc.)
                    title TEXT NOT NULL,
                    body TEXT NOT NULL,
                    created_at TEXT
                );
                """
            )

            await db.execute(
                """
                CREATE TABLE IF NOT EXISTS quiz_questions (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    language TEXT NOT NULL,
                    difficulty TEXT NOT NULL,           -- Basic | Medium | Hard
                    level INTEGER DEFAULT 1,
                    question TEXT NOT NULL,
                    option_a TEXT NOT NULL,
                    option_b TEXT NOT NULL,
                    option_c TEXT NOT NULL,
                    option_d TEXT NOT NULL,
                    correct TEXT NOT NULL,              -- A|B|C|D
                    explanation TEXT DEFAULT '',
                    created_at TEXT
                );
                """
            )

            await db.execute(
                """
                CREATE TABLE IF NOT EXISTS learning_log (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    user_id INTEGER NOT NULL,
                    action TEXT NOT NULL,
                    meta TEXT DEFAULT '',
                    ts TEXT,
                    FOREIGN KEY(user_id) REFERENCES users(user_id) ON DELETE CASCADE
                );
                """
            )

            await db.commit()

    async def ensure_user(self, u: Any) -> None:
        user_id = int(u.id)
        username = (u.username or "")
        first_name = (u.first_name or "")
        now = utcnow_iso()

        async with aiosqlite.connect(self.db_path) as db:
            row = await db.execute_fetchone("SELECT user_id FROM users WHERE user_id = ?;", (user_id,))
            if row is None:
                await db.execute(
                    """
                    INSERT INTO users (user_id, username, first_name, created_at, last_active)
                    VALUES (?, ?, ?, ?, ?);
                    """,
                    (user_id, username, first_name, now, now),
                )
            else:
                await db.execute(
                    """
                    UPDATE users
                    SET username = ?, first_name = ?, last_active = ?
                    WHERE user_id = ?;
                    """,
                    (username, first_name, now, user_id),
                )
            await db.commit()

    async def touch(self, user_id: int) -> None:
        async with aiosqlite.connect(self.db_path) as db:
            await db.execute(
                "UPDATE users SET last_active = ? WHERE user_id = ?;",
                (utcnow_iso(), user_id),
            )
            await db.commit()

    async def log(self, user_id: int, action: str, meta: str = "") -> None:
        async with aiosqlite.connect(self.db_path) as db:
            await db.execute(
                "INSERT INTO learning_log(user_id, action, meta, ts) VALUES (?, ?, ?, ?);",
                (user_id, action, meta, utcnow_iso()),
            )
            await db.commit()

    async def get_user(self, user_id: int) -> Optional[Dict[str, Any]]:
        async with aiosqlite.connect(self.db_path) as db:
            db.row_factory = aiosqlite.Row
            row = await db.execute_fetchone("SELECT * FROM users WHERE user_id = ?;", (user_id,))
            return dict(row) if row else None

    async def set_language(self, user_id: int, lang: str) -> None:
        async with aiosqlite.connect(self.db_path) as db:
            await db.execute("UPDATE users SET selected_language = ? WHERE user_id = ?;", (lang, user_id))
            await db.commit()

    async def set_quiz_difficulty(self, user_id: int, diff: str) -> None:
        async with aiosqlite.connect(self.db_path) as db:
            await db.execute("UPDATE users SET quiz_difficulty = ? WHERE user_id = ?;", (diff, user_id))
            await db.commit()

    async def add_content(
        self,
        language: str,
        ctype: str,
        level: int,
        category: Optional[str],
        title: str,
        body: str,
    ) -> None:
        async with aiosqlite.connect(self.db_path) as db:
            await db.execute(
                """
                INSERT INTO content(language, type, level, category, title, body, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?);
                """,
                (language, ctype, level, category, title, body, utcnow_iso()),
            )
            await db.commit()

    async def list_categories(self, language: str, ctype: str) -> List[str]:
        async with aiosqlite.connect(self.db_path) as db:
            rows = await db.execute_fetchall(
                """
                SELECT DISTINCT category FROM content
                WHERE language = ? AND type = ? AND category IS NOT NULL AND category != ''
                ORDER BY category ASC;
                """,
                (language, ctype),
            )
            return [r[0] for r in rows if r and r[0]]

    async def list_lessons(
        self,
        language: str,
        ctype: str,
        category: Optional[str] = None,
        level: Optional[int] = None,
        limit: int = 30,
    ) -> List[Dict[str, Any]]:
        query = """
            SELECT id, title, level, category
            FROM content
            WHERE language = ? AND type = ?
        """
        params: List[Any] = [language, ctype]

        if category:
            query += " AND category = ?"
            params.append(category)
        if level is not None:
            query += " AND level = ?"
            params.append(level)

        query += " ORDER BY level ASC, id DESC LIMIT ?"
        params.append(limit)

        async with aiosqlite.connect(self.db_path) as db:
            db.row_factory = aiosqlite.Row
            rows = await db.execute_fetchall(query + ";", tuple(params))
            return [dict(r) for r in rows]

    async def get_lesson(self, lesson_id: int) -> Optional[Dict[str, Any]]:
        async with aiosqlite.connect(self.db_path) as db:
            db.row_factory = aiosqlite.Row
            row = await db.execute_fetchone("SELECT * FROM content WHERE id = ?;", (lesson_id,))
            return dict(row) if row else None

    async def add_quiz_question(
        self,
        language: str,
        difficulty: str,
        level: int,
        question: str,
        a: str, b: str, c: str, d: str,
        correct: str,
        explanation: str = "",
    ) -> None:
        async with aiosqlite.connect(self.db_path) as db:
            await db.execute(
                """
                INSERT INTO quiz_questions(
                    language, difficulty, level, question,
                    option_a, option_b, option_c, option_d,
                    correct, explanation, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
                """,
                (
                    language, difficulty, level, question,
                    a, b, c, d,
                    correct.upper().strip(), explanation, utcnow_iso()
                ),
            )
            await db.commit()

    async def get_random_quiz(self, language: str, difficulty: str) -> Optional[Dict[str, Any]]:
        async with aiosqlite.connect(self.db_path) as db:
            db.row_factory = aiosqlite.Row
            rows = await db.execute_fetchall(
                """
                SELECT * FROM quiz_questions
                WHERE language = ? AND difficulty = ?
                ORDER BY RANDOM()
                LIMIT 1;
                """,
                (language, difficulty),
            )
            if not rows:
                return None
            return dict(rows[0])

    async def add_exp(self, user_id: int, amount: int) -> Tuple[int, int, int]:
        """
        returns (new_exp, new_level, gained_levels)
        """
        async with aiosqlite.connect(self.db_path) as db:
            row = await db.execute_fetchone("SELECT exp, level FROM users WHERE user_id = ?;", (user_id,))
            if not row:
                return (0, 1, 0)
            old_exp, old_level = int(row[0]), int(row[1])
            new_exp = max(0, old_exp + int(amount))
            new_level = max(1, (new_exp // 100) + 1)
            gained_levels = max(0, new_level - old_level)

            await db.execute("UPDATE users SET exp = ?, level = ? WHERE user_id = ?;", (new_exp, new_level, user_id))
            await db.commit()
            return (new_exp, new_level, gained_levels)

    async def top_users(self, limit: int = 10) -> List[Dict[str, Any]]:
        async with aiosqlite.connect(self.db_path) as db:
            db.row_factory = aiosqlite.Row
            rows = await db.execute_fetchall(
                """
                SELECT user_id, username, first_name, exp, level
                FROM users
                ORDER BY exp DESC
                LIMIT ?;
                """,
                (limit,),
            )
            return [dict(r) for r in rows]

    async def stats(self) -> Dict[str, Any]:
        now = datetime.now(timezone.utc)
        last_24h = (now - timedelta(hours=24)).isoformat()
        last_7d = (now - timedelta(days=7)).isoformat()

        async with aiosqlite.connect(self.db_path) as db:
            total = (await db.execute_fetchone("SELECT COUNT(*) FROM users;"))[0]
            active_24h = (await db.execute_fetchone("SELECT COUNT(*) FROM users WHERE last_active >= ?;", (last_24h,)))[0]
            active_7d = (await db.execute_fetchone("SELECT COUNT(*) FROM users WHERE last_active >= ?;", (last_7d,)))[0]

            content_count = (await db.execute_fetchone("SELECT COUNT(*) FROM content;"))[0]
            quiz_count = (await db.execute_fetchone("SELECT COUNT(*) FROM quiz_questions;"))[0]

        return {
            "total_users": int(total),
            "active_24h": int(active_24h),
            "active_7d": int(active_7d),
            "content_count": int(content_count),
            "quiz_count": int(quiz_count),
        }

    async def clear_all(self) -> None:
        async with aiosqlite.connect(self.db_path) as db:
            await db.execute("DELETE FROM learning_log;")
            await db.execute("DELETE FROM quiz_questions;")
            await db.execute("DELETE FROM content;")
            await db.execute("DELETE FROM users;")
            await db.commit()

    async def delete_type(self, type_name: str) -> Dict[str, int]:
        """
        type_name: AandV | Voca | Gram | Quiz
        """
        deleted = {"content": 0, "quiz": 0}
        async with aiosqlite.connect(self.db_path) as db:
            if type_name.lower() == "quiz":
                cur = await db.execute("DELETE FROM quiz_questions;")
                deleted["quiz"] = cur.rowcount or 0
            else:
                cur = await db.execute("DELETE FROM content WHERE type = ?;", (type_name,))
                deleted["content"] = cur.rowcount or 0
            await db.commit()
        return deleted

    async def all_user_ids(self) -> List[int]:
        async with aiosqlite.connect(self.db_path) as db:
            rows = await db.execute_fetchall("SELECT user_id FROM users;")
            return [int(r[0]) for r in rows]


# ----------------------------
# Helpers (UI)
# ----------------------------
LANGUAGES = [
    ("EN", "English 🇬🇧"),
    ("JP", "Japanese 🇯🇵"),
    ("KR", "Korean 🇰🇷"),
    ("CN", "Chinese 🇨🇳"),
    ("TH", "Thai 🇹🇭"),
]

QUIZ_DIFFS = ["Basic", "Medium", "Hard"]

EXP_BY_DIFF = {"Basic": 10, "Medium": 20, "Hard": 30}


def is_admin(cfg: Config, user_id: int) -> bool:
    return user_id in cfg.admin_ids


def chunk_buttons(buttons: List[InlineKeyboardButton], n: int = 2) -> List[List[InlineKeyboardButton]]:
    rows: List[List[InlineKeyboardButton]] = []
    for i in range(0, len(buttons), n):
        rows.append(buttons[i:i + n])
    return rows


# ----------------------------
# Conversation states
# ----------------------------
EDIT_LANG, EDIT_TYPE, EDIT_LEVEL, EDIT_CATEGORY, EDIT_TITLE, EDIT_BODY, EDIT_QUIZ_DIFF, EDIT_QUIZ_PAYLOAD = range(8)
BROADCAST_WAIT = 100
RESTORE_WAIT_DB = 200


# ----------------------------
# Handlers - User
# ----------------------------
async def start(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    cfg: Config = context.application.bot_data["cfg"]
    db: Database = context.application.bot_data["db"]

    if update.effective_user:
        await db.ensure_user(update.effective_user)

    buttons = [
        InlineKeyboardButton(text=name, callback_data=f"setlang|{code}")
        for code, name in LANGUAGES
    ]
    kb = InlineKeyboardMarkup(chunk_buttons(buttons, 2))

    text = (
        "<b>👋 Welcome to Learning Language Bot</b>\n\n"
        "🎯 <b>Step 1:</b> သင်လေ့လာချင်တဲ့ ဘာသာစကားကိုရွေးပါ။\n"
        "📌 <b>Step 2:</b> Menu Commands တွေကို အသုံးပြုပြီး စတင်လေ့လာနိုင်ပါတယ်။\n\n"
        "<b>📚 Commands</b>\n"
        "• /profile - Level/EXP/Progress ကြည့်ရန်\n"
        "• /AandV - ဗျည်း/သရ/ပေါင်းစပ်သံများ\n"
        "• /voca - ဝေါဟာရ ကဏ္ဍအလိုက်\n"
        "• /gram - Grammar Structures\n"
        "• /quiz - Quiz ဖြေရန် (EXP ရ + Level တက်)\n"
        "• /cquiz - Quiz Difficulty ပြောင်းရန်\n"
        "• /tops - Top Learners\n"
        "• /help - Help\n\n"
        "👇 <b>Choose language</b> :"
    )

    await update.message.reply_text(text, parse_mode=ParseMode.HTML, reply_markup=kb)


async def help_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    db: Database = context.application.bot_data["db"]
    if update.effective_user:
        await db.ensure_user(update.effective_user)

    text = (
        "<b>🆘 Help</b>\n\n"
        "<b>🎓 Learner Commands</b>\n"
        "• /start - ဘာသာစကားရွေး + လမ်းညွှန်\n"
        "• /profile - Level, EXP, Learning Progress\n"
        "• /AandV - ဗျည်း/သရ/ပေါင်းစပ်သံ\n"
        "• /voca - Vocabulary (Numbers, Colors, Fruits...)\n"
        "• /gram - Grammar Structures\n"
        "• /quiz - Quiz ဖြေ (EXP + Level Up)\n"
        "• /cquiz - Basic | Medium | Hard ပြောင်း\n"
        "• /tops - Top Learners\n"
        "• /help - ဒီစာမျက်နှာ\n\n"
        "<b>⚡️ Admin Commands</b>\n"
        "• /edit - Content/Quiz ထည့်ရန် Dashboard\n"
        "• /giveexp &lt;id&gt; &lt;amount&gt; - EXP ပေး\n"
        "• /broadcast - User အားလုံးထံ စာ/ပုံ ပို့\n"
        "• /stats - Stats\n"
        "• /backup - DB Backup ထုတ်\n"
        "• /restore - DB Restore (File တင်)\n"
        "• /allclear - Data အားလုံး ဖျက်\n"
        "• /delete &lt;type&gt; - type: AandV | Voca | Gram | Quiz\n"
    )
    await update.message.reply_text(text, parse_mode=ParseMode.HTML)


async def profile(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    db: Database = context.application.bot_data["db"]
    if update.effective_user:
        await db.ensure_user(update.effective_user)
        await db.touch(update.effective_user.id)

    user_id = update.effective_user.id
    u = await db.get_user(user_id)
    if not u:
        await update.message.reply_text("Profile မတွေ့ပါ။ /start ကိုပြန်သုံးပါ။")
        return

    text = (
        "<b>👤 Your Profile</b>\n\n"
        f"🆔 <b>ID:</b> <code>{u['user_id']}</code>\n"
        f"🌐 <b>Language:</b> <code>{u['selected_language']}</code>\n"
        f"⭐️ <b>Level:</b> <b>{u['level']}</b>\n"
        f"⚡️ <b>EXP:</b> <b>{u['exp']}</b>\n"
        f"🎯 <b>Quiz Difficulty:</b> <code>{u['quiz_difficulty']}</code>\n"
        f"🕒 <b>Last Active:</b> <code>{u['last_active']}</code>\n\n"
        "💡 <i>EXP 100 တစ်ခါပြည့်တိုင်း Level 1 တက်ပါမယ်။</i>"
    )
    await update.message.reply_text(text, parse_mode=ParseMode.HTML)


async def set_language_callback(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    db: Database = context.application.bot_data["db"]
    q = update.callback_query
    if not q or not q.from_user:
        return
    await q.answer()

    parts = (q.data or "").split("|", 1)
    if len(parts) != 2:
        return
    lang = parts[1].strip().upper()

    await db.ensure_user(q.from_user)
    await db.set_language(q.from_user.id, lang)
    await db.log(q.from_user.id, "set_language", lang)

    await q.edit_message_text(
        text=(
            f"✅ Language ကို <b>{lang}</b> သတ်မှတ်ပြီးပါပြီ။\n\n"
            "နောက်တစ်ဆင့်အနေနဲ့ /AandV /voca /gram /quiz ကို စတင်အသုံးပြုနိုင်ပါတယ်။"
        ),
        parse_mode=ParseMode.HTML,
    )


async def cquiz(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    db: Database = context.application.bot_data["db"]
    if update.effective_user:
        await db.ensure_user(update.effective_user)
        await db.touch(update.effective_user.id)

    buttons = [InlineKeyboardButton(d, callback_data=f"setdiff|{d}") for d in QUIZ_DIFFS]
    kb = InlineKeyboardMarkup(chunk_buttons(buttons, 3))
    await update.message.reply_text(
        "<b>🎚 Quiz Difficulty ပြောင်းရန်</b>\n\nBasic | Medium | Hard ကိုရွေးပါ။",
        parse_mode=ParseMode.HTML,
        reply_markup=kb,
    )


async def set_diff_callback(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    db: Database = context.application.bot_data["db"]
    q = update.callback_query
    if not q or not q.from_user:
        return
    await q.answer()

    parts = (q.data or "").split("|", 1)
    if len(parts) != 2:
        return
    diff = parts[1].strip()
    if diff not in QUIZ_DIFFS:
        return

    await db.ensure_user(q.from_user)
    await db.set_quiz_difficulty(q.from_user.id, diff)
    await db.log(q.from_user.id, "set_quiz_difficulty", diff)

    await q.edit_message_text(
        f"✅ Quiz Difficulty ကို <b>{diff}</b> သို့ပြောင်းပြီးပါပြီ။\n\n/quiz နဲ့ စတင်ဖြေနိုင်ပါတယ်။",
        parse_mode=ParseMode.HTML,
    )


async def tops(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    db: Database = context.application.bot_data["db"]
    if update.effective_user:
        await db.ensure_user(update.effective_user)
        await db.touch(update.effective_user.id)

    top = await db.top_users(limit=10)
    if not top:
        await update.message.reply_text("Top list မရှိသေးပါ။")
        return

    lines = ["<b>🏆 Top Learners</b>\n"]
    for i, u in enumerate(top, start=1):
        name = (u.get("username") or u.get("first_name") or str(u["user_id"]))
        lines.append(f"{i}. <b>{name}</b> — LV <b>{u['level']}</b> | EXP <b>{u['exp']}</b>")
    await update.message.reply_text("\n".join(lines), parse_mode=ParseMode.HTML)


# ----------------------------
# Lessons Menus (AandV / Voca / Gram)
# ----------------------------
async def _open_content_menu(update: Update, context: ContextTypes.DEFAULT_TYPE, ctype: str) -> None:
    db: Database = context.application.bot_data["db"]
    if update.effective_user:
        await db.ensure_user(update.effective_user)
        await db.touch(update.effective_user.id)

    user = await db.get_user(update.effective_user.id)
    lang = (user.get("selected_language") if user else "EN")

    # For Voca and AandV: prefer category menu if categories exist
    categories = await db.list_categories(lang, ctype)

    if categories:
        buttons = [InlineKeyboardButton(c, callback_data=f"cat|{ctype}|{c}") for c in categories]
        kb = InlineKeyboardMarkup(chunk_buttons(buttons, 2))
        await update.message.reply_text(
            f"<b>📚 {ctype} — Categories</b>\n\nအောက်ကကဏ္ဍတစ်ခုကိုရွေးပါ။",
            parse_mode=ParseMode.HTML,
            reply_markup=kb,
        )
        return

    # otherwise list lessons directly
    lessons = await db.list_lessons(lang, ctype, limit=20)
    if not lessons:
        await update.message.reply_text(
            f"⚠️ <b>{ctype}</b> Content မထည့်ရသေးပါ။\n\nAdmin ကို /edit နဲ့ထည့်ခိုင်းပါ။",
            parse_mode=ParseMode.HTML,
        )
        return

    buttons = [InlineKeyboardButton(f"LV{l['level']} • {l['title']}", callback_data=f"lesson|{l['id']}") for l in lessons]
    kb = InlineKeyboardMarkup(chunk_buttons(buttons, 1))
    await update.message.reply_text(
        f"<b>📘 {ctype} Lessons</b>\n\nLesson ကိုနှိပ်ပြီး ဖတ်ပါ။",
        parse_mode=ParseMode.HTML,
        reply_markup=kb,
    )


async def AandV(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    await _open_content_menu(update, context, "AandV")


async def voca(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    await _open_content_menu(update, context, "Voca")


async def gram(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    await _open_content_menu(update, context, "Gram")


async def category_callback(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    db: Database = context.application.bot_data["db"]
    q = update.callback_query
    if not q or not q.from_user:
        return
    await q.answer()

    _, ctype, category = (q.data or "").split("|", 2)
    user = await db.get_user(q.from_user.id)
    lang = (user.get("selected_language") if user else "EN")

    lessons = await db.list_lessons(lang, ctype, category=category, limit=25)
    if not lessons:
        await q.edit_message_text(
            f"⚠️ <b>{ctype}</b> Category <code>{category}</code> ထဲမှာ Content မရှိသေးပါ။",
            parse_mode=ParseMode.HTML,
        )
        return

    buttons = [InlineKeyboardButton(f"LV{l['level']} • {l['title']}", callback_data=f"lesson|{l['id']}") for l in lessons]
    kb = InlineKeyboardMarkup(chunk_buttons(buttons, 1))
    await q.edit_message_text(
        f"<b>📚 {ctype}</b>\nCategory: <code>{category}</code>\n\nLesson ကိုရွေးပါ:",
        parse_mode=ParseMode.HTML,
        reply_markup=kb,
    )


async def lesson_callback(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    db: Database = context.application.bot_data["db"]
    q = update.callback_query
    if not q:
        return
    await q.answer()

    _, sid = (q.data or "").split("|", 1)
    lesson_id = int(sid)
    lesson = await db.get_lesson(lesson_id)
    if not lesson:
        await q.edit_message_text("Lesson မတွေ့ပါ။")
        return

    text = (
        f"<b>📘 {lesson['type']} Lesson</b>\n"
        f"🌐 <b>Lang:</b> <code>{lesson['language']}</code>\n"
        f"⭐️ <b>Level:</b> <b>{lesson['level']}</b>\n"
    )
    if lesson.get("category"):
        text += f"🏷 <b>Category:</b> <code>{lesson['category']}</code>\n"
    text += "\n"
    text += f"<b>{lesson['title']}</b>\n\n{lesson['body']}"

    await q.edit_message_text(text, parse_mode=ParseMode.HTML, disable_web_page_preview=True)


# ----------------------------
# Quiz
# ----------------------------
async def quiz(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    db: Database = context.application.bot_data["db"]
    if update.effective_user:
        await db.ensure_user(update.effective_user)
        await db.touch(update.effective_user.id)

    u = await db.get_user(update.effective_user.id)
    lang = (u.get("selected_language") if u else "EN")
    diff = (u.get("quiz_difficulty") if u else "Basic")

    q = await db.get_random_quiz(lang, diff)
    if not q:
        await update.message.reply_text(
            "⚠️ Quiz မေးခွန်း မရှိသေးပါ။\n\nAdmin ကို /edit မှာ Quiz ထည့်ခိုင်းပါ။",
            parse_mode=ParseMode.HTML,
        )
        return

    # store current quiz in memory per-user to prevent multi-answer abuse
    context.user_data["current_quiz_id"] = q["id"]
    context.user_data["current_quiz_correct"] = q["correct"].upper().strip()

    options = [("A", q["option_a"]), ("B", q["option_b"]), ("C", q["option_c"]), ("D", q["option_d"])]
    buttons = [
        InlineKeyboardButton(f"{k}) {v}", callback_data=f"answer|{q['id']}|{k}")
        for k, v in options
    ]
    kb = InlineKeyboardMarkup(chunk_buttons(buttons, 1))

    text = (
        f"<b>🧩 Quiz ({diff})</b>\n"
        f"🌐 <b>Language:</b> <code>{lang}</code>\n\n"
        f"<b>Q:</b> {q['question']}"
    )

    await update.message.reply_text(text, parse_mode=ParseMode.HTML, reply_markup=kb)


async def answer_callback(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    db: Database = context.application.bot_data["db"]
    q = update.callback_query
    if not q or not q.from_user:
        return
    await q.answer()

    data = (q.data or "").split("|")
    if len(data) != 3:
        return
    _, qid_str, chosen = data
    qid = int(qid_str)
    chosen = chosen.upper().strip()

    # Prevent answering old quiz or multiple times
    current_qid = context.user_data.get("current_quiz_id")
    if current_qid != qid:
        await q.edit_message_text(
            "⚠️ ဒီ Quiz က အဟောင်းဖြစ်နိုင်ပါတယ်။ /quiz ကို ပြန်ခေါ်ပြီး အသစ်ဖြေပါ။",
            parse_mode=ParseMode.HTML,
        )
        return

    correct = (context.user_data.get("current_quiz_correct") or "").upper().strip()
    context.user_data["current_quiz_id"] = None
    context.user_data["current_quiz_correct"] = None

    user = await db.get_user(q.from_user.id)
    diff = (user.get("quiz_difficulty") if user else "Basic")
    gained = EXP_BY_DIFF.get(diff, 10)

    if chosen == correct:
        new_exp, new_level, gained_levels = await db.add_exp(q.from_user.id, gained)
        await db.log(q.from_user.id, "quiz_correct", json.dumps({"qid": qid, "diff": diff, "exp": gained}))
        level_note = f"\n🎉 <b>Level Up!</b> (+{gained_levels})" if gained_levels > 0 else ""
        await q.edit_message_text(
            (
                f"✅ <b>Correct!</b>\n"
                f"➕ EXP +<b>{gained}</b>\n"
                f"⭐️ Level: <b>{new_level}</b>\n"
                f"⚡️ EXP Total: <b>{new_exp}</b>"
                f"{level_note}\n\n"
                "နောက်တစ်ခုပြန်ဖြေရန် /quiz"
            ),
            parse_mode=ParseMode.HTML,
        )
    else:
        await db.log(q.from_user.id, "quiz_wrong", json.dumps({"qid": qid, "chosen": chosen, "correct": correct}))
        await q.edit_message_text(
            (
                f"❌ <b>Wrong</b>\n"
                f"Your Answer: <b>{chosen}</b>\n"
                f"Correct: <b>{correct}</b>\n\n"
                "ပြန်လေ့ကျင့်ဖို့ /quiz"
            ),
            parse_mode=ParseMode.HTML,
        )


# ----------------------------
# Handlers - Admin
# ----------------------------
async def edit_entry(update: Update, context: ContextTypes.DEFAULT_TYPE) -> int:
    cfg: Config = context.application.bot_data["cfg"]
    db: Database = context.application.bot_data["db"]

    if not update.effective_user:
        return ConversationHandler.END
    await db.ensure_user(update.effective_user)
    await db.touch(update.effective_user.id)

    if not is_admin(cfg, update.effective_user.id):
        await update.message.reply_text("⛔️ Admin only.")
        return ConversationHandler.END

    buttons = [InlineKeyboardButton(name, callback_data=f"editlang|{code}") for code, name in LANGUAGES]
    buttons.append(InlineKeyboardButton("➕ Add New Language (manual)", callback_data="editlang|NEW"))
    kb = InlineKeyboardMarkup(chunk_buttons(buttons, 2))

    await update.message.reply_text(
        "<b>🛠 /edit Dashboard</b>\n\n"
        "Step 1: Language ကိုရွေးပါ။\n"
        "• NEW ကိုရွေးရင် <code>CODE|Name</code> (ဥပမာ <code>DE|German</code>) ပို့ပါ။",
        parse_mode=ParseMode.HTML,
        reply_markup=kb,
    )
    return EDIT_LANG


async def edit_lang_callback(update: Update, context: ContextTypes.DEFAULT_TYPE) -> int:
    q = update.callback_query
    if not q:
        return ConversationHandler.END
    await q.answer()

    _, lang = (q.data or "").split("|", 1)
    lang = lang.strip().upper()

    if lang == "NEW":
        context.user_data["edit_lang"] = "NEW"
        await q.edit_message_text(
            "Language အသစ်ကို ဒီပုံစံနဲ့ပို့ပါ:\n\n<code>CODE|Name</code>\nဥပမာ: <code>DE|German</code>",
            parse_mode=ParseMode.HTML,
        )
        return EDIT_LANG

    context.user_data["edit_lang"] = lang
    return await _prompt_edit_type(q, context)


async def edit_lang_manual(update: Update, context: ContextTypes.DEFAULT_TYPE) -> int:
    """
    when user selected NEW and now sends CODE|Name
    """
    msg = update.message
    if not msg or not msg.text:
        return EDIT_LANG

    raw = msg.text.strip()
    if "|" not in raw:
        await msg.reply_text("Format မမှန်ပါ။ <code>CODE|Name</code> ပုံစံနဲ့ပို့ပါ။", parse_mode=ParseMode.HTML)
        return EDIT_LANG

    code, name = [x.strip() for x in raw.split("|", 1)]
    if not code:
        await msg.reply_text("CODE မရှိပါ။")
        return EDIT_LANG

    # We don't store languages table to keep bot simple; we store code in content rows.
    context.user_data["edit_lang"] = code.upper()
    await msg.reply_text(f"✅ Language set: <b>{code.upper()}</b> ({name})", parse_mode=ParseMode.HTML)
    # show type menu
    # we need a fake CallbackQuery-like path; just send a new message
    buttons = [
        InlineKeyboardButton("A&V", callback_data="edittype|AandV"),
        InlineKeyboardButton("Voca", callback_data="edittype|Voca"),
        InlineKeyboardButton("Gram", callback_data="edittype|Gram"),
        InlineKeyboardButton("Quiz", callback_data="edittype|Quiz"),
    ]
    kb = InlineKeyboardMarkup(chunk_buttons(buttons, 2))
    await msg.reply_text(
        "<b>Step 2:</b> Content Type ကိုရွေးပါ။",
        parse_mode=ParseMode.HTML,
        reply_markup=kb,
    )
    return EDIT_TYPE


async def _prompt_edit_type(q_or_msg: Any, context: ContextTypes.DEFAULT_TYPE) -> int:
    buttons = [
        InlineKeyboardButton("A&V", callback_data="edittype|AandV"),
        InlineKeyboardButton("Voca", callback_data="edittype|Voca"),
        InlineKeyboardButton("Gram", callback_data="edittype|Gram"),
        InlineKeyboardButton("Quiz", callback_data="edittype|Quiz"),
    ]
    kb = InlineKeyboardMarkup(chunk_buttons(buttons, 2))

    text = "<b>Step 2:</b> Content Type ကိုရွေးပါ။"
    if hasattr(q_or_msg, "edit_message_text"):
        await q_or_msg.edit_message_text(text, parse_mode=ParseMode.HTML, reply_markup=kb)
    else:
        await q_or_msg.reply_text(text, parse_mode=ParseMode.HTML, reply_markup=kb)
    return EDIT_TYPE


async def edit_type_callback(update: Update, context: ContextTypes.DEFAULT_TYPE) -> int:
    q = update.callback_query
    if not q:
        return ConversationHandler.END
    await q.answer()

    _, ctype = (q.data or "").split("|", 1)
    ctype = ctype.strip()

    context.user_data["edit_type"] = ctype

    if ctype == "Quiz":
        buttons = [InlineKeyboardButton(d, callback_data=f"editqdiff|{d}") for d in QUIZ_DIFFS]
        kb = InlineKeyboardMarkup(chunk_buttons(buttons, 3))
        await q.edit_message_text(
            "<b>Step 3:</b> Quiz Difficulty ကိုရွေးပါ။",
            parse_mode=ParseMode.HTML,
            reply_markup=kb,
        )
        return EDIT_QUIZ_DIFF

    # non-quiz: ask level
    await q.edit_message_text(
        "<b>Step 3:</b> Level ကိုစာနဲ့ပို့ပါ (ဥပမာ: <code>1</code> သို့ <code>2</code>)",
        parse_mode=ParseMode.HTML,
    )
    return EDIT_LEVEL


async def edit_level(update: Update, context: ContextTypes.DEFAULT_TYPE) -> int:
    msg = update.message
    if not msg or not msg.text:
        return EDIT_LEVEL

    raw = msg.text.strip()
    if not raw.isdigit():
        await msg.reply_text("Level က နံပါတ်ဖြစ်ရမယ်။ ဥပမာ: <code>1</code>", parse_mode=ParseMode.HTML)
        return EDIT_LEVEL

    context.user_data["edit_level"] = int(raw)

    await msg.reply_text(
        "<b>Step 4:</b> Category (optional) ပို့ပါ။\n"
        "မလိုရင် <code>-</code> လို့ပို့ပါ။\n\n"
        "ဥပမာ: Numbers / Colors / Fruits ...",
        parse_mode=ParseMode.HTML,
    )
    return EDIT_CATEGORY


async def edit_category(update: Update, context: ContextTypes.DEFAULT_TYPE) -> int:
    msg = update.message
    if not msg or not msg.text:
        return EDIT_CATEGORY

    raw = msg.text.strip()
    category = None if raw == "-" else raw
    context.user_data["edit_category"] = category

    await msg.reply_text("<b>Step 5:</b> Title ပို့ပါ။", parse_mode=ParseMode.HTML)
    return EDIT_TITLE


async def edit_title(update: Update, context: ContextTypes.DEFAULT_TYPE) -> int:
    msg = update.message
    if not msg or not msg.text:
        return EDIT_TITLE

    context.user_data["edit_title"] = msg.text.strip()
    await msg.reply_text(
        "<b>Step 6:</b> Body (HTML allowed) ပို့ပါ။\n\n"
        "ဥပမာ:\n"
        "<code>&lt;b&gt;Vowels&lt;/b&gt; ...</code>",
        parse_mode=ParseMode.HTML,
    )
    return EDIT_BODY


async def edit_body(update: Update, context: ContextTypes.DEFAULT_TYPE) -> int:
    cfg: Config = context.application.bot_data["cfg"]
    db: Database = context.application.bot_data["db"]

    msg = update.message
    if not msg or not msg.text or not update.effective_user:
        return EDIT_BODY

    if not is_admin(cfg, update.effective_user.id):
        await msg.reply_text("⛔️ Admin only.")
        return ConversationHandler.END

    lang = str(context.user_data.get("edit_lang", "EN"))
    ctype = str(context.user_data.get("edit_type", "AandV"))
    level = int(context.user_data.get("edit_level", 1))
    category = context.user_data.get("edit_category")
    title = str(context.user_data.get("edit_title", "")).strip()
    body = msg.text.strip()

    await db.add_content(language=lang, ctype=ctype, level=level, category=category, title=title, body=body)
    await db.log(update.effective_user.id, "admin_add_content", json.dumps({"lang": lang, "type": ctype, "level": level}))

    await msg.reply_text(
        "✅ Content ထည့်ပြီးပါပြီ!\n\n"
        "ထပ်ထည့်ချင်ရင် /edit ကိုပြန်ခေါ်ပါ။",
        parse_mode=ParseMode.HTML,
    )
    return ConversationHandler.END


async def edit_quiz_diff_callback(update: Update, context: ContextTypes.DEFAULT_TYPE) -> int:
    q = update.callback_query
    if not q:
        return ConversationHandler.END
    await q.answer()

    _, diff = (q.data or "").split("|", 1)
    diff = diff.strip()
    if diff not in QUIZ_DIFFS:
        return ConversationHandler.END

    context.user_data["edit_quiz_diff"] = diff
    await q.edit_message_text(
        "<b>Step 4:</b> Quiz payload ကို အောက်က format နဲ့ပို့ပါ။ (HTML မလို)\n\n"
        "<code>\n"
        "LEVEL: 1\n"
        "Q: Question text...\n"
        "A: option A\n"
        "B: option B\n"
        "C: option C\n"
        "D: option D\n"
        "CORRECT: A\n"
        "EXPLAIN: optional explanation\n"
        "</code>\n\n"
        "Note: EXPLAIN ကိုမထည့်လည်းရပါတယ်။",
        parse_mode=ParseMode.HTML,
    )
    return EDIT_QUIZ_PAYLOAD


def _parse_quiz_payload(text: str) -> Optional[Dict[str, str]]:
    lines = [ln.strip() for ln in text.splitlines() if ln.strip()]
    data: Dict[str, str] = {}
    for ln in lines:
        if ":" not in ln:
            continue
        k, v = [x.strip() for x in ln.split(":", 1)]
        data[k.upper()] = v
    required = ["LEVEL", "Q", "A", "B", "C", "D", "CORRECT"]
    if any(k not in data for k in required):
        return None
    if data["CORRECT"].upper() not in ["A", "B", "C", "D"]:
        return None
    return data


async def edit_quiz_payload(update: Update, context: ContextTypes.DEFAULT_TYPE) -> int:
    cfg: Config = context.application.bot_data["cfg"]
    db: Database = context.application.bot_data["db"]

    msg = update.message
    if not msg or not msg.text or not update.effective_user:
        return EDIT_QUIZ_PAYLOAD

    if not is_admin(cfg, update.effective_user.id):
        await msg.reply_text("⛔️ Admin only.")
        return ConversationHandler.END

    payload = _parse_quiz_payload(msg.text)
    if not payload:
        await msg.reply_text(
            "Format မမှန်ပါ။ အပေါ်က sample format အတိုင်း ပြန်ပို့ပါ။",
            parse_mode=ParseMode.HTML,
        )
        return EDIT_QUIZ_PAYLOAD

    lang = str(context.user_data.get("edit_lang", "EN"))
    diff = str(context.user_data.get("edit_quiz_diff", "Basic"))
    level = int(payload["LEVEL"])
    question = payload["Q"]
    a, b, c, d = payload["A"], payload["B"], payload["C"], payload["D"]
    correct = payload["CORRECT"]
    explain = payload.get("EXPLAIN", "")

    await db.add_quiz_question(lang, diff, level, question, a, b, c, d, correct, explain)
    await db.log(update.effective_user.id, "admin_add_quiz", json.dumps({"lang": lang, "diff": diff, "level": level}))

    await msg.reply_text("✅ Quiz question ထည့်ပြီးပါပြီ! /edit နဲ့ထပ်ထည့်နိုင်ပါတယ်။", parse_mode=ParseMode.HTML)
    return ConversationHandler.END


async def giveexp(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    cfg: Config = context.application.bot_data["cfg"]
    db: Database = context.application.bot_data["db"]

    if not update.effective_user or not is_admin(cfg, update.effective_user.id):
        await update.message.reply_text("⛔️ Admin only.")
        return

    if not context.args or len(context.args) != 2:
        await update.message.reply_text("Usage: /giveexp <id> <amount>")
        return

    uid_str, amt_str = context.args
    if not uid_str.isdigit() or not (amt_str.lstrip("-").isdigit()):
        await update.message.reply_text("ID နဲ့ amount ကို နံပါတ်ဖြစ်အောင်ပေးပါ။")
        return

    uid = int(uid_str)
    amt = int(amt_str)

    new_exp, new_level, gained_levels = await db.add_exp(uid, amt)
    await db.log(update.effective_user.id, "admin_giveexp", json.dumps({"to": uid, "amount": amt}))

    await update.message.reply_text(
        f"✅ Done. user <code>{uid}</code>\nEXP: <b>{new_exp}</b> | Level: <b>{new_level}</b> | +Levels: <b>{gained_levels}</b>",
        parse_mode=ParseMode.HTML,
    )


async def stats_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    cfg: Config = context.application.bot_data["cfg"]
    db: Database = context.application.bot_data["db"]

    if not update.effective_user or not is_admin(cfg, update.effective_user.id):
        await update.message.reply_text("⛔️ Admin only.")
        return

    s = await db.stats()
    text = (
        "<b>📊 Bot Stats</b>\n\n"
        f"👥 Total Users: <b>{s['total_users']}</b>\n"
        f"🔥 Active (24h): <b>{s['active_24h']}</b>\n"
        f"📈 Active (7d): <b>{s['active_7d']}</b>\n\n"
        f"📚 Content rows: <b>{s['content_count']}</b>\n"
        f"🧩 Quiz questions: <b>{s['quiz_count']}</b>\n"
    )
    await update.message.reply_text(text, parse_mode=ParseMode.HTML)


async def backup_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    cfg: Config = context.application.bot_data["cfg"]
    if not update.effective_user or not is_admin(cfg, update.effective_user.id):
        await update.message.reply_text("⛔️ Admin only.")
        return

    db_path: str = context.application.bot_data["cfg"].db_path
    if not os.path.exists(db_path):
        await update.message.reply_text("DB file မတွေ့ပါ။")
        return

    await update.message.reply_document(document=InputFile(db_path), caption="✅ Backup DB File")


async def restore_entry(update: Update, context: ContextTypes.DEFAULT_TYPE) -> int:
    cfg: Config = context.application.bot_data["cfg"]
    if not update.effective_user or not is_admin(cfg, update.effective_user.id):
        await update.message.reply_text("⛔️ Admin only.")
        return ConversationHandler.END

    await update.message.reply_text(
        "<b>⚠️ Restore Mode</b>\n\n"
        "SQLite DB file (.sqlite3 / .db) ကို document အနေနဲ့တင်ပါ။\n"
        "တင်ပြီးတာနဲ့ bot DB ကို replace လုပ်ပါမယ်။",
        parse_mode=ParseMode.HTML,
    )
    return RESTORE_WAIT_DB


async def restore_receive_db(update: Update, context: ContextTypes.DEFAULT_TYPE) -> int:
    cfg: Config = context.application.bot_data["cfg"]
    if not update.effective_user or not is_admin(cfg, update.effective_user.id):
        return ConversationHandler.END

    doc = update.message.document if update.message else None
    if not doc:
        await update.message.reply_text("DB file ကို document အနေနဲ့ပို့ပါ။")
        return RESTORE_WAIT_DB

    # download to temp then replace
    file = await doc.get_file()
    tmp_path = f"restore_tmp_{int(datetime.now().timestamp())}.sqlite3"
    await file.download_to_drive(custom_path=tmp_path)

    db_path: str = context.application.bot_data["cfg"].db_path
    try:
        # swap files
        if os.path.exists(db_path):
            os.replace(db_path, db_path + ".bak")
        os.replace(tmp_path, db_path)
    except Exception as e:
        logger.exception("Restore failed")
        await update.message.reply_text(f"Restore failed: {e}")
        return ConversationHandler.END

    await update.message.reply_text("✅ Restore completed. Bot ကို restart လုပ်ပေးရင်ပိုကောင်းပါတယ်။")
    return ConversationHandler.END


async def allclear(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    cfg: Config = context.application.bot_data["cfg"]
    db: Database = context.application.bot_data["db"]

    if not update.effective_user or not is_admin(cfg, update.effective_user.id):
        await update.message.reply_text("⛔️ Admin only.")
        return

    await db.clear_all()
    await update.message.reply_text("✅ All data cleared.")


async def delete_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    cfg: Config = context.application.bot_data["cfg"]
    db: Database = context.application.bot_data["db"]

    if not update.effective_user or not is_admin(cfg, update.effective_user.id):
        await update.message.reply_text("⛔️ Admin only.")
        return

    if not context.args or len(context.args) != 1:
        await update.message.reply_text("Usage: /delete <type>\nType: AandV | Voca | Gram | Quiz")
        return

    t = context.args[0].strip()
    if t not in ["AandV", "Voca", "Gram", "Quiz"]:
        await update.message.reply_text("Type မမှန်ပါ။ AandV | Voca | Gram | Quiz ထဲက တစ်ခုကိုပေးပါ။")
        return

    result = await db.delete_type(t)
    await update.message.reply_text(f"✅ Deleted: {result}")


# ----------------------------
# Broadcast
# ----------------------------
async def broadcast_entry(update: Update, context: ContextTypes.DEFAULT_TYPE) -> int:
    cfg: Config = context.application.bot_data["cfg"]
    if not update.effective_user or not is_admin(cfg, update.effective_user.id):
        await update.message.reply_text("⛔️ Admin only.")
        return ConversationHandler.END

    await update.message.reply_text(
        "<b>📣 Broadcast</b>\n\n"
        "User အားလုံးထံပို့ချင်တဲ့ message ကိုပို့ပါ (text သို့ photo + caption)။\n"
        "Cancel လုပ်ချင်ရင် /cancel",
        parse_mode=ParseMode.HTML,
    )
    return BROADCAST_WAIT


async def broadcast_send(update: Update, context: ContextTypes.DEFAULT_TYPE) -> int:
    cfg: Config = context.application.bot_data["cfg"]
    db: Database = context.application.bot_data["db"]
    app = context.application

    if not update.effective_user or not is_admin(cfg, update.effective_user.id):
        return ConversationHandler.END

    user_ids = await db.all_user_ids()
    if not user_ids:
        await update.message.reply_text("No users.")
        return ConversationHandler.END

    sent = 0
    failed = 0

    # Determine content type
    text: Optional[str] = None
    photo_file_id: Optional[str] = None
    caption: Optional[str] = None

    if update.message.photo:
        photo_file_id = update.message.photo[-1].file_id
        caption = update.message.caption or ""
    elif update.message.text:
        text = update.message.text

    await update.message.reply_text(f"Sending broadcast to {len(user_ids)} users...")

    for uid in user_ids:
        try:
            if photo_file_id:
                await app.bot.send_photo(chat_id=uid, photo=photo_file_id, caption=caption)
            else:
                await app.bot.send_message(chat_id=uid, text=text or "")
            sent += 1
        except Exception:
            failed += 1
        await asyncio.sleep(0.05)  # small throttling

    await update.message.reply_text(f"✅ Broadcast done. Sent={sent}, Failed={failed}")
    return ConversationHandler.END


async def cancel(update: Update, context: ContextTypes.DEFAULT_TYPE) -> int:
    await update.message.reply_text("Cancelled.")
    return ConversationHandler.END


# ----------------------------
# Fallback
# ----------------------------
async def unknown(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if update.message:
        await update.message.reply_text("Command မသိပါ။ /help ကိုသုံးပါ။")


# ----------------------------
# Main
# ----------------------------
async def post_init(app: Application) -> None:
    db: Database = app.bot_data["db"]
    await db.init()
    logger.info("DB initialized")


def build_app(cfg: Config) -> Application:
    defaults = Defaults(parse_mode=ParseMode.HTML)
    app = Application.builder().token(cfg.token).defaults(defaults).post_init(post_init).build()

    db = Database(cfg.db_path)
    app.bot_data["cfg"] = cfg
    app.bot_data["db"] = db

    # User commands
    app.add_handler(CommandHandler("start", start))
    app.add_handler(CommandHandler("help", help_cmd))
    app.add_handler(CommandHandler("profile", profile))
    app.add_handler(CommandHandler("AandV", AandV))
    app.add_handler(CommandHandler("voca", voca))
    app.add_handler(CommandHandler("gram", gram))
    app.add_handler(CommandHandler("quiz", quiz))
    app.add_handler(CommandHandler("cquiz", cquiz))
    app.add_handler(CommandHandler("tops", tops))

    # Callbacks
    app.add_handler(CallbackQueryHandler(set_language_callback, pattern=r"^setlang\|"))
    app.add_handler(CallbackQueryHandler(set_diff_callback, pattern=r"^setdiff\|"))
    app.add_handler(CallbackQueryHandler(category_callback, pattern=r"^cat\|"))
    app.add_handler(CallbackQueryHandler(lesson_callback, pattern=r"^lesson\|"))
    app.add_handler(CallbackQueryHandler(answer_callback, pattern=r"^answer\|"))

    # Admin: /edit conversation
    edit_conv = ConversationHandler(
        entry_points=[CommandHandler("edit", edit_entry)],
        states={
            EDIT_LANG: [
                CallbackQueryHandler(edit_lang_callback, pattern=r"^editlang\|"),
                MessageHandler(filters.TEXT & ~filters.COMMAND, edit_lang_manual),
            ],
            EDIT_TYPE: [
                CallbackQueryHandler(edit_type_callback, pattern=r"^edittype\|"),
            ],
            EDIT_LEVEL: [
                MessageHandler(filters.TEXT & ~filters.COMMAND, edit_level),
            ],
            EDIT_CATEGORY: [
                MessageHandler(filters.TEXT & ~filters.COMMAND, edit_category),
            ],
            EDIT_TITLE: [
                MessageHandler(filters.TEXT & ~filters.COMMAND, edit_title),
            ],
            EDIT_BODY: [
                MessageHandler(filters.TEXT & ~filters.COMMAND, edit_body),
            ],
            EDIT_QUIZ_DIFF: [
                CallbackQueryHandler(edit_quiz_diff_callback, pattern=r"^editqdiff\|"),
            ],
            EDIT_QUIZ_PAYLOAD: [
                MessageHandler(filters.TEXT & ~filters.COMMAND, edit_quiz_payload),
            ],
        },
        fallbacks=[CommandHandler("cancel", cancel)],
        allow_reentry=True,
    )
    app.add_handler(edit_conv)

    # Admin: broadcast conversation
    broadcast_conv = ConversationHandler(
        entry_points=[CommandHandler("broadcast", broadcast_entry)],
        states={
            BROADCAST_WAIT: [
                MessageHandler((filters.TEXT | filters.PHOTO) & ~filters.COMMAND, broadcast_send)
            ],
        },
        fallbacks=[CommandHandler("cancel", cancel)],
        allow_reentry=True,
    )
    app.add_handler(broadcast_conv)

    # Admin: restore conversation
    restore_conv = ConversationHandler(
        entry_points=[CommandHandler("restore", restore_entry)],
        states={
            RESTORE_WAIT_DB: [
                MessageHandler(filters.Document.ALL & ~filters.COMMAND, restore_receive_db),
            ],
        },
        fallbacks=[CommandHandler("cancel", cancel)],
        allow_reentry=True,
    )
    app.add_handler(restore_conv)

    # Admin single commands
    app.add_handler(CommandHandler("giveexp", giveexp))
    app.add_handler(CommandHandler("stats", stats_cmd))
    app.add_handler(CommandHandler("backup", backup_cmd))
    app.add_handler(CommandHandler("allclear", allclear))
    app.add_handler(CommandHandler("delete", delete_cmd))

    # Unknown
    app.add_handler(MessageHandler(filters.COMMAND, unknown))

    return app


def main() -> None:
    token = os.getenv("BOT_TOKEN", "").strip()
    if not token:
        raise RuntimeError("BOT_TOKEN env var is required")

    admin_ids = _parse_admin_ids(os.getenv("ADMIN_IDS", ""))
    cfg = Config(token=token, admin_ids=admin_ids)

    app = build_app(cfg)
    logger.info("Bot starting...")
    app.run_polling(allowed_updates=Update.ALL_TYPES)


if __name__ == "__main__":
    main()
