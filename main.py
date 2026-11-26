import logging
import os
import sqlite3
import datetime
import html
import asyncio
import re
from pathlib import Path
from zoneinfo import ZoneInfo

from dateutil import parser
from dotenv import load_dotenv
from telegram import Update, constants
from telegram.error import NetworkError, TimedOut
from telegram.ext import ApplicationBuilder, CommandHandler, ContextTypes, MessageHandler, filters
from apscheduler.jobstores.base import JobLookupError
from apscheduler.schedulers.asyncio import AsyncIOScheduler

# ===== Логирование =====
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)
# httpx/httpcore пишут строку на каждый запрос — оставляем только проблемы
logging.getLogger("httpx").setLevel(logging.WARNING)
logging.getLogger("httpcore").setLevel(logging.WARNING)

# ===== Конфигурация =====
BASE_DIR = Path(__file__).resolve().parent
load_dotenv(BASE_DIR / ".env")

TOKEN = os.getenv("TOKEN", "").strip()
PROXY_URL = os.getenv("PROXY_URL", "").strip()
ADMIN_IDS = [8071127858, 711314367]

DB_NAME = "tasks.db"

# Все дедлайны трактуются как московское время
MOSCOW_TZ = ZoneInfo("Europe/Moscow")
scheduler = AsyncIOScheduler(timezone=MOSCOW_TZ)
app = None


def now_msk():
    """Текущее время по Москве (без tzinfo — в таком же виде хранятся дедлайны)."""
    return datetime.datetime.now(MOSCOW_TZ).replace(tzinfo=None)

# ===== Инициализация БД (добавлена таблица users) =====
def init_db():
    conn = sqlite3.connect(DB_NAME)
    c = conn.cursor()
    # Таблица задач (day_before_sent — legacy-колонка старых баз, не используется)
    c.execute('''CREATE TABLE IF NOT EXISTS tasks
                 (id INTEGER PRIMARY KEY AUTOINCREMENT,
                  task TEXT,
                  due_date TEXT,
                  chat_id INTEGER,
                  admin_id INTEGER,
                  day_before_sent INTEGER DEFAULT 0,
                  deadline_sent INTEGER DEFAULT 0,
                  deadline_message_id INTEGER,
                  created_message_id INTEGER)''')
    # Таблица назначений
    c.execute('''CREATE TABLE IF NOT EXISTS assignments
                 (id INTEGER PRIMARY KEY AUTOINCREMENT,
                  task_id INTEGER,
                  user_id INTEGER,
                  username TEXT,
                  confirmed INTEGER DEFAULT 0,
                  FOREIGN KEY (task_id) REFERENCES tasks(id) ON DELETE CASCADE)''')
    # Новая таблица пользователей
    c.execute('''CREATE TABLE IF NOT EXISTS users
                 (user_id INTEGER PRIMARY KEY,
                  username TEXT,
                  first_name TEXT,
                  last_name TEXT,
                  updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP)''')
    # Миграция старых баз: id сообщений бота для подтверждений ответом
    c.execute("PRAGMA table_info(tasks)")
    task_columns = {row[1] for row in c.fetchall()}
    if "deadline_message_id" not in task_columns:
        c.execute("ALTER TABLE tasks ADD COLUMN deadline_message_id INTEGER")
    if "created_message_id" not in task_columns:
        c.execute("ALTER TABLE tasks ADD COLUMN created_message_id INTEGER")
    conn.commit()
    conn.close()

# ===== Работа с пользователями =====
def save_user(user_id, username=None, first_name=None, last_name=None):
    """Сохраняет или обновляет пользователя в БД"""
    conn = sqlite3.connect(DB_NAME)
    c = conn.cursor()
    c.execute('''INSERT OR REPLACE INTO users (user_id, username, first_name, last_name, updated_at)
                 VALUES (?, ?, ?, ?, CURRENT_TIMESTAMP)''',
              (user_id, username, first_name, last_name))
    conn.commit()
    conn.close()

def get_user_by_username(username):
    """Возвращает (user_id, username, first_name, last_name) или None"""
    conn = sqlite3.connect(DB_NAME)
    c = conn.cursor()
    c.execute("SELECT user_id, username, first_name, last_name FROM users WHERE username = ?", (username,))
    row = c.fetchone()
    conn.close()
    return row

def get_user_by_id(user_id):
    conn = sqlite3.connect(DB_NAME)
    c = conn.cursor()
    c.execute("SELECT user_id, username, first_name, last_name FROM users WHERE user_id = ?", (user_id,))
    row = c.fetchone()
    conn.close()
    return row

# ===== Остальные функции работы с задачами (без изменений) =====
def add_task(task_text, due_date_str, chat_id, admin_id, users):
    conn = sqlite3.connect(DB_NAME)
    c = conn.cursor()
    c.execute(
        "INSERT INTO tasks (task, due_date, chat_id, admin_id, day_before_sent, deadline_sent) "
        "VALUES (?,?,?,?,0,0)",
        (task_text, due_date_str, chat_id, admin_id)
    )
    task_id = c.lastrowid
    for user_id, username in users:
        c.execute(
            "INSERT INTO assignments (task_id, user_id, username) VALUES (?,?,?)",
            (task_id, user_id, username)
        )
    conn.commit()
    conn.close()
    return task_id

def get_task(task_id):
    conn = sqlite3.connect(DB_NAME)
    c = conn.cursor()
    c.execute("SELECT id, task, due_date, chat_id, admin_id, day_before_sent, deadline_sent FROM tasks WHERE id=?", (task_id,))
    row = c.fetchone()
    conn.close()
    return row

def get_assignments(task_id):
    conn = sqlite3.connect(DB_NAME)
    c = conn.cursor()
    c.execute("SELECT user_id, username, confirmed FROM assignments WHERE task_id=?", (task_id,))
    rows = c.fetchall()
    conn.close()
    return rows

def get_all_tasks():
    conn = sqlite3.connect(DB_NAME)
    c = conn.cursor()
    c.execute('''SELECT t.id, t.task, t.due_date, t.chat_id, t.admin_id, t.deadline_sent,
                        GROUP_CONCAT(a.username, ', ') as usernames
                 FROM tasks t
                 LEFT JOIN assignments a ON t.id = a.task_id
                 GROUP BY t.id
                 ORDER BY t.due_date''')
    rows = c.fetchall()
    conn.close()
    return rows

def get_task_by_bot_message(chat_id, message_id):
    """Ищет задачу по сообщению бота, на которое ответил пользователь.

    Это может быть как сообщение «задача добавлена», так и напоминание
    «Сегодня дедлайн».
    """
    conn = sqlite3.connect(DB_NAME)
    c = conn.cursor()
    c.execute(
        "SELECT id FROM tasks WHERE chat_id=? AND (created_message_id=? OR deadline_message_id=?)",
        (chat_id, message_id, message_id)
    )
    row = c.fetchone()
    conn.close()
    return row[0] if row else None

def delete_task(task_id):
    conn = sqlite3.connect(DB_NAME)
    c = conn.cursor()
    c.execute("DELETE FROM tasks WHERE id=?", (task_id,))
    conn.commit()
    conn.close()

def delete_all_tasks():
    """Удаляет все задачи и их назначения (пользователи остаются)."""
    conn = sqlite3.connect(DB_NAME)
    c = conn.cursor()
    c.execute("DELETE FROM assignments")
    c.execute("DELETE FROM tasks")
    conn.commit()
    conn.close()

def mark_deadline_sent(task_id):
    conn = sqlite3.connect(DB_NAME)
    c = conn.cursor()
    c.execute("UPDATE tasks SET deadline_sent=1 WHERE id=?", (task_id,))
    conn.commit()
    conn.close()

def mark_deadline_message(task_id, message_id):
    """Запоминает id сообщения «Сегодня дедлайн» — на него отвечают для подтверждения."""
    conn = sqlite3.connect(DB_NAME)
    c = conn.cursor()
    c.execute("UPDATE tasks SET deadline_message_id=? WHERE id=?", (message_id, task_id))
    conn.commit()
    conn.close()

def mark_created_message(task_id, message_id):
    """Запоминает id сообщения «Задача добавлена» — на него тоже можно ответить «+»."""
    conn = sqlite3.connect(DB_NAME)
    c = conn.cursor()
    c.execute("UPDATE tasks SET created_message_id=? WHERE id=?", (message_id, task_id))
    conn.commit()
    conn.close()

# ===== Отправка напоминаний =====
async def send_deadline_reminder(task_id, retries=3):
    global app
    if app is None:
        logger.error("Application не инициализирован")
        return

    task = get_task(task_id)
    if not task:
        return

    task_id, task_text, due_date_str, chat_id, admin_id, _day_before_sent, deadline_sent = task
    if deadline_sent:
        return

    assignments = get_assignments(task_id)
    if not assignments:
        logger.warning(f"Нет назначений для задачи {task_id}, удаляем задачу?")
        delete_task(task_id)
        return

    mentions = []
    for user_id, username, confirmed in assignments:
        mention = f'<a href="tg://user?id={user_id}">{html.escape(username or "Пользователь")}</a>'
        mentions.append(mention)
    users_text = ", ".join(mentions)

    message_text = (
        f"🚨 Сегодня дедлайн! {users_text}, ваша задача:\n"
        f"{html.escape(task_text)}\n"
        f"Дедлайн: {format_datetime_full(due_date_str)}\n"
        f"Подтвердите выполнение, ответьте «+» на это сообщение."
    )

    for attempt in range(retries):
        try:
            sent_message = await app.bot.send_message(
                chat_id=chat_id,
                text=message_text,
                parse_mode=constants.ParseMode.HTML
            )
            mark_deadline_sent(task_id)
            mark_deadline_message(task_id, sent_message.message_id)
            logger.info(f"Дедлайн-напоминание отправлено для задачи {task_id}")
            return
        except Exception as e:
            logger.warning(f"Попытка {attempt+1} отправки дедлайн-напоминания не удалась: {e}")
            if attempt < retries - 1:
                await asyncio.sleep(2)
            else:
                logger.error(f"Ошибка отправки дедлайн-напоминания после {retries} попыток: {e}")

DEADLINE_REMINDER_HOURS = 4


def task_job_id(task_id):
    return f"deadline_{task_id}"


def cancel_task_job(task_id):
    """Снимает запланированное напоминание, если задача закрыта досрочно."""
    try:
        scheduler.remove_job(task_job_id(task_id))
    except JobLookupError:
        pass


def schedule_reminders(task_id, due_date_str):
    """Ставит напоминание «Сегодня дедлайн» за DEADLINE_REMINDER_HOURS до дедлайна."""
    # due_date_str хранится как московское время — сдвигов не нужно
    due_date = parser.parse(due_date_str)
    if due_date.hour == 0 and due_date.minute == 0 and due_date.second == 0:
        due_date = due_date.replace(hour=23, minute=59, second=59)

    now = now_msk()
    remind_at = due_date - datetime.timedelta(hours=DEADLINE_REMINDER_HOURS)

    if remind_at > now:
        scheduler.add_job(
            send_deadline_reminder,
            'date',
            run_date=remind_at,
            args=[task_id],
            id=task_job_id(task_id),
            replace_existing=True,
        )
        logger.info(
            f"Напоминание для задачи {task_id} запланировано на {remind_at} "
            f"(за {DEADLINE_REMINDER_HOURS} ч до дедлайна {due_date})"
        )
    else:
        scheduler.add_job(
            send_deadline_reminder,
            'date',
            run_date=now + datetime.timedelta(seconds=10),
            args=[task_id],
            id=task_job_id(task_id),
            replace_existing=True,
        )
        logger.info(
            f"Напоминание для задачи {task_id} будет отправлено немедленно "
            f"(до дедлайна осталось меньше {DEADLINE_REMINDER_HOURS} ч)"
        )

# ===== Подтверждение выполнения ответом «+» =====
async def handle_confirmation(update: Update, context: ContextTypes.DEFAULT_TYPE):
    message = update.effective_message
    user = update.effective_user
    if message is None or user is None or message.reply_to_message is None:
        return
    username = user.username or user.first_name
    # Сохраняем пользователя (на всякий случай)
    save_user(user.id, user.username, user.first_name, user.last_name)

    task_id = get_task_by_bot_message(message.chat_id, message.reply_to_message.message_id)
    if task_id is None:
        await message.reply_text(
            "Чтобы подтвердить выполнение, ответьте «+» на сообщение бота с задачей "
            "или на напоминание «🚨 Сегодня дедлайн!»."
        )
        return

    if not get_task(task_id):
        await message.reply_text("Эта задача уже закрыта.")
        return

    assigned = {row[0] for row in get_assignments(task_id)}
    if user.id not in assigned:
        await message.reply_text("Эта задача назначена не вам.")
        return

    delete_task(task_id)
    cancel_task_job(task_id)
    logger.info(f"Задача {task_id} удалена по подтверждению от пользователя {user.id}")

    await message.reply_text(
        f"✅ {html.escape(username)}, задача выполнена и удалена из списка."
    )

# ===== Сохранение пользователя при любом сообщении (кроме команд) =====
async def handle_any_message(update: Update, context: ContextTypes.DEFAULT_TYPE):
    # Сохраняем любого пользователя, который пишет боту (в ЛС или в группе)
    user = update.effective_user
    if user:
        save_user(user.id, user.username, user.first_name, user.last_name)

# ===== Разбор команды /at =====
MONTH_STEMS = (
    "янв", "фев", "мар", "апр", "май", "мая", "июн", "июл", "авг", "сен",
    "окт", "ноя", "дек", "jan", "feb", "mar", "apr", "may", "jun", "jul",
    "aug", "sep", "oct", "nov", "dec",
)
NOISE_WORDS = {"в", "во", "на", "к", "до", "г", "г.", "года"}
MAX_DATE_TOKENS = 4

AT_FORMAT_HINT = (
    "Формат: /at @ник1 @ник2 текст задачи дата [время]\n"
    "Примеры:\n"
    "  /at @alice @bob Подготовить отчёт 15.07.2026\n"
    "  /at @alice @bob Созвон по проекту 15.07.2026 18:30"
)


RU_MONTHS = {
    "янв": 1, "фев": 2, "мар": 3, "апр": 4, "май": 5, "мая": 5, "июн": 6,
    "июл": 7, "авг": 8, "сен": 9, "окт": 10, "ноя": 11, "дек": 12,
}


def normalize_date_words(text):
    """«15 июля 2026» → «15.7.2026», чтобы dateutil понял русский месяц."""
    def repl(match):
        month = RU_MONTHS.get(match.group(2)[:3])
        if not month:
            return match.group(0)
        year = match.group(3) or now_msk().year
        return f"{match.group(1)}.{month}.{year}"

    return re.sub(r"(\d{1,2})\s+([а-яё]+)(?:\s+(\d{4}))?", repl, text.lower())


def looks_like_date(text):
    """Грубая проверка, что строка вообще похожа на дату/время."""
    low = text.lower()
    if re.search(r"\d{1,4}[./:\-]\d{1,2}", low):
        return True
    return any(
        word.startswith(stem)
        for word in re.findall(r"[а-яёa-z]+", low)
        for stem in MONTH_STEMS
    )


def split_task_and_date(text):
    """Делит «текст задачи дата [время]» на задачу и datetime.

    Дата ищется в конце строки: перебираем хвосты из 1..4 слов от самого
    длинного и пробуем разобрать их через dateutil. Всё, что осталось
    слева, считается текстом задачи (пробелы в нём допустимы).
    """
    tokens = text.split()
    for size in range(min(MAX_DATE_TOKENS, len(tokens) - 1), 0, -1):
        tail = tokens[-size:]
        candidate = normalize_date_words(
            " ".join(tok for tok in tail if tok.lower() not in NOISE_WORDS)
        )
        if not candidate or not looks_like_date(candidate):
            continue
        try:
            due_date = parser.parse(candidate, dayfirst=True)
        except (ValueError, OverflowError):
            continue
        # Время не указано — дедлайн в конце дня
        if not re.search(r"\d{1,2}:\d{2}", candidate):
            due_date = due_date.replace(hour=23, minute=59, second=59)
        task_text = " ".join(tokens[:-size]).strip(" ,.-")
        if not task_text:
            continue
        return task_text, due_date
    return None, None


def format_datetime(due):
    """Показывает время, только если оно было указано явно."""
    if (due.hour, due.minute, due.second) == (23, 59, 59):
        return due.strftime("%d.%m.%Y")
    return due.strftime("%d.%m.%Y %H:%M")


def format_due(due_date_str):
    try:
        return format_datetime(parser.parse(due_date_str))
    except (ValueError, OverflowError, TypeError):
        return due_date_str or "—"


def format_datetime_full(value):
    """ДД.ММ.ГГГГ ЧЧ:ММ — формат дедлайна в напоминаниях."""
    try:
        due = parser.parse(value) if isinstance(value, str) else value
    except (ValueError, OverflowError, TypeError):
        return str(value)
    return due.strftime("%d.%m.%Y %H:%M")


async def reply_with_retry(message, text, retries=3, delay=2, **kwargs):
    """Отправляет сообщение, повторяя попытку при сетевых сбоях."""
    last_error = None
    for attempt in range(retries):
        try:
            return await message.reply_text(text, **kwargs)
        except (NetworkError, TimedOut) as e:
            last_error = e
            logger.warning(f"Попытка {attempt + 1} отправки сообщения не удалась: {e}")
            if attempt < retries - 1:
                await asyncio.sleep(delay)
    raise last_error


async def send_long_message(message, blocks, header="", limit=3500):
    """Отправляет текст частями, чтобы не упереться в лимит Telegram в 4096 символов."""
    chunk = header
    for block in blocks:
        piece = block + "\n\n"
        if chunk and len(chunk) + len(piece) > limit:
            await message.reply_text(chunk.rstrip(), parse_mode=constants.ParseMode.HTML)
            chunk = ""
        chunk += piece
    if chunk.strip():
        await message.reply_text(chunk.rstrip(), parse_mode=constants.ParseMode.HTML)


# ===== Команды админа =====
async def start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text(
        "Привет! Я бот для управления задачами.\n\n"
        "/at @ник1 @ник2 текст задачи дата [время] – добавить задачу (только админ).\n"
        "/listtasks – список всех задач (только админ).\n"
        "/clear – удалить все задачи (только админ).\n"
        "/help – справка."
    )

async def help_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text(
        "Как поставить задачу:\n"
        "/at @ник1 @ник2 текст задачи дата [время]\n"
        "Сначала упоминания исполнителей, затем текст задачи (можно с пробелами),\n"
        "а в конце дата и, по желанию, время.\n\n"
        "Примеры:\n"
        "/at @alice @bob Подготовить отчёт 15.07.2026\n"
        "/at @alice @bob Созвон по проекту 15.07.2026 18:30\n"
        "/at @alice @bob Сдать макет 15 июля 2026 10:00\n\n"
        "Команды:\n"
        "/listtasks – показать все задачи (только админ).\n"
        "/clear – удалить все задачи сразу (только админ).\n"
        "/help – эта справка.\n\n"
        "Участники подтверждают выполнение, отвечая «+» на сообщение бота «Сегодня дедлайн!»."
    )

async def at(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user_id = update.effective_user.id
    if user_id not in ADMIN_IDS:
        await update.message.reply_text("У вас нет прав для добавления задач.")
        return

    # Сохраняем самого админа (на всякий случай)
    save_user(user_id, update.effective_user.username, update.effective_user.first_name, update.effective_user.last_name)

    text = update.message.text or ""
    _, _, remainder = text.partition(" ")
    remainder = " ".join(remainder.split())
    if not remainder:
        await update.message.reply_text(
            "Не указаны исполнители, задача и дата.\n\n" + AT_FORMAT_HINT
        )
        return

    # Извлекаем упоминания @username (без повторов)
    mentions = list(dict.fromkeys(re.findall(r'@(\w+)', remainder)))
    if not mentions:
        await update.message.reply_text(
            "Не найдено ни одного упоминания. Укажите исполнителей через @ник.\n\n"
            + AT_FORMAT_HINT
        )
        return

    # Убираем упоминания, остаётся «текст задачи дата [время]»
    rest = " ".join(re.sub(r'@\w+', ' ', remainder).split())

    task_text, due_date = split_task_and_date(rest)
    if not task_text or due_date is None:
        await update.message.reply_text(
            "Не удалось разобрать команду: проверьте, что есть текст задачи и дата в конце.\n\n"
            + AT_FORMAT_HINT
        )
        return

    logger.info(f"Разобрана задача '{task_text}' с дедлайном {due_date}")

    # Получаем user_id для каждого username
    users = []
    for username in mentions:
        # Сначала ищем в нашей БД
        user_row = get_user_by_username(username)
        if user_row:
            user_id_found, username_found, first_name, last_name = user_row
            users.append((user_id_found, username_found))
            logger.info(f"Пользователь @{username} найден в БД (ID {user_id_found})")
            continue

        # Если в БД нет, пробуем через API
        try:
            chat = await context.bot.get_chat(f"@{username}")
            user_id_from_chat = chat.id
            # Сохраняем найденного пользователя в БД
            save_user(user_id_from_chat, username, chat.first_name, chat.last_name)
            users.append((user_id_from_chat, username))
            logger.info(f"Пользователь @{username} найден через API (ID {user_id_from_chat})")
        except Exception as e:
            logger.warning(f"Не удалось найти пользователя @{username} ни в БД, ни через API: {e}")
            await update.message.reply_text(
                f"Пользователь @{username} не найден. Убедитесь, что он написал боту в личные сообщения "
                f"или что username правильный."
            )
            return

    if not users:
        await update.message.reply_text("Не удалось найти ни одного указанного пользователя.")
        return

    due_date_str = due_date.isoformat()
    chat_id = update.message.chat_id
    admin_id = user_id

    task_id = add_task(task_text, due_date_str, chat_id, admin_id, users)
    schedule_reminders(task_id, due_date_str)

    user_names = ", ".join(f"@{u[1].lstrip('@')}" for u in users)
    sent_message = await reply_with_retry(
        update.message,
        f"✅ Задача #{task_id} добавлена для {user_names}\n"
        f"📝 {task_text}\n"
        f"⏰ Дедлайн: {format_datetime(due_date)}"
    )
    mark_created_message(task_id, sent_message.message_id)
    logger.info(f"Задача {task_id} добавлена, назначена {len(users)} пользователям, дедлайн {due_date_str}")

async def listtasks(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user_id = update.effective_user.id
    if user_id not in ADMIN_IDS:
        await update.message.reply_text("У вас нет прав для просмотра списка задач.")
        return

    tasks = get_all_tasks()
    if not tasks:
        await update.message.reply_text("📭 Задач пока нет.")
        return

    blocks = []
    for task in tasks:
        task_id, task_text, due_date_str, chat_id, admin_id, deadline_sent, usernames = task
        status = "⌛ ждёт подтверждения" if deadline_sent else "📅 ожидает"
        user_list = ", ".join(
            f"@{name.strip().lstrip('@')}"
            for name in (usernames or "").split(",")
            if name.strip()
        )
        blocks.append(
            f"<b>#{task_id}</b> · {status}\n"
            f"📝 {html.escape(task_text or '—')}\n"
            f"👥 {html.escape(user_list) if user_list else '—'}\n"
            f"⏰ до {html.escape(format_due(due_date_str))}"
        )

    header = f"📋 <b>Все задачи: {len(tasks)}</b>\n\n"
    await send_long_message(update.message, blocks, header)

async def clear(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user_id = update.effective_user.id
    if user_id not in ADMIN_IDS:
        await update.message.reply_text("У вас нет прав для очистки списка задач.")
        return

    count = len(get_all_tasks())
    scheduler.remove_all_jobs()

    if count == 0:
        await update.message.reply_text("📭 Список задач уже пуст.")
        return

    delete_all_tasks()
    logger.info(f"Список задач очищен администратором {user_id}, удалено задач: {count}")

    await update.message.reply_text(f"🧹 Список задач очищен. Удалено задач: {count}.")

# ===== Восстановление при старте =====
async def post_init(application):
    global app
    app = application
    scheduler.start()

    for task in get_all_tasks():
        task_id = task[0]
        due_date_str = task[2]
        deadline_sent = task[5]
        if not deadline_sent:
            schedule_reminders(task_id, due_date_str)

    logger.info("Планировщик запущен, задачи восстановлены")

# ===== Обработка ошибок =====
async def handle_error(update: object, context: ContextTypes.DEFAULT_TYPE):
    """Логирует сбой обработчика, чтобы один апдейт не ломал остальные."""
    logger.error("Ошибка при обработке обновления", exc_info=context.error)

# ===== Запуск =====
def build_application():
    builder = (
        ApplicationBuilder()
        .token(TOKEN)
        .post_init(post_init)
        # Апдейты обрабатываются параллельно: зависшая отправка не блокирует остальные
        .concurrent_updates(True)
        # Таймауты по умолчанию (5 с) слишком малы для Telegram, 60 с — слишком велики:
        # при сбое сети запрос висит минуту и тормозит всю очередь
        .connect_timeout(10)
        .read_timeout(20)
        .write_timeout(20)
        .pool_timeout(5)
        .get_updates_connect_timeout(10)
        .get_updates_read_timeout(20)
        .get_updates_write_timeout(20)
        .get_updates_pool_timeout(5)
    )
    if PROXY_URL:
        builder = builder.proxy(PROXY_URL).get_updates_proxy(PROXY_URL)
    return builder.build()


def main():
    if not TOKEN:
        raise RuntimeError(
            "TOKEN не задан. Создайте файл .env рядом с main.py и добавьте строку:\n"
            "TOKEN=123456789:AA... (токен бота от @BotFather)"
        )

    init_db()
    application = build_application()

    application.add_error_handler(handle_error)
    application.add_handler(CommandHandler("start", start))
    application.add_handler(CommandHandler("help", help_command))
    application.add_handler(CommandHandler("at", at))
    application.add_handler(CommandHandler("listtasks", listtasks))
    application.add_handler(CommandHandler("clear", clear))
    application.add_handler(MessageHandler(filters.REPLY & filters.Regex(r"^\s*\+{1,2}\s*$"), handle_confirmation))
    # Ловим все остальные сообщения (не команды) для сохранения пользователей
    application.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, handle_any_message))

    logger.info("Бот запущен и ожидает сообщения...")
    application.run_polling()

if __name__ == "__main__":
    try:
        main()
    except Exception as e:
        logger.error(f"Критическая ошибка: {e}", exc_info=True)
