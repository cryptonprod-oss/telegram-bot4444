import os
import sys
import logging
import asyncio
import signal
import json
import threading
import httpx
import gc
import sqlite3
from collections import OrderedDict
from datetime import datetime, timedelta

# Проверка версии Python
if sys.version_info < (3, 7):
    print("❌ Требуется Python 3.7 или выше")
    sys.exit(1)

# Попытка импорта библиотеки
try:
    from telegram import Update, InlineKeyboardButton, InlineKeyboardMarkup, ReplyKeyboardMarkup, KeyboardButton
    from telegram.ext import Application, CommandHandler, MessageHandler, filters, ContextTypes, CallbackQueryHandler
    from telegram.error import BadRequest, Forbidden, TimedOut
    from telegram.request import HTTPXRequest
    import telegram

    print(f"✅ python-telegram-bot версия: {telegram.__version__}")
except ImportError as e:
    print("❌ Не установлена библиотека python-telegram-bot")
    print("Установите её командой: pip install python-telegram-bot")
    sys.exit(1)

import tempfile
import subprocess
from typing import Dict, List, Set, Tuple
import time
import html


# ============================
# ОПТИМИЗИРОВАННЫЕ СТРУКТУРЫ ДАННЫХ
# ============================
class LimitedDict:
    """Словарь с ограниченным размером для контроля памяти"""

    def __init__(self, max_size=500, name="LimitedDict"):
        self.max_size = max_size
        self.name = name
        self._dict = OrderedDict()

    def __setitem__(self, key, value):
        self._dict[key] = value
        # Удаляем самый старый элемент при превышении лимита
        if len(self._dict) > self.max_size:
            old_key, _ = self._dict.popitem(last=False)

    def __getitem__(self, key):
        if key in self._dict:
            # Перемещаем в конец как недавно использованный
            value = self._dict.pop(key)
            self._dict[key] = value
            return value
        raise KeyError(key)

    def get(self, key, default=None):
        try:
            return self.__getitem__(key)
        except KeyError:
            return default

    def __contains__(self, key):
        return key in self._dict

    def __len__(self):
        return len(self._dict)

    def pop(self, key, default=None):
        return self._dict.pop(key, default)

    def keys(self):
        return list(self._dict.keys())

    def values(self):
        return list(self._dict.values())

    def items(self):
        return list(self._dict.items())

    def clear(self):
        self._dict.clear()


class TimedDict(LimitedDict):
    """Словарь с временем жизни элементов"""

    def __init__(self, max_size=500, max_age_seconds=3600, name="TimedDict"):
        super().__init__(max_size, name)
        self.max_age = max_age_seconds
        self._timestamps = {}

    def __setitem__(self, key, value):
        super().__setitem__(key, value)
        self._timestamps[key] = time.time()

    def __getitem__(self, key):
        value = super().__getitem__(key)
        # Обновляем время доступа
        self._timestamps[key] = time.time()
        return value

    def cleanup_old(self):
        """Удалить старые записи"""
        current_time = time.time()
        old_keys = []
        for key, timestamp in list(self._timestamps.items()):
            if current_time - timestamp > self.max_age:
                old_keys.append(key)

        for key in old_keys:
            if key in self._dict:
                del self._dict[key]
            if key in self._timestamps:
                del self._timestamps[key]

        if old_keys:
            logger.debug(f"{self.name}: удалено {len(old_keys)} старых записей")


# ============================
# БАЗА ДАННЫХ SQLite ДЛЯ ПОЛЬЗОВАТЕЛЕЙ
# ============================
class UserDatabase:
    """База данных пользователей на SQLite"""

    def __init__(self, db_path='bot_users.db'):
        self.db_path = db_path
        self.conn = sqlite3.connect(db_path, check_same_thread=False)
        self.conn.execute("PRAGMA journal_mode=WAL")  # Для лучшей производительности
        self.create_tables()

    def create_tables(self):
        """Создать таблицы если их нет"""
        # Основная таблица пользователей
        self.conn.execute('''
            CREATE TABLE IF NOT EXISTS users (
                user_id INTEGER PRIMARY KEY,
                username TEXT,
                first_name TEXT,
                last_name TEXT,
                chat_id INTEGER,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                last_seen TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                video_count INTEGER DEFAULT 0,
                is_verified INTEGER DEFAULT 0
            )
        ''')

        self.conn.commit()

    def add_user(self, user_id, username, first_name, last_name, chat_id):
        """Добавить или обновить пользователя"""
        self.conn.execute('''
            INSERT OR REPLACE INTO users 
            (user_id, username, first_name, last_name, chat_id, last_seen)
            VALUES (?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
        ''', (user_id, username, first_name, last_name, chat_id))
        self.conn.commit()

    def increment_video_count(self, user_id):
        """Увеличить счетчик видео"""
        self.conn.execute(
            'UPDATE users SET video_count = video_count + 1 WHERE user_id = ?',
            (user_id,)
        )
        self.conn.commit()

    def set_user_verified(self, user_id, is_verified=True):
        """Установить статус верификации пользователя"""
        self.conn.execute(
            'UPDATE users SET is_verified = ? WHERE user_id = ?',
            (1 if is_verified else 0, user_id)
        )
        self.conn.commit()

    def get_user(self, user_id):
        """Получить данные пользователя"""
        cursor = self.conn.execute(
            'SELECT * FROM users WHERE user_id = ?',
            (user_id,)
        )
        row = cursor.fetchone()
        if row:
            return {
                'user_id': row[0],
                'username': row[1],
                'first_name': row[2],
                'last_name': row[3],
                'chat_id': row[4],
                'created_at': row[5],
                'last_seen': row[6],
                'video_count': row[7],
                'is_verified': bool(row[8])
            }
        return None

    def get_all_users_count(self):
        """Получить общее количество пользователей"""
        cursor = self.conn.execute('SELECT COUNT(*) FROM users')
        return cursor.fetchone()[0]

    def get_recent_users(self, limit=100):
        """Получить последних пользователей"""
        cursor = self.conn.execute(
            'SELECT user_id, username, first_name, last_name, created_at, video_count '
            'FROM users ORDER BY last_seen DESC LIMIT ?',
            (limit,)
        )
        return cursor.fetchall()

    def close(self):
        """Закрыть соединение"""
        self.conn.close()


# ============================
# НАСТРОЙКА ЛОГГИРОВАНИЯ
# ============================
logging.basicConfig(
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    level=logging.INFO,
    handlers=[
        logging.FileHandler('bot.log', encoding='utf-8'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)

# ============================
# КОНФИГУРАЦИЯ
# ============================
BOT_TOKEN = os.getenv("BOT_TOKEN", "8399207273:AAE4Q7R11tfs8IcQOHjbFAgxOR-zIxc8QdE")
MAX_VIDEOS = 10
MAX_VIDEO_SIZE = 50 * 1024 * 1024  # 50 MB
FFMPEG_PATH = None

# Настройки админа
ADMIN_IDS = [8136029410]
ADMIN_NOTIFICATIONS = True

# Файлы для хранения данных
CHANNELS_FILE = "subscription_channels.json"

# Инициализация базы данных
user_db = UserDatabase()

# Оптимизированные хранилища данных в памяти
REQUIRED_CHANNELS = []  # Будет загружено позже

# Используем оптимизированные структуры данных
broadcast_data = TimedDict(max_size=50, max_age_seconds=3600, name="broadcast_data")
verified_users = LimitedDict(max_size=1000, name="verified_users")  # Только ID
pending_videos = TimedDict(max_size=100, max_age_seconds=7200, name="pending_videos")
channel_adding_data = TimedDict(max_size=20, max_age_seconds=1800, name="channel_adding_data")

# Для быстрого доступа к статусам подписки
subscription_cache = TimedDict(max_size=500, max_age_seconds=300, name="subscription_cache")

# Событие для корректного завершения
shutdown_event = threading.Event()


# ============================
# УТИЛИТЫ ДЛЯ РАБОТЫ С ПАМЯТЬЮ
# ============================
def log_memory_usage():
    """Логировать использование памяти (упрощенная версия)"""
    try:
        # Оцениваем использование памяти по размеру наших структур
        estimated_memory = (
                                   len(verified_users) * 50 +  # 50 байт на пользователя
                                   len(pending_videos) * 1000 +  # 1 КБ на видео
                                   len(subscription_cache) * 200 +  # 200 байт на подписку
                                   len(broadcast_data) * 500 +  # 500 байт на рассылку
                                   len(channel_adding_data) * 300  # 300 байт на данные канала
                           ) / 1024 / 1024  # В МБ

        logger.info(
            f"📊 Оценка памяти: {estimated_memory:.1f} MB | "
            f"Verified: {len(verified_users)} | "
            f"Pending: {len(pending_videos)}"
        )
    except Exception as e:
        logger.debug(f"Не удалось оценить использование памяти: {e}")


def force_garbage_collection():
    """Принудительный сбор мусора"""
    collected = gc.collect()
    logger.debug(f"Сбор мусора: освобождено {collected} объектов")


async def periodic_memory_cleanup(context: ContextTypes.DEFAULT_TYPE):
    """Периодическая очистка памяти"""
    # Очистка старых данных в кэшах
    if isinstance(pending_videos, TimedDict):
        pending_videos.cleanup_old()
    if isinstance(broadcast_data, TimedDict):
        broadcast_data.cleanup_old()
    if isinstance(channel_adding_data, TimedDict):
        channel_adding_data.cleanup_old()
    if isinstance(subscription_cache, TimedDict):
        subscription_cache.cleanup_old()

    # Принудительный сбор мусора
    force_garbage_collection()

    # Логирование использования памяти
    log_memory_usage()


# ============================
# ЗАГРУЗКА И СОХРАНЕНИЕ КАНАЛОВ
# ============================
def load_channels():
    """Загрузить каналы подписки из файла"""
    try:
        if os.path.exists(CHANNELS_FILE):
            with open(CHANNELS_FILE, 'r', encoding='utf-8') as f:
                channels = json.load(f)
                logger.info(f"Загружено {len(channels)} каналов из файла")
                return channels
    except Exception as e:
        logger.error(f"Ошибка загрузки каналов: {e}")
    return []


def save_channels(channels):
    """Сохранить каналы подписки в файл"""
    try:
        with open(CHANNELS_FILE, 'w', encoding='utf-8') as f:
            json.dump(channels, f, ensure_ascii=False, indent=2)
        logger.info(f"Сохранено {len(channels)} каналов в файл")
        return True
    except Exception as e:
        logger.error(f"Ошибка сохранения каналов: {e}")
        return False


# Загружаем каналы
REQUIRED_CHANNELS = load_channels()


# ============================
# КАСТОМНЫЕ ФИЛЬТРЫ
# ============================
class AdminFilter(filters.BaseFilter):
    def filter(self, message):
        return message.from_user.id in ADMIN_IDS


class BroadcastFilter(filters.BaseFilter):
    def filter(self, message):
        user_id = message.from_user.id
        if user_id not in ADMIN_IDS:
            return False
        if user_id not in broadcast_data:
            return False
        stage = broadcast_data[user_id].get('stage')
        return stage == 'waiting_message'


class VerifiedUserFilter(filters.BaseFilter):
    def filter(self, message):
        user_id = message.from_user.id
        if user_id in ADMIN_IDS:
            return True
        return user_id in verified_users


# Инициализация фильтров
admin_filter = AdminFilter()
broadcast_filter = BroadcastFilter()
verified_user_filter = VerifiedUserFilter()


# ============================
# УТИЛИТЫ ДЛЯ РАБОТЫ С СООБЩЕНИЯМИ
# ============================
async def safe_edit_message(text, message, reply_markup=None):
    """Безопасное редактирование сообщения"""
    try:
        await message.edit_text(text, reply_markup=reply_markup, parse_mode='HTML')
        return True
    except BadRequest as e:
        if "Message is not modified" in str(e):
            return True
        elif "Message to edit not found" in str(e):
            logger.warning("Сообщение для редактирования не найдено")
            raise e
        else:
            logger.error(f"Ошибка редактирования сообщения: {e}")
            raise e
    except Exception as e:
        logger.error(f"Неизвестная ошибка при редактировании: {e}")
        raise e


async def delete_previous_messages(chat_id: int, context: ContextTypes.DEFAULT_TYPE, session_key: str = "default"):
    """Удаление предыдущих сообщений бота (упрощенная версия)"""
    # Просто пытаемся удалить последние 5 сообщений бота
    try:
        # Получаем историю чата
        messages = await context.bot.get_chat_history(chat_id, limit=5)

        for msg in messages:
            # Удаляем только сообщения от бота
            if msg.from_user and msg.from_user.id == context.bot.id:
                try:
                    await context.bot.delete_message(chat_id=chat_id, message_id=msg.message_id)
                    await asyncio.sleep(0.05)  # Небольшая задержка
                except (BadRequest, Forbidden) as e:
                    if "Message to delete not found" not in str(e):
                        logger.debug(f"Не удалось удалить сообщение: {e}")
                except Exception as e:
                    logger.debug(f"Неизвестная ошибка при удалении: {e}")
    except Exception as e:
        logger.debug(f"Ошибка при получении истории чата: {e}")


async def send_and_track_message(chat_id: int, context: ContextTypes.DEFAULT_TYPE, text: str,
                                 reply_markup=None, session_key: str = "default", **kwargs):
    """Отправить сообщение (упрощено для TimeWeb)"""
    try:
        if 'parse_mode' not in kwargs:
            kwargs['parse_mode'] = 'HTML'

        message = await context.bot.send_message(
            chat_id, text, reply_markup=reply_markup, **kwargs
        )
        return message
    except Exception as e:
        logger.error(f"Ошибка отправки сообщения: {e}")
        return None


# ============================
# ФУНКЦИИ ДЛЯ ПРОВЕРКИ ПОДПИСКИ
# ============================
async def check_user_subscription(user_id: int, context: ContextTypes.DEFAULT_TYPE) -> Dict[str, bool]:
    """Проверить подписку пользователя на все требуемые каналы"""
    # Проверяем кэш
    cache_key = f"subs_{user_id}"
    if cache_key in subscription_cache:
        return subscription_cache[cache_key]

    subscription_status = {}

    for channel in REQUIRED_CHANNELS:
        channel_id = channel['id']
        try:
            member = await context.bot.get_chat_member(chat_id=channel_id, user_id=user_id)
            is_subscribed = member.status in ['member', 'administrator', 'creator']
            subscription_status[channel['id']] = is_subscribed
        except Forbidden:
            logger.error(f"Бот не имеет доступа к каналу {channel['name']}")
            subscription_status[channel['id']] = False
        except Exception as e:
            logger.error(f"Ошибка проверки подписки: {e}")
            subscription_status[channel['id']] = False

    # Сохраняем в кэш на 5 минут
    subscription_cache[cache_key] = subscription_status
    return subscription_status


async def is_user_subscribed(user_id: int, context: ContextTypes.DEFAULT_TYPE) -> bool:
    """Проверить, подписан ли пользователь на все требуемые каналы"""
    if not REQUIRED_CHANNELS:
        return True

    subscription_status = await check_user_subscription(user_id, context)
    return all(subscription_status.values())


def get_subscription_keyboard():
    """Создать клавиатуру с кнопками для подписки на каналы"""
    buttons = []

    for channel in REQUIRED_CHANNELS:
        if channel['id'].startswith('@'):
            url = f"https://t.me/{channel['id'][1:]}"
        elif channel['id'].startswith('-100'):
            buttons.append([
                InlineKeyboardButton(
                    f"📢 {channel['name']} (приватный)",
                    callback_data=f"private_channel_info_{channel['id']}"
                )
            ])
            continue
        else:
            url = f"https://t.me/{channel['id']}"

        buttons.append([
            InlineKeyboardButton(
                f"📢 {channel['name']}",
                url=url
            )
        ])

    buttons.append([InlineKeyboardButton("✅ Я подписался", callback_data="check_subscription")])
    return InlineKeyboardMarkup(buttons)


def get_subscription_status_text(user_id: int) -> str:
    """Получить текст с текущим статусом подписки пользователя"""
    cache_key = f"subs_{user_id}"
    if cache_key not in subscription_cache:
        return ""

    status = subscription_cache[cache_key]
    text = "<b>📊 Статус подписки:</b>\n\n"

    for channel in REQUIRED_CHANNELS:
        channel_id = channel['id']
        name = channel['name']
        is_subscribed = status.get(channel_id, False)
        emoji = "✅" if is_subscribed else "❌"
        text += f"{emoji} {name}: {'Подписан' if is_subscribed else 'Не подписан'}\n"

    all_subscribed = all(status.values())
    if all_subscribed:
        text += "\n<b>🎉 Отлично! Вы подписаны на все каналы!</b>"
    else:
        text += "\n<b>⚠️ Подпишитесь на все каналы выше, затем нажмите кнопку 'Я подписался'</b>"

    return text


# ============================
# КЛАВИАТУРЫ
# ============================
def get_main_keyboard():
    return ReplyKeyboardMarkup(
        [
            [KeyboardButton("🎬 Создать видеосообщение")],
            [KeyboardButton("📋 Помощь"), KeyboardButton("ℹ️ О боте")]
        ],
        resize_keyboard=True,
        is_persistent=True
    )


# ============================
# ОСНОВНЫЕ КОМАНДЫ БОТА
# ============================
async def start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.message.from_user
    user_id = user.id
    chat_id = update.message.chat_id

    # Сохраняем пользователя в БД
    user_db.add_user(user_id, user.username, user.first_name, user.last_name, chat_id)

    # Добавляем в верифицированные если подписан
    if user_id not in ADMIN_IDS and REQUIRED_CHANNELS:
        is_subscribed = await is_user_subscribed(user_id, context)
        if is_subscribed:
            verified_users[user_id] = True
            user_db.set_user_verified(user_id, True)

    # Уведомляем админа о новом пользователе
    await notify_admin_new_user(user, context)

    # Показываем приветственное сообщение
    await show_welcome_message(chat_id, context, user_id)

    # Удаляем команду /start
    try:
        await update.message.delete()
    except BadRequest:
        pass


async def show_welcome_message(chat_id: int, context: ContextTypes.DEFAULT_TYPE, user_id: int = None):
    """Показать приветственное сообщение"""
    if user_id and user_id not in ADMIN_IDS:
        subscription_status = await check_user_subscription(user_id, context)

        if not all(subscription_status.values()):
            await show_subscription_screen(chat_id, context, user_id)
            return

    welcome_text = (
        "<b>🎬 Бот для видеосообщений</b>\n\n"
        f"Отправьте мне до {MAX_VIDEOS} видео, и я сразу создам видеосообщения!\n\n"
        "<b>⚡ Особенности:</b>\n"
        "• Автоматическая обработка\n"
        "• Сохранение звука\n"
        "• Высокое качество\n"
        "• Поддержка до 10 видео\n\n"
        "<b>📹 Просто отправляйте видео или нажмите кнопку ниже!</b>"
    )

    await send_and_track_message(chat_id, context, welcome_text,
                                 reply_markup=get_main_keyboard(), session_key="menu")


async def show_subscription_screen(chat_id: int, context: ContextTypes.DEFAULT_TYPE, user_id: int,
                                   pending_video_info: Dict = None):
    """Показать экран с требованием подписки"""
    if not REQUIRED_CHANNELS:
        verified_users[user_id] = True
        user_db.set_user_verified(user_id, True)

        if pending_video_info and user_id in pending_videos:
            await process_pending_video(user_id, chat_id, context, pending_video_info)
            return

        await send_and_track_message(
            chat_id,
            context,
            "<b>📹 Отправьте мне видео для преобразования</b>\n\n"
            "Просто загрузите видео файл, и я автоматически создам из него видеосообщение!\n\n"
            f"<b>⚡ Поддерживается до {MAX_VIDEOS} видео за раз</b>\n"
            f"<b>📏 Максимальный размер: {MAX_VIDEO_SIZE // (1024 * 1024)}MB</b>",
            reply_markup=get_main_keyboard(),
            session_key="menu"
        )
        return

    subscription_text = (
        "<b>📢 Для использования бота необходимо подписаться на наши каналы:</b>\n\n"
    )

    for channel in REQUIRED_CHANNELS:
        subscription_text += f"• {channel['name']} - {channel['id']}\n"

    subscription_text += "\nПосле подписки нажмите кнопку ниже для проверки:\n"

    # Сохраняем информацию о видео
    if pending_video_info:
        pending_videos[user_id] = pending_video_info
        subscription_text += "\n<b>⚠️ Ваше видео сохранено! После подписки оно будет обработано автоматически.</b>"

    # Добавляем текущий статус подписки
    subscription_status = await check_user_subscription(user_id, context)
    subscription_cache[f"subs_{user_id}"] = subscription_status
    status_text = get_subscription_status_text(user_id)
    subscription_text += f"\n{status_text}"

    await send_and_track_message(
        chat_id,
        context,
        subscription_text,
        reply_markup=get_subscription_keyboard(),
        session_key="subscription"
    )


async def notify_admin_new_user(user, context: ContextTypes.DEFAULT_TYPE):
    """Уведомить админа о новом пользователе"""
    if not ADMIN_NOTIFICATIONS:
        return

    total_users = user_db.get_all_users_count()

    for admin_id in ADMIN_IDS:
        try:
            message_text = (
                "<b>🆕 Новый пользователь!</b>\n\n"
                f"<b>👤 Имя:</b> {user.first_name or 'Не указано'}\n"
                f"<b>👤 Фамилия:</b> {user.last_name or 'Не указано'}\n"
                f"<b>🔹 Username:</b> @{user.username or 'Не указан'}\n"
                f"<b>🆔 ID:</b> <code>{user.id}</code>\n"
                f"<b>📅 Время:</b> {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n"
                f"<b>👥 Всего пользователей:</b> {total_users}"
            )

            await context.bot.send_message(
                chat_id=admin_id,
                text=message_text,
                parse_mode='HTML'
            )
        except Exception as e:
            logger.error(f"Ошибка отправки уведомления админу: {e}")


# ============================
# ОБРАБОТКА ВИДЕО
# ============================
def get_video_dimensions(input_path):
    """Получить размеры видео"""
    try:
        cmd = [
            'ffprobe' if not FFMPEG_PATH else FFMPEG_PATH.replace('ffmpeg', 'ffprobe'),
            '-v', 'error',
            '-select_streams', 'v:0',
            '-show_entries', 'stream=width,height',
            '-of', 'csv=s=x:p=0',
            input_path
        ]

        result = subprocess.run(cmd, capture_output=True, text=True)
        if result.returncode == 0 and 'x' in result.stdout:
            dimensions = result.stdout.strip().split('x')
            width = int(dimensions[0])
            height = int(dimensions[1])
            return width, height
    except Exception as e:
        logger.error(f"Ошибка получения размеров видео: {e}")

    return 1920, 1080


def ensure_video_note_compatibility(input_path, output_path):
    """Проверить и исправить видео для совместимости с видеосообщениями"""
    try:
        width, height = get_video_dimensions(input_path)
        crop_size = min(width, height)
        x_offset = (width - crop_size) // 2
        y_offset = (height - crop_size) // 2

        cmd = [
            FFMPEG_PATH if FFMPEG_PATH else 'ffmpeg',
            '-i', input_path,
            '-vf',
            f'crop={crop_size}:{crop_size}:{x_offset}:{y_offset},scale=640:640:force_original_aspect_ratio=increase,crop=640:640',
            '-c:v', 'libx264',
            '-profile:v', 'baseline',
            '-level:v', '3.0',
            '-preset', 'fast',
            '-crf', '23',
            '-r', '30',
            '-pix_fmt', 'yuv420p',
            '-movflags', '+faststart',
            '-c:a', 'aac',
            '-b:a', '128k',
            '-ar', '44100',
            '-ac', '2',
            '-f', 'mp4',
            '-y',
            output_path
        ]

        result = subprocess.run(cmd, capture_output=True, text=True, encoding='utf-8', errors='ignore')

        if result.returncode != 0:
            logger.error(f"Ошибка FFmpeg: {result.stderr}")
            return False

        return True
    except Exception as e:
        logger.error(f"Ошибка при конвертации видео: {e}")
        return False


async def process_pending_video(user_id: int, chat_id: int, context: ContextTypes.DEFAULT_TYPE,
                                video_info: Dict):
    """Обработать видео, которое было отправлено до подписки"""
    if user_id not in pending_videos:
        return

    processing_msg = await send_and_track_message(
        chat_id,
        context,
        "<b>🎬 Обрабатываю ваше видео...</b>\n\n"
        "Пожалуйста, подождите, это может занять несколько секунд.",
        session_key="processing"
    )

    try:
        # Создаем временный объект видео
        class TempVideo:
            def __init__(self, info):
                self.file_id = info['file_id']
                self.file_size = info['file_size']
                self.duration = info['duration']
                self.get_file = lambda: context.bot.get_file(info['file_id'])

        temp_video = TempVideo(video_info)

        # Скачиваем видео
        video_file = await temp_video.get_file()
        with tempfile.NamedTemporaryFile(suffix='.mp4', delete=False) as tmp_file:
            await video_file.download_to_drive(tmp_file.name)
            input_file = tmp_file.name

        # Создаем временные файлы
        temp_output = input_file.replace('.mp4', '_temp.mp4')
        final_output = input_file.replace('.mp4', '_final.mp4')

        # Конвертируем
        if not ensure_video_note_compatibility(input_file, temp_output):
            cmd_alt = [
                FFMPEG_PATH if FFMPEG_PATH else 'ffmpeg',
                '-i', input_file,
                '-vf', 'scale=640:640:force_original_aspect_ratio=decrease,pad=640:640:(ow-iw)/2:(oh-ih)/2:color=black',
                '-c:v', 'libx264',
                '-preset', 'fast',
                '-crf', '23',
                '-c:a', 'aac',
                '-f', 'mp4',
                '-y',
                final_output
            ]
            subprocess.run(cmd_alt, check=True, capture_output=True)
        else:
            final_output = temp_output

        # Пробуем отправить как видеосообщение
        success = False
        try:
            with open(final_output, 'rb') as f:
                await context.bot.send_video_note(
                    chat_id=chat_id,
                    video_note=f,
                    length=640,
                    duration=min(temp_video.duration, 60)
                )
            success = True
        except Exception as e:
            logger.warning(f"Не удалось отправить как видеосообщение: {e}")

            # Fallback
            with open(final_output, 'rb') as f:
                await context.bot.send_video(
                    chat_id=chat_id,
                    video=f,
                    caption=(
                        "<b>🎬 Ваше видео обработано!</b>\n\n"
                        "📱 <b>На некоторых устройствах видеосообщения "
                        "могут отображаться неправильно.</b>\n\n"
                        "💡 <b>Что делать:</b>\n"
                        "1. Скачайте это видео\n"
                        "2. Отправьте его в Telegram как видеосообщение\n"
                        "3. Выберите в галерее и нажмите 'Видеосообщение'\n\n"
                        "📹 <b>Или просто отправьте это квадратное видео</b>"
                    ),
                    parse_mode='HTML',
                    width=640,
                    height=640
                )

        # Удаляем сообщение об обработке
        if processing_msg:
            try:
                await processing_msg.delete()
            except BadRequest:
                pass

        # Обновляем счетчик видео
        user_db.increment_video_count(user_id)
        user_db.set_user_verified(user_id, True)

        # Удаляем информацию об ожидающем видео
        if user_id in pending_videos:
            del pending_videos[user_id]

        # Показываем приветственное сообщение если не успешно
        if not success:
            await show_welcome_message(chat_id, context, user_id)

        # Удаляем временные файлы
        for file_path in [input_file, temp_output, final_output]:
            if file_path and os.path.exists(file_path):
                try:
                    os.unlink(file_path)
                except:
                    pass

    except Exception as e:
        logger.error(f"Ошибка обработки отложенного видео: {e}")

        if processing_msg:
            try:
                await processing_msg.delete()
            except:
                pass

        if user_id in pending_videos:
            del pending_videos[user_id]

        error_text = (
            "<b>❌ Не удалось обработать видео</b>\n\n"
            "<b>Возможные причины:</b>\n"
            "• Видео в неподдерживаемом формате\n"
            "• Проблемы с кодировкой\n"
            "• Слишком большое видео\n\n"
            "<b>Попробуйте:</b>\n"
            "• Отправить видео в формате MP4\n"
            "• Уменьшить размер видео\n"
            "• Проверить, что видео имеет звук"
        )
        await send_and_track_message(
            chat_id,
            context,
            error_text,
            reply_markup=get_main_keyboard(),
            session_key="menu"
        )


# ============================
# РАССЫЛКА
# ============================
async def handle_broadcast_message(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Обработчик сообщения для рассылки"""
    user_id = update.message.from_user.id
    chat_id = update.message.chat_id

    if user_id not in broadcast_data:
        return

    stage = broadcast_data[user_id].get('stage')
    if stage != 'waiting_message':
        return

    message_text = update.message.text_html if update.message.text_html else update.message.text

    broadcast_data[user_id]['message'] = message_text
    broadcast_data[user_id]['stage'] = 'confirm'
    broadcast_data[user_id]['parse_mode'] = 'HTML'

    try:
        await update.message.delete()
    except BadRequest:
        pass

    display_text = message_text
    if len(display_text) > 300:
        display_text = display_text[:300] + "..."

    keyboard = [
        [InlineKeyboardButton("✅ Отправить", callback_data="broadcast_confirm")],
        [InlineKeyboardButton("❌ Отмена", callback_data="admin_back")]
    ]
    reply_markup = InlineKeyboardMarkup(keyboard)

    total_users = user_db.get_all_users_count()
    confirm_text = (
        "<b>📢 Подтверждение рассылки</b>\n\n"
        f"<b>Сообщение:</b>\n{display_text}\n\n"
        f"<b>Кому:</b> {total_users} пользователям\n\n"
        "<b>✅ Отправить</b> или <b>❌ Отмена</b>?"
    )

    await send_and_track_message(
        chat_id, context, confirm_text,
        reply_markup=reply_markup, session_key="admin"
    )


async def broadcast_confirm_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Обработчик подтверждения рассылки"""
    query = update.callback_query
    await query.answer()

    user_id = query.from_user.id
    chat_id = query.message.chat_id

    if user_id not in broadcast_data:
        await query.message.edit_text("❌ Данные рассылки не найдены")
        return

    broadcast_info = broadcast_data[user_id]
    message_text = broadcast_info.get('message', '')
    photo_file_id = broadcast_info.get('photo')
    sticker_file_id = broadcast_info.get('sticker')
    caption = broadcast_info.get('caption', '')
    parse_mode = broadcast_info.get('parse_mode', 'HTML')

    try:
        await query.message.edit_text("⏳ <b>Отправка рассылки...</b>\n\n"
                                      f"<b>Количество получателей:</b> {user_db.get_all_users_count()}\n"
                                      f"<b>⏰ Примерное время:</b> {user_db.get_all_users_count() * 0.05:.1f} сек",
                                      parse_mode='HTML')
    except Exception as e:
        logger.warning(f"Не удалось отредактировать сообщение: {e}")

    # Получаем всех пользователей из БД
    recent_users = user_db.get_recent_users(limit=user_db.get_all_users_count())
    success_count = 0
    fail_count = 0

    progress_msg = await context.bot.send_message(
        chat_id=chat_id,
        text=f"📤 Отправка: 0/{len(recent_users)} (0%)",
        parse_mode='HTML'
    )

    for i, user in enumerate(recent_users):
        target_user_id = user[0]

        if i % 10 == 0:
            try:
                await progress_msg.edit_text(
                    f"📤 Отправка: {i}/{len(recent_users)} ({i / len(recent_users) * 100:.1f}%)",
                    parse_mode='HTML'
                )
            except:
                pass

        try:
            if photo_file_id:
                await context.bot.send_photo(
                    chat_id=target_user_id,
                    photo=photo_file_id,
                    caption=caption,
                    parse_mode=parse_mode
                )
            elif sticker_file_id:
                await context.bot.send_sticker(
                    chat_id=target_user_id,
                    sticker=sticker_file_id
                )
            else:
                await context.bot.send_message(
                    chat_id=target_user_id,
                    text=message_text,
                    parse_mode=parse_mode
                )
            success_count += 1
            await asyncio.sleep(0.05)

        except Forbidden:
            fail_count += 1
        except Exception as e:
            logger.error(f"Ошибка отправки сообщения: {e}")
            fail_count += 1

    try:
        await progress_msg.delete()
    except:
        pass

    if user_id in broadcast_data:
        del broadcast_data[user_id]

    # Показываем результат
    if photo_file_id:
        result_text = (
            f"<b>✅ Рассылка завершена!</b>\n\n"
            f"<b>📊 Результаты:</b>\n"
            f"• 👥 Всего пользователей: {len(recent_users)}\n"
            f"• ✅ Успешно отправлено: {success_count}\n"
            f"• ❌ Не удалось отправить: {fail_count}\n\n"
            f"<b>📸 Рассылка с фото</b>\n"
            f"<b>Подпись:</b> {caption[:100]}..."
        )
    elif sticker_file_id:
        result_text = (
            f"<b>✅ Рассылка завершена!</b>\n\n"
            f"<b>📊 Результаты:</b>\n"
            f"• 👥 Всего пользователей: {len(recent_users)}\n"
            f"• ✅ Успешно отправлено: {success_count}\n"
            f"• ❌ Не удалось отправить: {fail_count}\n\n"
            f"<b>🎭 Рассылка со стикером</b>"
        )
    else:
        result_text = (
            f"<b>✅ Рассылка завершена!</b>\n\n"
            f"<b>📊 Результаты:</b>\n"
            f"• 👥 Всего пользователей: {len(recent_users)}\n"
            f"• ✅ Успешно отправлено: {success_count}\n"
            f"• ❌ Не удалось отправить: {fail_count}\n\n"
            f"<b>📨 Сообщение:</b>\n{message_text[:100]}..."
        )

    keyboard = [[InlineKeyboardButton("🔙 В админку", callback_data="admin_back")]]
    reply_markup = InlineKeyboardMarkup(keyboard)

    try:
        await query.message.edit_text(result_text, reply_markup=reply_markup, parse_mode='HTML')
    except Exception as e:
        logger.warning(f"Не удалось отредактировать сообщение с результатом: {e}")
        await send_and_track_message(chat_id, context, result_text,
                                     reply_markup=reply_markup, session_key="admin")


# ============================
# ПОДПИСКИ
# ============================
async def check_subscription_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Обработчик нажатия кнопки проверки подписки"""
    query = update.callback_query
    await query.answer()

    user_id = query.from_user.id
    chat_id = query.message.chat_id

    subscription_status = await check_user_subscription(user_id, context)
    subscription_cache[f"subs_{user_id}"] = subscription_status

    all_subscribed = all(subscription_status.values())

    if all_subscribed:
        verified_users[user_id] = True
        user_db.set_user_verified(user_id, True)

        success_text = (
            "<b>✅ Отлично! Вы подписаны на все каналы!</b>\n\n"
            "Теперь вы можете пользоваться всеми функциями бота."
        )

        await safe_edit_message(success_text, query.message)

        if user_id in pending_videos:
            await asyncio.sleep(2)
            video_info = pending_videos[user_id]
            await process_pending_video(user_id, chat_id, context, video_info)
        else:
            await asyncio.sleep(2)
            await show_welcome_message(chat_id, context, user_id)
    else:
        status_text = get_subscription_status_text(user_id)
        warning_text = (
            "<b>📢 Требуется подписка на все каналы!</b>\n\n"
            f"{status_text}\n\n"
            "Пожалуйста, подпишитесь на все каналы выше, затем нажмите кнопку 'Я подписался' еще раз."
        )

        await safe_edit_message(warning_text, query.message, reply_markup=get_subscription_keyboard())


async def handle_private_channel_info(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Обработчик информации о приватном канале"""
    query = update.callback_query
    await query.answer()

    data = query.data
    if data.startswith("private_channel_info_"):
        channel_id = data.replace("private_channel_info_", "")

        channel_info = None
        for channel in REQUIRED_CHANNELS:
            if channel['id'] == channel_id:
                channel_info = channel
                break

        if channel_info:
            info_text = (
                f"<b>📢 {channel_info['name']}</b>\n\n"
                f"Это приватный канал.\n\n"
                f"<b>ID канала:</b> <code>{channel_id}</code>\n\n"
                "Для подписки на этот канал:\n"
                "1. Нажмите на ссылку-приглашение (если есть)\n"
                "2. Или попросите администратора добавить вас\n"
                "3. Затем вернитесь и нажмите 'Я подписался'"
            )

            await query.answer(info_text, show_alert=True)
        else:
            await query.answer("❌ Канал не найден", show_alert=True)


# ============================
# АДМИН ПАНЕЛЬ
# ============================
async def admin_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Команда админ панели"""
    user_id = update.message.from_user.id
    chat_id = update.message.chat_id

    if user_id not in ADMIN_IDS:
        await send_and_track_message(
            chat_id, context, "❌ У вас нет доступа к админ панели",
            reply_markup=get_main_keyboard(), session_key="menu"
        )
        return

    await show_admin_panel(update, context)

    try:
        await update.message.delete()
    except BadRequest:
        pass


async def show_admin_panel(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Показать админ панель"""
    try:
        if hasattr(update, 'callback_query') and update.callback_query:
            user_id = update.callback_query.from_user.id
            chat_id = update.callback_query.message.chat_id
            message = update.callback_query.message
            is_callback = True
        elif hasattr(update, 'message') and update.message:
            user_id = update.message.from_user.id
            chat_id = update.message.chat_id
            message = None
            is_callback = False
        else:
            return

        total_users = user_db.get_all_users_count()
        verified_count = len(verified_users)

        # Получаем общее количество видео
        cursor = user_db.conn.execute('SELECT SUM(video_count) FROM users')
        total_videos = cursor.fetchone()[0] or 0

        channels_list = ""
        if REQUIRED_CHANNELS:
            for i, channel in enumerate(REQUIRED_CHANNELS, 1):
                channels_list += f"{i}. {channel['name']} - <code>{channel['id']}</code>\n"
        else:
            channels_list = "Нет каналов для подписки"

        keyboard = [
            [InlineKeyboardButton("📊 Статистика", callback_data="admin_stats"),
             InlineKeyboardButton("👥 Пользователи", callback_data="admin_users")],
            [InlineKeyboardButton("📢 Рассылка", callback_data="admin_broadcast"),
             InlineKeyboardButton("🔔 Уведомления", callback_data="admin_toggle_notify")],
            [InlineKeyboardButton("📋 Подписки", callback_data="admin_subscriptions"),
             InlineKeyboardButton("📢 Управление каналами", callback_data="manage_channels")],
            [InlineKeyboardButton("🔄 Обновить", callback_data="admin_refresh"),
             InlineKeyboardButton("🔙 Главное меню", callback_data="admin_back_to_main")]
        ]
        reply_markup = InlineKeyboardMarkup(keyboard)

        admin_text = (
            f"<b>🛠 Админ Панель</b>\n\n"
            f"<b>📊 Краткая статистика:</b>\n"
            f"• 👥 Пользователей: <b>{total_users}</b>\n"
            f"• ✅ Верифицировано: <b>{verified_count}</b>\n"
            f"• 📹 Обработано видео: <b>{total_videos}</b>\n"
            f"• 🔔 Уведомления: <b>{'ВКЛ' if ADMIN_NOTIFICATIONS else 'ВЫКЛ'}</b>\n"
            f"• ⚙️ FFmpeg: <b>{'✅ Доступен' if FFMPEG_PATH else '❌ Не найден'}</b>\n"
            f"• 📢 Каналов подписки: <b>{len(REQUIRED_CHANNELS)}</b>\n\n"
            f"<b>Каналы подписки:</b>\n{channels_list}"
        )

        if message and is_callback:
            try:
                await safe_edit_message(admin_text, message, reply_markup)
            except BadRequest as e:
                if "Message to edit not found" in str(e):
                    await send_and_track_message(chat_id, context, admin_text,
                                                 reply_markup=reply_markup, session_key="admin")
                else:
                    raise e
        else:
            await send_and_track_message(chat_id, context, admin_text,
                                         reply_markup=reply_markup, session_key="admin")
    except Exception as e:
        logger.error(f"Ошибка в show_admin_panel: {e}")


async def show_detailed_stats(query, context: ContextTypes.DEFAULT_TYPE):
    """Показать детальную статистику"""
    total_users = user_db.get_all_users_count()
    verified_count = len(verified_users)

    cursor = user_db.conn.execute('SELECT SUM(video_count) FROM users')
    total_videos = cursor.fetchone()[0] or 0

    # Статистика по дням
    cursor = user_db.conn.execute('''
        SELECT DATE(created_at), COUNT(*) 
        FROM users 
        WHERE created_at > datetime('now', '-7 days')
        GROUP BY DATE(created_at)
        ORDER BY DATE(created_at) DESC
    ''')
    daily_stats = cursor.fetchall()

    stats_text = f"<b>📊 Детальная статистика</b>\n\n"
    stats_text += f"<b>👥 Всего пользователей:</b> {total_users}\n"
    stats_text += f"<b>✅ Верифицировано:</b> {verified_count}\n"
    stats_text += f"<b>📹 Обработано видео:</b> {total_videos}\n\n"

    stats_text += "<b>📅 Новые пользователи (7 дней):</b>\n"
    for date, count in daily_stats:
        stats_text += f"• {date}: {count} чел.\n"

    # Статистика памяти
    stats_text += f"\n<b>💾 Использование памяти (оценка):</b>\n"
    stats_text += f"• Verified users: {len(verified_users)}\n"
    stats_text += f"• Pending videos: {len(pending_videos)}\n"
    stats_text += f"• Subscription cache: {len(subscription_cache)}"

    keyboard = [[InlineKeyboardButton("🔙 Назад", callback_data="admin_back")]]
    reply_markup = InlineKeyboardMarkup(keyboard)

    await safe_edit_message(stats_text, query.message, reply_markup)


async def show_users_stats(query, context: ContextTypes.DEFAULT_TYPE):
    """Показать статистику по пользователям"""
    recent_users = user_db.get_recent_users(limit=15)

    stats_text = "<b>👥 Последние 15 пользователей:</b>\n\n"

    for user in recent_users:
        user_id, username, first_name, last_name, created_at, video_count = user
        username_display = f"@{username}" if username else "Без username"
        name = f"{first_name or ''} {last_name or ''}".strip()

        # Проверяем верификацию
        verified = "✅" if user_id in verified_users else "❌"

        stats_text += f"• {verified} {name or 'Без имени'} ({username_display})\n"
        stats_text += f"  🆔: <code>{user_id}</code> | 📅: {created_at[:10]}\n"
        stats_text += f"  📹 Видео: {video_count}\n\n"

    keyboard = [[InlineKeyboardButton("🔙 Назад", callback_data="admin_back")]]
    reply_markup = InlineKeyboardMarkup(keyboard)

    await safe_edit_message(stats_text, query.message, reply_markup)


async def start_broadcast(query, context: ContextTypes.DEFAULT_TYPE):
    """Начать процесс рассылки"""
    user_id = query.from_user.id
    chat_id = query.message.chat_id

    broadcast_data[user_id] = {
        'stage': 'waiting_message',
        'message': None,
        'photo': None,
        'sticker': None,
        'caption': None
    }

    total_users = user_db.get_all_users_count()
    instructions = (
        "<b>📢 Создание рассылки</b>\n\n"
        f"<b>Количество получателей:</b> <b>{total_users}</b> пользователей\n\n"
        "<b>Отправьте текст сообщения для рассылки:</b>\n"
        "(Поддерживается HTML разметка)\n\n"
        "<b>Или отправьте фото с подписью</b>\n"
        "<b>Или отправьте стикер</b>\n\n"
        f"<b>⏰ Примерное время отправки:</b> {total_users * 0.05:.1f} секунд\n\n"
        "<b>❌ Для отмены нажмите кнопку ниже</b>"
    )

    keyboard = [[InlineKeyboardButton("❌ Отмена", callback_data="admin_back")]]
    reply_markup = InlineKeyboardMarkup(keyboard)

    await safe_edit_message(instructions, query.message, reply_markup)


async def toggle_notifications(query, context: ContextTypes.DEFAULT_TYPE):
    """Переключить уведомления"""
    global ADMIN_NOTIFICATIONS
    ADMIN_NOTIFICATIONS = not ADMIN_NOTIFICATIONS

    status = "✅ ВКЛЮЧЕНЫ" if ADMIN_NOTIFICATIONS else "❌ ВЫКЛЮЧЕНЫ"
    await query.answer(f"🔔 Уведомления: {status}")
    await show_admin_panel(query, context)


async def show_subscriptions_stats(query, context: ContextTypes.DEFAULT_TYPE):
    """Показать статистику подписок"""
    if not REQUIRED_CHANNELS:
        stats_text = "<b>📢 Каналы подписки не настроены</b>"
    else:
        total_users = user_db.get_all_users_count()
        stats_text = f"<b>📢 Статистика подписок</b>\n\n"
        stats_text += f"<b>Всего каналов:</b> <b>{len(REQUIRED_CHANNELS)}</b>\n"
        stats_text += f"<b>Всего пользователей:</b> <b>{total_users}</b>\n"
        stats_text += f"<b>Верифицировано:</b> <b>{len(verified_users)}</b>\n\n"

        for channel in REQUIRED_CHANNELS:
            stats_text += f"<b>{channel['name']}</b>\n"
            stats_text += f"  ID: <code>{channel['id']}</code>\n"
            stats_text += f"  Тип: {'Публичный' if channel['id'].startswith('@') else 'Приватный'}\n\n"

    keyboard = [[InlineKeyboardButton("🔙 Назад", callback_data="admin_back")]]
    reply_markup = InlineKeyboardMarkup(keyboard)

    await safe_edit_message(stats_text, query.message, reply_markup)


# ============================
# УПРАВЛЕНИЕ КАНАЛАМИ
# ============================
async def manage_channels_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Команда управления каналами"""
    if update.message:
        user_id = update.message.from_user.id
    elif update.callback_query:
        user_id = update.callback_query.from_user.id
    else:
        return

    if user_id not in ADMIN_IDS:
        await send_and_track_message(
            update.effective_chat.id, context, "❌ У вас нет доступа",
            reply_markup=get_main_keyboard(), session_key="menu"
        )
        return

    await show_channels_management(update, context)

    if update.message:
        try:
            await update.message.delete()
        except BadRequest:
            pass


async def show_channels_management(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Показать управление каналами"""
    try:
        if hasattr(update, 'callback_query') and update.callback_query:
            chat_id = update.callback_query.message.chat_id
            message = update.callback_query.message
            is_callback = True
        else:
            chat_id = update.effective_chat.id
            message = None
            is_callback = False

        channels_text = "<b>📢 Управление каналами подписки</b>\n\n"

        if not REQUIRED_CHANNELS:
            channels_text += "<b>❌ Нет каналов для подписки</b>\n\n"
            channels_text += "Добавьте каналы, на которые пользователи должны подписаться."
        else:
            channels_text += f"<b>Текущие каналы ({len(REQUIRED_CHANNELS)}):</b>\n\n"
            for i, channel in enumerate(REQUIRED_CHANNELS, 1):
                channels_text += f"{i}. <b>{channel['name']}</b>\n"
                channels_text += f"   ID: <code>{channel['id']}</code>\n"
                channels_text += f"   Тип: {'Публичный' if channel['id'].startswith('@') else 'Приватный'}\n\n"

        channels_text += "Выберите действие:"

        keyboard = [
            [InlineKeyboardButton("➕ Добавить канал", callback_data="add_channel")],
            [InlineKeyboardButton("✏️ Редактировать канал", callback_data="edit_channel")],
            [InlineKeyboardButton("🗑️ Удалить канал", callback_data="delete_channel")],
            [InlineKeyboardButton("🔄 Обновить список", callback_data="refresh_channels")],
            [InlineKeyboardButton("🔙 В админку", callback_data="admin_back")],
            [InlineKeyboardButton("🔙 Главное меню", callback_data="admin_back_to_main")]
        ]
        reply_markup = InlineKeyboardMarkup(keyboard)

        if message and is_callback:
            try:
                await safe_edit_message(channels_text, message, reply_markup)
            except BadRequest as e:
                if "Message to edit not found" in str(e):
                    await send_and_track_message(chat_id, context, channels_text,
                                                 reply_markup=reply_markup, session_key="admin")
        else:
            await send_and_track_message(chat_id, context, channels_text,
                                         reply_markup=reply_markup, session_key="admin")
    except Exception as e:
        logger.error(f"Ошибка в show_channels_management: {e}")


async def add_channel_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Начать процесс добавления канала"""
    query = update.callback_query
    await query.answer()

    user_id = query.from_user.id
    chat_id = query.message.chat_id

    channel_adding_data[user_id] = {'step': 'waiting_name'}

    instructions = (
        "<b>➕ Добавление нового канала</b>\n\n"
        "<b>Шаг 1 из 2:</b> Отправьте название канала\n\n"
        "Пример: <i>Мой основной канал</i> или <i>Новостной канал бота</i>\n\n"
        "<b>❌ Для отмены нажмите кнопку ниже</b>"
    )

    keyboard = [[InlineKeyboardButton("❌ Отмена", callback_data="cancel_add_channel")]]
    reply_markup = InlineKeyboardMarkup(keyboard)

    try:
        await safe_edit_message(instructions, query.message, reply_markup)
    except BadRequest as e:
        if "Message to edit not found" in str(e):
            await send_and_track_message(chat_id, context, instructions,
                                         reply_markup=reply_markup, session_key="admin")


async def handle_channel_name(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Обработчик названия канала"""
    user_id = update.message.from_user.id
    chat_id = update.message.chat_id

    if user_id not in ADMIN_IDS or user_id not in channel_adding_data:
        return

    if channel_adding_data[user_id].get('step') != 'waiting_name':
        return

    channel_name = update.message.text
    channel_adding_data[user_id]['name'] = channel_name
    channel_adding_data[user_id]['step'] = 'waiting_id'

    await delete_previous_messages(chat_id, context, session_key="admin")

    instructions = (
        f"<b>➕ Добавление нового канала</b>\n\n"
        f"<b>Название:</b> <i>{html.escape(channel_name)}</i>\n\n"
        "<b>Шаг 2 из 2:</b> Отправьте ID канала\n\n"
        "<b>Формат ID:</b>\n"
        "• Для публичного канала: <code>@username</code>\n"
        "• Для приватного канала: <code>-1001234567890</code>\n\n"
        "<b>❌ Для отмены нажмите кнопку ниже</b>"
    )

    keyboard = [[InlineKeyboardButton("❌ Отмена", callback_data="cancel_add_channel")]]
    reply_markup = InlineKeyboardMarkup(keyboard)

    await send_and_track_message(chat_id, context, instructions,
                                 reply_markup=reply_markup, session_key="admin")

    try:
        await update.message.delete()
    except BadRequest:
        pass


async def handle_channel_id(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Обработчик ID канала"""
    user_id = update.message.from_user.id
    chat_id = update.message.chat_id

    if user_id not in ADMIN_IDS or user_id not in channel_adding_data:
        return

    if channel_adding_data[user_id].get('step') != 'waiting_id':
        return

    channel_id = update.message.text.strip()
    channel_name = channel_adding_data[user_id]['name']

    is_valid = False
    if channel_id.startswith('@'):
        if len(channel_id) > 1:
            is_valid = True
    elif channel_id.startswith('-100') and channel_id[4:].isdigit():
        if len(channel_id) > 4:
            is_valid = True
    else:
        if not channel_id.startswith('@'):
            channel_id = '@' + channel_id
            is_valid = True

    if not is_valid:
        await send_and_track_message(
            chat_id, context,
            "<b>❌ Неверный формат ID!</b>\n\n"
            "<b>Используйте:</b>\n"
            "• <code>@username</code> для публичного канала\n"
            "• <code>-1001234567890</code> для приватного канала\n\n"
            "<b>Попробуйте еще раз:</b>",
            session_key="admin"
        )
        return

    for channel in REQUIRED_CHANNELS:
        if channel['id'] == channel_id:
            await send_and_track_message(
                chat_id, context,
                f"<b>❌ Канал с ID <code>{channel_id}</code> уже существует!</b>",
                session_key="admin"
            )
            if user_id in channel_adding_data:
                del channel_adding_data[user_id]
            return

    new_channel = {'name': channel_name, 'id': channel_id}
    REQUIRED_CHANNELS.append(new_channel)
    save_channels(REQUIRED_CHANNELS)

    if user_id in channel_adding_data:
        del channel_adding_data[user_id]

    success_text = (
        f"<b>✅ Канал успешно добавлен!</b>\n\n"
        f"<b>Название:</b> {channel_name}\n"
        f"<b>ID:</b> <code>{channel_id}</code>\n\n"
        f"Теперь пользователи должны подписаться на <b>{len(REQUIRED_CHANNELS)}</b> каналов."
    )

    keyboard = [
        [InlineKeyboardButton("📋 Управление каналами", callback_data="manage_channels")],
        [InlineKeyboardButton("🔙 В админку", callback_data="admin_back")]
    ]
    reply_markup = InlineKeyboardMarkup(keyboard)

    await delete_previous_messages(chat_id, context, session_key="admin")
    await send_and_track_message(chat_id, context, success_text,
                                 reply_markup=reply_markup, session_key="admin")

    try:
        await update.message.delete()
    except BadRequest:
        pass


async def cancel_add_channel_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Отмена добавления канала"""
    query = update.callback_query
    await query.answer()

    user_id = query.from_user.id
    if user_id in channel_adding_data:
        del channel_adding_data[user_id]

    await show_channels_management(update, context)


async def refresh_channels_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Обновить список каналов"""
    query = update.callback_query
    await query.answer()

    global REQUIRED_CHANNELS
    REQUIRED_CHANNELS = load_channels()
    await query.answer("🔄 Список каналов обновлен")
    await show_channels_management(update, context)


# ============================
# ОБРАБОТЧИКИ СООБЩЕНИЙ
# ============================
async def handle_photo_message(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Обработчик фото для рассылки"""
    user_id = update.message.from_user.id
    chat_id = update.message.chat_id

    if user_id not in broadcast_data:
        return

    stage = broadcast_data[user_id].get('stage')
    if stage != 'waiting_message':
        return

    photo_file = update.message.photo[-1]
    caption = update.message.caption_html if update.message.caption_html else (update.message.caption or "")

    broadcast_data[user_id]['photo'] = photo_file.file_id
    broadcast_data[user_id]['caption'] = caption
    broadcast_data[user_id]['stage'] = 'confirm'
    broadcast_data[user_id]['parse_mode'] = 'HTML' if update.message.caption_html else None

    try:
        await update.message.delete()
    except BadRequest:
        pass

    keyboard = [
        [InlineKeyboardButton("✅ Отправить", callback_data="broadcast_confirm")],
        [InlineKeyboardButton("❌ Отмена", callback_data="admin_back")]
    ]
    reply_markup = InlineKeyboardMarkup(keyboard)

    confirm_text = (
        "<b>📢 Подтверждение рассылки (с фото)</b>\n\n"
        f"<b>Подпись:</b> {caption or 'Нет подписи'}\n\n"
        f"<b>Кому:</b> {user_db.get_all_users_count()} пользователям\n\n"
        "<b>✅ Отправить</b> или <b>❌ Отмена</b>?"
    )

    await send_and_track_message(
        chat_id, context, confirm_text,
        reply_markup=reply_markup, session_key="admin"
    )


async def handle_text_message(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Обработчик текстовых сообщений"""
    user_id = update.message.from_user.id
    chat_id = update.message.chat_id
    text = update.message.text

    # Проверка на процесс добавления/редактирования канала
    if user_id in ADMIN_IDS and user_id in channel_adding_data:
        step = channel_adding_data[user_id].get('step')
        if step == 'waiting_name':
            await handle_channel_name(update, context)
            return
        elif step == 'waiting_id':
            await handle_channel_id(update, context)
            return

    # Проверка на режим рассылки
    if user_id in ADMIN_IDS and user_id in broadcast_data:
        stage = broadcast_data[user_id].get('stage')
        if stage == 'waiting_message':
            if text in ["🎬 Создать видеосообщение", "📋 Помощь", "ℹ️ О боте"]:
                if user_id in broadcast_data:
                    del broadcast_data[user_id]
            else:
                await handle_broadcast_message(update, context)
                return

    await delete_previous_messages(chat_id, context, session_key="menu")

    try:
        await update.message.delete()
    except BadRequest:
        pass

    if text == "🎬 Создать видеосообщение":
        if user_id not in ADMIN_IDS:
            subscription_status = await check_user_subscription(user_id, context)

            if not all(subscription_status.values()):
                await show_subscription_screen(chat_id, context, user_id)
                return
            else:
                verified_users[user_id] = True
                user_db.set_user_verified(user_id, True)

        await send_and_track_message(
            chat_id,
            context,
            "<b>📹 Отправьте мне видео для преобразования</b>\n\n"
            f"<b>⚡ Поддерживается до {MAX_VIDEOS} видео за раз</b>\n"
            f"<b>📏 Максимальный размер: {MAX_VIDEO_SIZE // (1024 * 1024)}MB</b>",
            reply_markup=get_main_keyboard(),
            session_key="menu"
        )

    elif text == "📋 Помощь":
        help_text = (
            "<b>📋 Помощь по использованию бота</b>\n\n"
            "<b>🎬 Как использовать:</b>\n"
            "1. Нажмите кнопку 'Создать видеосообщение'\n"
            "2. Отправьте видео файл\n"
            "3. Бот автоматически обработает и отправит результат\n\n"
            f"<b>⚡ Особенности:</b>\n"
            f"• Поддержка до {MAX_VIDEOS} видео\n"
            "• Сохранение оригинального звука\n"
            "• Высокое качество обработки\n"
            "• Автоматическое определение формата\n\n"
            f"<b>📏 Ограничения:</b>\n"
            f"• Максимальный размер: {MAX_VIDEO_SIZE // (1024 * 1024)}MB\n"
            f"• Максимальное количество видео: {MAX_VIDEOS}\n\n"
            "<b>❓ Проблемы?</b> Просто перезапустите бота командой /start"
        )
        await send_and_track_message(chat_id, context, help_text,
                                     reply_markup=get_main_keyboard(), session_key="menu")

    elif text == "ℹ️ О боте":
        about_text = (
            "<b>ℹ️ О боте</b>\n\n"
            "<b>🎬 Бот для конвертации видео в видео кружки</b>\n\n"
            "Этот бот помогает создавать круговые видеосообщения из обычных видеофайлов для Telegram.\n\n"
            "<b>📞 Поддержка:</b> @mazafex"
        )
        await send_and_track_message(chat_id, context, about_text,
                                     reply_markup=get_main_keyboard(), session_key="menu")

    else:
        await send_and_track_message(
            chat_id,
            context,
            "🤔 Не понимаю ваше сообщение...\n\n"
            "Используйте кнопки меню ниже или отправьте видео для обработки!",
            reply_markup=get_main_keyboard(),
            session_key="menu"
        )


async def handle_sticker(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Обработчик стикеров для рассылки"""
    user_id = update.message.from_user.id
    chat_id = update.message.chat_id

    if user_id not in ADMIN_IDS or user_id not in broadcast_data:
        return

    stage = broadcast_data[user_id].get('stage')
    if stage != 'waiting_message':
        return

    sticker = update.message.sticker
    sticker_file_id = sticker.file_id

    broadcast_data[user_id]['sticker'] = sticker_file_id
    broadcast_data[user_id]['stage'] = 'confirm'

    try:
        await update.message.delete()
    except BadRequest:
        pass

    keyboard = [
        [InlineKeyboardButton("✅ Отправить", callback_data="broadcast_confirm")],
        [InlineKeyboardButton("❌ Отмена", callback_data="admin_back")]
    ]
    reply_markup = InlineKeyboardMarkup(keyboard)

    confirm_text = (
        "<b>📢 Подтверждение рассылки (со стикером)</b>\n\n"
        f"<b>Тип стикера:</b> {'Анимированный' if sticker.is_animated else 'Обычный'}\n"
        f"<b>Эмодзи:</b> {sticker.emoji or 'Нет'}\n\n"
        f"<b>Кому:</b> {user_db.get_all_users_count()} пользователям\n\n"
        "<b>✅ Отправить</b> или <b>❌ Отмена</b>?"
    )

    await send_and_track_message(
        chat_id, context, confirm_text,
        reply_markup=reply_markup, session_key="admin"
    )


async def admin_button_handler(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Обработчик нажатий кнопок админ панели"""
    query = update.callback_query
    await query.answer()

    user_id = query.from_user.id
    chat_id = query.message.chat_id

    if user_id not in ADMIN_IDS:
        await send_and_track_message(chat_id, context, "❌ У вас нет доступа",
                                     reply_markup=get_main_keyboard(), session_key="menu")
        return

    data = query.data

    try:
        if data == "admin_stats":
            await show_detailed_stats(query, context)
        elif data == "admin_users":
            await show_users_stats(query, context)
        elif data == "admin_broadcast":
            await start_broadcast(query, context)
        elif data == "admin_toggle_notify":
            await toggle_notifications(query, context)
        elif data == "admin_subscriptions":
            await show_subscriptions_stats(query, context)
        elif data == "manage_channels":
            await show_channels_management(update, context)
        elif data == "add_channel":
            await add_channel_callback(update, context)
        elif data == "edit_channel":
            await query.answer("Функция временно отключена для оптимизации")
        elif data == "delete_channel":
            await query.answer("Функция временно отключена для оптимизации")
        elif data == "refresh_channels":
            await refresh_channels_callback(update, context)
        elif data == "cancel_add_channel":
            await cancel_add_channel_callback(update, context)
        elif data == "admin_refresh":
            await show_admin_panel(update, context)
        elif data == "admin_back":
            await show_admin_panel(update, context)
        elif data == "admin_back_to_main":
            await send_and_track_message(chat_id, context, "🔙 Возвращаюсь в главное меню...",
                                         reply_markup=get_main_keyboard(), session_key="menu")
            try:
                await query.delete_message()
            except BadRequest:
                pass
        elif data == "check_subscription":
            await check_subscription_callback(update, context)
        elif data == "broadcast_confirm":
            await broadcast_confirm_callback(update, context)
        elif data.startswith("private_channel_info_"):
            await handle_private_channel_info(update, context)
    except BadRequest as e:
        if "Message to edit not found" in str(e):
            await send_and_track_message(chat_id, context,
                                         "⚠️ Произошла ошибка. Пожалуйста, попробуйте снова.",
                                         session_key="admin")
    except Exception as e:
        logger.error(f"Ошибка в admin_button_handler: {e}")
        await send_and_track_message(chat_id, context,
                                     "❌ Произошла ошибка при обработке запроса.",
                                     session_key="admin")


async def channels_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Команда управления каналами"""
    await manage_channels_command(update, context)


# ============================
# ОБРАБОТЧИК ВИДЕО
# ============================
async def handle_video(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Обработчик видео"""
    user = update.message.from_user
    user_id = user.id
    chat_id = update.message.chat_id

    video = update.message.video

    if video.file_size > MAX_VIDEO_SIZE:
        await send_and_track_message(
            chat_id,
            context,
            f"<b>❌ Файл слишком большой!</b>\n\n"
            f"<b>Размер:</b> {video.file_size // (1024 * 1024)}MB\n"
            f"<b>Максимально:</b> {MAX_VIDEO_SIZE // (1024 * 1024)}MB\n\n"
            "<b>Пожалуйста, отправьте видео меньшего размера.</b>",
            reply_markup=get_main_keyboard(),
            session_key="menu"
        )
        return

    if user_id not in ADMIN_IDS:
        subscription_status = await check_user_subscription(user_id, context)

        if not all(subscription_status.values()):
            video_info = {
                'file_id': video.file_id,
                'file_size': video.file_size,
                'duration': video.duration
            }

            if user_id in verified_users:
                del verified_users[user_id]

            try:
                await update.message.delete()
            except BadRequest:
                pass

            await delete_previous_messages(chat_id, context, session_key="menu")
            await show_subscription_screen(chat_id, context, user_id, video_info)
            return
        else:
            verified_users[user_id] = True
            user_db.set_user_verified(user_id, True)

    await process_video_directly(update, context, user, video)


async def process_video_directly(update: Update, context: ContextTypes.DEFAULT_TYPE, user, video):
    """Обработать видео напрямую"""
    user_id = user.id
    chat_id = update.message.chat_id

    processing_msg = await send_and_track_message(
        chat_id,
        context,
        "<b>⏳ Обрабатываю видео...</b>\n\n"
        "Пожалуйста, подождите, это может занять несколько секунд.",
        session_key="processing"
    )

    temp_files = []
    try:
        video_file = await video.get_file()
        with tempfile.NamedTemporaryFile(suffix='.mp4', delete=False) as tmp_file:
            await video_file.download_to_drive(tmp_file.name)
            input_file = tmp_file.name
            temp_files.append(input_file)

        temp_output = input_file.replace('.mp4', '_temp.mp4')
        final_output = input_file.replace('.mp4', '_final.mp4')

        if not ensure_video_note_compatibility(input_file, temp_output):
            cmd_alt = [
                FFMPEG_PATH if FFMPEG_PATH else 'ffmpeg',
                '-i', input_file,
                '-vf', 'scale=640:640:force_original_aspect_ratio=decrease,pad=640:640:(ow-iw)/2:(oh-ih)/2:color=black',
                '-c:v', 'libx264',
                '-preset', 'fast',
                '-crf', '23',
                '-c:a', 'aac',
                '-f', 'mp4',
                '-y',
                final_output
            ]
            subprocess.run(cmd_alt, check=True, capture_output=True)
            temp_files.append(final_output)
        else:
            final_output = temp_output
            temp_files.append(final_output)

        if not os.path.exists(final_output):
            raise Exception("Выходной файл не создан")

        success = False
        try:
            with open(final_output, 'rb') as f:
                await context.bot.send_video_note(
                    chat_id=chat_id,
                    video_note=f,
                    length=640,
                    duration=min(video.duration, 60)
                )
            success = True
        except Exception as e:
            logger.warning(f"Не удалось отправить как видеосообщение: {e}")

            with open(final_output, 'rb') as f:
                await context.bot.send_video(
                    chat_id=chat_id,
                    video=f,
                    caption=(
                        "<b>🎬 Ваше видео обработано!</b>\n\n"
                        "📱 <b>На некоторых устройствах видеосообщения "
                        "могут отображаться неправильно.</b>\n\n"
                        "💡 <b>Что делать:</b>\n"
                        "1. Скачайте это видео\n"
                        "2. Отправьте его в Telegram как видеосообщение\n"
                        "3. Выберите в галерее и нажмите 'Видеосообщение'\n\n"
                        "📹 <b>Или просто отправьте это квадратное видео</b>"
                    ),
                    parse_mode='HTML',
                    width=640,
                    height=640
                )

        if processing_msg:
            try:
                await processing_msg.delete()
            except BadRequest:
                pass

        user_db.increment_video_count(user_id)

        if not success:
            await show_welcome_message(chat_id, context, user_id)

    except Exception as e:
        logger.error(f"Ошибка обработки видео: {e}")

        if processing_msg:
            try:
                await processing_msg.delete()
            except:
                pass

        error_text = (
            "<b>❌ Не удалось обработать видео</b>\n\n"
            "<b>Возможные причины:</b>\n"
            "• Видео в неподдерживаемом формате\n"
            "• Проблемы с кодировкой\n"
            "• Слишком большое видео\n\n"
            "<b>Попробуйте:</b>\n"
            "• Отправить видео в формате MP4\n"
            "• Уменьшить размер видео\n"
            "• Проверить, что видео имеет звук"
        )
        await send_and_track_message(
            chat_id,
            context,
            error_text,
            reply_markup=get_main_keyboard(),
            session_key="menu"
        )

    finally:
        for file_path in temp_files:
            if file_path and os.path.exists(file_path):
                try:
                    os.unlink(file_path)
                except:
                    pass

    try:
        await update.message.delete()
    except BadRequest:
        pass


# ============================
# ПЕРИОДИЧЕСКИЕ ПРОВЕРКИ
# ============================
async def periodic_subscription_check(context: ContextTypes.DEFAULT_TYPE):
    """Периодическая проверка подписок пользователей"""
    if not REQUIRED_CHANNELS:
        return

    logger.info("Выполняю периодическую проверку подписок...")

    for user_id in list(verified_users.keys()):
        if user_id in ADMIN_IDS:
            continue

        try:
            subscription_status = await check_user_subscription(user_id, context)

            if not all(subscription_status.values()):
                del verified_users[user_id]
                user_db.set_user_verified(user_id, False)
                logger.info(f"Пользователь {user_id} отписался от каналов")

                try:
                    await context.bot.send_message(
                        chat_id=user_id,
                        text="<b>⚠️ Внимание!</b>\n\n"
                             "Вы отписались от одного или нескольких обязательных каналов.\n"
                             "Для использования бота необходимо снова подписаться на все каналы.",
                        parse_mode='HTML'
                    )
                except Exception as e:
                    logger.debug(f"Не удалось уведомить пользователя {user_id}: {e}")
        except Exception as e:
            logger.error(f"Ошибка проверки подписки пользователя {user_id}: {e}")


# ============================
# ОБРАБОТЧИК ОШИБОК
# ============================
async def error_handler(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Обработчик ошибок"""
    error = context.error

    logger.error(f"Ошибка в обработчике: {error}", exc_info=True)

    if isinstance(error, (httpx.ReadTimeout, TimedOut)):
        logger.warning("Таймаут при отправке/получении данных")
        if update and update.effective_chat:
            try:
                await context.bot.send_message(
                    chat_id=update.effective_chat.id,
                    text="<b>⚠️ Таймаут при обработке</b>\n\n"
                         "Соединение было прервано по таймауту.\n"
                         "Пожалуйста, попробуйте отправить видео меньшего размера.",
                    parse_mode='HTML',
                    reply_markup=get_main_keyboard()
                )
            except Exception as e:
                logger.error(f"Не удалось отправить сообщение об ошибке таймаута: {e}")
        return

    if update and update.effective_chat:
        try:
            await context.bot.send_message(
                chat_id=update.effective_chat.id,
                text="<b>❌ Произошла ошибка</b>\n\n"
                     "Пожалуйста, попробуйте еще раз или используйте команду /start",
                parse_mode='HTML',
                reply_markup=get_main_keyboard()
            )
        except Exception as e:
            logger.error(f"Не удалось отправить сообщение об ошибке: {e}")


# ============================
# УТИЛИТЫ
# ============================
def find_ffmpeg():
    """Найти FFmpeg в системе"""
    global FFMPEG_PATH

    possible_paths = [
        'ffmpeg',
        'ffmpeg.exe',
        '/usr/bin/ffmpeg',
        '/usr/local/bin/ffmpeg',
        'C:\\ffmpeg\\bin\\ffmpeg.exe',
        'C:\\Program Files\\ffmpeg\\bin\\ffmpeg.exe'
    ]

    for path in possible_paths:
        try:
            subprocess.run([path, '-version'], capture_output=True, check=True)
            FFMPEG_PATH = path
            logger.info(f"✅ FFmpeg найден: {path}")
            return
        except (subprocess.CalledProcessError, FileNotFoundError):
            continue

    logger.warning("❌ FFmpeg не найден в системе")


def shutdown_handler(signum, frame):
    """Обработчик сигналов завершения"""
    logger.info("Получен сигнал завершения...")
    shutdown_event.set()


# ============================
# ОСНОВНАЯ ФУНКЦИЯ
# ============================
def main():
    """Основная функция"""
    try:
        logger.info("Запуск оптимизированного бота для TimeWeb...")

        signal.signal(signal.SIGINT, shutdown_handler)
        signal.signal(signal.SIGTERM, shutdown_handler)

        # Проверяем FFmpeg
        find_ffmpeg()

        # Логируем настройки
        logger.info(f"Загружено каналов: {len(REQUIRED_CHANNELS)}")
        logger.info(f"Пользователей в БД: {user_db.get_all_users_count()}")

        # Создаем приложение
        request = HTTPXRequest(
            read_timeout=60.0,
            write_timeout=60.0,
            connect_timeout=30.0,
            pool_timeout=30.0,
        )

        application = Application.builder() \
            .token(BOT_TOKEN) \
            .request(request) \
            .build()

        # Регистрация обработчиков
        application.add_handler(CommandHandler("start", start))
        application.add_handler(CommandHandler("admin", admin_command))
        application.add_handler(CommandHandler("channels", channels_command))

        # Обработчики кнопок
        application.add_handler(CallbackQueryHandler(admin_button_handler))

        # Обработчики сообщений
        application.add_handler(
            MessageHandler(filters.TEXT & ~filters.COMMAND, handle_text_message)
        )

        application.add_handler(
            MessageHandler(filters.Sticker.ALL & broadcast_filter, handle_sticker)
        )

        application.add_handler(
            MessageHandler(filters.PHOTO & broadcast_filter, handle_photo_message)
        )

        application.add_handler(MessageHandler(filters.VIDEO, handle_video))

        # Обработчик ошибок
        application.add_error_handler(error_handler)

        # Периодические задачи
        job_queue = application.job_queue
        if job_queue:
            # Проверка подписок каждые 30 минут
            if REQUIRED_CHANNELS:
                job_queue.run_repeating(
                    periodic_subscription_check,
                    interval=1800,
                    first=10
                )

            # Очистка памяти каждые 10 минут
            job_queue.run_repeating(
                periodic_memory_cleanup,
                interval=600,
                first=60
            )

        logger.info("✅ Бот успешно запущен!")
        logger.info(f"🎯 Максимум видео: {MAX_VIDEOS}")
        logger.info(f"📏 Максимальный размер: {MAX_VIDEO_SIZE // (1024 * 1024)}MB")
        logger.info(f"⚙️ FFmpeg: {'✅' if FFMPEG_PATH else '❌'}")
        logger.info(f"🛠 Админ панель: ✅ (ID: {ADMIN_IDS})")
        logger.info(f"📢 Система подписки: ✅ ({len(REQUIRED_CHANNELS)} каналов)")
        logger.info(f"📝 Управление каналами: ✅ (команда /channels)")
        logger.info("🗑️ Автоудаление сообщений: ✅ (оптимизировано)")
        logger.info("🎬 Обработка видео: ✅")
        logger.info(f"📢 Рассылка: ✅ (ВСЕМ пользователям)")
        logger.info("🔔 Уведомления: ✅")
        logger.info("⏰ Увеличенные таймауты: ✅ (60 секунд)")
        logger.info(f"🔄 Периодическая очистка памяти: ✅ (каждые 10 минут)")
        logger.info(f"💾 База данных: ✅ (SQLite)")
        logger.info("📊 Ограниченные структуры данных: ✅ (контроль памяти)")

        # Принудительный сбор мусора перед запуском
        force_garbage_collection()
        log_memory_usage()

        application.run_polling(allowed_updates=Update.ALL_TYPES)

    except Exception as e:
        logger.error(f"❌ Критическая ошибка при запуске бота: {e}", exc_info=True)
    finally:
        # Закрываем БД при завершении
        user_db.close()


if __name__ == "__main__":
    main()