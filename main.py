import asyncio
import gc
import logging
import os
import re
import signal
import time
from logging.handlers import RotatingFileHandler
from typing import List, Optional, Union

from aiohttp import web
from splusthon import SoroushClient
from splusthon.sessions import StringSession

# ==============================================================================
#                              تنظیمات اصلی سورس
# ==============================================================================

# ۱. سشن خود را دقیقاً بین دو علامت نقل‌قول زیر قرار دهید:
SESSION_STRING = os.getenv("SPLUS_SESSION", "1AwASaW0tc2VydmVyLnNwbHVzLmlyAbtBF-41nMQtnSM6WethSPD05eK1Iaw_sPrIUFQUq3yd1ibNO_eu4sCFsRVHyLigrswG55ksFsbnvCE1yGvhM-RcX871e7zrZ_wBACr7r7ga6K1jEhsP_lCl7bpudRvM0lOUzG2utEuGtOXqyQD1xNHgyA7WqSUa8X80Z9RKVUR3dIE3QQoIDnchF-vfM45mC7ciCxTix5iY3aFLQrRCa_xyu6njAANWDrGqfObgYO6UaiEdbn7w0H-wsSSMPdfo_cO_oFgzUf44IwN5OnaFPO4qHUv1OJEphEqh9YiEm8MbaXgjRo9YbEB-IrCqxEXBKWg9b767ecNUOtHAI-AGmGx2
")

# ۲. لیست چت‌آیدی‌های هدف (هر دو آیدی شما اضافه شده است)
CHAT_IDS = [
    -1000022413506,
    -1000020894374,
]

# ۳. سرعت ارسال: هر پیام یک ثانیه
SEND_INTERVAL_SECONDS = 1.0

# ۴. فایل متن پیام
TEXT_FILE_PATH = "nano_txt.txt"

# False = کل متن فایل nano_txt.txt یکجا ارسال می‌شود
# True = فایل خط‌به‌خط خوانده و ارسال می‌شود
SEND_LINE_BY_LINE = False

# ۵. تنظیم وب‌سرور وضعیت (برای اجرای SSH/Terminal در سی‌پنل روی False باشد بهتر است)
ENABLE_HEALTH_SERVER = False
HEALTH_HOST = "0.0.0.0"
HEALTH_PORT = int(os.getenv("PORT", 8080))

# ۶. تنظیمات پایداری و ریکاوری
REQUEST_TIMEOUT_SECONDS = 30.0
MAX_CONSECUTIVE_ERRORS = 3
BASE_RETRY_DELAY = 3.0
MAX_RETRY_DELAY = 60.0

# ==============================================================================
#                           راه‌اندازی سیستم لاگ‌گیری
# ==============================================================================

logger = logging.getLogger("SoroushUltraStable")
logger.setLevel(logging.INFO)
_formatter = logging.Formatter(
    "%(asctime)s | %(levelname)s | %(message)s", datefmt="%Y-%m-%d %H:%M:%S"
)

_file_handler = RotatingFileHandler(
    "bot.log", maxBytes=2 * 1024 * 1024, backupCount=3, encoding="utf-8"
)
_file_handler.setFormatter(_formatter)

_console_handler = logging.StreamHandler()
_console_handler.setFormatter(_formatter)

logger.addHandler(_file_handler)
logger.addHandler(_console_handler)


# ==============================================================================
#                               توابع کمکی
# ==============================================================================


def parse_chat_target(raw_target: Union[int, str]) -> Union[int, str]:
    if isinstance(raw_target, int):
        return raw_target
    cleaned = str(raw_target).strip()
    if re.fullmatch(r"-?\d+", cleaned):
        return int(cleaned)
    return cleaned


def extract_flood_wait(exc: Exception) -> Optional[int]:
    seconds = getattr(exc, "seconds", None)
    if isinstance(seconds, (int, float)) and seconds > 0:
        return int(seconds)
    match = re.search(r"FLOOD_WAIT_(\d+)|wait of (\d+) seconds", str(exc), re.I)
    if match:
        val = match.group(1) or match.group(2)
        return int(val)
    return None


def ensure_text_file_exists(path: str) -> None:
    if not os.path.exists(path):
        try:
            with open(path, "w", encoding="utf-8") as f:
                f.write("سلام! این پیام پیش‌فرض فایل nano_txt.txt است.\n")
            logger.warning("فایل %s وجود نداشت و با متن نمونه ساخته شد.", path)
        except Exception as exc:
            logger.error("خطا در ساخت فایل %s: %s", path, exc)


class TextCache:
    """خواندن ایمن و زنده فایل متن بدون کرش هنگام ویرایش همزمان."""

    def __init__(self, path: str, line_by_line: bool = False) -> None:
        self.path = path
        self.line_by_line = line_by_line
        self._last_mtime: Optional[float] = None
        self._cached_messages: List[str] = []
        self._line_index: int = 0

    def get_next_message(self) -> Optional[str]:
        ensure_text_file_exists(self.path)
        try:
            stat = os.stat(self.path)
            if self._last_mtime != stat.st_mtime:
                with open(self.path, "r", encoding="utf-8") as f:
                    raw = f.read()

                if self.line_by_line:
                    lines = [ln.strip() for ln in raw.splitlines() if ln.strip()]
                    if lines:
                        self._cached_messages = lines
                        self._line_index = 0
                        self._last_mtime = stat.st_mtime
                else:
                    content = raw.strip()
                    if content:
                        self._cached_messages = [content]
                        self._line_index = 0
                        self._last_mtime = stat.st_mtime
        except Exception as exc:
            logger.warning("خطا در خواندن فایل %s (استفاده از کش قبلی): %s", self.path, exc)

        if not self._cached_messages:
            return None

        msg = self._cached_messages[self._line_index % len(self._cached_messages)]
        self._line_index = (self._line_index + 1) % len(self._cached_messages)
        return msg


# ==============================================================================
#                             وضعیت سیستم و وب‌سرور
# ==============================================================================


class BotState:
    def __init__(self) -> None:
        self.start_time = time.time()
        self.sent_count = 0
        self.error_count = 0
        self.reconnect_count = 0
        self.last_success_ts: Optional[float] = None
        self.last_error: str = "None"
        self.running = True


STATE = BotState()


async def start_health_server() -> Optional[web.AppRunner]:
    if not ENABLE_HEALTH_SERVER:
        return None

    async def handle_health(_request: web.Request) -> web.Response:
        uptime = int(time.time() - STATE.start_time)
        payload = {
            "status": "alive",
            "uptime_seconds": uptime,
            "sent_count": STATE.sent_count,
            "error_count": STATE.error_count,
            "reconnect_count": STATE.reconnect_count,
            "last_error": STATE.last_error,
        }
        return web.json_response(payload, status=200)

    try:
        app = web.Application()
        app.router.add_get("/", handle_health)
        app.router.add_get("/health", handle_health)

        runner = web.AppRunner(app)
        await runner.setup()
        site = web.TCPSite(runner, HEALTH_HOST, HEALTH_PORT)
        await site.start()
        logger.info("سرور Health Check روی http://%s:%s فعال شد.", HEALTH_HOST, HEALTH_PORT)
        return runner
    except Exception as exc:
        logger.warning("وب‌سرور وضعیت فعال نشد (تأثیری روی ارسال ربات ندارد): %s", exc)
        return None


# ==============================================================================
#                         موتور ارسال فوق‌پایدار سروش پلاس
# ==============================================================================


class ResilientSoroushSender:
    def __init__(self) -> None:
        self.client: Optional[SoroushClient] = None
        self.targets: List[Union[int, str]] = [parse_chat_target(c) for c in CHAT_IDS]
        self.text_cache = TextCache(TEXT_FILE_PATH, SEND_LINE_BY_LINE)
        self.consecutive_errors = 0
        self.backoff = BASE_RETRY_DELAY
        self.chat_index = 0

    async def _safe_disconnect(self) -> None:
        if self.client is not None:
            try:
                await asyncio.wait_for(self.client.disconnect(), timeout=10.0)
            except Exception:
                pass
            finally:
                self.client = None
                gc.collect()

    async def _ensure_connected(self) -> bool:
        if (
            not SESSION_STRING
            or SESSION_STRING.strip() == ""
            or SESSION_STRING == "PASTE_YOUR_SESSION_STRING_HERE"
        ):
            logger.error("رشته SESSION_STRING تنظیم نشده است!")
            return False

        try:
            if self.client is not None:
                is_conn = (
                    self.client.is_connected()
                    if callable(getattr(self.client, "is_connected", None))
                    else False
                )
                if is_conn:
                    return True

            await self._safe_disconnect()
            STATE.reconnect_count += 1
            logger.info("در حال برقراری اتصال جدید به سروش پلاس...")

            self.client = SoroushClient(StringSession(SESSION_STRING.strip()))
            await asyncio.wait_for(
                self.client.connect(), timeout=REQUEST_TIMEOUT_SECONDS
            )

            authorized = await asyncio.wait_for(
                self.client.is_user_authorized(), timeout=REQUEST_TIMEOUT_SECONDS
            )
            if not authorized:
                logger.error(
                    "سشن نامعتبر یا منقضی شده است! با get_session.py سشن جدید بسازید."
                )
                await self._safe_disconnect()
                return False

            # گرم کردن کش دیالوگ‌ها و چت‌ها برای شناسایی دقیق آیدی‌های عددی
            try:
                await asyncio.wait_for(
                    self.client.get_dialogs(limit=150), timeout=REQUEST_TIMEOUT_SECONDS
                )
            except Exception as dlg_exc:
                logger.debug("خطا در دریافت کش دیالوگ‌ها: %s", dlg_exc)

            for target in self.targets:
                try:
                    await asyncio.wait_for(
                        self.client.get_input_entity(target), timeout=10.0
                    )
                except Exception:
                    pass

            self.backoff = BASE_RETRY_DELAY
            logger.info(
                "اتصال به سروش پلاس برقرار شد. تعداد چت‌های هدف: %d", len(self.targets)
            )
            return True

        except Exception as exc:
            STATE.error_count += 1
            STATE.last_error = str(exc)
            logger.error("خطا در اتصال به سروش پلاس: %s", exc)
            await self._safe_disconnect()
            return False

    async def run(self) -> None:
        if not self.targets:
            logger.error("هیچ چت‌آیدی در CHAT_IDS وارد نشده است!")
            await asyncio.sleep(30)
            return

        cycle_counter = 0

        while STATE.running:
            target = self.targets[self.chat_index % len(self.targets)]
            try:
                connected = await self._ensure_connected()
                if not connected or self.client is None:
                    logger.warning(
                        "اتصال برقرار نیست؛ تلاش مجدد تا %.1f ثانیه دیگر...",
                        self.backoff,
                    )
                    await asyncio.sleep(self.backoff)
                    self.backoff = min(self.backoff * 1.5, MAX_RETRY_DELAY)
                    continue

                message = self.text_cache.get_next_message()
                if not message:
                    logger.warning("فایل %s خالی است. در انتظار متن...", TEXT_FILE_PATH)
                    await asyncio.sleep(max(SEND_INTERVAL_SECONDS, 5.0))
                    continue

                await asyncio.wait_for(
                    self.client.send_message(target, message),
                    timeout=REQUEST_TIMEOUT_SECONDS,
                )

                STATE.sent_count += 1
                STATE.last_success_ts = time.time()
                self.consecutive_errors = 0
                self.backoff = BASE_RETRY_DELAY

                logger.info(
                    "پیام #%d به %s ارسال شد. مکث %.2f ثانیه.",
                    STATE.sent_count,
                    target,
                    SEND_INTERVAL_SECONDS,
                )

                self.chat_index = (self.chat_index + 1) % len(self.targets)

                cycle_counter += 1
                if cycle_counter % 500 == 0:
                    gc.collect()

                await asyncio.sleep(SEND_INTERVAL_SECONDS)

            except asyncio.CancelledError:
                logger.info("تسک ارسال‌کننده متوقف شد.")
                break

            except Exception as exc:
                STATE.error_count += 1
                STATE.last_error = str(exc)
                self.consecutive_errors += 1

                # حرکت به چت بعدی تا یک چت خراب باعث توقف چت دیگر نشود
                self.chat_index = (self.chat_index + 1) % len(self.targets)

                flood_sec = extract_flood_wait(exc)
                if flood_sec is not None:
                    wait_time = flood_sec + 2
                    logger.warning(
                        "محدودیت سرعت سروش پلاس (FloodWait): صبر به مدت %d ثانیه.",
                        wait_time,
                    )
                    await asyncio.sleep(wait_time)
                    continue

                logger.error(
                    "خطا در ارسال به %s (%d/%d): %s",
                    target,
                    self.consecutive_errors,
                    MAX_CONSECUTIVE_ERRORS,
                    exc,
                )

                if (
                    self.consecutive_errors >= MAX_CONSECUTIVE_ERRORS
                    or isinstance(exc, (asyncio.TimeoutError, ConnectionError, OSError))
                ):
                    logger.warning("ریست کامل کلاینت برای بازیابی پایداری...")
                    await self._safe_disconnect()
                    self.consecutive_errors = 0

                await asyncio.sleep(self.backoff)
                self.backoff = min(self.backoff * 1.5, MAX_RETRY_DELAY)

        await self._safe_disconnect()


# ==============================================================================
#                     ناظر اصلی (Watchdog + Supervisor Loop)
# ==============================================================================


async def supervisor() -> None:
    runner = await start_health_server()
    sender = ResilientSoroushSender()

    loop = asyncio.get_running_loop()

    def _stop_handler(*_args) -> None:
        logger.info("سیگنال توقف دریافت شد...")
        STATE.running = False

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, _stop_handler)
        except NotImplementedError:
            pass

    try:
        while STATE.running:
            worker_task = asyncio.create_task(sender.run())
            try:
                await worker_task
            except Exception as exc:
                STATE.error_count += 1
                STATE.last_error = str(exc)
                logger.exception(
                    "خطای بحرانی در ناظر؛ راه‌اندازی مجدد کامل تا ۱۰ ثانیه: %s", exc
                )
                await asyncio.sleep(10)
    finally:
        if runner is not None:
            await runner.cleanup()


if __name__ == "__main__":
    while True:
        try:
            asyncio.run(supervisor())
            if not STATE.running:
                break
        except KeyboardInterrupt:
            logger.info("خروج دستی توسط کاربر.")
            break
        except Exception as fatal_exc:
            logger.exception("کرش در سطح اصلی برنامه؛ ریستارت خودکار: %s", fatal_exc)
            time.sleep(10)
