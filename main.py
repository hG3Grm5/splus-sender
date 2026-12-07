import asyncio, gc, logging, os, re, signal, time
from logging.handlers import RotatingFileHandler
from aiohttp import web
from splusthon import SoroushClient
from splusthon.sessions import StringSession

SESSION_STRING = os.getenv("SPLUS_SESSION", "1AwASaW0tc2VydmVyLnNwbHVzLmlyAbtBF-41nMQtnSM6WethSPD05eK1Iaw_sPrIUFQUq3yd1ibNO_eu4sCFsRVHyLigrswG55ksFsbnvCE1yGvhM-RcX871e7zrZ_wBACr7r7ga6K1jEhsP_lCl7bpudRvM0lOUzG2utEuGtOXqyQD1xNHgyA7WqSUa8X80Z9RKVUR3dIE3QQoIDnchF-vfM45mC7ciCxTix5iY3aFLQrRCa_xyu6njAANWDrGqfObgYO6UaiEdbn7w0H-wsSSMPdfo_cO_oFgzUf44IwN5OnaFPO4qHUv1OJEphEqh9YiEm8MbaXgjRo9YbEB-IrCqxEXBKWg9b767ecNUOtHAI-AGmGx2")
CHAT_IDS = [-1000022413506, -1000020894374]
SEND_INTERVAL_SECONDS = 3.0
TEXT_FILE_PATH = "nano_txt.txt"
SEND_LINE_BY_LINE = False
ENABLE_HEALTH_SERVER = True
HEALTH_HOST = "0.0.0.0"
HEALTH_PORT = int(os.getenv("PORT", 8080))
REQUEST_TIMEOUT_SECONDS = 30.0
MAX_CONSECUTIVE_ERRORS = 3
BASE_RETRY_DELAY = 3.0
MAX_RETRY_DELAY = 60.0

logger = logging.getLogger("SoroushUltraStable")
logger.setLevel(logging.INFO)
fmt = logging.Formatter("%(asctime)s | %(levelname)s | %(message)s", "%Y-%m-%d %H:%M:%S")
fh = RotatingFileHandler("bot.log", maxBytes=2 * 1024 * 1024, backupCount=3, encoding="utf-8")
fh.setFormatter(fmt)
ch = logging.StreamHandler()
ch.setFormatter(fmt)
logger.addHandler(fh)
logger.addHandler(ch)

class BotState:
    start_time = time.time()
    sent_count = 0
    error_count = 0
    reconnect_count = 0
    last_error = "None"
    running = True

STATE = BotState()

def parse_target(t):
    if isinstance(t, int):
        return t
    s = str(t).strip()
    return int(s) if re.fullmatch(r"-?\d+", s) else s

def extract_flood_wait(exc):
    sec = getattr(exc, "seconds", None)
    if isinstance(sec, (int, float)) and sec > 0:
        return int(sec)
    m = re.search(r"FLOOD_WAIT_(\d+)|wait of (\d+) seconds", str(exc), re.I)
    return int(m.group(1) or m.group(2)) if m else None

class TextCache:
    def __init__(self, path, line_by_line=False):
        self.path, self.line_by_line = path, line_by_line
        self._mtime, self._msgs, self._idx = None, [], 0

    def get_next(self):
        if not os.path.exists(self.path):
            with open(self.path, "w", encoding="utf-8") as f:
                f.write("سلام! پیام پیش‌فرض.\n")
        try:
            st = os.stat(self.path)
            if self._mtime != st.st_mtime:
                with open(self.path, "r", encoding="utf-8") as f:
                    raw = f.read()
                msgs = [ln.strip() for ln in raw.splitlines() if ln.strip()] if self.line_by_line else ([raw.strip()] if raw.strip() else [])
                if msgs:
                    self._msgs, self._idx, self._mtime = msgs, 0, st.st_mtime
        except Exception as e:
            logger.warning("خطا در خواندن فایل: %s", e)
        if not self._msgs:
            return None
        msg = self._msgs[self._idx % len(self._msgs)]
        self._idx = (self._idx + 1) % len(self._msgs)
        return msg

async def start_health_server():
    if not ENABLE_HEALTH_SERVER:
        return None
    async def handle(_req):
        return web.json_response({"status": "alive", "uptime": int(time.time() - STATE.start_time), "sent": STATE.sent_count, "errors": STATE.error_count})
    try:
        app = web.Application()
        app.router.add_get("/", handle)
        app.router.add_get("/health", handle)
        runner = web.AppRunner(app)
        await runner.setup()
        await web.TCPSite(runner, HEALTH_HOST, HEALTH_PORT).start()
        logger.info("سرور Health Check روی http://%s:%s فعال شد.", HEALTH_HOST, HEALTH_PORT)
        return runner
    except Exception as e:
        logger.warning("وب‌سرور فعال نشد: %s", e)
        return None

class Sender:
    def __init__(self):
        self.client = None
        self.targets = [parse_target(c) for c in CHAT_IDS]
        self.cache = TextCache(TEXT_FILE_PATH, SEND_LINE_BY_LINE)
        self.errs, self.backoff, self.idx = 0, BASE_RETRY_DELAY, 0

    async def disconnect(self):
        if self.client is not None:
            try:
                await asyncio.wait_for(self.client.disconnect(), timeout=10.0)
            except Exception:
                pass
            self.client = None
            gc.collect()

    async def ensure_connected(self):
        try:
            if self.client is not None and callable(getattr(self.client, "is_connected", None)) and self.client.is_connected():
                return True
            await self.disconnect()
            STATE.reconnect_count += 1
            logger.info("در حال اتصال به سروش پلاس...")
            self.client = SoroushClient(StringSession(SESSION_STRING.strip()))
            await asyncio.wait_for(self.client.connect(), timeout=REQUEST_TIMEOUT_SECONDS)
            if not await asyncio.wait_for(self.client.is_user_authorized(), timeout=REQUEST_TIMEOUT_SECONDS):
                logger.error("سشن نامعتبر یا منقضی شده است!")
                await self.disconnect()
                return False
            try:
                await asyncio.wait_for(self.client.get_dialogs(limit=150), timeout=REQUEST_TIMEOUT_SECONDS)
            except Exception:
                pass
            for t in self.targets:
                try:
                    await asyncio.wait_for(self.client.get_input_entity(t), timeout=10.0)
                except Exception:
                    pass
            self.backoff = BASE_RETRY_DELAY
            logger.info("اتصال به سروش پلاس برقرار شد. تعداد چت‌ها: %d", len(self.targets))
            return True
        except Exception as e:
            STATE.error_count += 1
            STATE.last_error = str(e)
            logger.error("خطا در اتصال: %s", e)
            await self.disconnect()
            return False

    async def run(self):
        c = 0
        while STATE.running:
            target = self.targets[self.idx % len(self.targets)]
            try:
                if not await self.ensure_connected() or self.client is None:
                    await asyncio.sleep(self.backoff)
                    self.backoff = min(self.backoff * 1.5, MAX_RETRY_DELAY)
                    continue
                msg = self.cache.get_next()
                if not msg:
                    await asyncio.sleep(5.0)
                    continue
                await asyncio.wait_for(self.client.send_message(target, msg), timeout=REQUEST_TIMEOUT_SECONDS)
                STATE.sent_count += 1
                self.errs, self.backoff = 0, BASE_RETRY_DELAY
                logger.info("پیام #%d به %s ارسال شد.", STATE.sent_count, target)
                self.idx = (self.idx + 1) % len(self.targets)
                c += 1
                if c % 500 == 0:
                    gc.collect()
                await asyncio.sleep(SEND_INTERVAL_SECONDS)
            except asyncio.CancelledError:
                break
            except Exception as e:
                STATE.error_count += 1
                STATE.last_error = str(e)
                self.errs += 1
                self.idx = (self.idx + 1) % len(self.targets)
                fw = extract_flood_wait(e)
                if fw is not None:
                    logger.warning("FloodWait: صبر %d ثانیه.", fw + 2)
                    await asyncio.sleep(fw + 2)
                    continue
                logger.error("خطا در ارسال به %s: %s", target, e)
                if self.errs >= MAX_CONSECUTIVE_ERRORS or isinstance(e, (asyncio.TimeoutError, ConnectionError, OSError)):
                    await self.disconnect()
                    self.errs = 0
                await asyncio.sleep(self.backoff)
                self.backoff = min(self.backoff * 1.5, MAX_RETRY_DELAY)
        await self.disconnect()

async def supervisor():
    runner = await start_health_server()
    sender = Sender()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, lambda: setattr(STATE, "running", False))
        except NotImplementedError:
            pass
    try:
        while STATE.running:
            await sender.run()
    finally:
        if runner:
            await runner.cleanup()

if __name__ == "__main__":
    while STATE.running:
        try:
            asyncio.run(supervisor())
        except KeyboardInterrupt:
            break
        except Exception as e:
            logger.exception("ریستارت خودکار: %s", e)
            time.sleep(10)
