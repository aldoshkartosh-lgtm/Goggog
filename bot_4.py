"""Монитор цен StarPets -> Telegram (оптимизирован для Render Free: async + aiohttp, 100+ петов).

Бот следит за страницами питомцев и пишет, когда лучшая цена на странице
попала в диапазон «от–до». Ничего не покупает.

Переменные окружения (Render -> Environment):
  BOT_TOKEN      токен бота от @BotFather (обязательно)
  CHAT_ID        твой chat id (можно несколько через запятую; первый = владелец)
  INTERVAL       пауза между проверками, сек (по умолчанию 20, минимум 10)
  CONCURRENCY    сколько страниц качать одновременно (по умолчанию 32, максимум 64; также читает FETCH_WORKERS)
  DATA_DIR       папка для config.json (по умолчанию текущая)
  SELF_PING      1/0: встроенный будильник раз в 4.5 мин, чтобы Render Free не засыпал (по умолчанию 1)
  PING_URL       доп. ссылки для будильника через запятую (например, URL второго бота)
  SECRET_CMD     скрытая команда меню отключения (по умолчанию /andrewgay)
"""
import os
import re
import json
import time
import signal
import random
import asyncio
import logging
from urllib.parse import urljoin, urlparse

import aiohttp

BOT_TOKEN = os.environ["BOT_TOKEN"]
OWNER_IDS = [x for x in re.split(r"[,\s]+", os.environ.get("CHAT_ID", "")) if x]
INTERVAL = max(10, int(os.environ.get("INTERVAL", "20")))
PORT = int(os.environ.get("PORT", "10000"))
DATA_DIR = os.environ.get("DATA_DIR", ".")
CONFIG_PATH = os.path.join(DATA_DIR, "config.json")
SECRET_CMD = os.environ.get("SECRET_CMD", "/andrewgay").lower()
FAIL_LIMIT = 5
CONCURRENCY = max(1, min(64, int(os.environ.get("CONCURRENCY") or os.environ.get("FETCH_WORKERS") or "32")))
CACHE_TTL = INTERVAL + 30
LIST_PER_PAGE = 20

BASE = "https://starpets.gg/ru/adopt-me/shop/pet"
DEFAULT_ITEMS = [
    {"name": "Arctic Fox (Full-Grown)", "url": f"{BASE}/arctic_fox/2495", "min": 1, "max": 215, "on": True},
    {"name": "Kangaroo (Full-Grown)", "url": f"{BASE}/kangaroo/5897", "min": 1, "max": 550, "on": True},
    {"name": "Flamingo", "url": f"{BASE}/flamingo/3721", "min": 1, "max": 545, "on": True},
]

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Linux; Android 14) AppleWebKit/537.36 "
                  "(KHTML, like Gecko) Chrome/131.0 Mobile Safari/537.36",
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "ru-RU,ru;q=0.9,en-US;q=0.8,en;q=0.7",
    "Accept-Encoding": "gzip, deflate",
    "Cache-Control": "no-cache",
}

PRICE_RE = re.compile(r"[Цц]ен[аы] от\s*([\d\s.,]+?)\s*₽")
NAME_RE = re.compile(r"Купить\s+(.+?)\s+в Adopt Me")
URL_RE = re.compile(r"^https://(www\.)?starpets\.gg/\S+$")
PING_URL_RE = re.compile(r"^https?://[^\s/$.?#].[^\s]*$", re.I)
TAG_RE = re.compile(r"<[^>]+>")
BEST_RE = re.compile(r"Лучшая цена\s*([\d\s.,]+?)\s*₽")
USD_BEST_RE = re.compile(r"Лучшая цена\s*(?:\$\s*([\d.,]+)|([\d.,]+)\s*\$)")
TITLE_USD_RE = re.compile(r"[Цц]ена от\s*\$\s*([\d.,]+)")
OFFER_RE = re.compile(r'itemprop="price"\s+content="([\d.]+)"\s*>\s*<meta itemprop="priceCurrency" content="([A-Z]+)"')
NUXT_WRAP = ("Reactive", "ShallowReactive", "Ref", "ShallowRef", "EmptyRef", "EmptyShallowRef")

BLOCK_MARKS = ("Just a moment", "cf-chl", "Attention Required", "Checking your browser")
NORMAL_AGES = ["Newborn", "Junior", "Pre-Teen", "Teen", "Post-Teen", "Full-Grown"]
NEON_AGES = ["Reborn", "Twinkle", "Sparkle", "Flare", "Sunshine", "Luminous"]
AGE_ORDER = NORMAL_AGES + NEON_AGES
AGE_NAMES = set(AGE_ORDER)
VERSIONS = ["DEF", "F", "R", "FR"]

A_TAG_RE = re.compile(r"<a\b([^>]*)>", re.I)
ANCHOR_RE = re.compile(r"<a\b[^>]*?href=[\"']([^\"']+)[\"'][^>]*>(.*?)</a>", re.S | re.I)
VER_EL_RE = re.compile(r"<(?:a|button|div|span|label|li)\b([^>]*)>\s*(?:<[^>]+>\s*)*(Flyable|Rideable)\b", re.I)
SEL_RE = re.compile(
    r"(?:^|[\s\"'_:-])(?<!not-)(?<!non-)(?:is[-_])?(?:active|selected|checked|current|chosen|pressed|toggled|enabled|on|true)(?=$|[\s\"'_:-])",
    re.I,
)
ATTR_RE = re.compile(r"(?:class|data-[\w-]+|aria-[\w-]+)=[\"']([^\"']*)[\"']", re.I)
ARIA_RE = re.compile(r"aria-(?:pressed|selected|current|checked)=[\"'](?:true|page)", re.I)

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
log = logging.getLogger("monitor")

cfg = {}
prices = {}          # id -> (цена или None, время, возраст, res)
alerted = {}         # id -> (url, цена)
fails = {}           # id -> ошибок подряд
fail_notified = set()
states = {}          # chat -> ожидаемый ввод
requested = {}       # chat -> имя, запросившего доступ
inflight = {}        # url -> идущая сейчас загрузка
live = set()         # сообщения, где сейчас обновляется список цен

STORE_NAME = "starpets_config.json"
cfg_dirty = asyncio.Event()
tg_state = {"mid": None, "last": None, "ready": True}
ping_stats = {"in_ok": 0, "in_last": 0.0, "out": {}}  # url -> (ok: bool, info: str, ts: float)


class AdaptiveLimiter:
    """Адаптивный лимитер параллельных запросов: держит высокую скорость и мягко снижает её при 429/403."""

    def __init__(self, initial: int, minimum: int = 4):
        self.max_limit = max(1, initial)
        self.min_limit = max(1, min(minimum, self.max_limit))
        self.limit = self.max_limit
        self.active = 0
        self._ok_streak = 0
        self._last_drop = 0.0
        self._cond = asyncio.Condition()

    async def __aenter__(self):
        async with self._cond:
            while self.active >= self.limit:
                await self._cond.wait()
            self.active += 1
        return self

    async def __aexit__(self, exc_type, exc, tb):
        async with self._cond:
            self.active -= 1
            self._cond.notify(1)

    async def on_success(self):
        if self.limit >= self.max_limit:
            return
        self._ok_streak += 1
        if self._ok_streak >= 25:
            self._ok_streak = 0
            async with self._cond:
                if self.limit < self.max_limit:
                    self.limit += 1
                    self._cond.notify(1)

    async def on_throttle(self):
        now = time.time()
        if now - self._last_drop < 2.0:
            return
        self._last_drop = now
        self._ok_streak = 0
        async with self._cond:
            self.limit = max(self.min_limit, self.limit // 2)


web_session: aiohttp.ClientSession | None = None
tg_session: aiohttp.ClientSession | None = None
fetch_sem: AdaptiveLimiter | None = None
user_sem: asyncio.Semaphore | None = None  # ссылки от людей не стоят в очереди за мониторингом
throttled_at = 0.0                         # когда сайт последний раз притормозил нас
stats = {"fast": 0, "full": 0}


def to_num(s):
    return float(s.replace(" ", "").replace("\xa0", "").replace(",", "."))


def dump_cfg(d):
    return json.dumps(d, ensure_ascii=False, indent=1).encode("utf-8")


# ---------- Telegram API ----------
async def api(method, **params):
    assert tg_session is not None
    data = {k: str(v) for k, v in params.items() if v is not None}
    req_timeout = aiohttp.ClientTimeout(total=int(params.get("timeout", 10)) + 12, connect=5)
    async with tg_session.post(
        f"https://api.telegram.org/bot{BOT_TOKEN}/{method}",
        data=data,
        timeout=req_timeout,
    ) as r:
        try:
            j = await r.json(content_type=None)
        except Exception:
            r.raise_for_status()
            raise
    if not j.get("ok"):
        raise RuntimeError(j.get("description", "telegram error"))
    return j["result"]


async def api_file(method, field, payload: bytes, **params):
    assert tg_session is not None
    form = aiohttp.FormData()
    for k, v in params.items():
        if v is not None:
            form.add_field(k, str(v))
    form.add_field(field, payload, filename=STORE_NAME, content_type="application/json")
    async with tg_session.post(
        f"https://api.telegram.org/bot{BOT_TOKEN}/{method}",
        data=form,
        timeout=aiohttp.ClientTimeout(total=30, connect=5),
    ) as r:
        j = await r.json(content_type=None)
    if not j.get("ok"):
        raise RuntimeError(j.get("description", "telegram error"))
    return j["result"]


async def send(chat, text, kb=None):
    try:
        await api(
            "sendMessage",
            chat_id=chat,
            text=text,
            disable_web_page_preview="true",
            reply_markup=json.dumps(kb) if kb else None,
        )
        return True
    except Exception as e:
        log.warning("send %s: %s", chat, e)
        return False


async def edit(chat, mid, text, kb=None):
    try:
        await api(
            "editMessageText",
            chat_id=chat,
            message_id=mid,
            text=text,
            disable_web_page_preview="true",
            reply_markup=json.dumps(kb) if kb else None,
        )
    except Exception as e:
        if "not modified" in str(e):
            return
        log.warning("edit: %s", e)
        await send(chat, text, kb)


def btn(text, data):
    return {"text": text, "callback_data": data}


# ---------- Конфиг и бэкап в Telegram ----------
async def tg_restore():
    """Достаёт настройки из закреплённого файла в чате с владельцем."""
    assert tg_session is not None
    chat = OWNER_IDS[0] if OWNER_IDS else None
    if not chat:
        return None, "none"
    for _ in range(3):
        try:
            pin = (await api("getChat", chat_id=chat)).get("pinned_message") or {}
            doc = pin.get("document") or {}
            if doc.get("file_name") != STORE_NAME:
                return None, "none"
            f = await api("getFile", file_id=doc["file_id"])
            async with tg_session.get(
                f"https://api.telegram.org/file/bot{BOT_TOKEN}/{f['file_path']}",
                timeout=aiohttp.ClientTimeout(total=20, connect=5),
            ) as r:
                r.raise_for_status()
                data = await r.json(content_type=None)
            if not isinstance(data, dict) or "items" not in data:
                return None, "none"
            if not isinstance(data.get("users"), dict):
                data["users"] = {}
            tg_state["mid"] = pin["message_id"]
            tg_state["last"] = dump_cfg(data)
            return data, "ok"
        except Exception as e:
            log.warning("tg_restore: %s", e)
            await asyncio.sleep(1.5)
    return None, "error"


async def tg_upload():
    """Кладёт актуальные настройки в закреплённый файл (правит его, новых сообщений не плодит)."""
    chat = OWNER_IDS[0] if OWNER_IDS else None
    if not chat:
        return
    payload = dump_cfg(cfg)
    if payload == tg_state["last"]:
        return
    if tg_state["mid"]:
        try:
            await api_file(
                "editMessageMedia",
                "f",
                payload,
                chat_id=chat,
                message_id=tg_state["mid"],
                media=json.dumps({"type": "document", "media": "attach://f"}),
            )
            tg_state["last"] = payload
            return
        except Exception as e:
            if "not modified" in str(e):
                tg_state["last"] = payload
                return
            log.warning("tg edit: %s", e)
            tg_state["mid"] = None
    m = await api_file(
        "sendDocument",
        "document",
        payload,
        chat_id=chat,
        disable_notification="true",
        caption="🔒 Резервная копия настроек бота. Не удаляй и не открепляй это сообщение.",
    )
    await api("pinChatMessage", chat_id=chat, message_id=m["message_id"], disable_notification="true")
    tg_state["mid"] = m["message_id"]
    tg_state["last"] = payload


async def tg_writer():
    while True:
        await cfg_dirty.wait()
        await asyncio.sleep(2.5)
        cfg_dirty.clear()
        try:
            if not tg_state["ready"]:
                data, st = await tg_restore()
                if st == "ok":
                    cfg.clear()
                    cfg.update(data)
                    tg_state["ready"] = True
                    continue
                if st == "error":
                    cfg_dirty.set()
                    await asyncio.sleep(30)
                    continue
                tg_state["ready"] = True
            await tg_upload()
        except Exception as e:
            log.warning("tg_upload: %s", e)
            cfg_dirty.set()
            await asyncio.sleep(20)


async def load_cfg():
    global cfg
    try:
        with open(CONFIG_PATH, encoding="utf-8") as f:
            cfg = json.load(f)
        if not isinstance(cfg.get("users"), dict):
            cfg["users"] = {}
        return
    except Exception:
        pass
    data, st = await tg_restore()
    if data:
        cfg = data
        log.info("настройки восстановлены из Telegram")
        save_cfg()
        return
    if st == "error":
        tg_state["ready"] = False
    items = []
    for n, it in enumerate(DEFAULT_ITEMS, 1):
        d = dict(it)
        d["id"] = n
        items.append(d)
    cfg = {"owner": "", "users": {}, "notify": True, "next_id": len(items) + 1, "items": items}
    save_cfg()


def save_cfg():
    try:
        os.makedirs(DATA_DIR, exist_ok=True)
        tmp = CONFIG_PATH + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(cfg, f, ensure_ascii=False, indent=1)
        os.replace(tmp, CONFIG_PATH)
    except Exception as e:
        log.warning("save_cfg: %s", e)
    cfg_dirty.set()


# ---------- Пользователи и скрытое меню ----------
def owner():
    return OWNER_IDS[0] if OWNER_IDS else cfg.get("owner", "")


def allowed_ids():
    ids = {str(owner())} | set(OWNER_IDS[1:]) | set(cfg.get("users", {}).keys())
    ids.discard("")
    return ids


def is_admin(chat):
    return str(chat) == str(owner())


def is_user(chat):
    return str(chat) in allowed_ids()


def off_left(key):
    offs = cfg.setdefault("off", {})
    off = offs.get(key, 0)
    if not off:
        return None
    if off == -1:
        return -1
    left = off - time.time()
    if left <= 0:
        offs.pop(key, None)
        save_cfg()
        return None
    return left


def set_off(key, minutes):
    cfg.setdefault("off", {})[key] = -1 if minutes is None else time.time() + minutes * 60
    save_cfg()


def clear_off(key):
    cfg.setdefault("off", {}).pop(key, None)
    save_cfg()


def blocked(chat):
    if off_left(str(chat)) is not None:
        return True
    return not is_admin(chat) and off_left("all") is not None


def fmt_left(sec):
    m = int(sec // 60) + (1 if sec % 60 else 0)
    d, m = divmod(m, 1440)
    h, m = divmod(m, 60)
    parts = ([f"{d} д"] if d else []) + ([f"{h} ч"] if h else []) + ([f"{m} мин"] if m or not (d or h) else [])
    return " ".join(parts)


def off_text(key):
    st = off_left(key)
    if st is None:
        return "работает"
    return "ОТКЛЮЧЕН навсегда" if st == -1 else f"ОТКЛЮЧЕН, осталось {fmt_left(st)}"


def user_label(key):
    if key == "all":
        return "Все, кроме владельца"
    if key == str(owner()):
        return f"👑 Владелец {key}"
    return f"{cfg.get('users', {}).get(key, '')} {key}".strip()


def all_user_ids():
    ids = [str(owner())] + list(OWNER_IDS[1:]) + list(cfg.get("users", {}).keys())
    out = []
    for u in ids:
        if u and u not in out:
            out.append(u)
    return out


def hidden_view():
    rows = [[btn(f"{'🔴' if off_left('all') is not None else '🟢'} Все, кроме владельца", "g:u:all")]]
    for uid in all_user_ids():
        rows.append([btn(f"{'🔴' if off_left(uid) is not None else '🟢'} {user_label(uid)}", f"g:u:{uid}")])
    rows.append([btn("🔄 Обновить", "g:ref"), btn("✖️ Закрыть", "g:close")])
    text = (
        "🔒 Скрытое меню\n\nВыбери, кого отключить. 🔴 отключен, 🟢 работает.\n"
        "Пока человек отключен, бот молчит для него: не отвечает на команды и кнопки "
        "и не шлёт уведомления, как будто сервер не работает. Отключить можно и владельца."
    )
    return text, {"inline_keyboard": rows}


def user_view(key):
    text = f"{user_label(key)}\nСтатус: {off_text(key)}\n\nНа сколько отключить? 1 единица = 1 минута."
    kb = {
        "inline_keyboard": [
            [btn("10 мин", f"g:t:{key}:10"), btn("60 мин", f"g:t:{key}:60"), btn("1 день", f"g:t:{key}:1440")],
            [btn("♾ Навсегда", f"g:t:{key}:inf"), btn("✍️ Свой срок (мин)", f"g:c:{key}")],
            [btn("✅ Включить", f"g:t:{key}:on")],
            [btn("⬅️ Назад", "g:ref")],
        ]
    }
    return text, kb


async def notify_all(text):
    targets = [uid for uid in allowed_ids() if not blocked(uid)]
    if not targets:
        return 0
    results = await asyncio.gather(*(send(uid, text) for uid in targets))
    return sum(1 for ok in results if ok)


def notify_reason(it):
    p = prices.get(it["id"])
    if not cfg.get("notify", True):
        return "общий 🔔 выключен в главном меню"
    if not it.get("on", True):
        return "слежение за этим питомцем выключено"
    if not owner():
        return "не задан владелец (напиши боту /start или задай CHAT_ID)"
    if not p:
        return "ещё не проверял, подожди проверку"
    price = p[0]
    if price is None:
        return "сейчас нет в продаже"
    if not (it["min"] <= price <= it["max"]):
        return f"цена {price:g} ₽ вне диапазона {it['min']:g}–{it['max']:g}"
    k = alerted.get(it["id"])
    if k and k[1] == price:
        return "цена в диапазоне, уведомление уже отправлено (новое придёт, когда цена изменится)"
    return "цена в диапазоне, придёт при ближайшей проверке"


def get_item(iid):
    for it in cfg["items"]:
        if it["id"] == iid:
            return it
    return None


# ---------- Загрузка и быстрый парсинг сайта ----------
async def request(url, read, sem=None):
    global throttled_at
    assert web_session is not None and fetch_sem is not None
    limiter = sem or fetch_sem
    async with limiter:
        for attempt in range(2):
            try:
                async with web_session.get(url, params={"currency": "RUB"}) as r:
                    if r.status >= 400:
                        text = await r.text(errors="replace")
                        if r.status in (403, 429, 503):
                            throttled_at = time.time()
                            if limiter is fetch_sem:
                                await fetch_sem.on_throttle()
                        if r.status in (403, 429, 503) and any(m in text[:4000] for m in BLOCK_MARKS):
                            raise RuntimeError(f"сайт блокирует запрос (HTTP {r.status})")
                        r.raise_for_status()
                    res = await read(r)
                    if limiter is fetch_sem:
                        await fetch_sem.on_success()
                    return res
            except (asyncio.TimeoutError, aiohttp.ClientError):
                if attempt:
                    raise
                await asyncio.sleep(0.35)


async def get_html(url, sem=None):
    return await request(url, lambda r: r.text(errors="replace"), sem)


async def read_price(r):
    """Цена есть в <title> в начале страницы: нашли и не парсим тело, сохраняя Keep-Alive сокет."""
    buf = bytearray()
    looking = True
    price = None
    drained = 0
    async for chunk in r.content.iter_any():
        if looking:
            start = max(0, len(buf) - 10)
            buf += chunk
            end = buf.find(b"</title>", start)
            if end >= 0:
                looking = False
                m = PRICE_RE.search(buf[:end].decode("utf-8", "replace"))
                p = to_num(m.group(1)) if m else 0
                if p > 0:
                    price = p
                    buf.clear()
                    continue
        elif price is not None:
            drained += len(chunk)
            if drained > 65536:
                r.close()
                stats["fast"] += 1
                return price, True
        else:
            buf += chunk
    if price is not None:
        stats["fast"] += 1
        return price, True
    stats["full"] += 1
    return parse_html(buf.decode("utf-8", "replace"), need_name=False)[1], False


def price_task(url):
    """Одна загрузка на адрес: повторы и одновременные проверки ждут тот же результат."""
    task = inflight.get(url)
    if task is None:
        task = inflight[url] = asyncio.create_task(request(url, read_price))
        task.add_done_callback(lambda _: inflight.pop(url, None))
    return task


def rate():
    try:
        return float(cfg.get("rate") or os.environ.get("RUB_PER_USD", "81"))
    except Exception:
        return 81.0


RATE_SOURCES = [
    ("ЦБ РФ", "https://www.cbr-xml-daily.ru/daily_json.js", lambda j: j["Valute"]["USD"]["Value"]),
    ("open.er-api.com", "https://open.er-api.com/v6/latest/USD", lambda j: j["rates"]["RUB"]),
]
RATE_TTL = 3600
rate_info = {"ts": 0.0, "src": ""}


async def refresh_rate(force=False):
    assert web_session is not None
    if not cfg.get("rate_auto", True):
        return
    if not force and time.time() - rate_info["ts"] < RATE_TTL:
        return
    for src, url, getter in RATE_SOURCES:
        try:
            async with web_session.get(url, timeout=aiohttp.ClientTimeout(total=8, connect=3)) as r:
                r.raise_for_status()
                raw = await r.text()
            v = float(getter(json.loads(raw)))
            if 20 < v < 500:
                cfg["rate"] = round(v, 2)
                rate_info.update(ts=time.time(), src=src)
                save_cfg()
                log.info("курс %s: %s", src, v)
                return
        except Exception as e:
            log.warning("курс %s: %s", src, e)
    rate_info["ts"] = time.time() - RATE_TTL + 300


def nuxt_data(html):
    idx = html.find('id="__NUXT_DATA__"')
    if idx < 0:
        return None
    start = html.find(">", idx)
    if start < 0:
        return None
    end = html.find("</script>", start + 1)
    if end < 0:
        return None
    try:
        return json.loads(html[start + 1:end])
    except Exception:
        return None


def nuxt_resolve(data, i, depth=0):
    if depth > 4 or not isinstance(i, int) or isinstance(i, bool) or not 0 <= i < len(data):
        return i
    v = data[i]
    if isinstance(v, dict):
        return {k: nuxt_resolve(data, x, depth + 1) for k, x in v.items()}
    if isinstance(v, list):
        if len(v) > 1 and isinstance(v[0], str) and v[0] in NUXT_WRAP:
            return nuxt_resolve(data, v[1], depth + 1)
        return [nuxt_resolve(data, x, depth + 1) for x in v[:20]]
    return v


def nuxt_find(data, key):
    for v in data:
        if isinstance(v, dict) and key in v:
            return {k: nuxt_resolve(data, x) for k, x in v.items()}
    return None


def nuxt_price(html):
    data = nuxt_data(html)
    if not data:
        return None
    rec = nuxt_find(data, "minPrice")
    if not rec:
        return None
    p = rec.get("minPrice")
    if isinstance(p, bool) or not isinstance(p, (int, float)) or p <= 0:
        return None
    cur = rec.get("currency")
    return float(p), (cur if isinstance(cur, str) else "USD")


def nuxt_version(html, url):
    data = nuxt_data(html)
    if not data:
        return None
    m = re.search(r"/(\d+)/?$", urlparse(url).path)
    pid = int(m.group(1)) if m else None
    rec = None
    for v in data:
        if isinstance(v, dict) and "features" in v and "minPrice" in v:
            r = {k: nuxt_resolve(data, x) for k, x in v.items()}
            if pid is None or r.get("id") == pid:
                rec = r
                break
    if not rec:
        return None
    feats = {}
    for f in rec.get("features") or []:
        if isinstance(f, dict) and isinstance(f.get("key"), str):
            feats[f["key"]] = f.get("value")
    if "flyable" not in feats and "rideable" not in feats:
        return None

    def on(x):
        return str(x).strip().lower() in ("true", "1", "yes")

    f, r = on(feats.get("flyable")), on(feats.get("rideable"))
    code = "FR" if f and r else "F" if f else "R" if r else "DEF"
    pump = str(feats.get("pumping", "")).lower()
    pre = "M" if "mega" in pump else "N" if "neon" in pump else ""
    return f"{pre}-{code}" if pre else code


def find_usd(html):
    """Быстрый поиск цены в долларах без прогона regex по всей странице."""
    idx = html.find("Лучшая цена")
    if idx >= 0:
        snippet = TAG_RE.sub(" ", html[idx:idx + 350])
        m = USD_BEST_RE.search(snippet)
        if m:
            return to_num(m.group(1) or m.group(2))
    offers = [float(p) for p, c in OFFER_RE.findall(html) if c == "USD"]
    if offers:
        return min(offers)
    m = TITLE_USD_RE.search(html[:35000]) or TITLE_USD_RE.search(html)
    if m:
        return to_num(m.group(1))
    return None


def parse_html(html, need_name=True):
    """Быстрый парсер: сначала проверяет <head> (первые 35 КБ), избегая тяжёлых операций."""
    head = html[:35000]
    if any(m in head[:4000] for m in BLOCK_MARKS):
        raise RuntimeError("сайт отдал страницу проверки вместо данных")

    name = None
    if need_name:
        nm = NAME_RE.search(head) or NAME_RE.search(html)
        name = nm.group(1).strip() if nm else None

    price = None
    pm = PRICE_RE.search(head) or PRICE_RE.search(html)
    if pm:
        price = to_num(pm.group(1))

    if price is None:
        idx = html.find("Лучшая цена")
        if idx >= 0:
            snippet = TAG_RE.sub(" ", html[idx:idx + 350])
            bm = BEST_RE.search(snippet)
            if bm:
                price = to_num(bm.group(1))

    if price is None:
        np_ = nuxt_price(html)
        if np_:
            val, cur = np_
            price = round(val if cur.upper() in ("RUB", "₽") else val * rate(), 2)

    if price is None:
        usd = find_usd(html)
        if usd is not None:
            price = round(usd * rate(), 2)

    if price is not None and price <= 0:
        price = None

    if price is None and (not need_name or name is None):
        if not need_name:
            nm = NAME_RE.search(head)
            if nm:
                return nm.group(1).strip(), None
        raise RuntimeError("страница без данных (сайт отдал заглушку без цен)")
    return name, price


def item_pages(it):
    return [tuple(p) for p in it.get("ages") or []] or [("", it["url"])]


async def fetch_many(items):
    """Качает страницы всех питомцев и всех их возрастов одновременно по keep-alive пулу."""
    tasks = [(it["id"], age, u) for it in items for age, u in item_pages(it)]
    if not tasks:
        return {}

    urls = list(dict.fromkeys(t[2] for t in tasks))
    outs = dict(zip(urls, await asyncio.gather(*(price_task(u) for u in urls), return_exceptions=True)))
    res, errs = {}, {}
    for iid, age, u in tasks:
        o = outs[u]
        if isinstance(o, BaseException):
            errs[iid] = o
            log.warning("%s %s: %s", iid, age, o)
        else:
            res.setdefault(iid, []).append((age, u, o[0]))
    return {
        it["id"]: (res.get(it["id"]) or errs.get(it["id"]) or RuntimeError("нет страниц"))
        for it in items
    }


def is_sel(attrs):
    cls = " ".join(ATTR_RE.findall(attrs))
    return bool(SEL_RE.search(cls) or ARIA_RE.search(attrs))


def detect_version(html, url):
    v = nuxt_version(html, url)
    if v:
        return v
    path = urlparse(url).path
    calibrated = False
    for m in A_TAG_RE.finditer(html):
        attrs = m.group(1)
        h = re.search(r"href=[\"']([^\"']+)", attrs)
        if h and urlparse(h.group(1)).path == path and is_sel(attrs):
            calibrated = True
            break
    flags = {}
    for m in VER_EL_RE.finditer(html):
        name = m.group(2).lower()
        flags[name] = flags.get(name, False) or is_sel(m.group(1))
    if not calibrated or not flags:
        return None
    f, r = flags.get("flyable", False), flags.get("rideable", False)
    if not (f or r):
        return None
    return "FR" if f and r else "F" if f else "R"


def vtag(it):
    v = it.get("ver")
    return f" [{v}]" if v and v != "?" else ""


def needs_ver(it):
    return not it.get("ver_manual") and it.get("ver_v") != 2


async def ensure_version(it):
    if not needs_ver(it):
        return
    try:
        html = await get_html(it["url"])
    except Exception as e:
        log.warning("ver %s: %s", it.get("name"), e)
        return
    v = detect_version(html, it["url"])
    if it in cfg["items"] and needs_ver(it):
        it["ver"] = v or "?"
        it["ver_v"] = 2
        save_cfg()


def min_of(res):
    priced = [r for r in res if r[2] is not None]
    return min(priced, key=lambda r: r[2]) if priced else None


def best_of(it, res):
    priced = [r for r in res if r[2] is not None]
    if not priced:
        return None
    inr = [r for r in priced if it["min"] <= r[2] <= it["max"]]
    return min(inr or priced, key=lambda r: r[2])


def extract_ages(html, url):
    m = re.search(r"/shop/pet/([^/]+)/\d+", url)
    if not m:
        return []
    slug = m.group(1)
    found = {}
    for a in ANCHOR_RE.finditer(html):
        href = a.group(1).replace("&amp;", "&")
        label = re.sub(r"\s+", " ", TAG_RE.sub(" ", a.group(2))).strip()
        if label in AGE_NAMES and f"/shop/pet/{slug}/" in href and label not in found:
            found[label] = urljoin(url, href).split("?")[0]
    return [(k, found[k]) for k in AGE_ORDER if k in found]


def base_name(name):
    return re.sub(r"\s*\([^)]*\)\s*$", "", name).strip() or name


async def ensure_ages(it):
    if it.get("ages") or it.get("single"):
        return
    try:
        html = await get_html(it["url"])
        ages = extract_ages(html, it["url"])
        ver = detect_version(html, it["url"]) if needs_ver(it) else None
    except Exception as e:
        log.warning("ages %s: %s", it.get("name"), e)
        return
    if it not in cfg["items"]:
        return
    if ver and needs_ver(it):
        it["ver"] = ver
        it["ver_v"] = 2
    if len(ages) < 2:
        it["single"] = True
        save_cfg()
        return
    urls = {u for _, u in ages}
    for other in cfg["items"]:
        if (
            other is not it
            and other.get("ages")
            and {u for _, u in other["ages"]} == urls
            and other["min"] == it["min"]
            and other["max"] == it["max"]
        ):
            cfg["items"].remove(it)
            save_cfg()
            return
    it["ages"] = [list(a) for a in ages]
    it["name"] = base_name(it["name"])
    save_cfg()


def retry_neon_items():
    """Один раз: раньше бот не знал неоновые возрасты и помечал таких петов как single."""
    if cfg.get("neon_ages_fixed"):
        return
    for it in cfg["items"]:
        m = re.search(r"\(([^()]*)\)\s*$", it["name"])
        if m and m.group(1) in NEON_AGES:
            it.pop("single", None)
    cfg["neon_ages_fixed"] = True
    save_cfg()


async def migrate_items():
    retry_neon_items()
    todo = [it for it in cfg["items"] if (not it.get("ages") and not it.get("single")) or needs_ver(it)]
    if not todo:
        return

    async def proc(it):
        await ensure_ages(it)
        await ensure_version(it)

    await asyncio.gather(*(proc(it) for it in todo))


def add_ages(name, ages, lo, hi):
    have = {urlparse(i["url"]).path for i in cfg["items"]}
    added = 0
    for age, u in ages:
        if urlparse(u).path in have:
            continue
        iid = cfg["next_id"]
        cfg["next_id"] += 1
        cfg["items"].append(
            {
                "id": iid,
                "name": name if age == "эта страница" else f"{base_name(name)} ({age})",
                "url": u,
                "min": lo,
                "max": hi,
                "on": True,
                "single": True,
            }
        )
        have.add(urlparse(u).path)
        added += 1
    save_cfg()
    return added


def add_all_ages(name, ages, lo, hi, url):
    iid = cfg["next_id"]
    cfg["next_id"] += 1
    cfg["items"].append(
        {
            "id": iid,
            "name": base_name(name),
            "url": url,
            "ages": [list(a) for a in ages],
            "min": lo,
            "max": hi,
            "on": True,
        }
    )
    save_cfg()


async def currency_test(url):
    assert web_session is not None
    names = [
        "currency", "cur", "selectedCurrency", "selected_currency", "currencyCode",
        "currency_code", "user_currency", "userCurrency", "app_currency",
    ]
    tries = [(f"cookie {n}=RUB", {"cookies": {n: "RUB"}}) for n in names]
    tries += [
        ("cookie currency=rub", {"cookies": {"currency": "rub"}}),
        ("?currency=RUB", {"params": {"currency": "RUB"}}),
        ("?cur=RUB", {"params": {"cur": "RUB"}}),
        ("?currency=rub", {"params": {"currency": "rub"}}),
        ("заголовок X-Currency", {"headers": {"X-Currency": "RUB"}}),
    ]
    ok, bad = [], 0
    for label, kw in tries:
        try:
            async with web_session.get(
                url,
                headers=kw.get("headers"),
                cookies=kw.get("cookies"),
                params=kw.get("params"),
                timeout=aiohttp.ClientTimeout(total=12, connect=4),
            ) as r:
                text = await r.text(errors="replace")
            t = re.search(r"<title>(.*?)</title>", text, re.S)
            title = t.group(1).strip() if t else ""
            if "₽" in title or ("₽" in text[:200000] and "$" not in title):
                ok.append(f"✅ {label}: {title[:80]}")
            else:
                bad += 1
        except Exception as e:
            bad += 1
            log.warning("currency_test %s: %s", label, e)
        await asyncio.sleep(0.25)
    if ok:
        return "Сработало:\n" + "\n".join(ok) + f"\nНе сработало вариантов: {bad}"
    return f"Ни один из {len(tries)} способов не дал рубли."


async def debug_text(url):
    assert web_session is not None
    t0 = time.perf_counter()
    try:
        async with web_session.get(url, params={"currency": "RUB"}) as r:
            status = r.status
            cookies = list(r.cookies.keys())
            html = await r.text(errors="replace")
    except Exception as e:
        return f"Ошибка запроса: {e}"
    dt = time.perf_counter() - t0
    t = re.search(r"<title>(.*?)</title>", html, re.S)
    i = html.find("₽")
    lines = [
        f"Страница: {url}",
        f"HTTP {status}, {len(html)} символов, ответ за {dt:.2f} с",
        f"title: {t.group(1).strip()[:150] if t else 'нет'}",
        f"знак ₽ в HTML: {'есть' if i >= 0 else 'нет'}",
        f"слово «Возраст»: {'есть' if 'Возраст' in html else 'нет'}",
        f"ссылок /shop/pet/: {html.count('/shop/pet/')}",
    ]
    if i >= 0:
        lines.append("рядом с ₽: " + TAG_RE.sub(" ", html[max(0, i - 120):i + 20]).strip()[-150:])
    lines.append("cookies: " + ", ".join(cookies or ["нет"]))
    for key in ("minPrice", "min_price", "bestPrice", "best_price", "lowPrice"):
        k1 = html.find(key)
        if k1 >= 0:
            lines.append(f"[{key}] " + re.sub(r"\s+", " ", html[max(0, k1 - 40):k1 + 120]))
    data = nuxt_data(html)
    if data:
        rec = nuxt_find(data, "minPrice")
        lines.append("[nuxt minPrice] " + (json.dumps(rec, ensure_ascii=False)[:400] if rec else "нет"))
    lines.append(f"доллары: {find_usd(html)}, курс: {rate():g} ₽/$")
    lines.append(f"версия (F/R): {detect_version(html, url)}")
    ag = extract_ages(html, url)
    lines.append(f"возрасты найдено: {len(ag)}: " + ", ".join(a for a, _ in ag))
    end = html.find("</title>")
    lines.append(f"быстрая проверка по title: {'да' if end >= 0 and PRICE_RE.search(html[:end]) else 'нет'}")
    try:
        n, p = parse_html(html)
        lines.append(f"разобрал: имя={n}, цена={p}")
    except Exception as e:
        lines.append(f"не разобрал: {e}")
    return "\n".join(lines)


def fmt(p):
    return "нет в продаже" if p is None else f"{p:g} ₽"


def slug_name(url):
    parts = url.split("?")[0].rstrip("/").split("/")
    return parts[-2].replace("_", " ").title() if len(parts) >= 2 else "Pet"


def parse_range(text):
    nums = re.findall(r"\d+(?:[.,]\d+)?", text)
    vals = [float(n.replace(",", ".")) for n in nums]
    if len(vals) == 1:
        return 1.0, vals[0]
    if len(vals) >= 2 and vals[0] <= vals[1]:
        return vals[0], vals[1]
    return None


# ---------- Экраны ----------
HELP = (
    "Как пользоваться\n\n"
    "Бот открывает страницы питомцев на StarPets и смотрит лучшую цену на странице. "
    "Если цена попала в твой диапазон «от–до», он пишет тебе со ссылкой. Покупаешь ты сам. "
    "О той же цене повторно не пишет, а если цена изменилась, напишет снова.\n\n"
    "Кнопки:\n"
    "💰 Самые дешёвые сейчас: свежие цены по всем питомцам, от дешёвых к дорогим.\n"
    "🔔/🔕 Уведомления: общий выключатель. В выключенном виде бот молчит.\n"
    "📋 Мои питомцы: выбери питомца, там можно включить/выключить его отдельно, "
    "сменить ссылку, сменить цены или удалить.\n"
    "➕ Добавить питомца: пришли ссылку, потом цены «от до», например 1 550. Бот предложит "
    "следить за всеми возрастами сразу: это одна запись, бот смотрит все возрасты и берёт самый дешёвый. "
    "В карточке питомца есть кнопка 📚 Все возрасты.\n\n"
    "Какую ссылку брать: на сайте открой питомца, выбери возраст, тип (Neon/Mega) и "
    "свойства Flyable/Rideable. Каждый вариант это отдельная страница. Скопируй её "
    "адрес из браузера и пришли боту.\n\n"
    "Если ссылка перестала работать, бот сам предупредит. Тогда: 📋 Мои питомцы → "
    "питомец → 🔗 Сменить ссылку.\n\n"
    "👥 Пользователи (только у владельца): друг пишет боту /start, тебе приходит запрос с "
    "кнопкой «Разрешить». У всех общий список питомцев и общие уведомления.\n\n"
    "📄 Настройки файлом (только владелец): пришли боту .json, и он заменит настройки.\n\n"
    "⏰ Будильник: встроенный анти-сон для Render прямо в боте — можно добавить свою ссылку и ссылку бота друга, "
    "чтобы они будили друг друга каждые 4.5 мин без сторонних сайтов.\n\n"
    "Команды: /menu меню, /alarm будильник, /help эта инструкция, /cancel отменить ввод, /debug 2 проверка страницы питомца №2 из списка, "
    "/rate курс рубля к доллару."
)


def alarm_enabled():
    if "self_ping" in cfg:
        return bool(cfg["self_ping"])
    return os.environ.get("SELF_PING", "1") != "0"


def norm_ping_url(raw):
    u = raw.strip()
    if u and not re.match(r"^https?://", u, re.I):
        u = "https://" + u
    return u if PING_URL_RE.match(u) else None


def env_ping_urls():
    out = []
    extra = os.environ.get("PING_URL") or os.environ.get("PING_URLS") or ""
    for raw in [os.environ.get("RENDER_EXTERNAL_URL", "")] + re.split(r"[,\s]+", extra):
        u = norm_ping_url(raw)
        if u and u not in out:
            out.append(u)
    return out


def all_ping_urls():
    out = env_ping_urls()
    for raw in cfg.get("ping_urls") or []:
        u = norm_ping_url(str(raw))
        if u and u not in out:
            out.append(u)
    return out


def _fmt_hhmm(ts):
    return time.strftime("%H:%M", time.localtime(ts)) if ts else "ещё не было"


def alarm_view():
    on = alarm_enabled()
    env_urls = env_ping_urls()
    custom_urls = [u for u in (cfg.get("ping_urls") or []) if u not in env_urls]
    urls = all_ping_urls()

    lines = [
        "⏰ Встроенный будильник (анти-сон Render)",
        f"Статус: {'🟢 ВКЛ (пинг каждые 4.5 мин)' if on else '🔴 ВЫКЛ'}",
        f"Входящих запросов: {ping_stats['in_ok']} (последний: {_fmt_hhmm(ping_stats['in_last'])})",
        "",
    ]
    if urls:
        lines.append("Отслеживаемые ссылки:")
        for i, u in enumerate(urls, 1):
            tag = " (Render)" if u in env_urls else ""
            st = ping_stats["out"].get(u)
            if st:
                ok, info, ts = st
                mark = "✅" if ok else "⚠️"
                lines.append(f"{i}. {u}{tag}\n   {mark} {info} · {_fmt_hhmm(ts)}")
            else:
                lines.append(f"{i}. {u}{tag}\n   ⏳ ждёт проверки")
    else:
        lines.append(
            "Ссылок пока нет. Нажми «➕ Добавить ссылку» и пришли адрес этого бота "
            "с Render (вида https://имя.onrender.com), а также ссылку бота друга."
        )

    lines.append(
        "\n💡 Чтобы два бота не засыпали вообще без сторонних сайтов, добавь сюда "
        "ссылку бота друга, а друг пусть добавит ссылку твоего бота."
    )

    rows = [
        [btn("⚡ Пингануть сейчас", "al:now")],
        [btn("🔕 Выключить будильник" if on else "🔔 Включить будильник", "al:tgl")],
        [btn("➕ Добавить ссылку (свою / друга)", "al:add")],
    ]
    for idx, u in enumerate(custom_urls):
        short = re.sub(r"^https?://", "", u)[:28]
        rows.append([btn(f"🗑 Убрать {short}", f"al:del:{idx}")])
    rows.append([btn("⬅️ Меню", "menu")])
    return "\n".join(lines), {"inline_keyboard": rows}


def main_menu(chat=None):
    n = len(cfg["items"])
    active = [i for i in cfg["items"] if i.get("on", True)]
    on = cfg.get("notify", True)
    al_on = alarm_enabled() and bool(all_ping_urls())
    al_label = "🟢 ВКЛ" if al_on else ("⚠️ нет ссылок" if alarm_enabled() else "🔴 ВЫКЛ")
    text = (
        f"Монитор цен StarPets\n"
        f"Питомцев: {n} (активных: {len(active)}, страниц: {sum(len(item_pages(i)) for i in active)})\n"
        f"Уведомления: {'ВКЛ' if on else 'ВЫКЛ'} | Будильник: {al_label}"
    )
    kb = {
        "inline_keyboard": [
            [btn("💰 Самые дешёвые сейчас", "cheap")],
            [btn("🔔 Уведомления: ВКЛ (выключить)" if on else "🔕 Уведомления: ВЫКЛ (включить)", "tgl")],
            [btn("📋 Мои питомцы", "list")],
            [btn("➕ Добавить питомца", "add")],
            [btn("⏰ Будильник", "alarm")],
            [btn("❓ Инструкция", "help")],
        ]
    }
    if chat is not None and is_admin(chat):
        kb["inline_keyboard"].insert(4, [btn("👥 Пользователи", "users")])
    return text, kb


def users_view():
    lines = [f"Владелец: {owner()}"]
    rows = []
    for uid in OWNER_IDS[1:]:
        lines.append(f"• {uid} (из настроек Render)")
    for uid, label in cfg.get("users", {}).items():
        lines.append(f"• {uid} {label}")
        rows.append([btn(f"🗑 Убрать {uid}", f"ur:{uid}")])
    if len(lines) == 1:
        lines.append("Других пользователей нет.")
    lines.append("\nПользователи видят и меняют общий список питомцев и получают уведомления.")
    rows.append([btn("➕ Добавить по ID", "uadd")])
    rows.append([btn("⬅️ Меню", "menu")])
    return "\n".join(lines), {"inline_keyboard": rows}


async def request_access(msg):
    chat = str(msg["chat"]["id"])
    frm = msg.get("from") or {}
    label = " ".join(x for x in (frm.get("first_name"), ("@" + frm["username"]) if frm.get("username") else "") if x)
    if chat in requested:
        await send(chat, "Запрос уже отправлен владельцу. Подожди.")
        return
    requested[chat] = label
    await send(chat, "Это приватный бот. Запрос на доступ отправлен владельцу.")
    await send(
        owner(),
        f"Запрос доступа: {label or 'без имени'}\nID: {chat}",
        {"inline_keyboard": [[btn("✅ Разрешить", f"ua:{chat}"), btn("❌ Отклонить", f"ud:{chat}")]]},
    )


def list_view(page=0):
    items = cfg["items"]
    total = len(items)
    pages = max(1, (total + LIST_PER_PAGE - 1) // LIST_PER_PAGE)
    page = max(0, min(page, pages - 1))
    chunk = items[page * LIST_PER_PAGE : (page + 1) * LIST_PER_PAGE]
    rows = []
    for it in chunk:
        icon = "🔔" if it.get("on", True) else "🔕"
        rows.append(
            [
                btn(
                    f"{icon} {it['name']}{vtag(it)}{' (все возрасты)' if it.get('ages') else ''} · {it['min']:g}–{it['max']:g} ₽",
                    f"it:{it['id']}:{page}",
                )
            ]
        )
    if pages > 1:
        rows.append(
            [
                btn("⬅️", f"list:{page - 1}") if page > 0 else btn("·", "noop"),
                btn(f"{page + 1}/{pages}", "noop"),
                btn("➡️", f"list:{page + 1}") if page + 1 < pages else btn("·", "noop"),
            ]
        )
    rows.append([btn("➕ Добавить питомца", "add")])
    rows.append([btn("⬅️ Меню", "menu")])
    text = f"Мои питомцы ({total}):" if total else "Список пуст. Добавь питомца."
    return text, {"inline_keyboard": rows}


def item_view(iid, page=0):
    it = get_item(iid)
    if not it:
        return list_view(page)
    p = prices.get(iid)
    cur = fmt(p[0]) if p else "ещё не проверял"
    if p:
        ago = int((time.time() - p[1]) // 60)
        cur += f", проверено {ago} мин назад" if ago else ", проверено только что"
    if it.get("ages"):
        links = ""
        best = min_of(p[3]) if p and len(p) > 3 else None
        if best:
            links += f"Самая дешёвая сейчас:\n{best[1]}\n\n"
        links += "Ссылки по возрастам:\n" + "\n".join(f"{a}: {u}" for a, u in it["ages"])
    else:
        links = it["url"]
    text = (
        f"{it['name']}{vtag(it)}\n"
        f"Версия: {it.get('ver') or '?'}  (DEF обычный, F летает, R ездит, FR оба; N- неон, M- мега)\n"
        f"Диапазон: {it['min']:g}–{it['max']:g} ₽\n"
        f"Сейчас: {cur}\n"
        f"Слежение: {'ВКЛ' if it.get('on', True) else 'ВЫКЛ'}\n"
        f"Уведомление: {notify_reason(it)}\n\n"
        f"{links}"
    )
    kb = {
        "inline_keyboard": [
            [btn("🔕 Выключить" if it.get("on", True) else "🔔 Включить", f"itg:{iid}:{page}")],
            [btn("🔗 Сменить ссылку", f"iu:{iid}:{page}"), btn("💲 Сменить цены", f"ip:{iid}:{page}")],
            [btn(("✅ " if it.get("ver") == v else "") + v, f"iv:{iid}:{v}:{page}") for v in VERSIONS],
            [btn("🔍 Определить версию сам", f"iv:{iid}:auto:{page}")],
            [btn("🧪 Тест уведомления", f"tn:{iid}:{page}")],
            [btn("📚 Все возрасты", f"ia:{iid}:{page}")],
            [btn("🗑 Удалить", f"id:{iid}:{page}")],
            [btn("⬅️ Назад", f"list:{page}")],
        ]
    }
    return text, kb


def cached_results(items):
    """Цены из последней проверки, если все свежие: тогда страницы заново не качаем."""
    entries = [prices.get(it["id"]) for it in items]
    if not all(p and time.time() - p[1] <= CACHE_TTL for p in entries):
        return None
    age = int(time.time() - min((p[1] for p in entries), default=time.time()))
    return {it["id"]: p[3] for it, p in zip(items, entries)}, age


def price_line(n, it, p):
    if p == "err":
        return f"{n}. {it['name']}{vtag(it)}: ⚠️ не открылась"
    lim = f"до {it['max']:g}" if it["min"] <= 1 else f"{it['min']:g}–{it['max']:g}"
    price, mark = "нет в продаже", ""
    if p is not None:
        price = f"{p:g}₽"
        mark = " ✅" if it["min"] <= p <= it["max"] else " ⬇️" if p < it["min"] else ""
    return f"{n}. {it['name']}{vtag(it)}: {price} ({lim}){mark}"


def price_parts(title, rows, footer="", limit=3900):
    """Весь список, разбитый на части под лимит длины сообщения Telegram."""
    rows = sorted(rows, key=lambda r: (0, r[1]) if isinstance(r[1], float) else (1, 0))
    lines = [title] + [price_line(n, it, p) for n, (it, p) in enumerate(rows, 1)]
    if footer:
        lines.append(footer)
    parts = [lines[0]]
    for line in lines[1:]:
        if len(parts[-1]) + len(line) + 1 > limit:
            parts.append(line)
        else:
            parts[-1] += "\n" + line
    return parts


async def cheap_row(it, res, check):
    try:
        if isinstance(res, Exception) or res is None:
            raise res or RuntimeError("нет данных")
        best = min_of(res)
        if check:
            await check_alert(it, res)
            fails[it["id"]] = 0
        return it, best[2] if best else None
    except Exception as e:
        log.warning("cheap %s: %s", it["name"], e)
        return it, "err"


async def progress(chat, mid, text):
    """Промежуточное обновление: если Telegram отказал, просто пропускаем (без нового сообщения)."""
    try:
        await api("editMessageText", chat_id=chat, message_id=mid, text=text, disable_web_page_preview="true")
    except Exception as e:
        log.info("progress: %s", e)


async def cheap_view(chat, mid, force=False):
    t0 = time.perf_counter()
    items = list(cfg["items"])
    cached = None if force else cached_results(items)
    if cached:
        got, old = cached
        rows = [await cheap_row(it, got.get(it["id"]), False) for it in items]
        footer = f"🕒 {old} с назад"
    else:
        await progress(chat, mid, f"⏳ Проверено 0 из {len(items)}")
        await refresh_rate()

        async def one(it):
            res = (await fetch_many([it])).get(it["id"])
            return await cheap_row(it, res, True)

        rows, pending = [], {asyncio.create_task(one(it)) for it in items}
        last_edit = time.monotonic()
        while pending:
            done, pending = await asyncio.wait(pending, timeout=1.8, return_when=asyncio.FIRST_COMPLETED)
            if done:
                rows.extend(t.result() for t in done)
            if pending and time.monotonic() - last_edit >= 1.8:
                last_edit = time.monotonic()
                await progress(chat, mid, price_parts(f"⏳ Проверено {len(rows)} из {len(items)}", rows)[0])
        footer = f"⏱ {time.perf_counter() - t0:.1f} с"

    parts = price_parts("💰 Самые дешёвые:", rows, footer)
    kb = {"inline_keyboard": [[btn("🔄 Обновить", "cheap:f")], [btn("⬅️ Меню", "menu")]]}
    await edit(chat, mid, parts[0], kb if len(parts) == 1 else None)
    for n, part in enumerate(parts[1:], 2):
        await send(chat, part, kb if n == len(parts) else None)


def cancel_kb(back="menu"):
    return {"inline_keyboard": [[btn("Отмена", back)]]}


def reset_item_state(iid):
    alerted.pop(iid, None)
    prices.pop(iid, None)
    fails[iid] = 0
    fail_notified.discard(iid)


async def check_url(url):
    if not URL_RE.match(url):
        return None, [], "Нужна ссылка вида https://starpets.gg/…"
    try:
        html = await get_html(url, user_sem)
        name, _ = parse_html(html, need_name=True)
    except Exception as e:
        return None, [], f"Не смог прочитать страницу ({e})"
    return name or slug_name(url), extract_ages(html, url), None


# ---------- Загрузка настроек из файла ----------
MAX_IMPORT = 512 * 1024


def clean_settings(data):
    """Проверяет присланный файл. Возвращает только понятные боту поля или кидает ValueError."""
    if not isinstance(data, dict) or not isinstance(data.get("items"), list):
        raise ValueError("в файле нет списка питомцев (items)")

    def good_url(u):
        return isinstance(u, str) and bool(URL_RE.match(u))

    items = []
    for n, src in enumerate(data["items"], 1):
        try:
            url, lo, hi = src["url"], float(src["min"]), float(src["max"])
            assert good_url(url) and 0 <= lo <= hi
            it = {"id": n, "name": str(src.get("name") or slug_name(url))[:100], "url": url,
                  "min": lo, "max": hi, "on": bool(src.get("on", True))}
            if src.get("ages"):
                it["ages"] = [[str(a), u] for a, u in src["ages"]]
                assert all(good_url(u) for _, u in it["ages"])
        except Exception:
            raise ValueError(f"ошибка в питомце №{n}: проверь url, min и max")
        for k in ("single", "ver", "ver_manual", "ver_v"):
            if k in src:
                it[k] = src[k]
        items.append(it)
    new = {"items": items, "next_id": len(items) + 1}
    if isinstance(data.get("users"), dict):
        new["users"] = {str(k): str(v) for k, v in data["users"].items() if str(k).isdigit()}
    for k in ("notify", "rate_auto", "self_ping"):
        if k in data:
            new[k] = bool(data[k])
    if isinstance(data.get("ping_urls"), list):
        purls = []
        for raw in data["ping_urls"]:
            u = norm_ping_url(str(raw))
            if u and u not in purls:
                purls.append(u)
        if purls:
            new["ping_urls"] = purls
    if isinstance(data.get("rate"), (int, float)) and data["rate"] > 0:
        new["rate"] = data["rate"]
    return new


async def import_settings(chat, doc):
    assert tg_session is not None
    try:
        if doc.get("file_size", 0) > MAX_IMPORT:
            raise ValueError("файл слишком большой")
        f = await api("getFile", file_id=doc["file_id"])
        async with tg_session.get(
            f"https://api.telegram.org/file/bot{BOT_TOKEN}/{f['file_path']}",
            timeout=aiohttp.ClientTimeout(total=20, connect=5),
        ) as r:
            r.raise_for_status()
            raw = await r.read()
        new = clean_settings(json.loads(raw.decode("utf-8-sig")))
    except ValueError as e:
        await send(chat, f"Не принял файл: {e}\nСтарые настройки не тронуты.")
        return
    except Exception as e:
        log.warning("import: %s", type(e).__name__)
        await send(chat, "Не смог скачать файл. Пришли ещё раз.")
        return
    cfg.update(new)
    for d in (prices, alerted, fails, fail_notified, states):
        d.clear()
    tg_state["ready"] = True  # свежий файл важнее старой копии
    save_cfg()
    asyncio.create_task(migrate_items())
    await send(chat, f"Настройки заменены ✅ Питомцев: {len(cfg['items'])}")
    await send(chat, *main_menu(chat))


# ---------- Обработчики ----------
def _parse_id_page(parts, idx_id=1, idx_page=2):
    iid = int(parts[idx_id])
    page = int(parts[idx_page]) if len(parts) > idx_page and parts[idx_page].isdigit() else 0
    return iid, page


async def handle_callback(cb):
    msg = cb.get("message") or {}
    chat = msg.get("chat", {}).get("id")
    mid = msg.get("message_id")
    data = cb.get("data", "")
    if chat is not None and blocked(chat) and not data.startswith("g:"):
        return
    asyncio.create_task(_answer_cb(cb["id"]))
    if chat is None or not (is_user(chat) or data.startswith("g:")):
        return
    if data == "noop":
        return
    pending = states.pop(chat, None)

    if data.startswith("g:"):
        parts = data.split(":")
        act = parts[1] if len(parts) > 1 else ""
        key = parts[2] if len(parts) > 2 else ""
        if key and key != "all" and not re.fullmatch(r"-?\d{1,20}", key):
            return
        if act == "close":
            try:
                await api("deleteMessage", chat_id=chat, message_id=mid)
            except Exception:
                pass
            return
        if act == "u" and key:
            await edit(chat, mid, *user_view(key))
        elif act == "c" and key:
            states[chat] = {"act": "g_custom", "key": key}
            await edit(
                chat,
                mid,
                f"{user_label(key)}\nНа сколько минут отключить?\n"
                f"Пришли целое число от 1 (например 90) или ∞ для бесконечности.",
                cancel_kb(f"g:u:{key}"),
            )
        elif act == "t" and key and len(parts) > 3:
            val = parts[3]
            if val == "on":
                clear_off(key)
            elif val == "inf":
                set_off(key, None)
            elif val.isdigit() and int(val) >= 1:
                set_off(key, int(val))
            await edit(chat, mid, *user_view(key))
        else:
            await edit(chat, mid, *hidden_view())
    elif data in ("users", "uadd") or data.startswith(("ur:", "ua:", "ud:")):
        if not is_admin(chat):
            return
        if data == "users":
            await edit(chat, mid, *users_view())
        elif data == "uadd":
            states[chat] = {"act": "add_user"}
            await edit(
                chat,
                mid,
                "Пришли Telegram ID человека (число). Он должен хотя бы раз "
                "написать боту /start. Проще: пусть просто напишет боту /start, "
                "и тебе придёт запрос с кнопкой «Разрешить».",
                cancel_kb("users"),
            )
        elif data.startswith("ur:"):
            cfg["users"].pop(data[3:], None)
            save_cfg()
            await edit(chat, mid, *users_view())
        elif data.startswith("ua:"):
            uid = data[3:]
            cfg["users"][uid] = requested.pop(uid, "") or "добавлен вручную"
            save_cfg()
            await edit(chat, mid, f"✅ Доступ выдан: {uid} {cfg['users'][uid]}")
            await send(uid, "Тебе дали доступ ✅ Открой меню:", main_menu(uid)[1])
        elif data.startswith("ud:"):
            uid = data[3:]
            requested.pop(uid, None)
            await edit(chat, mid, f"❌ Отклонено: {uid}")
    elif data in ("aa:y", "aa:n"):
        if pending and pending.get("act") == "add_ages":
            if data == "aa:y":
                add_all_ages(pending["name"], pending["ages"], pending["lo"], pending["hi"], pending["url"])
                done = (
                    f"Добавил: {base_name(pending['name'])}. Слежу за всеми возрастами "
                    f"({len(pending['ages'])}), беру самый дешёвый ✅"
                )
            else:
                add_ages(pending["name"], [(pending["age"], pending["url"])], pending["lo"], pending["hi"])
                done = "Добавил только эту страницу ✅"
            await edit(chat, mid, done + "\n\n" + main_menu(chat)[0], main_menu(chat)[1])
            asyncio.create_task(migrate_items())
    elif data.startswith("ia:"):
        iid, page = _parse_id_page(data.split(":"))
        it = get_item(iid)
        if it:
            try:
                ages = extract_ages(await get_html(it["url"]), it["url"])
            except Exception as e:
                ages = []
                log.warning("ages: %s", e)
            if len(ages) < 2:
                await edit(chat, mid, "Не нашёл другие возрасты на этой странице.", item_view(it["id"], page)[1])
            else:
                it["ages"] = [list(a) for a in ages]
                it["name"] = base_name(it["name"])
                reset_item_state(it["id"])
                save_cfg()
                await edit(
                    chat,
                    mid,
                    f"Теперь слежу за всеми возрастами ({len(ages)}) одной записью "
                    f"с ценами {it['min']:g}–{it['max']:g} ₽ ✅\n"
                    f"Отдельные записи этого питомца можно удалить.",
                    {"inline_keyboard": [[btn("📋 Мои питомцы", f"list:{page}")], [btn("⬅️ Меню", "menu")]]},
                )
    elif data == "menu":
        await edit(chat, mid, *main_menu(chat))
    elif data == "alarm":
        await edit(chat, mid, *alarm_view())
    elif data == "al:tgl":
        cfg["self_ping"] = not alarm_enabled()
        save_cfg()
        await edit(chat, mid, *alarm_view())
    elif data == "al:now":
        urls = all_ping_urls()
        if not urls:
            await edit(chat, mid, *alarm_view())
        else:
            await progress(chat, mid, f"⏳ Пингую {len(urls)} ссылок (спящий сервер может просыпаться до 45 с)…")
            await run_ping_cycle(retry=False)
            await edit(chat, mid, *alarm_view())
    elif data == "al:add":
        states[chat] = {"act": "add_ping_url"}
        await edit(
            chat,
            mid,
            "Пришли ссылку на Render-сервис (свою или бота друга), например:\n"
            "https://my-bot.onrender.com",
            cancel_kb("alarm"),
        )
    elif data.startswith("al:del:"):
        idx = int(data.split(":")[2]) if data.split(":")[2].isdigit() else -1
        env_urls = env_ping_urls()
        custom_urls = [u for u in (cfg.get("ping_urls") or []) if u not in env_urls]
        if 0 <= idx < len(custom_urls):
            rem = custom_urls[idx]
            cfg["ping_urls"] = [u for u in (cfg.get("ping_urls") or []) if u != rem]
            ping_stats["out"].pop(rem, None)
            save_cfg()
        await edit(chat, mid, *alarm_view())
    elif data == "help":
        await edit(chat, mid, HELP, {"inline_keyboard": [[btn("⬅️ Меню", "menu")]]})
    elif data == "tgl":
        cfg["notify"] = not cfg.get("notify", True)
        save_cfg()
        await edit(chat, mid, *main_menu(chat))
    elif data == "list" or data.startswith("list:"):
        page = int(data.split(":")[1]) if ":" in data else 0
        await edit(chat, mid, *list_view(page))
    elif data == "add":
        states[chat] = {"act": "add_url"}
        await edit(
            chat,
            mid,
            "Пришли ссылку на страницу питомца на starpets.gg\n(скопируй адрес из браузера).",
            cancel_kb(),
        )
    elif data.startswith("it:"):
        iid, page = _parse_id_page(data.split(":"))
        await edit(chat, mid, *item_view(iid, page))
    elif data.startswith("itg:"):
        iid, page = _parse_id_page(data.split(":"))
        it = get_item(iid)
        if it:
            it["on"] = not it.get("on", True)
            alerted.pop(it["id"], None)
            save_cfg()
            await edit(chat, mid, *item_view(it["id"], page))
    elif data.startswith("tn:"):
        iid, page = _parse_id_page(data.split(":"))
        it = get_item(iid)
        if it:
            await notify_all(f"🧪 Тест уведомления: {it['name']}{vtag(it)}\nЕсли ты это видишь, уведомления доходят.")
            await edit(chat, mid, *item_view(it["id"], page))
    elif data.startswith("iv:"):
        parts = data.split(":")
        iid = int(parts[1])
        code = parts[2]
        page = int(parts[3]) if len(parts) > 3 and parts[3].isdigit() else 0
        it = get_item(iid)
        if it:
            if code == "auto":
                it.pop("ver", None)
                it.pop("ver_manual", None)
                it.pop("ver_v", None)
                await ensure_version(it)
            elif code in VERSIONS:
                it["ver"] = code
                it["ver_manual"] = True
            save_cfg()
            await edit(chat, mid, *item_view(it["id"], page))
    elif data.startswith("iu:"):
        iid, page = _parse_id_page(data.split(":"))
        states[chat] = {"act": "set_url", "id": iid, "page": page}
        await edit(chat, mid, "Пришли новую ссылку на страницу этого питомца.", cancel_kb(f"it:{iid}:{page}"))
    elif data.startswith("ip:"):
        iid, page = _parse_id_page(data.split(":"))
        states[chat] = {"act": "set_range", "id": iid, "page": page}
        await edit(
            chat,
            mid,
            "Пришли новые цены: от и до, например 1 550\n(одно число = «до», а «от» будет 1).",
            cancel_kb(f"it:{iid}:{page}"),
        )
    elif data.startswith("idy:"):
        iid, page = _parse_id_page(data.split(":"))
        cfg["items"] = [i for i in cfg["items"] if i["id"] != iid]
        for d in (prices, alerted, fails):
            d.pop(iid, None)
        fail_notified.discard(iid)
        save_cfg()
        await edit(chat, mid, *list_view(page))
    elif data.startswith("id:"):
        iid, page = _parse_id_page(data.split(":"))
        it = get_item(iid)
        if it:
            await edit(
                chat,
                mid,
                f"Удалить «{it['name']}»?",
                {"inline_keyboard": [[btn("Да, удалить", f"idy:{iid}:{page}"), btn("Отмена", f"it:{iid}:{page}")]]},
            )
    elif data in ("cheap", "cheap:f"):
        if (chat, mid) not in live:  # двойное нажатие не запускает вторую проверку
            live.add((chat, mid))
            try:
                await cheap_view(chat, mid, data == "cheap:f")
            finally:
                live.discard((chat, mid))


async def _answer_cb(cb_id):
    try:
        await api("answerCallbackQuery", callback_query_id=cb_id)
    except Exception:
        pass


async def handle_message(msg):
    chat = msg.get("chat", {}).get("id")
    text = (msg.get("text") or "").strip()
    if chat is None:
        return

    cmd = text.lower().split()[0].split("@")[0] if text else ""
    if cmd == SECRET_CMD:
        states.pop(chat, None)
        try:
            await api("deleteMessage", chat_id=chat, message_id=msg.get("message_id"))
        except Exception:
            pass
        await send(chat, *hidden_view())
        return

    gst = states.get(chat) or {}
    if gst.get("act") == "g_custom":
        key = gst.get("key", "all")
        if text.lower().startswith("/cancel"):
            states.pop(chat, None)
            await send(chat, *user_view(key))
            return
        if not text.startswith("/"):
            t = text.strip().lower()
            if t in ("∞", "inf", "навсегда", "бесконечно"):
                mins = None
            elif re.fullmatch(r"\d{1,9}", t) and int(t) >= 1:
                mins = int(t)
            else:
                await send(chat, "Нужно целое число минут от 1 или ∞. Пришли ещё раз или /cancel.")
                return
            states.pop(chat, None)
            set_off(key, mins)
            await send(chat, *user_view(key))
            return

    if blocked(chat):
        return

    if text.startswith("/start"):
        if not owner():
            cfg["owner"] = str(chat)
            save_cfg()
        if not is_user(chat):
            await request_access(msg)
            return
        if is_admin(chat):
            await send(
                chat,
                f"Твой CHAT_ID: {chat}\n"
                f"Впиши его в переменную CHAT_ID на Render, чтобы доступ не сбрасывался "
                f"при перезапуске. Друзей можно добавить через запятую: 123,456.",
            )
        await send(chat, *main_menu(chat))
        return

    if not is_user(chat):
        if not owner():
            await send(chat, "Напиши /start.")
        return

    doc = msg.get("document")
    if doc and str(doc.get("file_name", "")).lower().endswith(".json"):
        if is_admin(chat):
            await import_settings(chat, doc)
        else:
            await send(chat, "Менять настройки файлом может только владелец.")
        return

    if text.startswith("/menu"):
        states.pop(chat, None)
        await send(chat, *main_menu(chat))
        return
    if text.startswith(("/alarm", "/ping")):
        states.pop(chat, None)
        await send(chat, *alarm_view())
        return
    if text.startswith("/help"):
        await send(chat, HELP, {"inline_keyboard": [[btn("⬅️ Меню", "menu")]]})
        return
    if text.startswith("/rate"):
        arg = text[5:].strip().lower()
        nums = re.findall(r"\d+(?:[.,]\d+)?", arg)
        if arg == "auto":
            cfg["rate_auto"] = True
            save_cfg()
            await refresh_rate(force=True)
        elif nums:
            cfg["rate"] = to_num(nums[0])
            cfg["rate_auto"] = False
            save_cfg()
        mode = (
            f"автоматически ({rate_info['src'] or 'ещё не обновлялся'})"
            if cfg.get("rate_auto", True)
            else "вручную"
        )
        await send(
            chat,
            f"Курс: {rate():g} ₽ за $1, обновляется {mode}.\n"
            f"/rate auto: брать онлайн, /rate 82.5: задать вручную.",
        )
        return
    if text.startswith("/currency"):
        await send(chat, "Пробую способы включить рубли, подожди пару секунд…")
        url = cfg["items"][0]["url"] if cfg["items"] else DEFAULT_ITEMS[0]["url"]
        await send(chat, await currency_test(url))
        return
    if text.startswith("/debug"):
        await send(chat, "Проверяю…")
        nn = re.findall(r"\d+", text)
        idx = int(nn[0]) - 1 if nn else 0
        items = cfg["items"]
        url = items[idx]["url"] if 0 <= idx < len(items) else DEFAULT_ITEMS[0]["url"]
        await send(chat, (await debug_text(url))[:4000])
        return
    if text.startswith("/cancel"):
        states.pop(chat, None)
        await send(chat, "Отменил.", main_menu(chat)[1])
        return

    st = states.get(chat)
    if not st:
        await send(chat, "Нажми /menu, чтобы открыть кнопки.")
        return

    act = st["act"]
    if act == "add_ping_url":
        u = norm_ping_url(text)
        if not u:
            await send(chat, "Нужна обычная ссылка вида https://имя-бота.onrender.com\nПришли ещё раз или /cancel.")
            return
        states.pop(chat, None)
        purls = cfg.setdefault("ping_urls", [])
        if u not in purls:
            purls.append(u)
        cfg["self_ping"] = True
        save_cfg()
        await send(chat, f"Добавил {u} ✅ Проверяю доступность…")
        ok, info = await ping_one_url(u)
        ping_stats["out"][u] = (ok, info, time.time())
        await send(chat, *alarm_view())
        return
    if act in ("add_url", "set_url"):
        name, ages, err = await check_url(text)
        if err:
            await send(chat, err + "\nПришли ссылку ещё раз или /cancel.")
            return
        if act == "add_url":
            states[chat] = {"act": "add_range", "url": text, "name": name, "ages": ages}
            await send(chat, f"Нашёл: {name}\nТеперь пришли цены: от и до, например 1 550", cancel_kb())
        else:
            it = get_item(st["id"])
            page = st.get("page", 0)
            states.pop(chat, None)
            if it:
                it["url"], it["name"] = text, name
                it.pop("ages", None)
                it.pop("single", None)
                it.pop("ver", None)
                it.pop("ver_manual", None)
                it.pop("ver_v", None)
                reset_item_state(it["id"])
                save_cfg()
                asyncio.create_task(migrate_items())
                await send(chat, "Ссылка обновлена ✅")
                await send(chat, *item_view(it["id"], page))
    elif act == "add_user":
        if not is_admin(chat):
            states.pop(chat, None)
            return
        m_id = re.fullmatch(r"\d{5,15}", text.strip())
        if not m_id:
            await send(chat, "Нужен ID: только цифры. Пришли ещё раз или /cancel.")
            return
        states.pop(chat, None)
        uid = m_id.group(0)
        cfg["users"][uid] = "добавлен вручную"
        save_cfg()
        await send(chat, f"Добавил {uid} ✅")
        await send(chat, *users_view())
    elif act in ("add_range", "set_range"):
        rng = parse_range(text)
        if not rng:
            await send(chat, "Не понял цены. Пришли два числа: от и до, например 1 550\nили /cancel.")
            return
        lo, hi = rng
        if act == "add_range":
            ages = st.get("ages") or []
            cur_age = next((a for a, u in ages if urlparse(u).path == urlparse(st["url"]).path), "эта страница")
            if len(ages) >= 2:
                states[chat] = {
                    "act": "add_ages",
                    "url": st["url"],
                    "name": st["name"],
                    "ages": ages,
                    "lo": lo,
                    "hi": hi,
                    "age": cur_age,
                }
                await send(
                    chat,
                    f"Нашёл возрастов: {len(ages)}. Следить за всеми сразу (одна запись, бот берёт "
                    f"самый дешёвый возраст) с ценами {lo:g}–{hi:g} ₽ или только за этой страницей?",
                    {
                        "inline_keyboard": [
                            [btn(f"Все возрасты ({len(ages)})", "aa:y")],
                            [btn("Только эта страница", "aa:n")],
                        ]
                    },
                )
            else:
                states.pop(chat, None)
                add_ages(st["name"], [(cur_age, st["url"])], lo, hi)
                asyncio.create_task(migrate_items())
                await send(
                    chat,
                    f"Добавил: {st['name']}, {lo:g}–{hi:g} ₽ ✅\n"
                    f"Других возрастов на странице не нашёл ({len(ages)}). "
                    f"Если они там есть, пришли мне ответ команды /debug.",
                )
                await send(chat, *main_menu(chat))
        else:
            it = get_item(st["id"])
            page = st.get("page", 0)
            states.pop(chat, None)
            if it:
                it["min"], it["max"] = lo, hi
                alerted.pop(it["id"], None)
                save_cfg()
                await send(chat, "Цены обновлены ✅")
                await send(chat, *item_view(it["id"], page))


# ---------- Фоновые циклы ----------
async def check_alert(cur, res):
    iid = cur["id"]
    best = best_of(cur, res)
    price, age, url = (best[2], best[0], best[1]) if best else (None, "", cur["url"])
    prices[iid] = (price, time.time(), age, res)
    log.info("%s: %s %s", cur["name"], price, age)
    if price is not None and cur["min"] <= price <= cur["max"]:
        key = (url, price)
        if cfg.get("notify", True) and cur.get("on", True) and alerted.get(iid) != key and owner():
            n_sent = await notify_all(
                f"Нашёл: {cur['name']}{vtag(cur)}\n"
                f"Самая низкая цена: {price:g} ₽ (диапазон {cur['min']:g}–{cur['max']:g})\n"
                f"{url}"
            )
            if n_sent:
                alerted[iid] = key
            else:
                log.warning("%s: цена %s в диапазоне, но уведомление не доставлено", cur["name"], price)
        else:
            log.info("%s: в диапазоне, уведомление не шлю: %s", cur["name"], notify_reason(cur))
    else:
        alerted.pop(iid, None)


async def check_item(it):
    """Проверяет одного питомца и сразу шлёт уведомление, не дожидаясь остальных."""
    iid = it["id"]
    res = (await fetch_many([it])).get(iid)
    cur = get_item(iid)
    if not cur:
        return
    if isinstance(res, Exception) or res is None:
        fails[iid] = fails.get(iid, 0) + 1
        if fails[iid] >= FAIL_LIMIT and iid not in fail_notified and owner():
            fail_notified.add(iid)
            await notify_all(
                f"⚠️ Ссылка не открывается: {cur['name']}\n{cur['url']}\n"
                f"Открой /menu → 📋 Мои питомцы → питомец → 🔗 Сменить ссылку."
            )
        return
    fails[iid] = 0
    fail_notified.discard(iid)
    await check_alert(cur, res)


async def monitor_loop():
    await migrate_items()
    while True:
        pause = INTERVAL
        try:
            await refresh_rate()
            all_items = list(cfg["items"])
            items = [it for it in all_items if it.get("on", True)]
            if items:
                started, t0 = time.time(), time.perf_counter()
                stats.update(fast=0, full=0)
                # все загрузки ставятся в очередь сразу, поэтому одинаковые ссылки качаются один раз
                for e in await asyncio.gather(*(check_item(it) for it in items), return_exceptions=True):
                    if isinstance(e, BaseException):
                        log.error("monitor: %r", e)
                cur_lim = fetch_sem.limit if fetch_sem else CONCURRENCY
                log.info(
                    "страниц %d (активных %d/%d) за %.1f с, по title %d, поток %d",
                    stats["fast"] + stats["full"],
                    len(items),
                    len(all_items),
                    time.perf_counter() - t0,
                    stats["fast"],
                    cur_lim,
                )
                if throttled_at >= started:
                    pause = max(INTERVAL, 60)
                    log.warning("сайт ограничивает запросы, пауза %d с", pause)
        except Exception as e:
            log.exception("monitor: %s", e)
        await asyncio.sleep(pause + random.uniform(0, 2))


async def poll_loop():
    try:
        await api("deleteWebhook")
    except Exception as e:
        log.warning("deleteWebhook: %s", e)
    offset = None
    while True:
        try:
            ups = (
                await api(
                    "getUpdates",
                    timeout=25,
                    offset=offset,
                    allowed_updates=json.dumps(["message", "callback_query"]),
                )
                or []
            )
        except Exception as e:
            if "409" in str(e) or "Conflict" in str(e):
                await asyncio.sleep(3)
            else:
                log.warning("getUpdates: %s", e)
                await asyncio.sleep(4)
            continue
        for u in ups:
            offset = u["update_id"] + 1
            if "callback_query" in u:
                asyncio.create_task(_safe_run(handle_callback(u["callback_query"])))
            elif "message" in u:
                asyncio.create_task(_safe_run(handle_message(u["message"])))


async def _safe_run(coro):
    try:
        await coro
    except Exception as e:
        log.exception("update failed: %s", e)


async def handle_health(reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
    try:
        try:
            req = await asyncio.wait_for(reader.read(1024), timeout=6.0)
        except asyncio.TimeoutError:
            req = b""
        is_head = req.lstrip().upper().startswith(b"HEAD ")
        resp = (
            b"HTTP/1.1 200 OK\r\n"
            b"Content-Type: text/plain; charset=utf-8\r\n"
            b"Content-Length: 2\r\n"
            b"Cache-Control: no-store\r\n"
            b"Connection: close\r\n\r\n"
        )
        if not is_head:
            resp += b"ok"
        writer.write(resp)
        await writer.drain()
        ping_stats["in_ok"] += 1
        ping_stats["in_last"] = time.time()
    except Exception:
        pass
    finally:
        try:
            writer.close()
            await writer.wait_closed()
        except Exception:
            pass


async def ping_one_url(url: str):
    """Пингует URL через отдельный пул соединений (не зависит от очереди парсинга StarPets)."""
    sess = tg_session or web_session
    assert sess is not None
    t0 = time.perf_counter()
    try:
        async with sess.get(
            url,
            headers={"User-Agent": "StarPetsKeepAlive/1.0", "Cache-Control": "no-cache"},
            timeout=aiohttp.ClientTimeout(total=45, connect=10),
        ) as r:
            await r.read()
            dt = time.perf_counter() - t0
            ok = r.status < 400
            return ok, f"HTTP {r.status} · {dt:.2f} с"
    except Exception as e:
        return False, f"ошибка: {type(e).__name__}"


async def run_ping_cycle(retry: bool = True):
    urls = all_ping_urls()
    if not urls:
        return
    for u in urls:
        ok, info = await ping_one_url(u)
        if not ok and retry:
            await asyncio.sleep(20)
            ok, info = await ping_one_url(u)
        ping_stats["out"][u] = (ok, info, time.time())
        if not ok:
            log.warning("будильник %s: %s", u, info)


async def self_ping():
    """Встроенный будильник: стучится раз в ~4.5 мин по всем ссылкам (своей и бота друга)."""
    await asyncio.sleep(15)
    while True:
        try:
            if alarm_enabled():
                await run_ping_cycle(retry=True)
        except Exception as e:
            log.warning("self_ping: %s", e)
        await asyncio.sleep(260 + random.uniform(0, 20))


async def main():
    global web_session, tg_session, fetch_sem, user_sem

    fetch_sem = AdaptiveLimiter(CONCURRENCY, minimum=max(4, CONCURRENCY // 4))
    user_sem = asyncio.Semaphore(3)
    web_connector = aiohttp.TCPConnector(
        limit=max(64, CONCURRENCY * 2),
        limit_per_host=CONCURRENCY + 4,
        ttl_dns_cache=600,
        keepalive_timeout=60,
        enable_cleanup_closed=True,
    )
    tg_connector = aiohttp.TCPConnector(limit=16, limit_per_host=16, ttl_dns_cache=300, enable_cleanup_closed=True)

    web_session = aiohttp.ClientSession(
        connector=web_connector,
        headers=HEADERS,
        timeout=aiohttp.ClientTimeout(total=12, connect=5, sock_read=8),
    )
    tg_session = aiohttp.ClientSession(connector=tg_connector)

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError:
            pass

    try:
        await load_cfg()
        server = await asyncio.start_server(handle_health, "0.0.0.0", PORT)
        asyncio.create_task(tg_writer())
        asyncio.create_task(self_ping())
        asyncio.create_task(monitor_loop())
        if owner():
            await send(owner(), "Бот запущен ⚡", main_menu(owner())[1])

        poll_task = asyncio.create_task(poll_loop())
        stop_task = asyncio.create_task(stop_event.wait())
        await asyncio.wait({poll_task, stop_task}, return_when=asyncio.FIRST_COMPLETED)

        save_cfg()
        try:
            await asyncio.wait_for(tg_upload(), timeout=8.0)
        except Exception:
            pass
        server.close()
    finally:
        await web_session.close()
        await tg_session.close()


if __name__ == "__main__":
    asyncio.run(main())
