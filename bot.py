"""Монитор цен StarPets -> Telegram, с управлением кнопками.

Бот следит за страницами питомцев и пишет, когда лучшая цена на странице
попала в диапазон «от–до». Ничего не покупает.

Переменные окружения (Render -> Environment):
  BOT_TOKEN  токен бота от @BotFather (обязательно)
  CHAT_ID    твой chat id (напиши боту /start, он ответит числом)
  INTERVAL   пауза между проверками, сек (по умолчанию 90)
  DATA_DIR   папка для config.json (по умолчанию текущая)
  Настройки бот ещё копирует себе в Telegram (закреплённый файл в чате с владельцем,
  первый id из CHAT_ID) и после перезапуска Render сам их оттуда достаёт. Диск не нужен.
  FETCH_WORKERS  сколько страниц качать одновременно (по умолчанию 4, для Render Free)
  SELF_PING  1/0: бот сам себя будит раз в 10 мин, чтобы Render Free не засыпал (по умолчанию 1)
"""
import os
import re
import json
import time
import random
import logging
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer

import requests
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import urljoin, urlparse

BOT_TOKEN = os.environ["BOT_TOKEN"]
OWNER_IDS = [x for x in re.split(r"[,\s]+", os.environ.get("CHAT_ID", "")) if x]   # первый = владелец, остальные = пользователи
INTERVAL = int(os.environ.get("INTERVAL", "90"))
PORT = int(os.environ.get("PORT", "10000"))
DATA_DIR = os.environ.get("DATA_DIR", ".")
CONFIG_PATH = os.path.join(DATA_DIR, "config.json")
SECRET_CMD = os.environ.get("SECRET_CMD", "/minecraftzona1234").lower()   # скрытая команда, открывает меню отключения
FAIL_LIMIT = 5   # столько ошибок подряд -> предупреждение о мёртвой ссылке

BASE = "https://starpets.gg/ru/adopt-me/shop/pet"
DEFAULT_ITEMS = [
    {"name": "Arctic Fox (Full-Grown)", "url": f"{BASE}/arctic_fox/2495", "min": 1, "max": 215, "on": True},
    {"name": "Kangaroo (Full-Grown)", "url": f"{BASE}/kangaroo/5897", "min": 1, "max": 550, "on": True},
    {"name": "Flamingo", "url": f"{BASE}/flamingo/3721", "min": 1, "max": 545, "on": True},
]

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Linux; Android 14) AppleWebKit/537.36 "
                  "(KHTML, like Gecko) Chrome/124.0 Mobile Safari/537.36",
    "Accept-Language": "ru-RU,ru;q=0.9",
    "Accept-Encoding": "gzip, deflate",
}
PRICE_RE = re.compile(r"[Цц]ен[аы] от\s*([\d\s.,]+?)\s*₽")
NAME_RE = re.compile(r"Купить\s+(.+?)\s+в Adopt Me")
URL_RE = re.compile(r"^https://(www\.)?starpets\.gg/\S+$")

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
log = logging.getLogger("monitor")

lock = threading.RLock()
cfg = {}
prices = {}          # id -> (цена или None, время)
alerted = {}         # id -> цена, о которой уже сообщили
fails = {}           # id -> ошибок подряд
fail_notified = set()
states = {}          # chat -> ожидаемый ввод
requested = {}       # chat -> имя, запросившего доступ


# ---------- конфиг ----------
STORE_NAME = "starpets_config.json"
cfg_dirty = threading.Event()
tg_state = {"mid": None, "last": None, "ready": True}


def api_file(method, field, payload, **params):
    r = requests.post(f"https://api.telegram.org/bot{BOT_TOKEN}/{method}",
                      data={k: v for k, v in params.items() if v is not None},
                      files={field: (STORE_NAME, payload, "application/json")}, timeout=30)
    j = r.json()
    if not j.get("ok"):
        raise RuntimeError(j.get("description", "telegram error"))
    return j["result"]


def dump_cfg(d):
    return json.dumps(d, ensure_ascii=False, indent=1).encode("utf-8")


def tg_restore():
    """Достаёт настройки из закреплённого файла в чате с владельцем. Возвращает (данные, статус ok/none/error)."""
    chat = OWNER_IDS[0] if OWNER_IDS else None
    if not chat:
        return None, "none"
    for _ in range(3):
        try:
            pin = api("getChat", chat_id=chat).get("pinned_message") or {}
            doc = pin.get("document") or {}
            if doc.get("file_name") != STORE_NAME:
                return None, "none"
            f = api("getFile", file_id=doc["file_id"])
            r = requests.get(f"https://api.telegram.org/file/bot{BOT_TOKEN}/{f['file_path']}", timeout=20)
            r.raise_for_status()
            data = r.json()
            if not isinstance(data, dict) or "items" not in data:
                return None, "none"
            if not isinstance(data.get("users"), dict):
                data["users"] = {}
            tg_state["mid"] = pin["message_id"]
            tg_state["last"] = dump_cfg(data)
            return data, "ok"
        except Exception as e:
            log.warning("tg_restore: %s", e)
            time.sleep(2)
    return None, "error"


def tg_upload():
    """Кладёт актуальные настройки в закреплённый файл (правит его, новых сообщений не плодит)."""
    chat = OWNER_IDS[0] if OWNER_IDS else None
    if not chat:
        return
    with lock:
        payload = dump_cfg(cfg)
    if payload == tg_state["last"]:
        return
    if tg_state["mid"]:
        try:
            api_file("editMessageMedia", "f", payload, chat_id=chat, message_id=tg_state["mid"],
                     media=json.dumps({"type": "document", "media": "attach://f"}))
            tg_state["last"] = payload
            return
        except Exception as e:
            if "not modified" in str(e):
                tg_state["last"] = payload
                return
            log.warning("tg edit: %s", e)
            tg_state["mid"] = None
    m = api_file("sendDocument", "document", payload, chat_id=chat, disable_notification="true",
                 caption="🔒 Резервная копия настроек бота. Не удаляй и не открепляй это сообщение.")
    api("pinChatMessage", chat_id=chat, message_id=m["message_id"], disable_notification="true")
    tg_state["mid"] = m["message_id"]
    tg_state["last"] = payload


def tg_writer():
    while True:
        cfg_dirty.wait()
        time.sleep(3)          # собираем несколько правок в одну отправку
        cfg_dirty.clear()
        try:
            if not tg_state["ready"]:
                data, st = tg_restore()
                if st == "ok":
                    with lock:
                        cfg.clear()
                        cfg.update(data)
                    tg_state["ready"] = True
                    continue
                if st == "error":
                    cfg_dirty.set()
                    time.sleep(60)
                    continue
                tg_state["ready"] = True
            tg_upload()
        except Exception as e:
            log.warning("tg_upload: %s", e)
            cfg_dirty.set()
            time.sleep(30)


def load_cfg():
    global cfg
    try:
        with open(CONFIG_PATH, encoding="utf-8") as f:
            cfg = json.load(f)
        if not isinstance(cfg.get("users"), dict):
            cfg["users"] = {}
        return
    except Exception:
        pass
    data, st = tg_restore()
    if data:
        cfg = data
        log.info("настройки восстановлены из Telegram")
        save_cfg()
        return
    if st == "error":
        tg_state["ready"] = False   # не затираем копию в Telegram, пока не смогли её прочитать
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
    """Для ключа 'all' (все, кроме владельца) или id пользователя.
    None = не отключен; -1 = навсегда; иначе секунд до включения."""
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
    """minutes=None -> навсегда; иначе на столько минут (1 единица = 1 минута)."""
    cfg.setdefault("off", {})[key] = -1 if minutes is None else time.time() + minutes * 60
    save_cfg()


def clear_off(key):
    cfg.setdefault("off", {}).pop(key, None)
    save_cfg()


def blocked(chat):
    """Бот «не работает» для этого чата: отключен лично или общим отключением (владельца оно не касается)."""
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
    text = ("🔒 Скрытое меню\n\nВыбери, кого отключить. 🔴 отключен, 🟢 работает.\n"
            "Пока человек отключен, бот молчит для него: не отвечает на команды и кнопки "
            "и не шлёт уведомления, как будто сервер не работает. Отключить можно и владельца.")
    return text, {"inline_keyboard": rows}


def user_view(key):
    text = f"{user_label(key)}\nСтатус: {off_text(key)}\n\nНа сколько отключить? 1 единица = 1 минута."
    kb = {"inline_keyboard": [
        [btn("10 мин", f"g:t:{key}:10"), btn("60 мин", f"g:t:{key}:60"), btn("1 день", f"g:t:{key}:1440")],
        [btn("♾ Навсегда", f"g:t:{key}:inf"), btn("✍️ Свой срок (мин)", f"g:c:{key}")],
        [btn("✅ Включить", f"g:t:{key}:on")],
        [btn("⬅️ Назад", "g:ref")],
    ]}
    return text, kb


def notify_all(text):
    """Возвращает, скольким людям дошло."""
    sent = 0
    for uid in allowed_ids():
        if blocked(uid):
            continue
        if send(uid, text):
            sent += 1
    return sent


def notify_reason(it):
    """Почему уведомление придёт или не придёт (показываем в карточке питомца)."""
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


# ---------- Telegram ----------
def api(method, **params):
    params = {k: v for k, v in params.items() if v is not None}
    r = requests.post(f"https://api.telegram.org/bot{BOT_TOKEN}/{method}",
                      data=params, timeout=int(params.get("timeout", 10)) + 10)
    try:
        j = r.json()
    except Exception:
        r.raise_for_status()
        raise
    if not j.get("ok"):
        raise RuntimeError(j.get("description", "telegram error"))
    return j["result"]


def send(chat, text, kb=None):
    try:
        api("sendMessage", chat_id=chat, text=text, disable_web_page_preview="true",
            reply_markup=json.dumps(kb) if kb else None)
        return True
    except Exception as e:
        log.warning("send %s: %s", chat, e)
        return False


def edit(chat, mid, text, kb=None):
    try:
        api("editMessageText", chat_id=chat, message_id=mid, text=text,
            disable_web_page_preview="true",
            reply_markup=json.dumps(kb) if kb else None)
    except Exception as e:
        if "not modified" in str(e):
            return
        log.warning("edit: %s", e)
        send(chat, text, kb)


def btn(text, data):
    return {"text": text, "callback_data": data}


# ---------- сайт ----------
BLOCK_MARKS = ("Just a moment", "cf-chl", "Attention Required", "Checking your browser")
AGE_NAMES = {"Newborn", "Junior", "Pre-Teen", "Teen", "Post-Teen", "Full-Grown"}
TAG_RE = re.compile(r"<[^>]+>")
LOWPRICE_RE = re.compile(r'"lowPrice"\s*:\s*"?([\d.]+)')
BEST_RE = re.compile(r"Лучшая цена\s*([\d\s.,]+?)\s*₽")


def to_num(s):
    return float(s.replace(" ", "").replace("\xa0", "").replace(",", "."))


_tls = threading.local()
MAX_WORKERS = int(os.environ.get("FETCH_WORKERS", "4"))   # сколько страниц качать одновременно


def http():
    """Сессия на каждый поток: соединение с сайтом переиспользуется, это быстрее."""
    s = getattr(_tls, "s", None)
    if s is None:
        s = _tls.s = requests.Session()
    return s


def get_html(url):
    # ?currency=RUB заставляет сайт показывать рубли, а не доллары
    r = http().get(url, headers=HEADERS, params={"currency": "RUB"}, timeout=(5, 15))
    if r.status_code in (403, 429, 503) and any(m in r.text for m in BLOCK_MARKS):
        raise RuntimeError(f"сайт блокирует запрос (HTTP {r.status_code})")
    r.raise_for_status()
    return r.text


USD_BEST_RE = re.compile(r"Лучшая цена\s*(?:\$\s*([\d.,]+)|([\d.,]+)\s*\$)")
TITLE_USD_RE = re.compile(r"[Цц]ена от\s*\$\s*([\d.,]+)")
OFFER_RE = re.compile(r'itemprop="price"\s+content="([\d.]+)"\s*>\s*<meta itemprop="priceCurrency" content="([A-Z]+)"')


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


def refresh_rate(force=False):
    """Раз в час сам берёт курс доллара онлайн (если не задан вручную)."""
    if not cfg.get("rate_auto", True):
        return
    if not force and time.time() - rate_info["ts"] < RATE_TTL:
        return
    for src, url, getter in RATE_SOURCES:
        try:
            r = requests.get(url, headers=HEADERS, timeout=15)
            r.raise_for_status()
            v = float(getter(json.loads(r.text)))
            if 20 < v < 500:
                cfg["rate"] = round(v, 2)
                rate_info.update(ts=time.time(), src=src)
                save_cfg()
                log.info("курс %s: %s", src, v)
                return
        except Exception as e:
            log.warning("курс %s: %s", src, e)
    rate_info["ts"] = time.time() - RATE_TTL + 300   # не вышло, повтор через 5 минут


NUXT_RE = re.compile(r'<script[^>]*id="__NUXT_DATA__"[^>]*>(.*?)</script>', re.S)
NUXT_WRAP = ("Reactive", "ShallowReactive", "Ref", "ShallowRef", "EmptyRef", "EmptyShallowRef")


def nuxt_data(html):
    m = NUXT_RE.search(html)
    if not m:
        return None
    try:
        return json.loads(m.group(1))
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
    """Первый словарь с таким ключом, значения раскрыты."""
    for v in data:
        if isinstance(v, dict) and key in v:
            return {k: nuxt_resolve(data, x) for k, x in v.items()}
    return None


def nuxt_price(html):
    """Точная минимальная цена страницы из данных Nuxt: (число, валюта) или None."""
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
    """Версия из данных страницы: features -> flyable / rideable (+ pumping: neon / mega). None, если нет данных."""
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
    """Цена в долларах: сначала блок «Лучшая цена», потом минимум из предложений, потом заголовок."""
    text = TAG_RE.sub(" ", html)
    m = USD_BEST_RE.search(text)
    if m:
        return to_num(m.group(1) or m.group(2))
    offers = [float(p) for p, c in OFFER_RE.findall(html) if c == "USD"]
    if offers:
        return min(offers)
    m = TITLE_USD_RE.search(html)
    if m:
        return to_num(m.group(1))
    return None


def parse_html(html):
    if any(m in html[:6000] for m in BLOCK_MARKS):
        raise RuntimeError("сайт отдал страницу проверки вместо данных")
    nm = NAME_RE.search(html)
    name = nm.group(1).strip() if nm else None
    price = None
    for rx, src in ((PRICE_RE, html), (BEST_RE, TAG_RE.sub(" ", html[:250000]))):
        pm = rx.search(src)
        if pm:
            price = to_num(pm.group(1))
            break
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
        price = None   # 0 ₽ = на странице нет реальных предложений
    if name is None and price is None:
        raise RuntimeError("страница без данных (сайт отдал заглушку без цен)")
    return name, price


def fetch_page(url):
    return parse_html(get_html(url))


def item_pages(it):
    return [tuple(p) for p in it.get("ages") or []] or [("", it["url"])]


def fetch_many(items):
    """Качает страницы всех питомцев и всех их возрастов одновременно.
    Возвращает {id: [(возраст, ссылка, цена)]} или {id: Exception}."""
    tasks = [(it["id"], age, u) for it in items for age, u in item_pages(it)]

    def job(t):
        try:
            return fetch_page(t[2])[1], None
        except Exception as e:
            return None, e

    if not tasks:
        return {}
    with ThreadPoolExecutor(max_workers=min(MAX_WORKERS, len(tasks))) as ex:
        outs = list(ex.map(job, tasks))
    res, errs = {}, {}
    for (iid, age, u), (p, e) in zip(tasks, outs):
        if e is not None:
            errs[iid] = e
            log.warning("%s %s: %s", iid, age, e)
        else:
            res.setdefault(iid, []).append((age, u, p))
    return {it["id"]: (res.get(it["id"]) or errs.get(it["id"]) or RuntimeError("нет страниц")) for it in items}


def fetch_item(it):
    """Все возрасты питомца сразу. Возвращает [(возраст, ссылка, цена)]."""
    r = fetch_many([it])[it["id"]]
    if isinstance(r, Exception):
        raise r
    return r


VERSIONS = ["DEF", "F", "R", "FR"]
A_TAG_RE = re.compile(r"<a\b([^>]*)>", re.I)
VER_EL_RE = re.compile(r"<(?:a|button|div|span|label|li)\b([^>]*)>\s*(?:<[^>]+>\s*)*(Flyable|Rideable)\b", re.I)
SEL_RE = re.compile(r"(?:^|[\s\"'_:-])(?<!not-)(?<!non-)(?:is[-_])?(?:active|selected|checked|current|chosen|pressed|toggled|enabled|on|true)(?=$|[\s\"'_:-])", re.I)
ATTR_RE = re.compile(r"(?:class|data-[\w-]+|aria-[\w-]+)=[\"']([^\"']*)[\"']", re.I)
ARIA_RE = re.compile(r"aria-(?:pressed|selected|current|checked)=[\"'](?:true|page)", re.I)


def is_sel(attrs):
    cls = " ".join(ATTR_RE.findall(attrs))
    return bool(SEL_RE.search(cls) or ARIA_RE.search(attrs))


def detect_version(html, url):
    """DEF / F / R / FR по выбранным кнопкам «Flyable» и «Rideable». None, если не уверены."""
    v = nuxt_version(html, url)
    if v:
        return v
    path = urlparse(url).path
    calibrated = False   # проверяем, что выбранную кнопку (ссылку на эту же страницу) вообще видно по классу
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
        return None   # «ничего не выбрано» нельзя отличить от «не умею читать выбор»: не гадаем
    return "FR" if f and r else "F" if f else "R"


def vtag(it):
    v = it.get("ver")
    return f" [{v}]" if v and v != "?" else ""


def needs_ver(it):
    return not it.get("ver_manual") and it.get("ver_v") != 2


def ensure_version(it):
    """Один раз пытаемся определить версию (F/R/FR/DEF) по странице; не вышло -> «?», ставится кнопками."""
    if not needs_ver(it):
        return
    try:
        html = get_html(it["url"])
    except Exception as e:
        log.warning("ver %s: %s", it.get("name"), e)
        return
    v = detect_version(html, it["url"])
    with lock:
        if it in cfg["items"] and needs_ver(it):
            it["ver"] = v or "?"
            it["ver_v"] = 2
            save_cfg()


def min_of(res):
    """Самый дешёвый возраст вообще (цена, возраст, ссылка)."""
    priced = [r for r in res if r[2] is not None]
    return min(priced, key=lambda r: r[2]) if priced else None


def ages_line(res):
    return ", ".join(f"{a} {fmt(p) if p is not None else '—'}" for a, _, p in res if a)


def ensure_ages(it):
    """Старые записи на одну страницу сами превращаем в «все возрасты» (и убираем дубли)."""
    if it.get("ages") or it.get("single"):
        return
    try:
        html = get_html(it["url"])
        ages = extract_ages(html, it["url"])
        ver = detect_version(html, it["url"]) if needs_ver(it) else None
    except Exception as e:
        log.warning("ages %s: %s", it.get("name"), e)
        return
    with lock:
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
            if (other is not it and other.get("ages") and {u for _, u in other["ages"]} == urls
                    and other["min"] == it["min"] and other["max"] == it["max"]):
                cfg["items"].remove(it)   # точно такая же запись уже есть, дубль не нужен
                save_cfg()
                return
        it["ages"] = [list(a) for a in ages]
        it["name"] = base_name(it["name"])
        save_cfg()


def migrate_items():
    with lock:
        todo = list(cfg["items"])
    for it in todo:
        ensure_ages(it)
        ensure_version(it)


def best_of(it, res):
    """Самый дешёвый возраст из попавших в диапазон, а если таких нет, самый дешёвый вообще."""
    priced = [r for r in res if r[2] is not None]
    if not priced:
        return None
    inr = [r for r in priced if it["min"] <= r[2] <= it["max"]]
    return min(inr or priced, key=lambda r: r[2])


AGE_ORDER = ["Newborn", "Junior", "Pre-Teen", "Teen", "Post-Teen", "Full-Grown"]
ANCHOR_RE = re.compile(r"<a\b[^>]*?href=[\"']([^\"']+)[\"'][^>]*>(.*?)</a>", re.S | re.I)


def extract_ages(html, url):
    """Ссылки на страницы всех возрастов этого же питомца (ищет по всей странице)."""
    m = re.search(r"/shop/pet/([^/]+)/\d+", url)
    if not m:
        return []
    slug = m.group(1)
    found = {}
    for a in ANCHOR_RE.finditer(html):
        href = a.group(1).replace("&amp;", "&")
        label = re.sub(r"\s+", " ", TAG_RE.sub(" ", a.group(2))).strip()
        # на странице есть и другие ссылки этого питомца (карусель), берём первую на каждый возраст
        if label in AGE_NAMES and f"/shop/pet/{slug}/" in href and label not in found:
            found[label] = urljoin(url, href).split("?")[0]
    return [(k, found[k]) for k in AGE_ORDER if k in found]


def base_name(name):
    return re.sub(r"\s*\([^)]*\)\s*$", "", name).strip() or name


def add_ages(name, ages, lo, hi):
    have = {urlparse(i["url"]).path for i in cfg["items"]}
    added = 0
    for age, u in ages:
        if urlparse(u).path in have:
            continue
        iid = cfg["next_id"]
        cfg["next_id"] += 1
        cfg["items"].append({"id": iid, "name": name if age == "эта страница" else f"{base_name(name)} ({age})", "url": u,
                             "min": lo, "max": hi, "on": True, "single": True})
        have.add(urlparse(u).path)
        added += 1
    save_cfg()
    return added


def add_all_ages(name, ages, lo, hi, url):
    """Одна запись, которая следит сразу за всеми возрастами питомца."""
    iid = cfg["next_id"]
    cfg["next_id"] += 1
    cfg["items"].append({"id": iid, "name": base_name(name), "url": url,
                         "ages": [list(a) for a in ages], "min": lo, "max": hi, "on": True})
    save_cfg()


def currency_test(url):
    """Пробует разные способы попросить у сайта рубли и показывает, какой сработал."""
    names = ["currency", "cur", "selectedCurrency", "selected_currency", "currencyCode",
             "currency_code", "user_currency", "userCurrency", "app_currency"]
    tries = [(f"cookie {n}=RUB", {"cookies": {n: "RUB"}}) for n in names]
    tries += [("cookie currency=rub", {"cookies": {"currency": "rub"}}),
              ("?currency=RUB", {"params": {"currency": "RUB"}}),
              ("?cur=RUB", {"params": {"cur": "RUB"}}),
              ("?currency=rub", {"params": {"currency": "rub"}}),
              ("заголовок X-Currency", {"headers": {"X-Currency": "RUB"}})]
    ok, bad = [], 0
    for label, kw in tries:
        try:
            h = dict(HEADERS)
            h.update(kw.get("headers", {}))
            r = requests.get(url, headers=h, cookies=kw.get("cookies"),
                             params=kw.get("params"), timeout=20)
            t = re.search(r"<title>(.*?)</title>", r.text, re.S)
            title = t.group(1).strip() if t else ""
            if "₽" in title or "₽" in r.text[:200000] and "$" not in title:
                ok.append(f"✅ {label}: {title[:80]}")
            else:
                bad += 1
        except Exception as e:
            bad += 1
            log.warning("currency_test %s: %s", label, e)
        time.sleep(0.5)
    if ok:
        return "Сработало:\n" + "\n".join(ok) + f"\nНе сработало вариантов: {bad}"
    return f"Ни один из {len(tries)} способов не дал рубли."


def debug_text(url):
    try:
        r = requests.get(url, headers=HEADERS, params={"currency": "RUB"}, timeout=20)
    except Exception as e:
        return f"Ошибка запроса: {e}"
    html = r.text
    t = re.search(r"<title>(.*?)</title>", html, re.S)
    i = html.find("₽")
    lines = [f"Страница: {url}",
             f"HTTP {r.status_code}, {len(html)} символов",
             f"title: {t.group(1).strip()[:150] if t else 'нет'}",
             f"знак ₽ в HTML: {'есть' if i >= 0 else 'нет'}",
             f"слово «Возраст»: {'есть' if 'Возраст' in html else 'нет'}",
             f"ссылок /shop/pet/: {html.count('/shop/pet/')}"]
    if i >= 0:
        lines.append("рядом с ₽: " + TAG_RE.sub(" ", html[max(0, i - 120):i + 20]).strip()[-150:])
    lines.append("cookies: " + ", ".join(r.cookies.keys() or ["нет"]))
    body = html[html.find("<body"):] if "<body" in html else html
    k0 = body.find("currencySwitcher")
    if k0 >= 0:
        lines.append("[переключатель валюты] " + re.sub(r"\s+", " ", body[max(0, k0 - 40):k0 + 260]))
    for key in ("minPrice", "min_price", "bestPrice", "best_price", "lowPrice", "priceFrom", "fromPrice", "cheapest"):
        k1 = html.find(key)
        if k1 >= 0:
            lines.append(f"[{key}] " + re.sub(r"\s+", " ", html[max(0, k1 - 40):k1 + 120]))
    data = nuxt_data(html)
    if data:
        rec = nuxt_find(data, "minPrice")
        lines.append("[nuxt minPrice] " + (json.dumps(rec, ensure_ascii=False)[:450] if rec else "нет"))
        lst = nuxt_find(data, "price")
        lines.append("[nuxt price] " + (json.dumps(lst, ensure_ascii=False)[:450] if lst else "нет"))
    k2 = html.find("__NUXT")
    lines.append(f"__NUXT данные: {'есть' if k2 >= 0 else 'нет'}")
    text = TAG_RE.sub(" ", html)
    k = text.find("Лучшая цена")
    lines.append("«Лучшая цена»: " + (re.sub(r"\s+", " ", text[k:k + 60]) if k >= 0 else "не найдено"))
    offers = [(float(p), c) for p, c in OFFER_RE.findall(html)]
    if offers:
        lines.append(f"предложений: {len(offers)}, минимум {min(offers)[0]} {offers[0][1]}, первые: {[o[0] for o in offers[:4]]}")
    lines.append(f"доллары: {find_usd(html)}, курс: {rate():g} ₽/$")
    lines.append(f"версия (F/R): {detect_version(html, url)}, из данных страницы: {nuxt_version(html, url)}")
    seen = set()
    for m in VER_EL_RE.finditer(html):
        nm = m.group(2).lower()
        if nm in seen:
            continue
        seen.add(nm)
        lines.append(f"{m.group(2)}: ..." + html[max(0, m.start() - 200):m.end() + 40].replace("\n", " "))
    for m in A_TAG_RE.finditer(html):
        h = re.search(r"href=[\"']([^\"']+)", m.group(1))
        if h and urlparse(h.group(1)).path == urlparse(url).path:
            lines.append("ссылка на эту страницу: " + m.group(0)[:200])
            break
    ag = extract_ages(html, url)
    lines.append(f"возрасты найдено: {len(ag)}: " + ", ".join(a for a, _ in ag))
    lines.append(f"ссылок <a> всего: {len(ANCHOR_RE.findall(html))}, слово Newborn: {html.count('Newborn')}")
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


# ---------- экраны ----------
HELP = (
    "Как пользоваться\n\n"
    "Бот раз в ~90 секунд открывает страницы питомцев на StarPets и смотрит лучшую "
    "цену на странице. Если цена попала в твой диапазон «от–до», он пишет тебе со "
    "ссылкой. Покупаешь ты сам. О той же цене повторно не пишет, а если цена "
    "изменилась, напишет снова.\n\n"
    "Кнопки:\n"
    "💰 Самые дешёвые сейчас: свежие цены по всем питомцам, от дешёвых к дорогим.\n"
    "🔔/🔕 Уведомления: общий выключатель. В выключенном виде бот молчит.\n"
    "📋 Мои питомцы: выбери питомца, там можно включить/выключить его отдельно, "
    "сменить ссылку, сменить цены или удалить.\n"
    "➕ Добавить питомца: пришли ссылку, потом цены «от до», например 1 550. Бот предложит "
    "следить за всеми возрастами сразу: это одна запись, бот смотрит все возрасты и берёт самый дешёвый. В карточке питомца есть кнопка 📚 Все возрасты.\n\n"
    "Какую ссылку брать: на сайте открой питомца, выбери возраст, тип (Neon/Mega) и "
    "свойства Flyable/Rideable. Каждый вариант это отдельная страница. Скопируй её "
    "адрес из браузера и пришли боту.\n\n"
    "Если ссылка перестала работать, бот сам предупредит. Тогда: 📋 Мои питомцы → "
    "питомец → 🔗 Сменить ссылку.\n\n"
    "👥 Пользователи (только у владельца): друг пишет боту /start, тебе приходит запрос с "
    "кнопкой «Разрешить». У всех общий список питомцев и общие уведомления.\n\n"
    "Команды: /menu меню, /help эта инструкция, /cancel отменить ввод, /debug 2 проверка страницы питомца №2 из списка, "
    "что бот видит на сайте, /rate курс рубля к доллару (сайт показывает боту цены в $, бот сам берёт курс онлайн раз в час)."
)


def main_menu(chat=None):
    n = len(cfg["items"])
    on = cfg.get("notify", True)
    text = (f"Монитор цен StarPets\nСлежу за страницами: {n}\n"
            f"Уведомления: {'ВКЛ' if on else 'ВЫКЛ'}")
    kb = {"inline_keyboard": [
        [btn("💰 Самые дешёвые сейчас", "cheap")],
        [btn("🔔 Уведомления: ВКЛ (выключить)" if on else "🔕 Уведомления: ВЫКЛ (включить)", "tgl")],
        [btn("📋 Мои питомцы", "list")],
        [btn("➕ Добавить питомца", "add")],
        [btn("❓ Инструкция", "help")],
    ]}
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


def request_access(msg):
    chat = str(msg["chat"]["id"])
    frm = msg.get("from") or {}
    label = " ".join(x for x in (frm.get("first_name"), ("@" + frm["username"]) if frm.get("username") else "") if x)
    if chat in requested:
        send(chat, "Запрос уже отправлен владельцу. Подожди.")
        return
    requested[chat] = label
    send(chat, "Это приватный бот. Запрос на доступ отправлен владельцу.")
    send(owner(), f"Запрос доступа: {label or 'без имени'}\nID: {chat}",
         {"inline_keyboard": [[btn("✅ Разрешить", f"ua:{chat}"), btn("❌ Отклонить", f"ud:{chat}")]]})


def list_view():
    rows = []
    for it in cfg["items"]:
        icon = "🔔" if it.get("on", True) else "🔕"
        rows.append([btn(f"{icon} {it['name']}{vtag(it)}{' (все возрасты)' if it.get('ages') else ''} · {it['min']:g}–{it['max']:g} ₽", f"it:{it['id']}")])
    rows.append([btn("➕ Добавить питомца", "add")])
    rows.append([btn("⬅️ Меню", "menu")])
    text = "Мои питомцы:" if cfg["items"] else "Список пуст. Добавь питомца."
    return text, {"inline_keyboard": rows}


def item_view(iid):
    it = get_item(iid)
    if not it:
        return list_view()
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
    text = (f"{it['name']}{vtag(it)}\n"
            f"Версия: {it.get('ver') or '?'}  (DEF обычный, F летает, R ездит, FR оба; N- неон, M- мега)\n"
            f"Диапазон: {it['min']:g}–{it['max']:g} ₽\n"
            f"Сейчас: {cur}\n"
            f"Слежение: {'ВКЛ' if it.get('on', True) else 'ВЫКЛ'}\n"
            f"Уведомление: {notify_reason(it)}\n\n"
            f"{links}")
    kb = {"inline_keyboard": [
        [btn("🔕 Выключить" if it.get("on", True) else "🔔 Включить", f"itg:{iid}")],
        [btn("🔗 Сменить ссылку", f"iu:{iid}"), btn("💲 Сменить цены", f"ip:{iid}")],
        [btn(("✅ " if it.get("ver") == v else "") + v, f"iv:{iid}:{v}") for v in VERSIONS],
        [btn("🔍 Определить версию сам", f"iv:{iid}:auto")],
        [btn("🧪 Тест уведомления", f"tn:{iid}")],
        [btn("📚 Все возрасты", f"ia:{iid}")],
        [btn("🗑 Удалить", f"id:{iid}")],
        [btn("⬅️ Назад", "list")],
    ]}
    return text, kb


def cheap_view():
    refresh_rate()
    t0 = time.time()
    migrate_items()
    items = list(cfg["items"])
    got = fetch_many(items)
    rows = []
    for it in items:
        age, url = "", it["url"]
        res = got.get(it["id"])
        try:
            if isinstance(res, Exception) or res is None:
                raise res or RuntimeError("нет данных")
            best = min_of(res)
            price, age, url = (best[2], best[0], best[1]) if best else (None, "", it["url"])
            prices[it["id"]] = (price, time.time(), age, res)
            fails[it["id"]] = 0
        except Exception as e:
            log.warning("cheap %s: %s", it["name"], e)
            price = "err"
        rows.append((it, price, age, url))

    def key(r):
        p = r[1]
        return (isinstance(p, str) or p is None, p if isinstance(p, float) else 0)

    rows.sort(key=key)
    lines = ["Самые дешёвые сейчас:"]
    total = len(rows)
    rows = rows[:8]
    for n, (it, p, age, url) in enumerate(rows, 1):
        if p == "err":
            lines.append(f"{n}. {it['name']}: страница не открылась ⚠️")
            continue
        mark = ""
        if p is not None:
            mark = " ✅ в диапазоне" if it["min"] <= p <= it["max"] else " ❌ выше диапазона" if p > it["max"] else " ⬇️ ниже диапазона"
        lines.append(f"{n}. {it['name']}{vtag(it)}: {fmt(p)} (лимит {it['min']:g}–{it['max']:g}){mark}")
    if total > 8:
        lines.append(f"…и ещё {total - 8}. Полный список: 📋 Мои питомцы.")
    lines.append(f"⏱ Проверка заняла {time.time() - t0:.1f} с")
    kb = {"inline_keyboard": [[btn("🔄 Обновить", "cheap")], [btn("⬅️ Меню", "menu")]]}
    return "\n".join(lines), kb


def cancel_kb(back="menu"):
    return {"inline_keyboard": [[btn("Отмена", back)]]}


# ---------- обработчики ----------
def handle_callback(cb):
    msg = cb.get("message") or {}
    chat = msg.get("chat", {}).get("id")
    mid = msg.get("message_id")
    data = cb.get("data", "")
    if chat is not None and blocked(chat) and not data.startswith("g:"):
        return   # бот «не работает»: даже не отвечаем на нажатие
    try:
        api("answerCallbackQuery", callback_query_id=cb["id"])
    except Exception:
        pass
    if chat is None or not (is_user(chat) or data.startswith("g:")):
        return
    pending = states.pop(chat, None)

    with lock:
        if data.startswith("g:"):
            parts = data.split(":")
            act = parts[1] if len(parts) > 1 else ""
            key = parts[2] if len(parts) > 2 else ""
            if key and key != "all" and not re.fullmatch(r"-?\d{1,20}", key):
                return
            if act == "close":
                try:
                    api("deleteMessage", chat_id=chat, message_id=mid)
                except Exception:
                    pass
                return
            if act == "u" and key:
                edit(chat, mid, *user_view(key))
            elif act == "c" and key:
                states[chat] = {"act": "g_custom", "key": key}
                edit(chat, mid, f"{user_label(key)}\nНа сколько минут отключить?\n"
                                f"Пришли целое число от 1 (например 90) или ∞ для бесконечности.",
                     cancel_kb(f"g:u:{key}"))
            elif act == "t" and key and len(parts) > 3:
                val = parts[3]
                if val == "on":
                    clear_off(key)
                elif val == "inf":
                    set_off(key, None)
                elif val.isdigit() and int(val) >= 1:
                    set_off(key, int(val))
                edit(chat, mid, *user_view(key))
            else:
                edit(chat, mid, *hidden_view())
        elif data in ("users", "uadd") or data.startswith(("ur:", "ua:", "ud:")):
            if not is_admin(chat):
                return
            if data == "users":
                edit(chat, mid, *users_view())
            elif data == "uadd":
                states[chat] = {"act": "add_user"}
                edit(chat, mid, "Пришли Telegram ID человека (число). Он должен хотя бы раз "
                                "написать боту /start. Проще: пусть просто напишет боту /start, "
                                "и тебе придёт запрос с кнопкой «Разрешить».", cancel_kb("users"))
            elif data.startswith("ur:"):
                cfg["users"].pop(data[3:], None)
                save_cfg()
                edit(chat, mid, *users_view())
            elif data.startswith("ua:"):
                uid = data[3:]
                cfg["users"][uid] = requested.pop(uid, "") or "добавлен вручную"
                save_cfg()
                edit(chat, mid, f"✅ Доступ выдан: {uid} {cfg['users'][uid]}")
                send(uid, "Тебе дали доступ ✅ Открой меню:", main_menu(uid)[1])
            elif data.startswith("ud:"):
                uid = data[3:]
                requested.pop(uid, None)
                edit(chat, mid, f"❌ Отклонено: {uid}")
        elif data in ("aa:y", "aa:n"):
            if pending and pending.get("act") == "add_ages":
                if data == "aa:y":
                    add_all_ages(pending["name"], pending["ages"], pending["lo"], pending["hi"], pending["url"])
                    done = (f"Добавил: {base_name(pending['name'])}. Слежу за всеми возрастами "
                            f"({len(pending['ages'])}), беру самый дешёвый ✅")
                else:
                    add_ages(pending["name"], [(pending["age"], pending["url"])], pending["lo"], pending["hi"])
                    done = "Добавил только эту страницу ✅"
                edit(chat, mid, done + "\n\n" + main_menu(chat)[0], main_menu(chat)[1])
        elif data.startswith("ia:"):
            it = get_item(int(data[3:]))
            if it:
                try:
                    ages = extract_ages(get_html(it["url"]), it["url"])
                except Exception as e:
                    ages = []
                    log.warning("ages: %s", e)
                if len(ages) < 2:
                    edit(chat, mid, "Не нашёл другие возрасты на этой странице.", item_view(it["id"])[1])
                else:
                    it["ages"] = [list(a) for a in ages]
                    it["name"] = base_name(it["name"])
                    reset_item_state(it["id"])
                    save_cfg()
                    edit(chat, mid, f"Теперь слежу за всеми возрастами ({len(ages)}) одной записью "
                                    f"с ценами {it['min']:g}–{it['max']:g} ₽ ✅\n"
                                    f"Отдельные записи этого питомца можно удалить.",
                         {"inline_keyboard": [[btn("📋 Мои питомцы", "list")], [btn("⬅️ Меню", "menu")]]})
        elif data == "menu":
            edit(chat, mid, *main_menu(chat))
        elif data == "help":
            edit(chat, mid, HELP, {"inline_keyboard": [[btn("⬅️ Меню", "menu")]]})
        elif data == "tgl":
            cfg["notify"] = not cfg.get("notify", True)
            save_cfg()
            edit(chat, mid, *main_menu(chat))
        elif data == "list":
            edit(chat, mid, *list_view())
        elif data == "add":
            states[chat] = {"act": "add_url"}
            edit(chat, mid, "Пришли ссылку на страницу питомца на starpets.gg\n"
                            "(скопируй адрес из браузера).", cancel_kb())
        elif data.startswith("it:"):
            edit(chat, mid, *item_view(int(data[3:])))
        elif data.startswith("itg:"):
            it = get_item(int(data[4:]))
            if it:
                it["on"] = not it.get("on", True)
                alerted.pop(it["id"], None)
                save_cfg()
                edit(chat, mid, *item_view(it["id"]))
        elif data.startswith("tn:"):
            it = get_item(int(data[3:]))
            if it:
                notify_all(f"🧪 Тест уведомления: {it['name']}{vtag(it)}\nЕсли ты это видишь, уведомления доходят.")
                edit(chat, mid, *item_view(it["id"]))
        elif data.startswith("iv:"):
            _, sid, code = data.split(":")
            it = get_item(int(sid))
            if it:
                if code == "auto":
                    it.pop("ver", None)
                    it.pop("ver_manual", None)
                    it.pop("ver_v", None)
                    it.pop("ver_v", None)
                    ensure_version(it)
                elif code in VERSIONS:
                    it["ver"] = code
                    it["ver_manual"] = True
                save_cfg()
                edit(chat, mid, *item_view(it["id"]))
        elif data.startswith("iu:"):
            iid = int(data[3:])
            states[chat] = {"act": "set_url", "id": iid}
            edit(chat, mid, "Пришли новую ссылку на страницу этого питомца.", cancel_kb(f"it:{iid}"))
        elif data.startswith("ip:"):
            iid = int(data[3:])
            states[chat] = {"act": "set_range", "id": iid}
            edit(chat, mid, "Пришли новые цены: от и до, например 1 550\n"
                            "(одно число = «до», а «от» будет 1).", cancel_kb(f"it:{iid}"))
        elif data.startswith("idy:"):
            iid = int(data[4:])
            cfg["items"] = [i for i in cfg["items"] if i["id"] != iid]
            for d in (prices, alerted, fails):
                d.pop(iid, None)
            fail_notified.discard(iid)
            save_cfg()
            edit(chat, mid, *list_view())
        elif data.startswith("id:"):
            iid = int(data[3:])
            it = get_item(iid)
            if it:
                edit(chat, mid, f"Удалить «{it['name']}»?",
                     {"inline_keyboard": [[btn("Да, удалить", f"idy:{iid}"), btn("Отмена", f"it:{iid}")]]})

    if data == "cheap":
        edit(chat, mid, "Проверяю цены, подожди несколько секунд…")
        with lock:
            text, kb = cheap_view()
        edit(chat, mid, text, kb)


def check_url(url):
    """Возвращает (name, ages, error)."""
    if not URL_RE.match(url):
        return None, [], "Нужна ссылка вида https://starpets.gg/…"
    try:
        html = get_html(url)
        name, _ = parse_html(html)
    except Exception as e:
        return None, [], f"Не смог прочитать страницу ({e})"
    return name or slug_name(url), extract_ages(html, url), None


def reset_item_state(iid):
    alerted.pop(iid, None)
    prices.pop(iid, None)
    fails[iid] = 0
    fail_notified.discard(iid)


def handle_message(msg):
    chat = msg.get("chat", {}).get("id")
    text = (msg.get("text") or "").strip()
    if chat is None:
        return

    cmd = text.lower().split()[0].split("@")[0] if text else ""
    if cmd == SECRET_CMD:
        with lock:
            states.pop(chat, None)
            try:
                api("deleteMessage", chat_id=chat, message_id=msg.get("message_id"))   # убрать команду из чата
            except Exception:
                pass
            send(chat, *hidden_view())
        return
    gst = states.get(chat) or {}
    if gst.get("act") == "g_custom":
        key = gst.get("key", "all")
        if text.lower().startswith("/cancel"):
            states.pop(chat, None)
            send(chat, *user_view(key))
            return
        if not text.startswith("/"):
            t = text.strip().lower()
            if t in ("∞", "inf", "навсегда", "бесконечно"):
                mins = None
            elif re.fullmatch(r"\d{1,9}", t) and int(t) >= 1:
                mins = int(t)
            else:
                send(chat, "Нужно целое число минут от 1 или ∞. Пришли ещё раз или /cancel.")
                return
            with lock:
                states.pop(chat, None)
                set_off(key, mins)
                send(chat, *user_view(key))
            return
    if blocked(chat):
        return   # бот «не работает»: молчим

    if text.startswith("/start"):
        with lock:
            if not owner():
                cfg["owner"] = str(chat)
                save_cfg()
        if not is_user(chat):
            request_access(msg)
            return
        if is_admin(chat):
            send(chat, f"Твой CHAT_ID: {chat}\n"
                       f"Впиши его в переменную CHAT_ID на Render, чтобы доступ не сбрасывался "
                       f"при перезапуске. Друзей можно добавить через запятую: 123,456.")
        send(chat, *main_menu(chat))
        return
    if not is_user(chat):
        if not owner():
            send(chat, "Напиши /start.")
        return

    with lock:
        if text.startswith("/menu"):
            states.pop(chat, None)
            send(chat, *main_menu(chat))
            return
        if text.startswith("/help"):
            send(chat, HELP, {"inline_keyboard": [[btn("⬅️ Меню", "menu")]]})
            return
        if text.startswith("/rate"):
            arg = text[5:].strip().lower()
            nums = re.findall(r"\d+(?:[.,]\d+)?", arg)
            if arg == "auto":
                cfg["rate_auto"] = True
                save_cfg()
                refresh_rate(force=True)
            elif nums:
                cfg["rate"] = to_num(nums[0])
                cfg["rate_auto"] = False
                save_cfg()
            mode = (f"автоматически ({rate_info['src'] or 'ещё не обновлялся'})"
                    if cfg.get("rate_auto", True) else "вручную")
            send(chat, f"Курс: {rate():g} ₽ за $1, обновляется {mode}.\n"
                       f"/rate auto: брать онлайн, /rate 82.5: задать вручную.")
            return
        if text.startswith("/currency"):
            send(chat, "Пробую способы включить рубли, подожди секунд 15…")
            url = cfg["items"][0]["url"] if cfg["items"] else DEFAULT_ITEMS[0]["url"]
            send(chat, currency_test(url))
            return
        if text.startswith("/debug"):
            send(chat, "Проверяю…")
            nn = re.findall(r"\d+", text)
            idx = int(nn[0]) - 1 if nn else 0
            items = cfg["items"]
            url = items[idx]["url"] if 0 <= idx < len(items) else DEFAULT_ITEMS[0]["url"]
            send(chat, debug_text(url)[:4000])
            return
        if text.startswith("/cancel"):
            states.pop(chat, None)
            send(chat, "Отменил.", main_menu(chat)[1])
            return

        st = states.get(chat)
        if not st:
            send(chat, "Нажми /menu, чтобы открыть кнопки.")
            return

        act = st["act"]
        if act in ("add_url", "set_url"):
            name, ages, err = check_url(text)
            if err:
                send(chat, err + "\nПришли ссылку ещё раз или /cancel.")
                return
            if act == "add_url":
                states[chat] = {"act": "add_range", "url": text, "name": name, "ages": ages}
                send(chat, f"Нашёл: {name}\nТеперь пришли цены: от и до, например 1 550",
                     cancel_kb())
            else:
                it = get_item(st["id"])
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
                    send(chat, "Ссылка обновлена ✅")
                    send(chat, *item_view(it["id"]))
        elif act == "add_user":
            if not is_admin(chat):
                states.pop(chat, None)
                return
            m_id = re.fullmatch(r"\d{5,15}", text.strip())
            if not m_id:
                send(chat, "Нужен ID: только цифры. Пришли ещё раз или /cancel.")
                return
            states.pop(chat, None)
            uid = m_id.group(0)
            cfg["users"][uid] = "добавлен вручную"
            save_cfg()
            send(chat, f"Добавил {uid} ✅")
            send(chat, *users_view())
        elif act in ("add_range", "set_range"):
            rng = parse_range(text)
            if not rng:
                send(chat, "Не понял цены. Пришли два числа: от и до, например 1 550\nили /cancel.")
                return
            lo, hi = rng
            if act == "add_range":
                ages = st.get("ages") or []
                cur_age = next((a for a, u in ages if urlparse(u).path == urlparse(st["url"]).path),
                               "эта страница")
                if len(ages) >= 2:
                    states[chat] = {"act": "add_ages", "url": st["url"], "name": st["name"],
                                    "ages": ages, "lo": lo, "hi": hi, "age": cur_age}
                    send(chat, f"Нашёл возрастов: {len(ages)}. Следить за всеми сразу (одна запись, бот берёт "
                               f"самый дешёвый возраст) с ценами {lo:g}–{hi:g} ₽ или только за этой страницей?",
                         {"inline_keyboard": [[btn(f"Все возрасты ({len(ages)})", "aa:y")],
                                              [btn("Только эта страница", "aa:n")]]})
                else:
                    states.pop(chat, None)
                    add_ages(st["name"], [(cur_age, st["url"])], lo, hi)
                    send(chat, f"Добавил: {st['name']}, {lo:g}–{hi:g} ₽ ✅\n"
                               f"Других возрастов на странице не нашёл ({len(ages)}). "
                               f"Если они там есть, пришли мне ответ команды /debug.")
                    send(chat, *main_menu(chat))
            else:
                it = get_item(st["id"])
                states.pop(chat, None)
                if it:
                    it["min"], it["max"] = lo, hi
                    alerted.pop(it["id"], None)
                    save_cfg()
                    send(chat, "Цены обновлены ✅")
                    send(chat, *item_view(it["id"]))


def poll_loop():
    try:
        api("deleteWebhook")
    except Exception as e:
        log.warning("deleteWebhook: %s", e)
    offset = None
    while True:
        try:
            ups = api("getUpdates", timeout=30, offset=offset,
                      allowed_updates=json.dumps(["message", "callback_query"])) or []
        except Exception as e:
            log.warning("getUpdates: %s", e)
            time.sleep(5)
            continue
        for u in ups:
            offset = u["update_id"] + 1
            try:
                if "callback_query" in u:
                    handle_callback(u["callback_query"])
                elif "message" in u:
                    handle_message(u["message"])
            except Exception as e:
                log.exception("update failed: %s", e)


# ---------- мониторинг ----------
def monitor_loop():
    while True:
        try:
            refresh_rate()
            migrate_items()
            with lock:
                items = [dict(i) for i in cfg["items"]]
            for it in items:
                iid = it["id"]
                try:
                    res = fetch_item(it)
                except Exception as e:
                    log.warning("%s: %s", it["name"], e)
                    with lock:
                        fails[iid] = fails.get(iid, 0) + 1
                        if (fails[iid] >= FAIL_LIMIT and iid not in fail_notified
                                and owner() and get_item(iid)):
                            fail_notified.add(iid)
                            notify_all(f"⚠️ Ссылка не открывается: {it['name']}\n{it['url']}\n"
                                          f"Открой /menu → 📋 Мои питомцы → питомец → 🔗 Сменить ссылку.")
                    continue
                with lock:
                    if not get_item(iid):
                        continue
                    fails[iid] = 0
                    fail_notified.discard(iid)
                    cur = get_item(iid)
                    best = best_of(cur, res)
                    price, age, url = (best[2], best[0], best[1]) if best else (None, "", cur["url"])
                    prices[iid] = (price, time.time(), age, res)
                    log.info("%s: %s %s", cur["name"], price, age)
                    if price is not None and cur["min"] <= price <= cur["max"]:
                        key = (url, price)
                        if (cfg.get("notify", True) and cur.get("on", True)
                                and alerted.get(iid) != key and owner()):
                            n_sent = notify_all(f"Нашёл: {cur['name']}{vtag(cur)}\n"
                                                f"Самая низкая цена: {price:g} ₽ (диапазон {cur['min']:g}–{cur['max']:g})\n"
                                                f"{url}")
                            if n_sent:
                                alerted[iid] = key
                            else:
                                log.warning("%s: цена %s в диапазоне, но уведомление не доставлено", cur["name"], price)
                        else:
                            log.info("%s: в диапазоне, уведомление пропущено: %s", cur["name"], notify_reason(cur))
                    else:
                        alerted.pop(iid, None)
                time.sleep(random.uniform(0.3, 1.0))
        except Exception as e:
            log.exception("monitor: %s", e)
        time.sleep(INTERVAL + random.uniform(0, 15))


class Health(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.end_headers()
        self.wfile.write(b"ok")

    def do_HEAD(self):
        self.send_response(200)
        self.end_headers()

    def log_message(self, *args):
        pass


def self_ping():
    """Render Free засыпает без входящих запросов: раз в 10 минут стучимся на свой адрес."""
    url = os.environ.get("RENDER_EXTERNAL_URL")
    if not url or os.environ.get("SELF_PING", "1") == "0":
        return
    while True:
        time.sleep(600)
        try:
            requests.get(url, timeout=15)
        except Exception:
            pass


def main():
    load_cfg()
    threading.Thread(target=tg_writer, daemon=True).start()
    threading.Thread(target=self_ping, daemon=True).start()
    threading.Thread(target=lambda: HTTPServer(("0.0.0.0", PORT), Health).serve_forever(),
                     daemon=True).start()
    threading.Thread(target=monitor_loop, daemon=True).start()
    if owner():
        send(owner(), "Бот запущен.", main_menu(owner())[1])
    poll_loop()


if __name__ == "__main__":
    main()
