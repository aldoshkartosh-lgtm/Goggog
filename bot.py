"""Монитор цен StarPets -> Telegram, с управлением кнопками.

Бот следит за страницами питомцев и пишет, когда лучшая цена на странице
попала в диапазон «от–до». Ничего не покупает.

Переменные окружения (Render -> Environment):
  BOT_TOKEN  токен бота от @BotFather (обязательно)
  CHAT_ID    твой chat id (напиши боту /start, он ответит числом)
  INTERVAL   пауза между проверками, сек (по умолчанию 90)
  DATA_DIR   папка для config.json (по умолчанию текущая)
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

BOT_TOKEN = os.environ["BOT_TOKEN"]
OWNER_ENV = os.environ.get("CHAT_ID", "").strip()
INTERVAL = int(os.environ.get("INTERVAL", "90"))
PORT = int(os.environ.get("PORT", "10000"))
DATA_DIR = os.environ.get("DATA_DIR", ".")
CONFIG_PATH = os.path.join(DATA_DIR, "config.json")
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


# ---------- конфиг ----------
def load_cfg():
    global cfg
    try:
        with open(CONFIG_PATH, encoding="utf-8") as f:
            cfg = json.load(f)
        return
    except Exception:
        pass
    items = []
    for n, it in enumerate(DEFAULT_ITEMS, 1):
        d = dict(it)
        d["id"] = n
        items.append(d)
    cfg = {"owner": "", "notify": True, "next_id": len(items) + 1, "items": items}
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


def owner():
    return OWNER_ENV or cfg.get("owner", "")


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
    except Exception as e:
        log.warning("send: %s", e)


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
def fetch_page(url):
    r = requests.get(url, headers=HEADERS, timeout=20)
    r.raise_for_status()
    html = r.text
    nm = NAME_RE.search(html)
    pm = PRICE_RE.search(html)
    name = nm.group(1).strip() if nm else None
    price = None
    if pm:
        price = float(pm.group(1).replace(" ", "").replace("\xa0", "").replace(",", "."))
    return name, price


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
    "➕ Добавить питомца: пришли ссылку, потом цены «от до», например 1 550.\n\n"
    "Какую ссылку брать: на сайте открой питомца, выбери возраст, тип (Neon/Mega) и "
    "свойства Flyable/Rideable. Каждый вариант это отдельная страница. Скопируй её "
    "адрес из браузера и пришли боту.\n\n"
    "Если ссылка перестала работать, бот сам предупредит. Тогда: 📋 Мои питомцы → "
    "питомец → 🔗 Сменить ссылку.\n\n"
    "Команды: /menu меню, /help эта инструкция, /cancel отменить ввод."
)


def main_menu():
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
    return text, kb


def list_view():
    rows = []
    for it in cfg["items"]:
        icon = "🔔" if it.get("on", True) else "🔕"
        rows.append([btn(f"{icon} {it['name']} · {it['min']:g}–{it['max']:g} ₽", f"it:{it['id']}")])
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
    text = (f"{it['name']}\n"
            f"Диапазон: {it['min']:g}–{it['max']:g} ₽\n"
            f"Сейчас: {cur}\n"
            f"Слежение: {'ВКЛ' if it.get('on', True) else 'ВЫКЛ'}\n"
            f"{it['url']}")
    kb = {"inline_keyboard": [
        [btn("🔕 Выключить" if it.get("on", True) else "🔔 Включить", f"itg:{iid}")],
        [btn("🔗 Сменить ссылку", f"iu:{iid}"), btn("💲 Сменить цены", f"ip:{iid}")],
        [btn("🗑 Удалить", f"id:{iid}")],
        [btn("⬅️ Назад", "list")],
    ]}
    return text, kb


def cheap_view():
    rows = []
    for it in list(cfg["items"]):
        try:
            _, price = fetch_page(it["url"])
            prices[it["id"]] = (price, time.time())
            fails[it["id"]] = 0
        except Exception as e:
            log.warning("cheap %s: %s", it["name"], e)
            price = "err"
        rows.append((it, price))

    def key(r):
        p = r[1]
        return (isinstance(p, str) or p is None, p if isinstance(p, float) else 0)

    rows.sort(key=key)
    lines = ["Самые дешёвые сейчас:"]
    for n, (it, p) in enumerate(rows, 1):
        if p == "err":
            lines.append(f"{n}. {it['name']}: страница не открылась ⚠️\n{it['url']}")
            continue
        mark = ""
        if p is not None:
            mark = " ✅ в диапазоне" if it["min"] <= p <= it["max"] else " ❌ выше диапазона" if p > it["max"] else " ⬇️ ниже диапазона"
        lines.append(f"{n}. {it['name']}: {fmt(p)} (лимит {it['min']:g}–{it['max']:g}){mark}\n{it['url']}")
    kb = {"inline_keyboard": [[btn("🔄 Обновить", "cheap")], [btn("⬅️ Меню", "menu")]]}
    return "\n\n".join(lines), kb


def cancel_kb(back="menu"):
    return {"inline_keyboard": [[btn("Отмена", back)]]}


# ---------- обработчики ----------
def is_owner(chat):
    return str(chat) == str(owner())


def handle_callback(cb):
    msg = cb.get("message") or {}
    chat = msg.get("chat", {}).get("id")
    mid = msg.get("message_id")
    data = cb.get("data", "")
    try:
        api("answerCallbackQuery", callback_query_id=cb["id"])
    except Exception:
        pass
    if chat is None or not is_owner(chat):
        return
    states.pop(chat, None)

    with lock:
        if data == "menu":
            edit(chat, mid, *main_menu())
        elif data == "help":
            edit(chat, mid, HELP, {"inline_keyboard": [[btn("⬅️ Меню", "menu")]]})
        elif data == "tgl":
            cfg["notify"] = not cfg.get("notify", True)
            save_cfg()
            edit(chat, mid, *main_menu())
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
    """Возвращает (name, error)."""
    if not URL_RE.match(url):
        return None, "Нужна ссылка вида https://starpets.gg/…"
    try:
        name, _ = fetch_page(url)
    except Exception as e:
        return None, f"Не смог открыть ссылку ({e})"
    return name or slug_name(url), None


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

    if text.startswith("/start"):
        with lock:
            if not owner():
                cfg["owner"] = str(chat)
                save_cfg()
        if not is_owner(chat):
            send(chat, "Это приватный бот.")
            return
        send(chat, f"Твой CHAT_ID: {chat}\n"
                   f"Впиши его в переменную CHAT_ID на Render, чтобы доступ остался только у тебя.")
        send(chat, *main_menu())
        return
    if not is_owner(chat):
        if not owner():
            send(chat, "Напиши /start.")
        return

    with lock:
        if text.startswith("/menu"):
            states.pop(chat, None)
            send(chat, *main_menu())
            return
        if text.startswith("/help"):
            send(chat, HELP, {"inline_keyboard": [[btn("⬅️ Меню", "menu")]]})
            return
        if text.startswith("/cancel"):
            states.pop(chat, None)
            send(chat, "Отменил.", main_menu()[1])
            return

        st = states.get(chat)
        if not st:
            send(chat, "Нажми /menu, чтобы открыть кнопки.")
            return

        act = st["act"]
        if act in ("add_url", "set_url"):
            name, err = check_url(text)
            if err:
                send(chat, err + "\nПришли ссылку ещё раз или /cancel.")
                return
            if act == "add_url":
                states[chat] = {"act": "add_range", "url": text, "name": name}
                send(chat, f"Нашёл: {name}\nТеперь пришли цены: от и до, например 1 550",
                     cancel_kb())
            else:
                it = get_item(st["id"])
                states.pop(chat, None)
                if it:
                    it["url"], it["name"] = text, name
                    reset_item_state(it["id"])
                    save_cfg()
                    send(chat, "Ссылка обновлена ✅")
                    send(chat, *item_view(it["id"]))
        elif act in ("add_range", "set_range"):
            rng = parse_range(text)
            if not rng:
                send(chat, "Не понял цены. Пришли два числа: от и до, например 1 550\nили /cancel.")
                return
            lo, hi = rng
            if act == "add_range":
                iid = cfg["next_id"]
                cfg["next_id"] += 1
                cfg["items"].append({"id": iid, "name": st["name"], "url": st["url"],
                                     "min": lo, "max": hi, "on": True})
                states.pop(chat, None)
                save_cfg()
                send(chat, f"Добавил: {st['name']}, {lo:g}–{hi:g} ₽ ✅")
                send(chat, *main_menu())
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
            with lock:
                items = [dict(i) for i in cfg["items"]]
            for it in items:
                iid = it["id"]
                try:
                    _, price = fetch_page(it["url"])
                except Exception as e:
                    log.warning("%s: %s", it["name"], e)
                    with lock:
                        fails[iid] = fails.get(iid, 0) + 1
                        if (fails[iid] >= FAIL_LIMIT and iid not in fail_notified
                                and owner() and get_item(iid)):
                            fail_notified.add(iid)
                            send(owner(), f"⚠️ Ссылка не открывается: {it['name']}\n{it['url']}\n"
                                          f"Открой /menu → 📋 Мои питомцы → питомец → 🔗 Сменить ссылку.")
                    continue
                with lock:
                    if not get_item(iid):
                        continue
                    fails[iid] = 0
                    fail_notified.discard(iid)
                    prices[iid] = (price, time.time())
                    log.info("%s: %s", it["name"], price)
                    cur = get_item(iid)
                    if price is not None and cur["min"] <= price <= cur["max"]:
                        if (cfg.get("notify", True) and cur.get("on", True)
                                and alerted.get(iid) != price and owner()):
                            send(owner(), f"Нашёл: {cur['name']}\n"
                                          f"Цена: {price:g} ₽ (диапазон {cur['min']:g}–{cur['max']:g})\n"
                                          f"{cur['url']}")
                            alerted[iid] = price
                    else:
                        alerted.pop(iid, None)
                time.sleep(random.uniform(1.5, 3.5))
        except Exception as e:
            log.exception("monitor: %s", e)
        time.sleep(INTERVAL + random.uniform(0, 15))


class Health(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.end_headers()
        self.wfile.write(b"ok")

    def log_message(self, *args):
        pass


def main():
    load_cfg()
    threading.Thread(target=lambda: HTTPServer(("0.0.0.0", PORT), Health).serve_forever(),
                     daemon=True).start()
    threading.Thread(target=monitor_loop, daemon=True).start()
    if owner():
        send(owner(), "Бот запущен.", main_menu()[1])
    poll_loop()


if __name__ == "__main__":
    main()
