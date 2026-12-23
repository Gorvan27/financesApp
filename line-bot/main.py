"""
Shop Accountant — LINE-бот учёта расходов DJ Shop.

Цепочка: LINE-группа → /callback → пачка сообщений одного отправителя
→ Claude разбирает слипы / PDF / скрины заказов → запись в Google Sheet
(тот же webhook, что у приложения) с категорией «DJ Shop» → ответ в группе.

Режим DRY_RUN=1 (по умолчанию): бот только отвечает «записал бы», в таблицу не пишет.
"""
import asyncio, calendar, contextvars, base64, hashlib, hmac, io, json, logging, os, re, secrets, shutil, sqlite3, time, uuid
from datetime import datetime, timezone, timedelta

import httpx
from fastapi import FastAPI, Request, Response, BackgroundTasks
from fastapi.responses import FileResponse
from datetime import date
import statement as ST
from PIL import Image

log = logging.getLogger("shopbot")
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

LINE_SECRET = os.environ.get("LINE_CHANNEL_SECRET", "")
LINE_TOKEN = os.environ.get("LINE_CHANNEL_TOKEN", "")
ANTHROPIC_KEY = os.environ.get("ANTHROPIC_API_KEY", "")
CLAUDE_MODEL = os.environ.get("CLAUDE_MODEL", "claude-haiku-4-5-20251001")
SHEETS_URL = os.environ.get("SHEETS_URL", "")
GROUP_ID = os.environ.get("LINE_GROUP_ID", "")          # пусто → бот назовёт ID группы
DRY_RUN = os.environ.get("DRY_RUN", "1") != "0"
CATEGORY = os.environ.get("CATEGORY", "DJ Shop")
BATCH_WAIT = int(os.environ.get("BATCH_WAIT", "40"))   # сек тишины от отправителя
DB_PATH = os.environ.get("DB_PATH", "/data/shopbot.db" if os.path.isdir("/data") else "shopbot.db")
TH = timezone(timedelta(hours=7))

app = FastAPI()

# ── хранилище: дубли по номеру транзакции + ожидающие подтверждения ──
db = sqlite3.connect(DB_PATH, check_same_thread=False)
db.execute("create table if not exists seen(ref text primary key, tx_id text, ts integer)")
db.execute("create table if not exists pending(msg_id text primary key, payload text, ts integer)")
db.execute("create table if not exists written(msg_id text primary key, tx_id text, ts integer)")
db.execute("create table if not exists groups(group_id text primary key, mode text, ts integer)")
db.execute("create table if not exists orders(group_id text, name text, total real, paid real, items text, ts integer, primary key(group_id, name))")
db.execute("create table if not exists retry(id integer primary key autoincrement, group_id text, mode text, items text, ts integer, tries integer default 0)")
db.execute("create table if not exists stmts(id integer primary key autoincrement, group_id text, start text, end_ text, "
           "kind text, ids text, token text, ts integer)")
db.execute("create table if not exists usage(day text primary key, calls integer, inp integer, outp integer)")
db.execute("create table if not exists summaries(group_id text, month text, ts integer, primary key(group_id, month))")
if GROUP_ID:  # группа из старой настройки — DJ Shop
    db.execute("insert or ignore into groups values(?,?,?)", (GROUP_ID, "djshop", int(time.time())))
db.execute("delete from seen where ref like '%XX%' or ref like '%xx%'")  # старые «ref» = маска счёта
db.commit()
db.commit()

# ── пачки: (group, user) → {"items": [...], "task": Task} ──
batches: dict = {}


# ════════ LINE ════════
def verify(body: bytes, sig: str) -> bool:
    mac = hmac.new(LINE_SECRET.encode(), body, hashlib.sha256).digest()
    return hmac.compare_digest(base64.b64encode(mac).decode(), sig or "")


async def line_content(message_id: str) -> bytes:
    async with httpx.AsyncClient(timeout=60) as c:
        r = await c.get(f"https://api-data.line.me/v2/bot/message/{message_id}/content",
                        headers={"Authorization": f"Bearer {LINE_TOKEN}"})
        r.raise_for_status()
        return r.content


async def line_push(to: str, text: str, quote: str | None = None) -> str | None:
    """Отправляет сообщение в группу, возвращает ID отправленного (для ответов-цитат)."""
    msg = {"type": "text", "text": text[:4900]}
    if quote:
        msg["quoteToken"] = quote
    async with httpx.AsyncClient(timeout=30) as c:
        r = await c.post("https://api.line.me/v2/bot/message/push",
                         headers={"Authorization": f"Bearer {LINE_TOKEN}"},
                         json={"to": to, "messages": [msg]})
        if r.status_code != 200:
            log.error("push failed %s %s", r.status_code, r.text[:300])
            return None
        sent = r.json().get("sentMessages") or []
        return sent[0]["id"] if sent else None


async def send_many(group: str, reply_token: str | None, texts: list) -> list:
    """До 5 сообщений одним вызовом. Сначала reply (бесплатно), если токен истёк — push."""
    msgs = []
    for t in texts[:5]:
        text, qt = (t if isinstance(t, tuple) else (t, None))
        m = {"type": "text", "text": text[:4900]}
        if qt:
            m["quoteToken"] = qt   # ответ «цитатой» на исходную картинку/сообщение
        msgs.append(m)
    async with httpx.AsyncClient(timeout=30) as c:
        r = None
        if reply_token:
            r = await c.post("https://api.line.me/v2/bot/message/reply",
                             headers={"Authorization": f"Bearer {LINE_TOKEN}"},
                             json={"replyToken": reply_token, "messages": msgs})
        if not r or r.status_code != 200:
            r = await c.post("https://api.line.me/v2/bot/message/push",
                             headers={"Authorization": f"Bearer {LINE_TOKEN}"},
                             json={"to": group, "messages": msgs})
        if r.status_code != 200 and any("quoteToken" in m for m in msgs):
            log.warning("send with quote failed %s %s — retry without quotes", r.status_code, r.text[:200])
            for m in msgs:
                m.pop("quoteToken", None)
            r = await c.post("https://api.line.me/v2/bot/message/push",
                             headers={"Authorization": f"Bearer {LINE_TOKEN}"},
                             json={"to": group, "messages": msgs})
        if r.status_code != 200:
            log.error("send failed %s %s", r.status_code, r.text[:300])
            return []
        return [m.get("id") for m in r.json().get("sentMessages") or []]


async def line_reply(token: str, text: str) -> str | None:
    async with httpx.AsyncClient(timeout=30) as c:
        r = await c.post("https://api.line.me/v2/bot/message/reply",
                         headers={"Authorization": f"Bearer {LINE_TOKEN}"},
                         json={"replyToken": token, "messages": [{"type": "text", "text": text[:4900]}]})
        sent = (r.json().get("sentMessages") or []) if r.status_code == 200 else []
        return sent[0]["id"] if sent else None


# ════════ файлы ════════
IMG_MAX_PX = int(os.environ.get("IMG_MAX_PX", "850000"))   # ≈1130 токенов на картинку (токены ≈ ш×в/750)


def fit(im, max_side=1400):
    """Длинная сторона ≤1400 И площадь ≤ IMG_MAX_PX: длинный чек остаётся высоким и читаемым,
    а большой скрин/фото ужимается до ~0.85 Мп — текст слипа читается так же, токенов меньше."""
    im.thumbnail((max_side, max_side))
    px = im.width * im.height
    if px > IMG_MAX_PX:
        k = (IMG_MAX_PX / px) ** 0.5
        im = im.resize((max(1, int(im.width * k)), max(1, int(im.height * k))), Image.LANCZOS)
    return im


def to_jpeg(data: bytes, max_side=1400, q=80) -> bytes:
    im = fit(Image.open(io.BytesIO(data)).convert("RGB"), max_side)
    out = io.BytesIO(); im.save(out, "JPEG", quality=q)
    return out.getvalue()


HI_MAX_PX = 1_150_000   # предел, выше которого Claude всё равно уменьшает картинку сам


def hi_jpeg(data: bytes) -> bytes | None:
    """Крупная копия для перечитывания, если первое чтение вызвало сомнение (чек мелко в кадре).
    None — оригинал и так не больше экономного размера."""
    im = Image.open(io.BytesIO(data)).convert("RGB")
    if im.width * im.height <= IMG_MAX_PX * 1.1:
        return None
    im.thumbnail((1568, 1568))
    px = im.width * im.height
    if px > HI_MAX_PX:
        k = (HI_MAX_PX / px) ** 0.5
        im = im.resize((int(im.width * k), int(im.height * k)), Image.LANCZOS)
    out = io.BytesIO(); im.save(out, "JPEG", quality=88)
    return out.getvalue()


def entry_doubt(e: dict) -> bool:
    try:
        mism = bool(e.get("total") and e.get("items_sum") and abs(float(e["total"]) - float(e["items_sum"])) > 0.5)
    except Exception:
        mism = False
    return mism or e.get("confidence") == "low"


def hi_version(items: list) -> list | None:
    """Та же пачка с крупными картинками; None — крупнее нечего."""
    if not any(it.get("hi") for it in items):
        return None
    return [{**it, "jpeg": it["hi"]} if it.get("hi") else it for it in items]


def pdf_first_page_jpeg(data: bytes) -> bytes | None:
    try:
        import pypdfium2 as pdfium
        page = pdfium.PdfDocument(data)[0]
        img = page.render(scale=2).to_pil().convert("RGB")
        out = io.BytesIO(); img = fit(img); img.save(out, "JPEG", quality=80)
        return out.getvalue()
    except Exception as e:
        log.warning("pdf render failed: %s", e)
        return None


# ════════ Claude ════════
SYSTEM = f"""Ты бухгалтер магазина DJ Shop (Паттайя, Таиланд). Тебе дают пачку сообщений
одного человека из рабочей LINE-группы: картинки (слипы банков K PLUS, KBIZ, Krungsri и др.,
скрины заказов Shopee/Lazada/Alibaba/1688, переписки), PDF-инвойсы и текстовые подписи.

Задача — найти ОПЛАТЫ и записать каждую как расход в THB.
Подпись ([подпись]) относится к вложению(ям), которые идут НЕПОСРЕДСТВЕННО ПЕРЕД ней.
Если подпись стоит в самом начале, до всех вложений (или помечена «написана до картинки»), —
она относится к следующему за ней вложению.

ГЛАВНОЕ ПРАВИЛО: оплата = ТОЛЬКО банковский документ о переводе:
  • слип банковского приложения (K PLUS, KBIZ, Krungsri, SCB, Bangkok Bank, PromptPay…):
    есть отправитель → получатель, «จำนวนเงิน»/сумма и номер операции;
  • PDF-документ (подтверждение перевода, e-slip банка, оплаченный инвойс/чек/ใบเสร็จ/ใบกำกับภาษี):
    сумма к оплате/итог (ยอดรวม / Total / Grand total) — это оплата, source="bank_pdf".
    Если в той же пачке есть слип на ту же сумму — это одна оплата, не две.
  ОДИН документ (один PDF/счёт/выписка) = НЕ БОЛЬШЕ ОДНОЙ оплаты: итог именно этого счёта.
  Таблицы истории прошлых счетов, «предыдущие платежи», графики рассрочки, прошлые месяцы
  внутри счёта — это НЕ оплаты, не выписывай их отдельными строками.
  Дата для счёта — дата выставления/оплаты этого счёта, НЕ срок оплаты (due date) в будущем.
  Сколько банковских слипов — столько оплат, не больше.
  СТАТУС ПЛАТЕЖА: у квитанций Meta/Facebook и других сервисов есть статус. «ไม่สำเร็จ»,
  «Failed», «Declined», «Unsuccessful», «ล้มเหลว» = платёж НЕ ПРОШЁЛ, деньги не списаны →
  payment_status="failed". Оплачено — «ชำระแล้ว», «Paid», «สำเร็จ» → "paid". У банковского
  слипа без такой надписи → "paid". Неудачные попытки Meta часто идут сериями на одну сумму —
  это НЕ расходы.
  • SMS / push-уведомление банка о списании (напр. «16/11/69 01:34 บช X-7341 เงินออก 701.89
    คงเหลือ 2,029.84 บ.») — это оплата, source="bank_slip". amount = сумма после «เงินออก»,
    «ถอน», «โอนออก», «ชำระ», «จ่าย», «Withdrawal», «Debit», «Paid». Число после «คงเหลือ»,
    «ยอดคงเหลือ», «Balance», «Avail», «Bal» — ОСТАТОК на счёте, НИКОГДА не сумма; запиши его
    в balance. «เงินเข้า» / «รับโอน» / «Deposit» — поступление, не расход. Дата — из начала SMS
    (дд/мм/гг буддийского года), ref = null. Если в пачке есть счёт/заказ в валюте (USD…) и SMS
    со списанием в батах на ту же покупку — оплата ОДНА: amount из SMS в THB, currency="THB",
    description — что оплачено по счёту (напр. «Railway hosting»).
  • ОПЛАЧЕННЫЙ ЗАКАЗ маркетплейса (Alibaba / 1688 / Shopee / Lazada / Temu), когда слипа нет:
    страница ЗАКАЗА со статусом оплаты: «Paid», «已付款», «待发货», «待收货», «已发货»,
    «交易成功», «ชำระเงินแล้ว», «ที่ต้องจัดส่ง», «กำลังจัดส่ง», «สำเร็จ» и т.п. →
    source="order_paid", amount = итог заказа (Total / 实付款 / 合计 / ยอดชำระ),
    currency = валюта этого итога как на экране (THB, CNY, USD…), ref = номер заказа
    (订单号 / Order No. / หมายเลขคำสั่งซื้อ), date = дата оплаты заказа, description — что купили.
    Несколько скринов ОДНОГО заказа = одна оплата. Несколько разных заказов = отдельные оплаты.
    НЕ оплата: корзина (购物车 / Cart / รถเข็น), каталог, карточка товара, «待付款»,
    «Awaiting payment», «Unpaid», «รอชำระเงิน» — это только контекст.
    Если в пачке есть банковский слип на этот заказ — оплата одна, source="bank_slip".
ВСЁ ОСТАЛЬНОЕ — только КОНТЕКСТ, из него сумму НЕ брать никогда:
  чеки магазинов и почты, кассовые ленты, корзины и неоплаченные заказы,
  накладные доставки, переписки, фото товара. Используй их, чтобы понять, ЗА ЧТО оплата:
  сопоставь по сумме (например, чек почты ฿67+฿3=฿70 → объясняет слип на 70) и по смыслу.
  Знак ฿ перед числом — это символ бата, а не цифра 8 («฿70» = 70, не 870).
Если банковского слипа в пачке нет вовсе, но есть чек — верни одну запись с
  source="receipt_only" (возможно, оплата наличными), сумму с чека, confidence="low".

- Даты в тайском формате: «16 ต.ค. 69» / 2569 — это буддийский год, вычти 543 (69 → 2026).
  Тайские месяцы: ม.ค.=01 ก.พ.=02 มี.ค.=03 เม.ย.=04 พ.ค.=05 มิ.ย.=06 ก.ค.=07 ส.ค.=08 ก.ย.=09
  ต.ค.=10 พ.ย.=11 ธ.ค.=12. Внимательно: ต.ค. — октябрь, ก.ค. — июль, พ.ค. — май.
  Дата оплаты — со слипа, не с чека.
- ref — номер ОПЕРАЦИИ со слипа (หมายเลขอ้างอิง / เลขที่รายการ / Transaction ID), обычно длинный,
  например «KSA00000001007829174». НЕ номер счёта (счета маскированы: «XXX-XXX-5611», «xxx-x-x1244-x»).
- description — коротко НА АНГЛИЙСКОМ, ЗА ЧТО платили: из подписи человека (Wood → «Wood», Water → «Water») и/или из контекста («BOSCH drill, Shopee», «Delivery, Thailand Post»).
  Название банка или способа оплаты (PromptPay, KBIZ) — НЕ описание. Не выдумывай товар.
  Если ничего не известно — пустая строка.
- context_indexes — номера вложений-контекста, которые относятся к этой оплате.
- ЗАРПЛАТА / КОМИССИЯ сотрудникам: подпись или บันทึกช่วยจำ на слипе «เงินเดือน», «ค่าแรง», «ค่าจ้าง»,
  «ค่าคอม», «คอมมิชชั่น», «โบนัส», «เบิกล่วงหน้า», «salary», «wage», «commission», «bonus», «advance»,
  «зарплата», «комиссия», «аванс» → description по-английски «Salary <имя>» / «Commission <имя>» /
  «Salary advance <имя>» (имя — из подписи или получателя на слипе).
- ВОЗВРАТ КЛИЕНТУ — это ОПЛАТА, записывай её (не в ignored!): слип перевода частному лицу, а в
  подписи или переписке «คืนเงิน», «โอนคืน», «ส่งผิด», «ลูกค้าโอนเกิน», «refund», «возврат»,
  «ยกเลิกออเดอร์» и т.п. → refund=true, source="bank_slip", amount со слипа,
  description по-английски: «Refund to customer <имя получателя> — <причина: paid by mistake /
  overpaid / order cancelled>». Скрин чата с клиентом — контекст, не отдельная оплата.
- incoming=true — деньги ПРИШЛИ магазину, а не ушли: получатель (ไปยัง / To / ผู้รับ) — сам магазин
  «บจก. ดีเจ ครอบรูป ร่ำรวย» / DJ Shop, или уведомление «เงินเข้า», «รับเงิน», «รับโอน», «Deposit»,
  «Received». Это оплата клиента, НЕ расход — в этой группе пишем только траты.
- internal_transfer=true, если деньги переведены на собственный счёт отправителя/компании
  (тот же человек или та же компания с обеих сторон), это не расход.
- confidence: high — сумма и дата чётко видны на слипе; low — что-то обрезано, размыто или неясно.
- image_index — номер вложения (с 0), где лежит банковский слип этой оплаты.
Верни результат строго через инструмент record_payments."""

TOOL = {
    "name": "record_payments",
    "description": "Записать найденные оплаты",
    "input_schema": {
        "type": "object",
        "properties": {
            "payments": {"type": "array", "items": {"type": "object", "properties": {
                "amount": {"type": ["number", "null"]},
                "date": {"type": ["string", "null"], "description": "YYYY-MM-DD, григорианский"},
                "date_raw": {"type": ["string", "null"],
                             "description": "дата ДОСЛОВНО как напечатана на слипе, тайскими буквами, напр. «19 ต.ค. 2569»"},
                "ref": {"type": ["string", "null"]},
                "bank": {"type": ["string", "null"]},
                "payee": {"type": ["string", "null"]},
                "description": {"type": "string"},
                "internal_transfer": {"type": "boolean"},
                "incoming": {"type": "boolean", "description": "true — деньги пришли магазину (оплата клиента), не расход"},
                "confidence": {"type": "string", "enum": ["high", "low"]},
                "issue": {"type": ["string", "null"], "description": "что не так, если confidence=low"},
                "image_index": {"type": "integer"},
                "source": {"type": "string", "enum": ["bank_slip", "bank_pdf", "receipt_only", "order_paid"]},
                "currency": {"type": "string", "description": "валюта суммы как на документе: THB, CNY, USD…"},
                "payment_status": {"type": "string", "enum": ["paid", "failed", "unknown"]},
                "context_indexes": {"type": "array", "items": {"type": "integer"}},
                "refund": {"type": "boolean", "description": "true — деньги возвращены клиенту"},
                "balance": {"type": ["number", "null"], "description": "остаток на счёте, если он напечатан (คงเหลือ / Balance); не сумма оплаты"},
            }, "required": ["amount", "date", "description", "internal_transfer", "confidence",
                            "image_index", "source", "context_indexes", "date_raw", "payment_status"]}},
            "ignored": {"type": "string", "description": "IN ENGLISH, one short sentence (max 15 words): what the attachments are and why it is not a payment"},
        },
        "required": ["payments"],
    },
}


def short(t: str, n: int = 140) -> str:
    t = " ".join((t or "").split())
    return t if len(t) <= n else t[:n].rsplit(" ", 1)[0] + "…"


def pdf_text(it) -> str | None:
    """Текст PDF, если в нём ≥2 страниц и есть текстовый слой; иначе None (тогда шлём PDF целиком)."""
    if "_text" in it:
        return it["_text"]
    it["_text"] = None
    try:
        import pypdfium2 as pdfium
        doc = pdfium.PdfDocument(it["raw"])
        if len(doc) >= 2:
            t = "\n".join(f"--- page {n + 1} ---\n" + doc[n].get_textpage().get_text_range() for n in range(min(len(doc), 20)))
            if len(re.sub(r"\s", "", t)) >= 300 and re.search(r"\d", t):
                it["_text"] = t[:15000]
    except Exception as e:
        log.warning("pdf text failed: %s", e)
    return it["_text"]


PRICE_IN = float(os.environ.get("PRICE_IN", "1"))     # $ за 1M входных токенов (Haiku 4.5)
PRICE_OUT = float(os.environ.get("PRICE_OUT", "5"))   # $ за 1M выходных


def count_usage(u: dict):
    try:
        day = datetime.now(TH).strftime("%Y-%m-%d")
        inp, outp = int(u.get("input_tokens") or 0), int(u.get("output_tokens") or 0)
        db.execute("insert into usage values(?,1,?,?) on conflict(day) do update set calls=calls+1, inp=inp+?, outp=outp+?",
                   (day, inp, outp, inp, outp))
        db.commit()
        log.info("tokens in=%d out=%d", inp, outp)
    except Exception:
        log.warning("usage count failed")


def usage_report() -> str:
    now = datetime.now(TH)
    def agg(where, arg):
        c, i, o = db.execute(f"select coalesce(sum(calls),0), coalesce(sum(inp),0), coalesce(sum(outp),0) from usage where {where}", (arg,)).fetchone()
        return f"{c} AI calls · {i / 1000:.0f}k in / {o / 1000:.0f}k out tokens · ≈${(i * PRICE_IN + o * PRICE_OUT) / 1e6:.3f}"
    return ("📊 AI usage (all groups)\nToday: " + agg("day=?", now.strftime("%Y-%m-%d"))
            + "\nThis month: " + agg("day like ?", now.strftime("%Y-%m") + "%")
            + "\n(text notes like «-70 kebab» are parsed without AI — free)")


async def analyze(items: list, system: str | None = None, tool: dict | None = None) -> dict:
    content = []
    for i, it in enumerate(items):
        if it["kind"] == "image":
            content.append({"type": "text", "text": f"[вложение {i}: изображение]"})
            content.append({"type": "image", "source": {"type": "base64", "media_type": "image/jpeg",
                                                        "data": base64.b64encode(it["jpeg"]).decode()}})
        elif it["kind"] == "pdf" and (txt := pdf_text(it)) and it.get("preview"):
            # многостраничный PDF с текстом: 1-я страница картинкой + текст всех страниц (а не каждая страница картинкой)
            content.append({"type": "text", "text": f"[вложение {i}: PDF {it.get('name','')} — первая страница картинкой, ниже текст всех страниц]"})
            content.append({"type": "image", "source": {"type": "base64", "media_type": "image/jpeg",
                                                        "data": base64.b64encode(it["preview"]).decode()}})
            content.append({"type": "text", "text": txt})
        elif it["kind"] == "pdf":
            content.append({"type": "text", "text": f"[вложение {i}: PDF {it.get('name','')}]"})
            content.append({"type": "document", "source": {"type": "base64", "media_type": "application/pdf",
                                                           "data": base64.b64encode(it["raw"]).decode()}})
        elif it["kind"] == "text":
            content.append({"type": "text", "text": f"[подпись]: {it['text']}"})
    async with httpx.AsyncClient(timeout=120) as c:
        r = await c.post("https://api.anthropic.com/v1/messages",
                         headers={"x-api-key": ANTHROPIC_KEY, "anthropic-version": "2023-06-01"},
                         json={"model": CLAUDE_MODEL, "max_tokens": 4000, "system": system or SYSTEM,
                               "tools": [tool or TOOL], "tool_choice": {"type": "tool", "name": (tool or TOOL)["name"]},
                               "messages": [{"role": "user", "content": content}]})
        r.raise_for_status()
        count_usage(r.json().get("usage") or {})
        for block in r.json()["content"]:
            if block.get("type") == "tool_use":
                return block["input"]
    return {"payments": []}


# ════════ Google Sheets (тот же webhook, что у приложения) ════════
def _sheets_client(timeout):
    # IPv4: с Fly к Google по IPv6 бывают зависания
    return httpx.AsyncClient(timeout=timeout, follow_redirects=True,
                             transport=httpx.AsyncHTTPTransport(local_address="0.0.0.0", retries=1))


async def sheet_has(txid: str) -> bool | None:
    """Есть ли строка с этим id в таблице. None — не удалось проверить (не путать с «нет»)."""
    t0 = time.time()
    try:
        async with _sheets_client(httpx.Timeout(90, connect=15)) as c:
            r = await c.get(SHEETS_URL)
            rows = (r.json() or {}).get("rows") or []
        log.info("sheet_has %.1fs, %d rows", time.time() - t0, len(rows))
        # строка есть и не помечена удалённой (приложение удаляет мягко: status=deleted)
        return any(len(x) > 9 and str(x[9]) == txid and str(x[10] if len(x) > 10 else "") != "deleted"
                   for x in rows)
    except Exception as e:
        log.warning("sheet_has failed after %.1fs: %r", time.time() - t0, e)
        return None


async def sheets_post(obj: dict) -> dict | None:
    t0 = time.time()
    async with _sheets_client(httpx.Timeout(240, connect=20)) as c:
        r = await c.post(SHEETS_URL, content=json.dumps(obj),
                         headers={"Content-Type": "text/plain;charset=utf-8"})
        log.info("sheets_post %s %.1fs", obj.get("action"), time.time() - t0)
        try:
            j = r.json()
            if not (isinstance(j, dict) and j.get("ok")):
                log.error("sheets rejected %s %s", r.status_code, str(j)[:300])
            return j
        except Exception:
            log.error("sheets non-json %s %s %s", r.status_code, r.headers.get("content-type"), r.text[:300])
            return {"ok": False, "error": f"HTTP {r.status_code}, not JSON (access to the script?)"}


def clean_ref(ref: str | None) -> str | None:
    """Номер операции, а не маскированный номер счёта."""
    r = (ref or "").strip()
    if not r or re.search(r"[Xx]{2,}", r) or len(re.sub(r"[^A-Za-z0-9]", "", r)) < 8:
        return None
    return r


def tx_id_for(p: dict, items: list) -> str:
    ref = (p.get("ref") or "").strip()
    if ref:
        return "line_" + re.sub(r"[^A-Za-z0-9]", "", ref)[:60]
    h = hashlib.sha1(f"{p.get('amount')}|{p.get('date')}|{items[p.get('image_index', 0)]['msg_id']}".encode()).hexdigest()
    return "line_h" + h[:16]


def _img(it):
    b = it.get("jpeg") or it.get("preview")
    try:
        return Image.open(io.BytesIO(b)).convert("RGB") if b else None
    except Exception:
        return None


def collage(imgs: list, height=1300, max_w=3400, max_bytes=900_000) -> bytes:
    """Склейка в ОДИН РЯД (слип первым, затем контекст), одной высоты: в распечатке такая картинка
    ложится на альбомный лист крупно, а не тремя мелкими друг над другом."""
    h = min(height, max(im.height for im in imgs))
    thumbs = [im.resize((max(1, round(im.width * h / im.height)), h), Image.LANCZOS) for im in imgs]
    pad = 16
    W = sum(t.width for t in thumbs) + pad * (len(thumbs) + 1)
    if W > max_w:   # много картинок — уменьшаем всю полосу
        k = max_w / W
        thumbs = [t.resize((max(1, int(t.width * k)), max(1, int(t.height * k))), Image.LANCZOS) for t in thumbs]
        h = thumbs[0].height
        W = sum(t.width for t in thumbs) + pad * (len(thumbs) + 1)
    canvas = Image.new("RGB", (W, h + 2 * pad), "white")
    x = pad
    for t in thumbs:
        canvas.paste(t, (x, pad)); x += t.width + pad
    q = 85
    while True:
        out = io.BytesIO(); canvas.save(out, "JPEG", quality=q)
        if out.tell() <= max_bytes or q <= 40:
            return out.getvalue()
        q -= 10


def photo_for(p: dict, items: list, all_pays: list | None = None) -> str | None:
    """Фото записи = слип оплаты + её контекст (чеки, заказы, переписка) одной картинкой."""
    idx = p.get("image_index", 0)
    order = [idx] if 0 <= idx < len(items) else []
    ctx = [i for i in (p.get("context_indexes") or []) if 0 <= i < len(items) and i != idx]
    if not ctx and not p.get("_strict_photo"):  # модель не связала — берём весь контекст пачки, кроме чужих слипов
        slips = {q.get("image_index") for q in (all_pays or [])}
        ctx = [i for i, it in enumerate(items) if i not in slips and i != idx
               and it.get("kind") in ("image", "pdf")]
    imgs = [im for im in (_img(items[i]) for i in order + ctx) if im]
    if not imgs:
        return None
    return "data:image/jpeg;base64," + base64.b64encode(collage(imgs)).decode()


TH_MONTHS = [("ม.ค", "มกราคม", 1), ("ก.พ", "กุมภาพันธ์", 2), ("มี.ค", "มีนาคม", 3), ("เม.ย", "เมษายน", 4),
             ("พ.ค", "พฤษภาคม", 5), ("มิ.ย", "มิถุนายน", 6), ("ก.ค", "กรกฎาคม", 7), ("ส.ค", "สิงหาคม", 8),
             ("ก.ย", "กันยายน", 9), ("ต.ค", "ตุลาคม", 10), ("พ.ย", "พฤศจิกายน", 11), ("ธ.ค", "ธันวาคม", 12)]
EN_MONTHS = {m: i + 1 for i, m in enumerate(
    ["jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec"])}


def parse_slip_date(raw: str | None) -> str | None:
    """«19 ต.ค. 2569», «19 ต.ค. 69», «19 ตุลาคม 2569», «19 Oct 2026», «19/10/2026» → 2026-10-19."""
    if not raw:
        return None
    t = raw.strip()
    month = None
    norm = t.replace(" ", "")
    for abbr, full, n in TH_MONTHS:  # полные названия раньше сокращений
        if full in norm:
            month = n; break
    if month is None:
        nodots = norm.replace(".", "")
        for abbr, full, n in TH_MONTHS:
            if abbr.replace(".", "") in nodots:
                month = n; break
    if month is None:
        m = re.search(r"[A-Za-z]{3}", t)
        if m and m.group(0).lower() in EN_MONTHS:
            month = EN_MONTHS[m.group(0).lower()]
    nums = [int(x) for x in re.findall(r"\d+", t.split(":")[0] if ":" in t else t)]
    if month is None:
        m = re.search(r"(\d{1,2})[/.-](\d{1,2})[/.-](\d{2,4})", t)
        if not m:
            return None
        day, month, year = int(m.group(1)), int(m.group(2)), int(m.group(3))
    else:
        if len(nums) < 2:
            return None
        day, year = nums[0], nums[1]
    if year < 100:
        year += 2500 if year >= 60 else 2000   # 69 → 2569 (BE)
    if year > 2400:
        year -= 543
    try:
        return datetime(year, month, day).strftime("%Y-%m-%d")
    except ValueError:
        return None


def date_suspicious(p: dict, items: list) -> str | None:
    """Дата слипа не может быть позже сообщения и вряд ли старше 60 дней."""
    try:
        d = datetime.strptime(p.get("date") or "", "%Y-%m-%d").date()
    except Exception:
        return None
    ts = [i.get("ts") for i in items if i.get("ts")]
    if not ts:
        return None
    sent = datetime.fromtimestamp(max(ts) / 1000, tz=timezone(timedelta(hours=7))).date()
    if d > sent + timedelta(days=1):
        return "date is after the message — check the month"
    if d < sent - timedelta(days=60):
        return "date is older than 60 days — check the month"
    return None


def repair_date(p: dict, items: list) -> str | None:
    """Месяц на слипе часто путается (พ.ค ↔ พ.ย, ม.ค ↔ มี.ค). Берём день со слипа и ближайший
    месяц не позже даты сообщения; если не выходит — дату сообщения. Возвращает исходную дату для пометки."""
    ts = [i.get("ts") for i in items if i.get("ts")]
    if not ts:
        return None
    sent = datetime.fromtimestamp(max(ts) / 1000, tz=timezone(timedelta(hours=7))).date()
    orig = p.get("date")
    try:
        day = datetime.strptime(orig or "", "%Y-%m-%d").day
    except Exception:
        day = None
    new = None
    if day:
        y, m = sent.year, sent.month
        for _ in range(2):  # этот месяц или прошлый
            try:
                c = sent.replace(year=y, month=m, day=day)
            except ValueError:
                c = None
            if c and sent - timedelta(days=40) <= c <= sent + timedelta(days=1):
                new = c; break
            m -= 1
            if m == 0:
                y, m = y - 1, 12
    p["date"] = (new or sent).isoformat()
    return orig


def fmt(p: dict) -> str:
    amt = f"{p['amount']:,.2f}".replace(",", " ") if p.get("amount") is not None else "?"
    d = p.get("date") or "?"
    try:
        d = datetime.strptime(d, "%Y-%m-%d").strftime("%d.%m")
    except Exception:
        pass
    desc = p.get("description") or "no description"
    w = "💵 Cash" if p.get("wallet") == "w_cash" else "💳 Card"
    sign = "+" if p.get("_type") == "income" else "💼 " if is_salary(p) else ""
    cat = f" · {CAT_LABEL.get(p['_cat'], p['_cat'])}" if p.get("_cat") and MODE.get() == "personal" else ""
    return f"{sign}{amt} ฿ · {desc}{cat} · {d} · {w}"


async def write(p: dict, items: list, all_pays: list | None = None) -> tuple[bool, str]:
    txid = p.get("_txid") or tx_id_for(p, items)
    row = db.execute("select tx_id from seen where ref=?", (p["ref"],)).fetchone() if p.get("ref") else None
    if row:
        # «уже записано» — только если строка до сих пор в таблице; удалили → пишем заново
        present = None if (DRY_RUN or not SHEETS_URL) else await sheet_has(row[0])
        if present is not False:   # есть или не удалось проверить → не пишем повторно
            return False, "dup"
        log.info("ref %s был удалён из таблицы — записываю заново", p["ref"])
        db.execute("delete from seen where ref=?", (p["ref"],)); db.commit()
        # новый id: приложение помнит удалённый id и не стало бы показывать запись с тем же номером
        txid = f"{txid}_r{int(time.time()) % 1000000}"
    if DRY_RUN:
        return True, txid
    tx = {"id": txid, "type": p.get("_type") or "expense", "amount": round(float(p["amount"]), 2), "cat": p.get("_cat") or CATEGORY,
          "note": ("'" if re.match(r"[=+\-@]", p.get("description") or "") else "") + (p.get("description") or ""),
          "date": p["date"], "cur": "THB",
          "tags": "line," + ("check," if p.get("_check") else "") + ("sizes:" + "/".join(f"{k}={v}" for k, v in p["_sizes"].items()) + "," if p.get("_sizes") else "") + ("refund," if p.get("refund") else "") + ("salary," if is_salary(p) else "") + "wallet:" + (p.get("wallet") or "w_card"), "walletId": p.get("wallet") or "w_card", "createdAt": datetime.now(timezone.utc).isoformat(), "hasReceipt": bool(items)}
    ph = photo_for(p, items, all_pays)
    if ph:
        tx["photo"] = ph
    if not SHEETS_URL:
        return False, "SHEETS_URL is not set"
    try:
        r = await sheets_post({"action": "add", "tx": tx})
    except Exception as e:
        log.warning("sheets post %s — проверяю, дошла ли строка", type(e).__name__)
        r = {"ok": False, "error": type(e).__name__}
    if not (r and r.get("ok")):
        # Таймаут ≠ провал: Apps Script мог дописать строку. Проверяем, прежде чем слать повторно.
        has = await sheet_has(txid)
        if has:
            r = {"ok": True}
        elif has is None:
            r = {"ok": False, "error": "sheet not responding — check the app before re-sending"}
        elif "photo" in tx:
            tx.pop("photo")
            try:
                r2 = await sheets_post({"action": "add", "tx": tx})
            except Exception as e:
                r2 = {"ok": False, "error": type(e).__name__}
            if (r2 and r2.get("ok")) or (await sheet_has(txid)) is True:
                r = {"ok": True}; log.warning("saved without photo")
    if not (r and r.get("ok")):
        err = (r or {}).get("error") or (r or {}).get("message") or str(r)[:120]
        return False, f"failed to write to the sheet: {err}"
    if p.get("ref"):
        db.execute("insert or ignore into seen values(?,?,?)", (p["ref"], txid, int(time.time())))
        db.commit()
    return True, txid


# ════════ записи наличными: «Wood -1200 cash», «ค่าน้ำ 350 บาท เงินสด» ════════
CASH_RE = re.compile(r"cash|кэш|кеш|нал(?:ичн|ом|ик)|เงินสด|จ่ายสด", re.I)
CUR_RE = re.compile(r"thb|baht|bath|бат\w*|б\.|บาท|฿", re.I)
NUM_RE = re.compile(r"(?<![\w.])-?\d{1,3}(?:,\d{3})+(?:\.\d+)?|(?<![\w.])-?\d+(?:\.\d+)?")


# ── дата в тексте (запись задним числом): 051226, 05/12/26, 5.12.2026, 5 Dec, 5 December, 5 дек, 5 ธ.ค. 69, вчера ──
MONTHS = {}
for i, names in enumerate([
        "jan january янв январ ม.ค มกรา", "feb february фев феврал ก.พ กุมภา", "mar march мар март มี.ค มีนา",
        "apr april апр апрел เม.ย เมษา", "may мая май พ.ค พฤษภา", "jun june июн มิ.ย มิถุนา",
        "jul july июл ก.ค กรกฎา", "aug august авг август ส.ค สิงหา", "sep sept september сен сентябр ก.ย กันยา",
        "oct october окт октябр ต.ค ตุลา", "nov november ноя ноябр พ.ย พฤศจิกา", "dec december дек декабр ธ.ค ธันวา"], 1):
    for n in names.split():
        MONTHS[n] = i
_MON_ALT = "|".join(sorted((re.escape(k) for k in MONTHS), key=len, reverse=True))
DATE_TEXT_RE = re.compile(r"(?<!\d)(\d{1,2})\s*(?:-|\s)?\s*(" + _MON_ALT + r")[\w.]*\.?(?:\s*,?\s*(\d{2,4}))?(?!\d)", re.I)
DATE_NUM_RE = re.compile(r"(?<![\d.,])(\d{1,2})[./-](\d{1,2})(?:[./-](\d{2,4}))?(?![\d.,])")
DATE_6_RE = re.compile(r"(?<![\d.,-])(\d{2})(\d{2})(\d{2})(?![\d.,])")
DATE_REL_RE = re.compile(r"\b(вчера|позавчера|yesterday|сегодня|today)\b|เมื่อวานซืน|เมื่อวาน|วันนี้", re.I)


def _year(y: str | None, today) -> int | None:
    if not y:
        return None
    y = int(y)
    if y < 100:
        y = y + 2500 - 543 if y >= 50 else 2000 + y   # 69 → 2569 พ.ศ. → 2026; 26 → 2026
    elif y > 2400:
        y -= 543
    return y


def find_date(line: str, ts_ms: int | None):
    """→ (YYYY-MM-DD | None, строка без даты). Без года — ближайшая прошедшая такая дата."""
    today = datetime.fromtimestamp((ts_ms or time.time() * 1000) / 1000, tz=timezone(timedelta(hours=7))).date()
    m = DATE_REL_RE.search(line)
    if m:
        w = m.group(0).lower()
        back = 2 if w in ("позавчера", "เมื่อวานซืน") else 1 if w in ("вчера", "yesterday", "เมื่อวาน") else 0
        return (today - timedelta(days=back)).isoformat(), line[:m.start()] + " " + line[m.end():]
    for rx, kind in ((DATE_TEXT_RE, "t"), (DATE_NUM_RE, "n"), (DATE_6_RE, "6")):
        for m in rx.finditer(line):
            try:
                if kind == "t":
                    d, mo, y = int(m.group(1)), MONTHS[next(k for k in sorted(MONTHS, key=len, reverse=True)
                                                           if m.group(2).lower().startswith(k))], m.group(3)
                else:
                    d, mo, y = int(m.group(1)), int(m.group(2)), m.group(3)
                    if kind == "n" and d == 7 and mo == 11 and not y:
                        continue   # «7-11», «7.11» без года — это магазин 7-Eleven, не 7 ноября
                yy = _year(y, today)
                cand = datetime(yy or today.year, mo, d).date()
                if not yy and cand > today + timedelta(days=1):
                    cand = cand.replace(year=cand.year - 1)
            except Exception:
                continue
            if today - timedelta(days=400) <= cand <= today + timedelta(days=1):
                return cand.isoformat(), line[:m.start()] + " " + line[m.end():]
    return None, line


SALARY_RE = re.compile(r"salar|wage|payroll|commis|comission|bonus|advance|зарплат|з/п|комисси|аванс|премия|"
                       r"เงินเดือน|ค่าแรง|ค่าจ้าง|ค่าคอม|คอมมิช|คอมมิสชั่น|โบนัส|เบิกล่วงหน้า", re.I)


def is_salary(p: dict) -> bool:
    return bool(SALARY_RE.search(" ".join(str(p.get(k) or "") for k in ("description", "raw", "caption"))))


ADD_RE = re.compile(r"#(?:add|เพิ่ม|запись|добавить)\b", re.I)
CARD_RE = re.compile(r"\b(card|transfer|перевод\w*|карт\w*)\b|โอน|บัตร", re.I)


def parse_cash_note(text: str, ts_ms: int | None) -> list:
    """Ручные записи: строка с «cash/нал/เงินสด», или начинается с «-» (−43500 зарплата Ann 05/12),
    или с #add. Дата в строке (любой формат) → запись задним числом. Без такой пометки — переписка, не трата."""
    if not text:
        return []
    explicit = bool(CASH_RE.search(text) or ADD_RE.search(text))
    sent = datetime.fromtimestamp((ts_ms or time.time() * 1000) / 1000, tz=timezone(timedelta(hours=7)))
    out = []
    for line in text.splitlines():
        manual = bool(re.match(r"\s*[-−–]\s*\d", line))
        if not (explicit or manual):
            continue
        cash_line = bool(CASH_RE.search(line)) or (bool(CASH_RE.search(text)) and not manual)
        line = ADD_RE.sub(" ", line)
        bdate, rest = find_date(line, ts_ms)
        if bdate and not any(abs(float(m.group().replace(",", ""))) >= 1 for m in NUM_RE.finditer(rest)):
            bdate = None          # «12.10» без другой суммы — это сумма, не дата
        else:
            line = rest
        nums = [m for m in NUM_RE.finditer(line) if abs(float(m.group().replace(",", ""))) >= 1]
        if not nums:
            continue
        if len(nums) > 1:   # несколько чисел — берём то, что рядом с валютой/кэшем, иначе спрашиваем
            near = [m for m in nums if CUR_RE.search(line[m.end():m.end() + 8]) or CASH_RE.search(line[m.end():m.end() + 8])]
            if len(near) != 1:
                out.append({"amount": None, "raw": line.strip()}); continue
            nums = near
        m = nums[0]
        amount = abs(float(m.group().replace(",", "")))
        desc = line[:m.start()] + " " + line[m.end():]
        wallet = "w_cash" if cash_line else "w_card"
        desc = CASH_RE.sub(" ", CUR_RE.sub(" ", CARD_RE.sub(" ", desc)))
        desc = re.sub(r"[()\[\],:;+\-–—=/]+", " ", desc)
        desc = re.sub(r"\s+", " ", desc).strip() or "DJ Shop"
        out.append({"amount": amount, "date": bdate or sent.strftime("%Y-%m-%d"), "description": desc[:1].upper() + desc[1:],
                    "wallet": wallet, "raw": line.strip(), "_backdated": bool(bdate)})
    return out


async def process_cash_notes(group, items, reply_token):
    lines, written = [], []
    for it in items:
        if it["kind"] != "text":
            continue
        for k, p in enumerate(parse_cash_note(it.get("text", ""), it.get("ts"))):
            if p["amount"] is None:
                lines.append(f"⚠️ «{p['raw'][:60]}» — several amounts, not saved. Please write one amount per line.")
                continue
            p["ref"] = None
            p["_txid"] = f"line_c{it['msg_id']}_{k}"
            try:
                ok, info = await write(p, [], None)
            except Exception as e:
                log.exception("cash write failed")
                ok, info = False, f"error {type(e).__name__}"
            if ok:
                lines.append(("📝 Would save: " if DRY_RUN else "✓ ") + fmt(p)); written.append(info)
            else:
                lines.append(f"⚠️ {fmt(p)} — {info}")
    if not lines:
        return False
    text = "\n".join(lines) + ("" if DRY_RUN or not written else "\n(mistake? reply \"cancel\" to this message)")
    ids = await send_many(group, reply_token, [text])
    if ids and written and not DRY_RUN:
        db.execute("insert or replace into written values(?,?,?)", (ids[0], json.dumps(written), int(time.time())))
        db.commit()
    return True


# ════════ обработка пачки ════════
# Текст без картинки, пришедший раньше (>40 с до слипа): держим 5 минут как возможную подпись
recent_text: dict = {}
CAPTION_LOOKBACK = 300
MAX_ATT_PER_CALL = int(os.environ.get("MAX_ATT_PER_CALL", "5"))


def split_units(items: list) -> list:
    """Пачка → смысловые блоки: «вложения + подпись после них». Новый блок начинается
    с вложения, если у текущего уже есть и вложение, и подпись. Слип + скрин заказа + подпись = один блок."""
    units, cur, has_att, has_txt = [], [], False, False
    for it in items:
        is_att = it["kind"] in ("image", "pdf")
        if is_att and has_att and has_txt:
            units.append(cur); cur, has_att, has_txt = [], False, False
        cur.append(it)
        has_att |= is_att
        has_txt |= not is_att
    if cur:
        units.append(cur)
    return units


def chunk_units(units: list, limit: int) -> list:
    """Блоки → вызовы модели по ≤limit вложений; блок не режется (кроме блока больше лимита)."""
    chunks, cur, n = [], [], 0
    for u in units:
        k = sum(i["kind"] in ("image", "pdf") for i in u)
        if k > limit:   # 19 картинок без подписей — режем по limit
            if cur:
                chunks.append(cur); cur, n = [], 0
            part, m = [], 0
            for it in u:
                if it["kind"] in ("image", "pdf") and m == limit:
                    chunks.append(part); part, m = [], 0
                part.append(it); m += it["kind"] in ("image", "pdf")
            if part:
                chunks.append(part)
            continue
        if cur and n + k > limit:
            chunks.append(cur); cur, n = [], 0
        cur += u; n += k
    if cur:
        chunks.append(cur)
    return chunks


# ════════ отозванные сообщения («отозвать» в LINE) — не записываем, а записанное убираем ════════
UNSENT: dict[str, float] = {}


def is_unsent(it: dict) -> bool:
    return str(it.get("msg_id", "")) in UNSENT


async def handle_unsend(group: str, mid: str):
    if not mid:
        return
    UNSENT[mid] = time.time()
    for k in [k for k, v in UNSENT.items() if time.time() - v > 86400]:
        UNSENT.pop(k, None)
    # 1) ещё ждёт в пачке — просто выкидываем, ничего не пишем
    for key, b in list(batches.items()):
        if key[0] == group and any(str(i.get("msg_id")) == mid for i in b["items"]):
            b["items"] = [i for i in b["items"] if str(i.get("msg_id")) != mid]
            if not b["items"]:
                if b.get("task"):
                    b["task"].cancel()
                batches.pop(key, None)
            log.info("unsent %s removed from the waiting batch", mid)
            return
    db.execute("delete from pending where msg_id=?", (mid,))
    for rid, items in db.execute("select id, items from retry where group_id=?", (group,)).fetchall():
        its = [i for i in json.loads(items) if str(i.get("msg_id")) != mid]
        if not its:
            db.execute("delete from retry where id=?", (rid,))
        elif len(its) != len(json.loads(items)):
            db.execute("update retry set items=? where id=?", (json.dumps(its), rid))
    db.commit()
    # 2) уже записано — удаляем записи, созданные из этого сообщения (их id: line_t<msgId>_<n>)
    tag = f"line_t{mid}_"
    gone = []
    for wmid, txs in db.execute("select msg_id, tx_id from written where tx_id like ?", (f"%{tag}%",)).fetchall():
        txs = json.loads(txs)
        hit = [x for x in txs if str(x).startswith(tag)]
        for x in hit:
            await sheets_post({"action": "delete", "id": x})
            gone.append(x)
        rest = [x for x in txs if x not in hit]
        if rest:
            db.execute("update written set tx_id=? where msg_id=?", (json.dumps(rest), wmid))
        else:
            db.execute("delete from written where msg_id=?", (wmid,))
    db.commit()
    if gone and not DRY_RUN:
        rows = await sheet_rows() or []
        desc = [f"{r[2]} ฿ · {short(str(r[5]), 50)}" for r in rows if len(r) > 9 and r[9] in gone]
        await line_push(group, "↩️ A message was unsent — removed the entry made from it:\n" +
                        ("\n".join(desc) if desc else f"{len(gone)} entry(ies)") +
                        "\nIf this was a correction, the new message is recorded separately.")
        log.info("unsent %s → deleted %s", mid, gone)


async def process_batch(key):
    await asyncio.sleep(BATCH_WAIT)
    b = batches.pop(key, None)
    if not b:
        return
    await run_batch(key, b, MODE.get())


async def run_batch(key, b, mode):
    MODE.set(mode)
    group, all_items = key[0], [i for i in b["items"] if not is_unsent(i)]
    if not all_items:
        return
    if mode in ("personal", "tshirt"):
        await process_simple(group, all_items, b.get("reply"), mode)
        return
    if not any(i["kind"] in ("image", "pdf") for i in all_items):
        # без вложений: пишем только явные записи наличными («Wood 1200 cash»), остальное — переписка
        if not await process_cash_notes(group, all_items, b.get("reply")):
            recent_text[key] = (time.time(), [i for i in all_items if i["kind"] == "text"])
        return
    if not any(i["kind"] == "text" for i in all_items) and key in recent_text:
        t0, txts = recent_text.pop(key)
        if time.time() - t0 <= CAPTION_LOOKBACK and txts:
            all_items = [{**txts[-1], "text": txts[-1].get("text", "") + " (написана до картинки)"}] + all_items
    else:
        recent_text.pop(key, None)
    chunks = chunk_units(split_units(all_items), MAX_ATT_PER_CALL)
    log.info("batch: %d items → %d calls", len(all_items), len(chunks))
    n_att = sum(i["kind"] in ("image", "pdf") for i in all_items)
    if len(chunks) > 1 and b.get("reply"):
        # большая пачка идёт минуты — сразу говорим, что приняли (reply бесплатный), итог придёт push'ем
        try:
            await line_reply(b["reply"], f"⏳ Got {n_att} images — processing, the summary will follow in a few minutes.")
            b["reply"] = None
        except Exception:
            log.warning("ack failed")
    lines, doubts, written = [], [], []
    for items in chunks:
        if not any(i["kind"] in ("image", "pdf") for i in items):
            continue
        try:
            res = await analyze(items)
            hi = hi_version(items)
            if hi and any(p.get("confidence") == "low" for p in res.get("payments") or []):
                log.info("doubt → re-reading %d item(s) in high resolution", len(items))
                res = await analyze(hi)
        except Exception as e:
            log.exception("analyze failed")
            lines.append(retry_later(group, items, e))
            continue
        pays = res.get("payments") or []
        if not pays:
            names = ", ".join(i.get("name") or "image" for i in items if i["kind"] in ("image", "pdf"))
            lines.append(f"ℹ️ No payment found in: {names[:120]}"
                         + (f" — {short(res.get('ignored'))}" if res.get("ignored") else "")
                         + ". If it is an expense, send the bank slip or add it manually.")
        for p in pays:
            if p.get("incoming"):  # оплата клиента магазину — в группе DJ Shop пишем только траты
                lines.append(f"ℹ️ Incoming payment {fmt(p)} — not recorded (this group records expenses only).")
                continue
            if p.get("payment_status") == "failed":  # неудачная попытка списания — не расход
                lines.append(f"✗ Payment FAILED on the receipt, not saved: {fmt(p)}")
                continue
            p["ref"] = clean_ref(p.get("ref"))
            fixed = parse_slip_date(p.get("date_raw"))
            if fixed and fixed != p.get("date"):
                log.info("date fixed %s -> %s (raw %r)", p.get("date"), fixed, p.get("date_raw"))
                p["date"] = fixed
            bad_date = date_suspicious(p, items)
            cur = (p.get("currency") or "THB").upper().strip()
            foreign = cur not in ("THB", "฿", "BAHT", "บาท")
            if p.get("source") == "order_paid" and not foreign:
                p["description"] = ((p.get("description") or "").strip() + " (order paid, no slip)").strip()
            if foreign:  # сумма не в батах — не пишем и не предлагаем «+», курс не выдумываем
                lines.append(f"ℹ️ Paid order {p.get('amount')} {cur} · {p.get('description') or ''} — total is not in THB. "
                             "Send the bank slip or add the THB amount manually.")
                continue
            if p.get("refund"):
                d0 = (p.get("description") or "").strip()
                p["description"] = d0 if d0.lower().startswith("refund") else ("Refund to customer — " + d0).strip(" —")
                p["description"] = "↩️ " + p["description"]
            check = None
            if bad_date or not p.get("date"):
                orig = repair_date(p, items)
                d_s = datetime.strptime(p["date"], "%Y-%m-%d").strftime("%d.%m")
                check = f"date on slip unclear ({orig or '?'}), set {d_s}"
            elif p.get("balance") is not None and p.get("amount") is not None \
                    and abs(float(p["balance"]) - float(p["amount"])) < 0.01:
                check = "amount equals the account BALANCE shown — real charge may differ"
            elif p.get("internal_transfer"):
                check = "transfer to own account?"
            elif p.get("source") == "receipt_only":
                check = "receipt only, no bank slip — cash?"
            elif p.get("confidence") != "high":
                check = p.get("issue") or "not sure"
            if p.get("amount") not in (None, 0) and p.get("date"):
                if not (p.get("description") or "").strip():
                    p["description"] = CATEGORY
                if check:  # не спрашиваем «+»: пишем сразу, но с пометкой — видно в приложении и в печати
                    p["description"] = f"⚠️ CHECK: {check} · {p['description']}"
                    p["_check"] = True
            doubtful = p.get("amount") in (None, 0) or not p.get("date")
            if doubtful:
                why = ("transfer to own account?" if p.get("internal_transfer")
                       else "receipt only, no bank slip — paid in cash?" if p.get("source") == "receipt_only"
                       else "amount is missing" if p.get("amount") in (None, 0) else bad_date or p.get("issue") or "not sure")
                src = items[p["image_index"]] if 0 <= (p.get("image_index") or 0) < len(items) else {}
                label = f"📎 {src.get('name')}\n" if src.get("name") else ""
                doubts.append((p, items, (f"{label}⚠️ {fmt(p)} — {why}\nNot saved. If this is a {CATEGORY} expense, "
                                          f"reply \"+\" to THIS message (\"-\" to skip). Missed it? Send \"#check\".", src.get("qt"))))
                continue
            try:
                ok, info = await write(p, items, pays)
            except Exception as e:  # никогда не молчим: любая ошибка записи — сообщение в группу
                log.exception("write failed")
                ok, info = False, f"error {type(e).__name__}"
            if ok:
                lines.append(("📝 Would save: " if DRY_RUN else "✓ ") + fmt(p)); written.append(info)
            elif info == "dup":
                lines.append(f"↺ Already saved: {fmt(p)}")
            else:
                lines.append(f"⚠️ {fmt(p)} — {info}")
    lines = [l for l in lines if l]
    if not lines and not doubts:
        return
    texts = []
    if lines:
        total = sum(1 for l in lines if l.startswith("✓"))
        head = f"{total} saved:\n" if total > 1 else ""
        texts.append(head + "\n".join(lines) + ("" if DRY_RUN or not written else "\n(mistake? reply \"cancel\" to this message — cancels all lines above)"))
    room = 5 - len(texts)
    shown = doubts[:room] if len(doubts) <= room else doubts[:room - 1]
    texts += [t for _, _, t in shown]  # (текст, quoteToken)
    if len(doubts) > len(shown):
        rest = doubts[len(shown):]
        texts.append(f"⚠️ {len(rest)} more unclear: " + "; ".join(fmt(p) for p, _, _ in rest)
                     + "\nNot saved yet — send \"#check\" to review them one by one.")
    ids = await send_many(group, b.get("reply"), texts)
    off = 1 if lines else 0
    if lines and ids and written and not DRY_RUN:
        db.execute("insert or replace into written values(?,?,?)", (ids[0], json.dumps(written), int(time.time())))
    for (p, items, t), mid in zip(shown, ids[off:]):
        if mid:
            db.execute("insert or replace into pending values(?,?,?)",
                       (mid, json.dumps({"p": p, "items": serialize(items), "qt": t[1]}), int(time.time())))
    for p, items, t in doubts[len(shown):]:  # не влезли в 5 сообщений — тоже ждут решения, команда «pending»
        db.execute("insert or replace into pending values(?,?,?)",
                   (f"later-{uuid.uuid4().hex}", json.dumps({"p": p, "items": serialize(items), "qt": t[1]}),
                    int(time.time())))
    db.commit()


async def sheet_rows() -> list | None:
    try:
        async with _sheets_client(httpx.Timeout(90, connect=15)) as c:
            r = await c.get(SHEETS_URL)
            return (r.json() or {}).get("rows") or []
    except Exception as e:
        log.warning("sheet_rows failed: %r", e)
        return None


def already_in_sheet(rows: list | None, p: dict, sent: str | None = None) -> str | None:
    """Есть ли в таблице живой расход на ту же сумму (±0.01) в пределах 45 дней от даты траты."""
    if not rows or p.get("amount") in (None, 0):
        return None
    anchors = []
    for v in (p.get("date"), sent):  # дата траты может быть кривой (старый баг месяцев) — сверяем и с датой отправки
        try:
            anchors.append(datetime.strptime(v or "", "%Y-%m-%d").date())
        except Exception:
            pass
    for x in rows:
        if len(x) < 3 or str(x[1]) != "expense" or (len(x) > 10 and str(x[10]) == "deleted"):
            continue
        try:
            a = float(str(x[2]).replace(",", ".").replace(" ", ""))
        except Exception:
            continue
        if abs(a - float(p["amount"])) > 0.01:
            continue
        ds = str(x[0])[:10]
        try:
            d1 = datetime.strptime(ds, "%Y-%m-%d").date()
            if anchors and min(abs((d1 - a).days) for a in anchors) > 45:
                continue
            ds = d1.strftime("%d.%m")
        except Exception:
            pass
        return f"{ds} · {x[5] if len(x) > 5 else ''}".strip(" ·")
    return None


def msg_date(items: list) -> str | None:
    ts = [i.get("ts") for i in items if i.get("ts")]
    if not ts:
        return None
    return datetime.fromtimestamp(max(ts) / 1000, tz=timezone(timedelta(hours=7))).strftime("%Y-%m-%d")


async def show_pending(ev, group):
    """Команда «pending»: заново показывает несогласованные траты, по одной, на каждую можно ответить «+» или «-»."""
    cutoff = int(time.time()) - 45 * 86400
    db.execute("delete from pending where ts<?", (cutoff,)); db.commit()
    rows = db.execute("select msg_id, payload from pending order by ts asc").fetchall()
    if not rows:
        await line_reply(ev["replyToken"], "✓ Nothing waiting — all unclear expenses are handled.")
        return
    batch = rows[:4]
    sheet = await sheet_rows()
    texts = [f"📋 {len(rows)} expense(s) waiting for a decision. Reply \"+\" to save, \"-\" to skip."
             + (f" Showing the oldest {len(batch)}; send \"#check\" again for the rest." if len(rows) > len(batch) else "")]
    for _, payload in batch:
        d = json.loads(payload); p = d["p"]
        fixed = parse_slip_date(p.get("date_raw"))
        if fixed:
            p["date"] = fixed
        qt = d.get("qt") or next((i.get("qt") for i in d.get("items", []) if i.get("qt")), None)
        sent = msg_date(d.get("items", []))
        sent_s = datetime.strptime(sent, "%Y-%m-%d").strftime("%d.%m") if sent else "?"
        names = ", ".join(i.get("name") for i in d.get("items", []) if i.get("name"))
        txt = f"⏳ {fmt(p)}\nSent to the group on {sent_s}" + (f" · 📎 {names[:80]}" if names else "") \
              + ("" if qt else " (original message: scroll to that date)")
        dup = already_in_sheet(sheet, p, sent)
        if dup:
            txt += f"\n⚠️ Looks ALREADY SAVED: {dup} — most likely re-sent later. Reply \"-\"."
        else:
            txt += "\nNot in the table yet."
        texts.append((txt + "\nReply \"+\" to save or \"-\" to skip.", qt))
    ids = await send_many(group, ev["replyToken"], texts)
    for (old_id, payload), mid in zip(batch, ids[1:]):
        if mid:  # перевешиваем на новое сообщение — «+» / «-» отвечают уже на него
            db.execute("delete from pending where msg_id=?", (old_id,))
            db.execute("insert or replace into pending values(?,?,?)", (mid, payload, int(time.time())))
    db.commit()


def serialize(items):
    out = []
    for it in items:
        d = {k: v for k, v in it.items() if k not in ("jpeg", "raw", "preview", "hi")}
        if it.get("jpeg") or it.get("preview"):
            d["jpeg_b64"] = base64.b64encode(it.get("jpeg") or it.get("preview")).decode()
        out.append(d)
    return out


def deserialize(items):
    for it in items:
        if it.get("jpeg_b64"):
            it["jpeg"] = base64.b64decode(it.pop("jpeg_b64"))
    return items


async def handle_text(ev, group):
    text = ev["message"].get("text", "").strip().lower()
    quoted = ev["message"].get("quotedMessageId")
    if MODE.get() == "djshop" and not quoted and text in ("+", "yes", "да"):
        last = db.execute("select msg_id from pending where ts>? order by ts desc limit 1",
                          (int(time.time()) - 900,)).fetchone()
        quoted = last[0] if last else None
    if quoted and text in ("+", "да", "yes", "y", "ok", "расход", "ใช่"):
        row = db.execute("select payload from pending where msg_id=?", (quoted,)).fetchone()
        if row:
            db.execute("delete from pending where msg_id=?", (quoted,)); db.commit()  # забрали — второй «+» не запишет
            data = json.loads(row[0]); p = data["p"]; items = deserialize(data["items"])
            note = ""
            if not p.get("date") and p.get("amount") not in (None, 0):
                p["date"] = msg_date(items)
                note = "\n(date not on the screenshot — used the date it was sent; fix in the app if needed)"
            if p.get("amount") in (None, 0) or not p.get("date"):
                await line_reply(ev["replyToken"], "Amount is missing — please add this expense manually.")
                return
            ok, info = await write(p, items)
            db.execute("delete from pending where msg_id=?", (quoted,)); db.commit()
            await line_reply(ev["replyToken"], (("📝 Would save: " if DRY_RUN else "✓ ") + fmt(p) + note) if ok else f"⚠️ {info}")
            return
    if quoted and text in ("-", "skip", "no", "нет", "ไม่"):
        if db.execute("select 1 from pending where msg_id=?", (quoted,)).fetchone():
            db.execute("delete from pending where msg_id=?", (quoted,)); db.commit()
            await line_reply(ev["replyToken"], "✓ Skipped — not saved.")
            return
    if text.replace(" ", "") in ("#check", "check", "#чек", "pending", "/pending", "unclear", "list", "รอ", "ค้าง", "несогласованные"):
        await show_pending(ev, group)
        return
    if quoted and text in ("отмена", "cancel", "undo", "x", "ยกเลิก") and not DRY_RUN:
        row = db.execute("select tx_id from written where msg_id=?", (quoted,)).fetchone()
        if row:
            for txid in json.loads(row[0]):
                await sheets_post({"action": "delete", "id": txid})
            db.execute("delete from written where msg_id=?", (quoted,)); db.commit()
            await line_reply(ev["replyToken"], "✓ Cancelled")
            return
    if text in ("/id", "id группы", "group id"):
        await line_reply(ev["replyToken"], f"Group ID: {group}")
        return
    add_item(ev, group, {"kind": "text", "text": ev["message"].get("text", "")[:500]})


def add_item(ev, group, item):
    key = (group, ev["source"].get("userId", "?"))
    item["msg_id"] = ev["message"]["id"]
    item["ts"] = ev.get("timestamp")
    item["qt"] = ev["message"].get("quoteToken")  # LINE даёт его для текста/картинок, не для файлов
    b = batches.setdefault(key, {"items": [], "task": None})
    b["items"].append(item)
    b["reply"] = ev.get("replyToken")  # ответим на последнее сообщение пачки
    if b["task"]:
        b["task"].cancel()
    b["task"] = asyncio.create_task(process_batch(key))


async def handle_event(ev):
    src = ev.get("source", {})
    group = src.get("groupId") or src.get("roomId")
    if ev.get("type") == "join" and group:
        await line_reply(ev["replyToken"], "Hi! I'm the accountant bot 🧾 Tell me what this group is for — send one of:\n"
                         "#setup djshop — DJ Shop expenses\n#setup personal — personal expenses\n#setup tshirt — T-shirt sales")
        return
    if ev.get("type") == "unsend" and group:
        await handle_unsend(group, str(ev.get("unsend", {}).get("messageId", "")))
        return
    if ev.get("type") != "message" or not group:
        return
    m = ev["message"]; t = m["type"]
    if t == "text" and m.get("text", "").strip().lower().startswith("#setup"):
        await setup_group(ev, group, m["text"].strip().lower().split()[1:2])
        return
    mode = group_mode(group)
    if not mode:
        return  # группа не настроена — молчим
    MODE.set(mode)
    if t == "text" and m.get("text", "").strip().lower().replace(" ", "") in ("#retry", "#повтор", "#ลองใหม่"):
        n = db.execute("select count(*) from retry where group_id=?", (group,)).fetchone()[0]
        await line_reply(ev["replyToken"], f"🔁 Retrying {n} saved batch(es)…" if n else "✓ Nothing waiting for retry.")
        if n:
            asyncio.create_task(run_retries(group))
        return
    if t == "text" and STMT_CMD.match(m.get("text", "").strip()):
        if mode != "djshop":
            await line_reply(ev["replyToken"], "Statements for printing are made in the DJ Shop group.")
            return
        arg = STMT_CMD.sub("", m["text"].strip()).strip()
        per = statement_period(group, arg, m.get("ts") or ev.get("timestamp"))
        if isinstance(per, str):
            await line_reply(ev["replyToken"], per)
            return
        a, b = per
        await line_reply(ev["replyToken"], f"⏳ Preparing the statement {a:%d.%m}–{b:%d.%m.%Y} (receipts PDF + Excel), "
                                           f"about 1–2 min… / กำลังทำรายงาน")
        asyncio.create_task(send_statement(group, a, b, "manual"))
        return
    if t == "text" and m.get("text", "").strip().lower().replace(" ", "") in ("#usage", "#tokens", "#токены", "#расход", "#โทเคน"):
        await line_reply(ev["replyToken"], usage_report())
        return
    if t == "text" and m.get("text", "").strip().lower().replace(" ", "") in ("#summary", "#итог", "#สรุป", "summary"):
        now = datetime.now(TH)
        await line_reply(ev["replyToken"], await month_summary(mode, now.year, now.month, partial=True, group=group))
        return
    if t == "text" and mode == "tshirt" and m.get("text", "").strip().lower().replace(" ", "") in ("#orders", "#заказы", "#ออเดอร์"):
        op = open_orders(group)[-15:]
        await line_reply(ev["replyToken"], ("🧾 Recorded orders (last 120 days):\n" + "\n".join(
            f"• {n}: {_money(t)}" for n, t, pd, _ in op)) if op else "No orders recorded yet.")
        return
    try:
        if t == "text":
            await handle_text(ev, group)
        elif t == "image":
            raw = await line_content(m["id"])
            add_item(ev, group, {"kind": "image", "jpeg": to_jpeg(raw), "hi": hi_jpeg(raw)})
        elif t == "file" and m.get("fileName", "").lower().endswith(".pdf"):
            raw = await line_content(m["id"])  # файлы в LINE истекают — качаем сразу
            add_item(ev, group, {"kind": "pdf", "raw": raw, "name": m.get("fileName"),
                                 "preview": pdf_first_page_jpeg(raw)})
    except Exception as e:
        log.exception("event failed")
        if t in ("image", "file") and ev.get("replyToken"):
            try:
                await line_reply(ev["replyToken"], f"⚠️ Could not download this {t} ({type(e).__name__}). Please re-send it.")
            except Exception:
                pass


# ════════ группы: DJ Shop / личные траты / продажи футболок ════════
MODE = contextvars.ContextVar("mode", default="djshop")
MAX_GROUPS = int(os.environ.get("MAX_GROUPS", "3"))
SHEET_LINK = os.environ.get("SHEET_LINK", "")
MODES = {"djshop": "DJ Shop expenses", "personal": "personal expenses", "tshirt": "Nita T-shirts sales"}


def group_mode(group: str) -> str | None:
    row = db.execute("select mode from groups where group_id=?", (group,)).fetchone()
    return row[0] if row else None


async def setup_group(ev, group, arg):
    mode = {"dj": "djshop", "djshop": "djshop", "shop": "djshop", "personal": "personal", "me": "personal",
            "tshirt": "tshirt", "t-shirt": "tshirt", "tshirts": "tshirt", "sales": "tshirt"}.get(arg[0] if arg else "")
    if not mode:
        await line_reply(ev["replyToken"], "Use: #setup djshop | #setup personal | #setup tshirt")
        return
    known = db.execute("select count(*) from groups where group_id!=?", (group,)).fetchone()[0]
    if not group_mode(group) and known >= MAX_GROUPS:
        await line_reply(ev["replyToken"], f"⛔ Limit of {MAX_GROUPS} groups reached — this group is not connected.")
        return
    db.execute("insert or replace into groups values(?,?,?)", (group, mode, int(time.time()))); db.commit()
    tips = {"djshop": "Send bank slips / PDFs — I save them as DJ Shop expenses. No slip: «-6940 salary Ann 05/12» "
                      "(add «cash» if paid in cash).",
            "personal": "Write like «-155 7-Eleven milk, bread» or «-50 -60 -180 total: 290», or send receipt photos / slips. "
                        "Past date: add it anywhere — «-300 taxi 05/12», «5 Dec», «051226». "
                        "Cash by default. Category: Food, Transport, Shopping… (any language).",
            "tshirt": "Send order sheets (ใบสั่งซื้อ) with designs — I record the FULL order total and sizes. "
                      "Deposits are not recorded. Sale without a sheet: «+600 L2 XL2». Refund: «-500 refund». #orders — list."}
    await line_reply(ev["replyToken"], f"✓ This group = {MODES[mode]}.\n{tips[mode]}\n#summary — totals for this month."
                         + ("\n#statement — expenses for printing (receipts PDF + Excel); sent automatically on the 5th."
                            if mode == "djshop" else ""))


# категории приложения: встроенные — по id, свои — по названию
EXP_CATS = ["food", "transport", "entertainment", "health", "shopping", "housing", "other",
            "Family", "For business", "Beaty", "Traveling"]
INC_CATS = ["salary", "freelance", "gift", "investment"]
CAT_LABEL = {c: c.capitalize() for c in EXP_CATS + INC_CATS if c.islower()}

SYSTEM_PERSONAL = """Ты ведёшь личный учёт денег Ивана (Паттайя, Таиланд). Тебе дают пачку сообщений из его
LINE-группы: текстовые заметки трат (обычно НАЛИЧНЫМИ), фото чеков, иногда банковские слипы.
Языки: русский, английский, тайский — вперемешку.

Каждая трата → одна запись в entries.
• Заметка «-155 7-Eleven молоко хлеб» → amount=155, description «7-Eleven: молоко, хлеб».
• Несколько чисел с минусом подряд и/или список товаров с ценами, обычно с «total: N» / «итого» /
  «รวม» — это ОДНА покупка: amount = total; если total не написан — сумма чисел. В items_sum
  запиши сумму отдельных чисел (без total), в total — число после total (или null).
  description: место + товары с ценами коротко: «7-Eleven: water 14, bread 30, eggs 60».
• Если в одном сообщении явно РАЗНЫЕ покупки (разные места/категории, каждая со своей суммой и
  без общего total) — отдельные записи.
• «+500 …» — поступление: type="income", категория из salary / freelance / gift / investment.
• Фото чека: amount = итог (Total / รวม / ยอดสุทธิ / ИТОГО), date — с чека, description — магазин
  и главные товары. На тайских чеках (7-Eleven и др.): «ยอดสุทธิ N ชิ้น X» — итог X;
  «เงินสด/เงินทอน 100.00 11.00» — сколько дали наличными и сдача, это НЕ товары и НЕ сумма;
  items_sum — только строки товаров. Названия товаров переписывай как напечатано, не угадывай. Если заметка и чек про одну покупку — ОДНА запись (сумма из заметки, если она
  есть, иначе с чека). Слип банка: сумма перевода (после «จำนวนเงิน» / «เงินออก»), НЕ остаток
  «คงเหลือ»; wallet="card".
• Категория (category) — ТОЛЬКО из списка:
  food (еда, продукты, 7-Eleven, 7.11, кафе, рестораны, кофе, Makro, Lotus's, ร้านอาหาร),
  transport (такси, Grab, Bolt, бензин, байк, парковка), entertainment (кино, бар, клуб, игры),
  health (аптека, врач, анализы), shopping (одежда, носки, обувь, техника, бытовое),
  housing (аренда, свет, вода, интернет дома), Family (семья, родные), Beaty (салон, косметика,
  стрижка, маникюр), Traveling (путешествия, отели, авиабилеты, поездки), For business (для работы),
  other — если ничего не подходит. Если человек САМ написал категорию (по-русски / по-тайски /
  по-английски) — переведи её на ближайшую из списка.
• wallet: "cash" по умолчанию; "card" — если есть банковский слип или на чеке оплата картой.
• date: с чека/слипа (тайские даты: буддийский год −543, ต.ค.=10, พ.ย.=11, ธ.ค.=12); у заметки
  без даты — null (возьмём дату сообщения).
• source_index — номер вложения/подписи, из которой запись (для заметки — номер её подписи).
• Болтовня, вопросы, ссылки, числа без смысла траты — НЕ записи. Ничего не нашёл — пустой entries.
• ref — номер операции со слипа (не номер счёта), иначе null. confidence="low", если сомневаешься."""

SYSTEM_TSHIRT = """Ты ведёшь учёт ПРОДАЖ магазина футболок с печатью (Nita T-shirts, Паттайя). Тебе дают пачку
сообщений из LINE-группы продаж: заметки «+1000 депозит», «+2500 3 футболки», фото слипов входящих
переводов, иногда чеки. Языки: русский, английский, тайский.
• Каждая продажа/предоплата/доплата → запись type="income". description коротко по-английски:
  что продали, клиент, «deposit» / «final payment», если это видно.
• Слип перевода, где деньги ПРИШЛИ магазину (รับโอน, เงินเข้า, получатель — магазин/владелец) → income,
  wallet="card", amount — сумма перевода (не остаток «คงเหลือ»), ref — номер операции.
• Возврат клиенту («-500 refund», «возврат», «คืนเงิน», «โอนคืน») → type="expense", refund=true.
• Число без знака в контексте продажи — это продажа (+).
• КАЖДЫЙ слип/скриншот оплаты — ОТДЕЛЬНАЯ запись, даже если их несколько подряд. Заметка «+400»
  рядом со слипом на 400 — это та же оплата (одна запись, source_index = слип), а не вторая.
  Скриншоты переписки без суммы — контекст, не запись. Не объединяй разные слипы в одну сумму.
• context_indexes — ТОЛЬКО картинки именно этой продажи (её бланк, дизайн, переписка). Чужие слипы
  и бланки других заказов туда не клади.
• wallet: "cash" по умолчанию для заметок; "card" для слипов.
• date: со слипа (буддийский год −543), у заметки — null. source_index — номер вложения/подписи.
• Болтовня и вопросы без суммы — не записи. Ничего нет — пустой entries.
• category — всегда "Nita T-shirts". confidence="low", если сомневаешься.
• ใบสั่งซื้อ (бланк заказа NITA CUSTOM PRINT): таблица ไซส์ / จำนวน / ราคาต่อตัว / รวม, ниже
  จำนวนรวม (штук), ยอดรวม (сумма заказа), มัดจำ / ยอดคงเหลือ. Это ОДНА продажа на ПОЛНУЮ сумму:
  amount = order_total = ยอดรวม. Депозит (มัดจำ) и остаток (ยอดคงเหลือ) НЕ записываются отдельно,
  order_paid = null. order_name — имя клиента / бренда / надпись с дизайна (с бланка или с картинок
  дизайна рядом, напр. «สท.นะ สายบุญหนองปลาไหล», «Sicha Karaoke»); если прочитать нельзя — опиши
  дизайн 2–4 словами («white tee green naga»), НИКОГДА не «<UNKNOWN>». order_items — коротко
  по-английски: «17 white T-shirts ×150», «8 black polo ×250». sizes — каждый размер и число штук
  из таблицы ไซส์ / จำนวน (S 1, L 10, XL 6). description = order_items. Картинки дизайна и логотипы —
  контекст этого заказа (context_indexes), не отдельные записи. Несколько бланков = несколько заказов.
• sizes заполняй ВСЕГДА, когда размеры известны — и из бланка, и из заметки («+600 L2 XL2»).
• Депозит / предоплата / доплата / остаток по заказу («+1000 มัดจำ», «+1550 สท.นะ», «deposit»,
  слип, подписанный именем заказа из списка ниже) — НЕ записывай: продажа уже учтена или будет учтена
  бланком. Верни такую запись с order_name ТОЧНО как в списке и is_part_payment=true.
• Связывай оплату с заказом из списка ТОЛЬКО если название заказа или слово «มัดจำ / deposit /
  доплата» реально написано в подписи или на картинке. Слип без такого указания — НОВАЯ продажа
  (order_name = null, is_part_payment = false), даже если сумма похожа на остаток какого-то заказа."""

ENTRY_TOOL = {
    "name": "record_entries",
    "description": "Записать найденные траты/поступления",
    "input_schema": {"type": "object", "properties": {"entries": {"type": "array", "items": {
        "type": "object", "properties": {
            "type": {"type": "string", "enum": ["expense", "income"]},
            "amount": {"type": ["number", "null"]},
            "category": {"type": "string", "enum": EXP_CATS + INC_CATS + ["Nita T-shirts"]},
            "wallet": {"type": "string", "enum": ["cash", "card"]},
            "date": {"type": ["string", "null"], "description": "YYYY-MM-DD, григорианский"},
            "description": {"type": "string"},
            "items_sum": {"type": ["number", "null"]},
            "total": {"type": ["number", "null"]},
            "ref": {"type": ["string", "null"]},
            "refund": {"type": "boolean"},
            "source_index": {"type": "integer"},
            "context_indexes": {"type": "array", "items": {"type": "integer"}},
            "order_name": {"type": ["string", "null"], "description": "клиент/бренд заказа футболок"},
            "order_total": {"type": ["number", "null"]},
            "order_paid": {"type": ["number", "null"], "description": "оплачено по заказу ВСЕГО на бланке"},
            "order_items": {"type": ["string", "null"]},
            "sizes": {"type": "array", "items": {"type": "object", "properties": {
                "size": {"type": "string"}, "qty": {"type": "integer"}}, "required": ["size", "qty"]}},
            "is_part_payment": {"type": "boolean", "description": "депозит/доплата по заказу — не записывается"},
            "confidence": {"type": "string", "enum": ["high", "low"]},
            "issue": {"type": ["string", "null"]},
        }, "required": ["type", "amount", "category", "wallet", "date", "description", "source_index", "confidence"]}}},
        "required": ["entries"]},
}
HAS_NUM = re.compile(r"\d")


PART_WORDS = ("มัดจำ", "ค่ามัดจำ", "จ่ายเพิ่ม", "ส่วนที่เหลือ", "ยอดคงเหลือ", "โอนเพิ่ม", "deposit", "balance",
              "remaining", "rest", "part payment", "депозит", "предоплат", "доплат", "остаток")


def part_payment_confirmed(chunk: list, name: str | None) -> bool:
    """Депозит/доплату не записываем ТОЛЬКО если это сказано словами в подписи: слово «มัดจำ/deposit/доплата…»
    или название заказа. Догадка модели по картинке не считается — иначе обычная продажа пропадает."""
    text = " ".join(it.get("text", "") for it in chunk if it.get("kind") == "text").lower()
    if any(w in text for w in PART_WORDS):
        return True
    k = _okey(name or "")
    return bool(k) and k in _okey(text)


def nearest_image(chunk: list, idx: int) -> int:
    """Картинка, к которой относится заметка «+400»: ближайшая ДО неё, иначе ближайшая после; -1 — нет."""
    before = [j for j in range(min(idx, len(chunk)) - 1, -1, -1) if chunk[j].get("kind") in ("image", "pdf")]
    after = [j for j in range(idx + 1, len(chunk)) if chunk[j].get("kind") in ("image", "pdf")]
    return (before or after or [-1])[0]


# ── личные заметки без AI: «-70thb kebab», «-117 711 food», «-250 Grab» — если категория однозначна ──
_W = lambda *ws: re.compile(r"(?<!\w)(?:" + "|".join(ws) + r")", re.I)
QUICK_CATS = {
    "food": _W(r"7-?11", r"7\.11", r"7-?eleven", r"seven", "food", "кафе", "cafe", "café", "coffee", "кофе", "restaurant",
               "ресторан", "makro", "lotus", r"big ?c", "kebab", "кебаб", "еда", "продукт", "grocer", "market", "рынок",
               "lunch", "dinner", "breakfast", "обед", "ужин", "завтрак", "pizza", "пицц", "burger", "sushi", "суши",
               "bakery", "пекарн", "familymart", "family mart", "tops", "foodland", "อาหาร", "ข้าว", "กาแฟ", "ร้านอาหาร", "เซเว่น"),
    "transport": _W("grab", "bolt", "taxi", "такси", "бензин", "petrol", "fuel", "parking", "парковк", "bike", "байк", "scooter", "мото", "baht ?bus", "bts", "mrt",
                    "น้ำมัน", "แท็กซี่", "ที่จอดรถ"),
    "health": _W("pharmacy", "аптек", "doctor", "врач", "hospital", "больниц", "clinic", "клиник", "dentist", "стоматолог",
                 "ร้านยา", "โรงพยาบาล", "คลินิก", "หมอ"),
    "housing": _W("rent", "аренд", "electricity", "электричеств", "свет за", "internet", "интернет", "condo", "кондо",
                  "ค่าไฟ", "ค่าน้ำ", "ค่าเช่า", "ค่าเน็ต"),
    "Beaty": _W("salon", "салон", "haircut", "стрижк", "barber", "барбер", "manicure", "маникюр", "nails", "cosmetic", "космет",
                "ตัดผม", "ทำเล็บ"),
    "entertainment": _W("cinema", "кино", r"bar\b", r"бар\b", r"club\b", r"клуб\b", "netflix", "spotify", "youtube"),
    "shopping": _W("socks", "носки", "clothes", "одежд", "shoes", "обув", "t-shirt", "футболк", "uniqlo", "ikea", "homepro",
                   "ถุงเท้า", "เสื้อผ้า", "รองเท้า"),
    "Traveling": _W("hotel", "отель", "гостиниц", "flight", "авиабилет", "airbnb", "agoda", "โรงแรม"),
}
QUICK_LINE = re.compile(r"^\s*[-−–]\s*(\d{1,3}(?:,\d{3})+|\d+)(?:\.\d{1,2})?\s*(?:thb|baht|bath|бат\w*|б\.|บาท|฿)?\s+"
                        r"((?:7[-.]?11|7-?eleven|\D){2,80})$", re.I)   # в описании цифры только как «7-11»
QUICK_STOP = re.compile(r"total|итог|всего|รวม|\+|refund|возврат|คืนเงิน|\?|family|семь|мам|пап|mom|dad|ครอบครัว|"
                        r"business|бизнес|для работы|work|работ|shop|магазин|салон|trip|поездк|travel", re.I)  # спорное → AI


def quick_note(text: str, ts_ms) -> list | None:
    """Простая заметка → записи без AI. Любое сомнение (несколько чисел, total, «+», неясная
    категория, ≥2 категорий) → None, и заметку читает AI как раньше. Точность важнее экономии."""
    lines = [l for l in (text or "").splitlines() if l.strip()]
    if not lines or len(lines) > 3 or QUICK_STOP.search(text):
        return None
    out = []
    for line in lines:
        bdate, rest = find_date(line, ts_ms)
        if bdate:
            line = rest
        m = QUICK_LINE.match(line)
        if not m:
            return None
        desc = re.sub(r"\s+", " ", m.group(2)).strip(" -–—:,.")
        if len(re.sub(r"\W", "", desc)) < 2:
            return None
        cats = {c for c, rx in QUICK_CATS.items() if rx.search(desc)}
        if len(cats) != 1:
            return None
        amount = float(re.match(r"\s*[-−–]\s*([\d,]+(?:\.\d{1,2})?)", line).group(1).replace(",", ""))
        if amount <= 0:
            return None
        desc = CASH_RE.sub(" ", CARD_RE.sub(" ", desc)).strip() or desc
        out.append({"amount": amount, "date": bdate, "description": desc[:1].upper() + desc[1:],
                    "wallet": "w_card" if CARD_RE.search(line) else "w_cash", "_cat": cats.pop()})
    return out


async def quick_personal(group, items) -> tuple[list, list]:
    """Возвращает (готовые ответы, элементы для AI). Только пачки без картинок/PDF."""
    if any(i["kind"] in ("image", "pdf") for i in items):
        return [], items
    out, rest = [], []
    for it in items:
        notes = quick_note(it.get("text", ""), it.get("ts")) if it["kind"] == "text" else None
        if not notes:
            rest.append(it); continue
        for k, n in enumerate(notes):
            p = {**n, "ref": None, "_type": "expense", "_txid": f"line_t{it['msg_id']}_{k}", "refund": False}
            p["date"] = p["date"] or msg_date([it]) or datetime.now(TH).strftime("%Y-%m-%d")
            try:
                ok, info = await write(p, [], None)
            except Exception as ex:
                log.exception("write failed"); ok, info = False, f"error {type(ex).__name__}"
            line = (("📝 Would save: " if DRY_RUN else "✓ ") + fmt(p)) if ok else \
                (f"↺ Already saved: {fmt(p)}" if info == "dup" else f"⚠️ {fmt(p)} — {info}")
            out.append((it.get("qt"), line, info if ok else None))
    log.info("quick notes: %d without AI, %d to AI", len(out), len(rest))
    return out, rest


async def process_simple(group, items, reply_token, mode):
    """Личные траты и продажи футболок: заметки, чеки, слипы → записи сразу, сомнительное с ⚠️ CHECK."""
    if not any(i["kind"] in ("image", "pdf") for i in items) and \
            not any(HAS_NUM.search(i.get("text", "")) for i in items if i["kind"] == "text"):
        return  # переписка без сумм
    out = []  # (quoteToken, line, written-info|None) — один пузырь на каждую картинку/заметку
    if mode == "personal":
        out, items = await quick_personal(group, items)
        items = [i for i in items if i["kind"] != "text" or HAS_NUM.search(i.get("text", ""))]             if not any(i["kind"] in ("image", "pdf") for i in items) else items
    sheet = None
    for chunk in chunk_units(split_units(items), MAX_ATT_PER_CALL):
        try:
            system = SYSTEM_PERSONAL
            if mode == "tshirt":
                op = open_orders(group)
                system = SYSTEM_TSHIRT + ("\nУже записанные заказы: " + "; ".join(
                    f"{n} — {t:g} ฿" for n, t, pd, _ in op) if op else "\nЗаписанных заказов пока нет.")
            res = await analyze(chunk, system, ENTRY_TOOL)
            hi = hi_version(chunk)
            if hi and any(entry_doubt(e) for e in res.get("entries") or []):
                # сомнение (итог ≠ сумме позиций, низкая уверенность) — перечитываем крупно, платим только тут
                log.info("doubt → re-reading %d item(s) in high resolution", len(chunk))
                res = await analyze(hi, system, ENTRY_TOOL)
        except Exception as e:
            log.exception("analyze failed")
            out.append((None, retry_later(group, chunk, e), None))
            continue
        srcs = {x.get("source_index") for x in (res.get("entries") or [])}
        for k, e in enumerate(res.get("entries") or []):
            if e.get("amount") in (None, 0):
                continue
            idx = e.get("source_index") or 0
            e["context_indexes"] = [c for c in (e.get("context_indexes") or []) if c not in srcs]  # чужие слипы — не наше фото
            src = chunk[idx] if 0 <= idx < len(chunk) else chunk[0]
            qt = src.get("qt") or next((it.get("qt") for it in chunk if it.get("qt")), None)
            typ = e.get("type") if e.get("type") in ("expense", "income") else "expense"
            order_note = None
            if mode == "tshirt" and typ == "income":
                if (e.get("is_part_payment") or (e.get("order_name") and not e.get("order_total")
                                                  and find_order(group, e["order_name"]))) \
                        and part_payment_confirmed(chunk, e.get("order_name")):
                    out.append((qt, f"ℹ️ {e.get('amount') or ''} ฿ deposit/part payment"
                                + (f" for «{e['order_name']}»" if e.get("order_name") else "")
                                + " — not recorded: sales are counted by the full order total.", None))
                    continue
                if e.get("order_total"):
                    if sheet is None:
                        sheet = await sheet_rows()
                    r = apply_order(group, e, sheet)
                    if r is None:
                        out.append((qt, f"↺ Order «{e.get('order_name')}» — already in the table", None))
                        continue
                    e["amount"], order_note = r
            if mode == "tshirt":
                cat = "Nita T-shirts"
            else:
                cat = e.get("category")
                if cat not in (EXP_CATS if typ == "expense" else INC_CATS):
                    cat = "other" if typ == "expense" else "gift"
            p = {"amount": abs(float(e["amount"])), "date": e.get("date"), "description": (e.get("description") or "").strip(),
                 "ref": clean_ref(e.get("ref")), "wallet": "w_card" if e.get("wallet") == "card" else "w_cash",
                 "image_index": idx if src.get("kind") in ("image", "pdf") else nearest_image(chunk, idx),
                 "_strict_photo": True,
                 "context_indexes": [i for i in (e.get("context_indexes") or []) if isinstance(i, int)], "_type": typ, "_cat": cat, "refund": bool(e.get("refund"))}
            check = None
            if src.get("kind") == "text":   # дата, написанная в заметке (задним числом), главнее догадки модели
                td, _ = find_date(src.get("text", ""), src.get("ts"))
                if td:
                    p["date"] = td
            if not p["date"]:
                p["date"] = msg_date([src]) or datetime.now(TH).strftime("%Y-%m-%d")
            elif date_suspicious(p, [src]):
                orig = repair_date(p, [src]); check = f"date unclear ({orig}), set {p['date'][8:]}.{p['date'][5:7]}"
            if e.get("total") and e.get("items_sum") and abs(float(e["total"]) - float(e["items_sum"])) > 0.5:
                check = f"total {e['total']:g} ≠ sum of items {e['items_sum']:g}"
            elif e.get("confidence") != "high":
                check = check or e.get("issue") or "not sure"
            if not p["description"]:
                p["description"] = CAT_LABEL.get(cat, cat)
            sz = norm_sizes(e.get("sizes"))
            if sz and typ == "income":
                p["_sizes"] = sz
            if order_note:
                p["description"] = order_note
            if p.get("_sizes"):
                p["description"] += " · " + " ".join(f"{k}×{v}" for k, v in sz.items())
            if p["refund"] and not p["description"].lower().startswith(("↩", "refund")):
                p["description"] = "↩️ Refund — " + p["description"]
            if check:
                p["description"] = f"⚠️ CHECK: {check} · {p['description']}"; p["_check"] = True
            if not p["ref"]:
                p["_txid"] = f"line_t{src['msg_id']}_{k}"
            if is_unsent(src):   # отозвали, пока ИИ читал пачку
                log.info("skip entry from unsent message %s", src.get("msg_id"))
                continue
            try:
                ok, info = await write(p, chunk if src.get("kind") in ("image", "pdf") or any(
                    it.get("kind") in ("image", "pdf") for it in chunk) else [], None)
            except Exception as ex:
                log.exception("write failed"); ok, info = False, f"error {type(ex).__name__}"
            if ok:
                out.append((qt, ("📝 Would save: " if DRY_RUN else "✓ ") + fmt(p), info))
            elif info == "dup":
                out.append((qt, f"↺ Already saved: {fmt(p)}", None))
            else:
                out.append((qt, f"⚠️ {fmt(p)} — {info}", None))
    out = [o for o in out if o[1]]
    if not out:
        return
    # пузыри: по одному на исходную картинку (цитатой), максимум 5 в одном ответе — лишнее в последний
    bubbles = []
    for qt, line, info in out:
        b = next((x for x in bubbles if x["qt"] == qt and qt), None)
        if not b:
            if len(bubbles) >= 5:
                b = bubbles[-1]
            else:
                b = {"qt": qt, "lines": [], "written": []}; bubbles.append(b)
        b["lines"].append(line)
        if info is not None:
            b["written"].append(info)
    texts = [("\n".join(b["lines"]) + ("\n(mistake? reply \"cancel\" here)" if b["written"] and not DRY_RUN else ""),
              b["qt"]) for b in bubbles]
    ids = await send_many(group, reply_token, texts)
    for mid, b in zip(ids, bubbles):
        if mid and b["written"] and not DRY_RUN:
            db.execute("insert or replace into written values(?,?,?)", (mid, json.dumps(b["written"]), int(time.time())))
    db.commit()


# ════════ заказы футболок: депозит → доплата ════════
def _okey(name: str) -> str:
    return re.sub(r"\s+", " ", (name or "").strip().lower())


def open_orders(group: str) -> list:
    """Заказы, записанные за последние 120 дней (для подсказки модели и защиты от повторного бланка)."""
    return db.execute("select name, total, paid, items from orders where group_id=? and ts > ? order by ts",
                      (group, int(time.time()) - 120 * 86400)).fetchall()


def find_order(group: str, name: str):
    return next((r for r in open_orders(group) if _okey(r[0]) == _okey(name)), None)


SIZE_ORDER = ["XXS", "XS", "S", "M", "L", "XL", "2XL", "3XL", "4XL", "5XL", "6XL"]


def _norm_size(sz: str) -> str:
    z = re.sub(r"\s+", "", str(sz).upper())
    m = re.fullmatch(r"(X+)L", z)
    if m and len(m.group(1)) >= 2:
        return f"{len(m.group(1))}XL"
    return z


def norm_sizes(lst) -> dict:
    out = {}
    for it in lst or []:
        try:
            k, q = _norm_size(it["size"]), int(it["qty"])
        except Exception:
            continue
        if k and q > 0:
            out[k] = out.get(k, 0) + q
    return dict(sorted(out.items(), key=lambda kv: SIZE_ORDER.index(kv[0]) if kv[0] in SIZE_ORDER else 99))


def sizes_from_tags(tags: str) -> dict:
    m = re.search(r"sizes:([^,]+)", tags or "")
    out = {}
    for part in (m.group(1).split("/") if m else []):
        k, _, v = part.partition("=")
        if v.isdigit():
            out[k] = out.get(k, 0) + int(v)
    return out


BAD_NAMES = {"", "<unknown>", "unknown", "n/a", "none", "null", "-"}


def order_in_sheet(rows, name: str, total: float) -> bool:
    """Живая строка продажи с этой суммой и именем заказа в описании (удалённые вручную/cancel не считаются)."""
    if rows is None:
        return True  # таблица недоступна — лучше не задвоить
    k = _okey(name)
    for x in rows:
        if len(x) < 6 or str(x[1]) != "income" or (len(x) > 10 and str(x[10]) == "deleted"):
            continue
        try:
            a = float(str(x[2]).replace(",", "").replace(" ", ""))
        except Exception:
            continue
        if abs(a - total) < 0.5 and k and k in _okey(x[5]):
            return True
    return False


def apply_order(group: str, e: dict, rows=None):
    """Бланк → (полная сумма заказа, описание) или None, если такой заказ уже есть в таблице."""
    total = float(e["order_total"])
    name = (e.get("order_name") or "").strip()
    if _okey(name) in BAD_NAMES:
        name = (e.get("order_items") or "order").strip()
    row = find_order(group, name)
    if row and abs(row[1] - total) < 0.5 and order_in_sheet(rows, row[0], total):
        return None
    items = e.get("order_items") or ""
    db.execute("insert or replace into orders values(?,?,?,?,?,?)", (group, name, total, total, items, int(time.time())))
    db.commit()
    return total, (f"{name}: {items}" if items and _okey(items) != _okey(name) else name)


# ════════ итоги месяца ════════
def _row_date(v) -> str:
    v = str(v)
    m = re.match(r"(\d{4})-(\d{2})-(\d{2})", v)
    if m and "T" in v and v.endswith("Z"):  # дата из Sheets приходит в UTC — переводим в Бангкок
        try:
            return datetime.fromisoformat(v.replace("Z", "+00:00")).astimezone(TH).strftime("%Y-%m-%d")
        except Exception:
            pass
    return v[:10]


def _norm_cat(c) -> str:
    c = str(c or "").strip()
    return CAT_LABEL.get(c, c) or "Other"


def _money(n: float) -> str:
    return f"{n:,.0f}".replace(",", " ") + " ฿"


async def month_summary(mode: str, y: int, m: int, partial: bool = False, group: str | None = None) -> str:
    rows = await sheet_rows()
    if rows is None:
        return "⚠️ Could not read the table right now — try #summary later."
    ym = f"{y:04d}-{m:02d}"
    live = []
    for x in rows:
        if len(x) < 5 or (len(x) > 10 and str(x[10]) == "deleted") or not _row_date(x[0]).startswith(ym):
            continue
        try:
            a = float(str(x[2]).replace(",", "").replace(" ", ""))
        except Exception:
            continue
        if str(x[3] or "THB").upper() not in ("THB", ""):
            continue
        live.append({"type": str(x[1]), "amount": a, "cat": _norm_cat(x[4]), "note": str(x[5]) if len(x) > 5 else "",
                     "tags": str(x[6]) if len(x) > 6 else ""})
    title = f"📊 {'So far in' if partial else 'Summary for'} {datetime(y, m, 1).strftime('%B %Y')}"
    out = [title]
    checks = 0
    if mode == "djshop":
        e = [r for r in live if r["type"] == "expense" and r["cat"].lower() == "dj shop"]
        cash = sum(r["amount"] for r in e if "w_cash" in r["tags"])
        sal = [r for r in e if "salary" in r["tags"] or SALARY_RE.search(r["note"])]
        out += [f"DJ Shop expenses: {_money(sum(r['amount'] for r in e))} ({len(e)} entries)",
                f"  💼 salary & commission {_money(sum(r['amount'] for r in sal))} ({len(sal)}) · other {_money(sum(r['amount'] for r in e) - sum(r['amount'] for r in sal))}",
                f"  💳 card {_money(sum(r['amount'] for r in e) - cash)} · 💵 cash {_money(cash)}"]
        checks = sum("CHECK" in r["note"] for r in e)
    elif mode == "tshirt":
        inc = [r for r in live if r["type"] == "income" and r["cat"].lower() == "nita t-shirts"]
        ref = [r for r in live if r["type"] == "expense" and r["cat"].lower() == "nita t-shirts"]
        si, sr = sum(r["amount"] for r in inc), sum(r["amount"] for r in ref)
        out += [f"Sales: {_money(si)} ({len(inc)} entries)"] + ([f"Refunds: −{_money(sr)}", f"Net: {_money(si - sr)}"] if ref else [])
        tot = {}
        for r in inc:
            for k, v in sizes_from_tags(r["tags"]).items():
                tot[k] = tot.get(k, 0) + v
        if tot:
            tot = dict(sorted(tot.items(), key=lambda kv: SIZE_ORDER.index(kv[0]) if kv[0] in SIZE_ORDER else 99))
            out.append(f"👕 Sizes sold ({sum(tot.values())} pcs): " + " · ".join(f"{k} {v}" for k, v in tot.items()))
            nosz = sum(1 for r in inc if not sizes_from_tags(r["tags"]))
            if nosz:
                out.append(f"  ({nosz} sales without sizes)")
        checks = sum("CHECK" in r["note"] for r in inc + ref)
    else:
        skip = {"dj shop", "nita t-shirts"}
        e = [r for r in live if r["type"] == "expense" and r["cat"].lower() not in skip]
        by = {}
        for r in e:
            by[r["cat"]] = by.get(r["cat"], 0) + r["amount"]
        out.append(f"Personal expenses: {_money(sum(by.values()))}")
        out += [f"  {c}: {_money(v)}" for c, v in sorted(by.items(), key=lambda kv: -kv[1])]
        cash = sum(r["amount"] for r in e if "w_cash" in r["tags"])
        out.append(f"  💵 cash {_money(cash)} · 💳 card {_money(sum(by.values()) - cash)}")
        checks = sum("CHECK" in r["note"] for r in e)
    if checks:
        out.append(f"⚠️ {checks} entries marked CHECK — please review them in the app.")
    if SHEET_LINK:
        out.append(f"📄 Table: {SHEET_LINK}")
    return "\n".join(out)


async def monthly_loop():
    """1-го числа после 9:00 по Бангкоку шлём в каждую группу итог прошлого месяца (один раз)."""
    while True:
        try:
            now = datetime.now(TH)
            if now.day <= 7 and (now.day > 1 or now.hour >= 9):
                py, pm = (now.year, now.month - 1) if now.month > 1 else (now.year - 1, 12)
                ym = f"{py:04d}-{pm:02d}"
                for gid, mode in db.execute("select group_id, mode from groups").fetchall():
                    if db.execute("select 1 from summaries where group_id=? and month=?", (gid, ym)).fetchone():
                        continue
                    text = await month_summary(mode, py, pm, group=gid)
                    if text.startswith("⚠️ Could not read"):
                        break  # таблица недоступна — попробуем в следующий раз
                    if await line_push(gid, text):
                        db.execute("insert or ignore into summaries values(?,?,?)", (gid, ym, int(time.time()))); db.commit()
        except Exception:
            log.exception("monthly loop")
        await asyncio.sleep(1800)


# ════════ выписка для печати: 5-го числа сама + #statement по запросу ════════
FILES_DIR = os.environ.get("FILES_DIR", "/data/files" if os.path.isdir("/data") else "files")
PUBLIC_URL = os.environ.get("PUBLIC_URL") or (f"https://{os.environ['FLY_APP_NAME']}.fly.dev" if os.environ.get("FLY_APP_NAME") else "")
STATEMENT_DAY = int(os.environ.get("STATEMENT_DAY", "5"))
STATEMENT_START = os.environ.get("STATEMENT_START", "2026-12-06")   # 01.11–05.12 уже выдана вручную
FILES_KEEP_DAYS = 180
STMT_CMD = re.compile(r"^#\s*(?:statement|statements|выписка|выписку|รายงาน|ใบเสร็จ)\b", re.I)
_stmt_lock = asyncio.Lock()


def _last_day_prev_month(d: date) -> date:
    return d.replace(day=1) - timedelta(days=1)


def next_auto_start(group: str) -> date:
    row = db.execute("select max(end_) from stmts where group_id=? and kind='auto'", (group,)).fetchone()
    return date.fromisoformat(row[0]) + timedelta(days=1) if row and row[0] else date.fromisoformat(STATEMENT_START)


def statement_period(group: str, arg: str, ts_ms=None):
    """'' → последняя выданная выписка заново (с дописанными задним числом тратами); нет такой —
    текущий период до сегодня. 'now' → текущий период. '12' / 'dec' / 'ธ.ค.' → месяц.
    '06.12-31.12' / '6 Dec - 31 Dec' → свой период. → (start, end) или текст ошибки."""
    today = datetime.now(TH).date()
    a = (arg or "").strip().lower()
    if not a:
        row = db.execute("select start, end_ from stmts where group_id=? order by id desc limit 1", (group,)).fetchone()
        if row:
            return date.fromisoformat(row[0]), date.fromisoformat(row[1])
        a = "now"
    if a in ("now", "сейчас", "ตอนนี้", "current", "текущий"):
        return next_auto_start(group), today
    mon = int(a) if a.isdigit() and 1 <= int(a) <= 12 else \
        next((v for k, v in MONTHS.items() if a.rstrip(".").startswith(k) and len(a) <= 12), None)
    if mon and not re.search(r"\d{1,2}\s*[-–—]", a) and not DATE_NUM_RE.search(a):
        y = today.year if mon <= today.month else today.year - 1
        return date(y, mon, 1), date(y, mon, calendar.monthrange(y, mon)[1])
    parts = re.split(r"\s*(?:–|—|\bto\b|\bпо\b|ถึง|\s-\s|(?<=\d)-(?=\d{1,2}[./\s]))\s*", a, maxsplit=1)
    if len(parts) == 2:
        ahead = int((time.time() + 62 * 86400) * 1000)   # конец периода может быть ещё впереди (31.12)
        d1 = find_date(parts[0], ts_ms)[0] or find_date(parts[0], ahead)[0]
        d2 = find_date(parts[1], ts_ms)[0]
        if not d2 or (d1 and d2 < d1):   # «6.12-31.12»: конец периода — ближайший после начала
            d2 = find_date(parts[1], ahead)[0] or d2
        if d1 and d2:
            d1, d2 = date.fromisoformat(d1), date.fromisoformat(d2)
            if d1 > d2:
                d1, d2 = d2, d1
            if (d2 - d1).days > 120:
                return "⚠️ Period is too long — max 4 months per statement."
            return d1, d2
    return ("Send:\n#statement — re-issue the last statement (with entries added later)\n"
            "#statement now — from the last statement until today\n#statement 12 — a month\n"
            "#statement 06.12-31.12 — any period")


async def fetch_photo(url: str) -> bytes:
    """Фото записи лежит в Google Drive (доступ «по ссылке») — качаем напрямую."""
    m = re.search(r"/d/([\w-]{20,})|[?&]id=([\w-]{20,})", url or "")
    if not m:
        raise ValueError("not a Drive link")
    fid = m.group(1) or m.group(2)
    async with httpx.AsyncClient(timeout=60, follow_redirects=True) as c:
        r = await c.get(f"https://drive.google.com/uc?export=download&id={fid}")
        r.raise_for_status()
        if not r.headers.get("content-type", "").startswith("image/"):
            raise ValueError(f"not an image: {r.headers.get('content-type')}")
        return r.content


def _link(path: str) -> str:
    rel = os.path.relpath(path, FILES_DIR).replace(os.sep, "/")
    return f"{PUBLIC_URL}/f/{rel}"


async def send_statement(group: str, a: date, b: date, kind: str) -> bool:
    async with _stmt_lock:   # одна сборка за раз — памяти у машины немного
        try:
            rows = await sheet_rows()
            if rows is None:
                await line_push(group, "⚠️ Could not read the table — try #statement again in a few minutes.")
                return False
            token = secrets.token_urlsafe(16)
            res = await ST.build(rows, a, b, os.path.join(FILES_DIR, token), fetch_photo, CATEGORY, log)
        except Exception as e:
            log.exception("statement failed")
            await line_push(group, f"⚠️ Statement failed ({type(e).__name__}). Try #statement again later.")
            return False
        prev = db.execute("select ids from stmts where group_id=? and start=? and end_=? order by id desc limit 1",
                          (group, a.isoformat(), b.isoformat())).fetchone()
        db.execute("insert into stmts(group_id, start, end_, kind, ids, token, ts) values(?,?,?,?,?,?,?)",
                   (group, a.isoformat(), b.isoformat(), kind, json.dumps(res["ids"]), token, int(time.time())))
        db.commit()
        L = [f"🧾 DJ Shop expenses {a:%d.%m}–{b:%d.%m.%Y} · รายงานค่าใช้จ่าย {res['period']}",
             f"{res['n']} entries · total {_money(res['tot'])}",
             f"  💼 salary & commission {_money(res['sal'])} · other {_money(res['other'])}",
             f"  💳 card {_money(res['card'])} · 💵 cash {_money(res['cash'])}",
             f"🖨 Receipts for printing (PDF, {res['pages']} pages): {_link(res['pdf'])}",
             f"📊 Excel: {_link(res['xlsx'])}"]
        if prev:
            old = set(json.loads(prev[0]))
            new = [r for r in res["rows"] if r["id"] not in old]
            gone = len(old - set(res["ids"]))
            if new or gone:
                L.append(f"➕ Changed since the last issue: {len(new)} added" + (f", {gone} removed" if gone else ""))
                L += [f"  • {r['date'][8:]}.{r['date'][5:7]} {_money(r['amount'])} {short(r['desc'], 40)}" for r in new[:10]]
            else:
                L.append("No changes since the last issue.")
        flags = []
        if res["checks"]:
            flags.append(f"{res['checks']} marked CHECK")
        if res["dups"]:
            flags.append(f"{res['dups']} possible duplicates (same amount, same day)")
        if flags:
            L.append("⚠️ " + ", ".join(flags) + " — highlighted yellow. Fix or delete in the app, then send #statement.")
        if res["excl"]:
            L.append(f"Not counted (customer refunds / T-shirts): {len(res['excl'])} · {_money(sum(r['amount'] for r in res['excl']))} — last sheet of the Excel.")
        nophoto = sum(1 for r in res["rows"] if not r["photo"] or r.get("img_failed"))
        if nophoto:
            L.append(f"📷 {nophoto} entries without a photo in the PDF.")
        L.append("Added an expense later (e.g. cash salary)? Write it with its date: «-25000 salary Ann 31/12», then send #statement.")
        return bool(await line_push(group, "\n".join(L)))


def cleanup_files():
    cut = time.time() - FILES_KEEP_DAYS * 86400
    for tok, ts in db.execute("select token, ts from stmts where ts < ?", (int(cut),)).fetchall():
        shutil.rmtree(os.path.join(FILES_DIR, tok), ignore_errors=True)


async def statement_loop():
    """5-го числа после 9:00 — выписка с конца прошлой выписки по последний день прошлого месяца."""
    while True:
        try:
            now = datetime.now(TH)
            if STATEMENT_DAY <= now.day <= STATEMENT_DAY + 5 and (now.day > STATEMENT_DAY or now.hour >= 9):
                end = _last_day_prev_month(now.date())
                for gid, mode in db.execute("select group_id, mode from groups").fetchall():
                    if mode != "djshop":
                        continue
                    start = next_auto_start(gid)
                    if start <= end:
                        await send_statement(gid, start, end, "auto")
            cleanup_files()
        except Exception:
            log.exception("statement loop")
        await asyncio.sleep(1800)


# ════════ повтор после сбоя ИИ (кончился баланс, перегрузка, сеть) ════════
RETRYING = contextvars.ContextVar("retrying", default=None)   # список сбоев текущего повтора
RETRY_EVERY = int(os.environ.get("RETRY_EVERY", "600"))
RETRY_MAX = 300   # ~2 суток при 10 минутах


def _ser(items):
    out = []
    for it in items:
        d = {k: v for k, v in it.items() if k not in ("jpeg", "raw", "hi")}
        for k in ("jpeg", "raw", "hi"):
            if it.get(k) is not None:
                d["_b64_" + k] = base64.b64encode(it[k]).decode()
        out.append(d)
    return json.dumps(out, ensure_ascii=False)


def _deser(txt):
    items = json.loads(txt)
    for it in items:
        for k in ("jpeg", "raw", "hi"):
            if "_b64_" + k in it:
                it[k] = base64.b64decode(it.pop("_b64_" + k))
    return items


def retry_later(group, items, err) -> str:
    """Не просим пересылать: сохраняем сообщения и повторим сами, когда ИИ снова доступен."""
    failed = RETRYING.get()
    if failed is not None:          # это уже повтор — строку оставляем в очереди
        failed.append(err)
        return ""
    db.execute("insert into retry(group_id, mode, items, ts) values(?,?,?,?)",
               (group, MODE.get(), _ser(items), int(time.time())))
    db.commit()
    n = len(items)
    return (f"⏳ Could not read {n} message(s) right now ({type(err).__name__}). Saved — I'll retry automatically "
            f"and post the result here. No need to re-send.")


async def run_retries(only_group: str | None = None) -> int:
    done = 0
    rows = db.execute("select id, group_id, mode, items, tries from retry order by id").fetchall()
    for rid, gid, mode, items_txt, tries in rows:
        if only_group and gid != only_group:
            continue
        failed = []
        tok = RETRYING.set(failed)
        try:
            await run_batch((gid, "retry"), {"items": _deser(items_txt), "reply": None}, mode or "djshop")
        except Exception as e:
            log.exception("retry run failed"); failed.append(e)
        finally:
            RETRYING.reset(tok)
        if failed:
            if tries + 1 >= RETRY_MAX:
                db.execute("delete from retry where id=?", (rid,))
                await line_push(gid, "⚠️ Still could not read some earlier messages after 2 days — please re-send them.")
            else:
                db.execute("update retry set tries=tries+1 where id=?", (rid,))
            db.commit()
            break           # ИИ всё ещё недоступен — остальное не трогаем
        db.execute("delete from retry where id=?", (rid,)); db.commit(); done += 1
    return done


async def retry_loop():
    while True:
        await asyncio.sleep(RETRY_EVERY)
        try:
            if db.execute("select 1 from retry limit 1").fetchone():
                await run_retries()
        except Exception:
            log.exception("retry loop")


@app.on_event("startup")
async def _start_loops():
    asyncio.create_task(monthly_loop())
    asyncio.create_task(retry_loop())
    asyncio.create_task(statement_loop())


@app.get("/f/{token}/{name}")
def get_file(token: str, name: str):
    """Файлы выписки по ссылке со случайным токеном (ссылку знает только группа)."""
    if not re.fullmatch(r"[\w-]{16,40}", token) or not re.fullmatch(r"[\w.-]{1,80}\.(?:pdf|xlsx)", name):
        return Response(status_code=404)
    p = os.path.join(FILES_DIR, token, name)
    if not os.path.isfile(p):
        return Response(status_code=404)
    mt = "application/pdf" if name.endswith(".pdf") else "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
    return FileResponse(p, media_type=mt, filename=name,
                        content_disposition_type="inline" if name.endswith(".pdf") else "attachment")


@app.post("/callback")
async def callback(request: Request):
    body = await request.body()
    if not verify(body, request.headers.get("x-line-signature", "")):
        return Response(status_code=403)
    for ev in json.loads(body).get("events", []):
        asyncio.create_task(handle_event(ev))
    return {"ok": True}


@app.get("/")
def health():
    return {"bot": "Shop Accountant", "dry_run": DRY_RUN, "group_locked": bool(GROUP_ID),
            "groups": dict(db.execute("select mode, count(*) from groups group by mode").fetchall()),
            "pending_batches": len(batches)}
