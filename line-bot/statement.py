"""Выписка трат DJ Shop для печати: Excel + PDF с чеками (на тайском).

Только расходы категории DJ Shop. Поступления не попадают вовсе; возвраты клиентам и всё про футболки
идут на отдельный лист «ไม่รวมในยอด» — видно, что исключено и почему, ничего не теряется молча.
PDF: страницы рисуются по одной (JPEG 150 dpi) и собираются в PDF без держания всех страниц в памяти.
Раскладка чеков: каждая запись крупно на своей странице, ориентация (книжная/альбомная) — та, где
картинка выходит больше; два высоких одиночных слипа — рядом на одном альбомном листе.
"""
import asyncio, glob, io, os, re, tempfile
from datetime import date, datetime

from PIL import Image, ImageDraw, ImageFont
from openpyxl import Workbook
from openpyxl.styles import Font, PatternFill, Alignment

TH_MON = ["ม.ค.", "ก.พ.", "มี.ค.", "เม.ย.", "พ.ค.", "มิ.ย.", "ก.ค.", "ส.ค.", "ก.ย.", "ต.ค.", "พ.ย.", "ธ.ค."]
W_TH = {"card": "โอน/บัตร", "cash": "เงินสด"}
SAL_RE = re.compile(r"salar|wage|payroll|commis|comission|bonus|advance|зарплат|з/п|комисси|аванс|премия|"
                    r"เงินเดือน|ค่าแรง|ค่าจ้าง|ค่าคอม|คอมมิช|โบนัส|เบิกล่วงหน้า", re.I)
SHIRT_RE = re.compile(r"t-?shirt|\bshirts?\b|เสื้อ|футболк", re.I)
CHECK_RE = re.compile(r"^⚠️\s*CHECK:\s*(.*?)\s*·\s*", re.S)

DPI = 150
A4 = (1240, 1754)          # книжная при 150 dpi
M = 55                     # поля


def _font(size, bold=False):
    names = ["Loma-Bold.otf", "Loma-Bold.ttf"] if bold else ["Loma.otf", "Loma.ttf"]
    for n in names:
        for p in glob.glob(f"/usr/share/fonts/**/{n}", recursive=True):
            return ImageFont.truetype(p, size)
    return ImageFont.load_default(size)


_FC = {}


def F(size, bold=False):
    k = (size, bold)
    if k not in _FC:
        _FC[k] = _font(size, bold)
    return _FC[k]


def thd(s: str) -> str:
    y, m, d = s.split("-")
    return f"{d}/{m}/{int(y) + 543}"


def th_period(a: date, b: date) -> str:
    left = f"{a.day} {TH_MON[a.month - 1]}" + ("" if a.year == b.year else f" {a.year + 543}")
    return f"{left} – {b.day} {TH_MON[b.month - 1]} {b.year + 543}"


def money(v: float) -> str:
    return f"{v:,.2f}"


def _date(v) -> str:
    s = str(v or "")
    if re.match(r"^\d{4}-\d{2}-\d{2}", s):
        return s[:10]
    try:
        return datetime.fromisoformat(s.replace("Z", "+00:00")).strftime("%Y-%m-%d")
    except Exception:
        return s[:10]


def num(v) -> float | None:
    """1067.97 / 1,067.97 / 1067,97 / 1 067,97 → 1067.97 (экспорт таблицы бывает с десятичной запятой)."""
    if isinstance(v, (int, float)):
        return round(float(v), 2)
    s = str(v or "").replace(" ", "").replace("\u00a0", "")
    if "," in s and "." in s:
        s = s.replace(",", "") if s.rfind(".") > s.rfind(",") else s.replace(".", "").replace(",", ".")
    elif "," in s:
        s = s.replace(",", ".") if re.search(r",\d{1,2}$", s) else s.replace(",", "")
    try:
        return round(float(s), 2)
    except ValueError:
        return None


def select(rows: list, start: date, end: date, category: str = "DJ Shop"):
    """→ (траты в выписку, исключённые с причиной). Поступления пропускаются совсем."""
    inc, excl = [], []
    for x in rows or []:
        x = list(x) + [""] * (12 - len(x))
        if str(x[10]) == "deleted" or str(x[1]) != "expense" or str(x[4]).strip().lower() != category.lower():
            continue
        d = _date(x[0])
        if not (start.isoformat() <= d <= end.isoformat()):
            continue
        amount = num(x[2])
        if amount is None:
            continue
        note, tags = str(x[5] or ""), str(x[6] or "")
        check = None
        m = CHECK_RE.match(note)
        if m or "check," in tags:
            check = (m.group(1) if m else "") or "ตรวจสอบ"
            note = CHECK_RE.sub("", note)
        desc = note.replace("↩️ ", "").strip() or "DJ Shop"
        r = {"date": d, "amount": amount, "desc": desc, "id": str(x[9]), "photo": str(x[11] or ""),
             "wallet": "cash" if "w_cash" in tags else "card", "salary": "salary," in tags or bool(SAL_RE.search(desc)),
             "check": check}
        cur = str(x[3] or "THB").upper()
        if cur not in ("THB", ""):
            r["why"] = f"สกุลเงิน {cur}"
        elif "refund," in tags or note.startswith(("↩", "Refund")):
            r["why"] = "คืนเงินลูกค้า (การขาย) — ไม่ใช่ค่าใช้จ่ายร้าน"
        elif SHIRT_RE.search(desc):
            r["why"] = "เกี่ยวกับเสื้อยืด — ไม่ใช่ DJ Shop (โปรดตรวจสอบ)"
        (excl if r.get("why") else inc).append(r)
    inc.sort(key=lambda r: (r["date"], r["id"]))
    excl.sort(key=lambda r: (r["date"], r["id"]))
    for n, r in enumerate(inc, 1):
        r["n"] = n
    # возможные дубли: та же сумма в тот же/соседний день — не выкидываем, а подсвечиваем: решает человек
    for i, r in enumerate(inc):
        for q in inc[:i]:
            if q["amount"] == r["amount"] and abs((date.fromisoformat(q["date"]) - date.fromisoformat(r["date"])).days) <= 1:
                r["dup"] = q["n"]
                break
    return inc, excl


def totals(inc):
    tot = round(sum(r["amount"] for r in inc), 2)
    sal = round(sum(r["amount"] for r in inc if r["salary"]), 2)
    cash = round(sum(r["amount"] for r in inc if r["wallet"] == "cash"), 2)
    return {"n": len(inc), "tot": tot, "sal": sal, "other": round(tot - sal, 2), "cash": cash,
            "card": round(tot - cash, 2), "checks": sum(1 for r in inc if r["check"]),
            "dups": sum(1 for r in inc if r.get("dup"))}


def note_of(r) -> str:
    parts = []
    if r.get("dup"):
        parts.append(f"อาจซ้ำกับ #{r['dup']}")
    if r["check"]:
        parts.append("ตรวจสอบ: " + r["check"])
    if not r["photo"]:
        parts.append("ไม่มีรูป")
    elif r.get("img_failed"):
        parts.append("โหลดรูปไม่ได้ — ดูลิงก์ในตาราง")
    return " · ".join(parts)


# ════════ Excel ════════
def build_xlsx(inc, excl, t, title, path):
    wb = Workbook(); ws = wb.active; ws.title = title[:31]
    ws.append(["ลำดับ", "วันที่", "ค่าใช้จ่าย (บาท)", "เงินเดือน / ค่าคอม (บาท)", "ชำระโดย", "รายการ", "รูป", "หมายเหตุ", "ID"])
    for c in ws[1]:
        c.font = Font(bold=True); c.fill = PatternFill("solid", fgColor="DDDDDD")
    yel = PatternFill("solid", fgColor="FFF2CC")
    for r in inc:
        ws.append([r["n"], thd(r["date"]), None if r["salary"] else r["amount"], r["amount"] if r["salary"] else None,
                   W_TH[r["wallet"]], r["desc"], "เปิดดู" if r["photo"] else None, note_of(r) or None, r["id"]])
        k = ws.max_row
        ws.cell(k, 3).number_format = ws.cell(k, 4).number_format = "#,##0.00"
        if r["salary"]:
            ws.cell(k, 4).font = Font(bold=True, color="1F4E79")
        if r["photo"]:
            ws.cell(k, 7).hyperlink = r["photo"]; ws.cell(k, 7).font = Font(color="0563C1", underline="single")
        if r["check"] or r.get("dup"):
            for c in ws[k]:
                c.fill = yel
    last = ws.max_row
    ws.append([])
    ws.append([None, "รวมแต่ละคอลัมน์", f"=SUM(C2:C{last})", f"=SUM(D2:D{last})"])
    for lab, f in [("รวมทั้งหมด", f"=SUM(C2:D{last})"),
                   ("โอน/บัตร", f'=SUMIF(E2:E{last},"โอน/บัตร",C2:C{last})+SUMIF(E2:E{last},"โอน/บัตร",D2:D{last})'),
                   ("เงินสด", f'=SUMIF(E2:E{last},"เงินสด",C2:C{last})+SUMIF(E2:E{last},"เงินสด",D2:D{last})')]:
        ws.append([None, lab, f])
    for rr in range(last + 2, ws.max_row + 1):
        for cc in (2, 3, 4):
            ws.cell(rr, cc).font = Font(bold=True); ws.cell(rr, cc).number_format = "#,##0.00"
    for col, w in zip("ABCDEFGHI", [7, 12, 15, 18, 11, 44, 8, 40, 28]):
        ws.column_dimensions[col].width = w
    ws.freeze_panes = "A2"
    s = wb.create_sheet("เงินเดือน ค่าคอม")
    s.append(["วันที่", "จำนวนเงิน (บาท)", "ชำระโดย", "รายการ", "หมายเหตุ"])
    for c in s[1]:
        c.font = Font(bold=True)
    for r in inc:
        if r["salary"]:
            s.append([thd(r["date"]), r["amount"], W_TH[r["wallet"]], r["desc"], note_of(r) or None])
            s.cell(s.max_row, 2).number_format = "#,##0.00"
    s.append([]); s.append(["รวม", f"=SUM(B2:B{max(2, s.max_row - 1)})"])
    s.cell(s.max_row, 1).font = s.cell(s.max_row, 2).font = Font(bold=True); s.cell(s.max_row, 2).number_format = "#,##0.00"
    for col, w in zip("ABCDE", [12, 16, 11, 34, 44]):
        s.column_dimensions[col].width = w
    x = wb.create_sheet("ไม่รวมในยอด")
    x.append(["วันที่", "จำนวนเงิน (บาท)", "รายการ", "เหตุผลที่ไม่รวม", "รูป", "ID"])
    for c in x[1]:
        c.font = Font(bold=True)
    for r in excl:
        x.append([thd(r["date"]), r["amount"], r["desc"], r["why"], "เปิดดู" if r["photo"] else None, r["id"]])
        x.cell(x.max_row, 2).number_format = "#,##0.00"
        if r["photo"]:
            x.cell(x.max_row, 5).hyperlink = r["photo"]; x.cell(x.max_row, 5).font = Font(color="0563C1", underline="single")
    for col, w in zip("ABCDEF", [12, 16, 40, 46, 8, 28]):
        x.column_dimensions[col].width = w
    wb.save(path)


# ════════ PDF ════════
def fit(dr, text, font, maxw):
    if dr.textlength(text, font=font) <= maxw:
        return text
    while text and dr.textlength(text + "…", font=font) > maxw:
        text = text[:-1]
    return text + "…"


class Pages:
    """Страницы пишутся на диск JPEG'ами по одной, PDF собирается в конце (память ~1 страница)."""

    def __init__(self, tmp, footer):
        self.tmp, self.footer, self.files = tmp, footer, []

    def new(self, landscape=False):
        size = (A4[1], A4[0]) if landscape else A4
        im = Image.new("RGB", size, "white")
        return im, ImageDraw.Draw(im)

    def done(self, im):
        dr = ImageDraw.Draw(im)
        dr.text((im.width - M, im.height - 30), f"{self.footer} · หน้า {len(self.files) + 1}", font=F(15),
                fill="#888", anchor="rs")
        p = os.path.join(self.tmp, f"p{len(self.files):04d}.jpg")
        im.save(p, "JPEG", quality=82, dpi=(DPI, DPI))
        self.files.append((p, im.size))

    def write_pdf(self, path):
        objs, pages = [], []
        k = 3   # 1 catalog, 2 pages
        body = []
        for p, (w, h) in self.files:
            data = open(p, "rb").read()
            pw, ph = w * 72 / DPI, h * 72 / DPI
            img_id, cont_id, page_id = k, k + 1, k + 2; k += 3
            cs = f"q {pw:.2f} 0 0 {ph:.2f} 0 0 cm /I Do Q".encode()
            body.append((img_id, b"<< /Type /XObject /Subtype /Image /Width %d /Height %d /ColorSpace /DeviceRGB "
                         b"/BitsPerComponent 8 /Filter /DCTDecode /Length %d >>\nstream\n" % (w, h, len(data)) + data + b"\nendstream"))
            body.append((cont_id, b"<< /Length %d >>\nstream\n" % len(cs) + cs + b"\nendstream"))
            body.append((page_id, (f"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 {pw:.2f} {ph:.2f}] "
                                   f"/Resources << /XObject << /I {img_id} 0 R >> >> /Contents {cont_id} 0 R >>").encode()))
            pages.append(page_id)
        body = [(1, b"<< /Type /Catalog /Pages 2 0 R >>"),
                (2, f"<< /Type /Pages /Kids [{' '.join(f'{i} 0 R' for i in pages)}] /Count {len(pages)} >>".encode())] + body
        with open(path, "wb") as f:
            f.write(b"%PDF-1.4\n%\xe2\xe3\xcf\xd3\n")
            offs = {}
            for i, b in sorted(body):
                offs[i] = f.tell()
                f.write(f"{i} 0 obj\n".encode() + b + b"\nendobj\n")
            x = f.tell(); n = max(offs) + 1
            f.write(f"xref\n0 {n}\n0000000000 65535 f \n".encode())
            for i in range(1, n):
                f.write(f"{offs[i]:010d} 00000 n \n".encode())
            f.write(f"trailer\n<< /Size {n} /Root 1 0 R >>\nstartxref\n{x}\n%%EOF\n".encode())


COLS = [0, 45, 165, 315, 455, 560, 870]   # от M: #, дата, расход, зарплата, оплата, описание, примечание


def summary_pages(P: Pages, inc, excl, t, period):
    im, dr = P.new(); y = M
    dr.text((M, y), f"รายงานค่าใช้จ่าย DJ Shop  {period}", font=F(36, True), fill="black"); y += 54
    dr.text((M, y), "เฉพาะค่าใช้จ่ายของร้าน (ไม่รวมรายรับ การขาย และเสื้อยืด)", font=F(20), fill="#555"); y += 38
    dr.text((M, y), f"จำนวน {t['n']} รายการ   รวมทั้งหมด {money(t['tot'])} บาท", font=F(25, True), fill="black"); y += 38
    dr.text((M, y), f"ค่าใช้จ่ายทั่วไป {money(t['other'])} บาท   ·   เงินเดือน/ค่าคอม {money(t['sal'])} บาท",
            font=F(22, True), fill="#1F4E79"); y += 34
    dr.text((M, y), f"โอน/บัตร {money(t['card'])} บาท   ·   เงินสด {money(t['cash'])} บาท", font=F(22), fill="#333"); y += 34
    if t["checks"] or excl or t["dups"]:
        dr.text((M, y), f"ต้องตรวจสอบ (สีเหลือง): {t['checks'] + t['dups']}   ·   ไม่รวมในยอด: {len(excl)} รายการ "
                        f"{money(sum(r['amount'] for r in excl))} บาท (ดูท้ายรายงาน)", font=F(19), fill="#B7791F"); y += 34
    y += 12

    def head(dr, y):
        for x, s in zip(COLS, ["#", "วันที่", "ค่าใช้จ่าย", "เงินเดือน", "ชำระโดย", "รายการ", "หมายเหตุ"]):
            dr.text((M + x, y), s, font=F(18, True), fill="black")
        y += 28; dr.line((M, y, A4[0] - M, y), fill="black", width=2)
        return y + 6

    y = head(dr, y)
    RH = 29
    for r in inc:
        if y + RH > A4[1] - 70:
            P.done(im); im, dr = P.new(); y = head(dr, M)
        if r["check"] or r.get("dup"):
            dr.rectangle((M, y - 3, A4[0] - M, y + RH - 5), fill="#FFF2CC")
        f = F(18)
        dr.text((M + COLS[0], y), str(r["n"]), font=f, fill="black")
        dr.text((M + COLS[1], y), thd(r["date"]), font=f, fill="black")
        if r["salary"]:
            dr.text((M + COLS[4] - 18, y), money(r["amount"]), font=F(18, True), fill="#1F4E79", anchor="ra")
        else:
            dr.text((M + COLS[3] - 18, y), money(r["amount"]), font=f, fill="black", anchor="ra")
        dr.text((M + COLS[4], y), W_TH[r["wallet"]], font=F(17), fill="black")
        dr.text((M + COLS[5], y), fit(dr, r["desc"], F(17), COLS[6] - COLS[5] - 12), font=F(17), fill="black")
        dr.text((M + COLS[6], y), fit(dr, note_of(r), F(15), A4[0] - 2 * M - COLS[6]), font=F(15), fill="#555")
        y += RH
    if y + 140 > A4[1] - 70:
        P.done(im); im, dr = P.new(); y = M
    dr.line((M, y, A4[0] - M, y), fill="black", width=2); y += 8
    dr.text((M + COLS[1], y), "รวม", font=F(19, True), fill="black")
    dr.text((M + COLS[3] - 18, y), money(t["other"]), font=F(19, True), fill="black", anchor="ra")
    dr.text((M + COLS[4] - 18, y), money(t["sal"]), font=F(19, True), fill="#1F4E79", anchor="ra"); y += 32
    dr.text((M + COLS[1], y), f"รวมทั้งหมด {money(t['tot'])} บาท", font=F(21, True), fill="black"); y += 50
    if excl:
        dr.text((M, y), "ไม่รวมในยอด", font=F(22, True), fill="#B7791F"); y += 34
        for r in excl:
            if y + 28 > A4[1] - 70:
                P.done(im); im, dr = P.new(); y = M
            dr.text((M, y), thd(r["date"]), font=F(17), fill="#333")
            dr.text((M + 280, y), money(r["amount"]), font=F(17), fill="#333", anchor="ra")
            dr.text((M + 300, y), fit(dr, r["desc"], F(17), 330), font=F(17), fill="#333")
            dr.text((M + 650, y), fit(dr, r["why"], F(15), A4[0] - 2 * M - 650), font=F(15), fill="#B7791F")
            y += 28
    P.done(im)


def _header(dr, r, x0, y0, w):
    """Шапка записи: «#5  03/11/2569  769.00 บาท (โอน/บัตร)» + описание + примечание. → высота."""
    big = F(30, True) if w > 900 else F(25, True)
    s = f"#{r['n']}   {thd(r['date'])}   {money(r['amount'])} บาท   ({W_TH[r['wallet']]})"
    dr.text((x0, y0), fit(dr, s, big, w), font=big, fill="#1F4E79" if r["salary"] else "black")
    y = y0 + (44 if w > 900 else 38)
    dr.text((x0, y), fit(dr, ("💼 " if False else "") + r["desc"], F(22), w), font=F(22), fill="#222"); y += 32
    n = note_of(r)
    if n:
        dr.rectangle((x0, y - 2, x0 + min(w, dr.textlength(n, font=F(18)) + 12), y + 26), fill="#FFF2CC")
        dr.text((x0 + 6, y), fit(dr, n, F(18), w - 12), font=F(18), fill="#7a5a00"); y += 30
    dr.line((x0, y + 4, x0 + w, y + 4), fill="#999", width=1)
    return y + 14 - y0


def _place(im, img, x0, y0, w, h):
    s = min(w / img.width, h / img.height, 2.2)
    t = img.resize((max(1, int(img.width * s)), max(1, int(img.height * s))), Image.LANCZOS)
    im.paste(t, (x0 + (w - t.width) // 2, y0))


HEAD_H = 120   # место под шапку записи при расчёте размера картинки


def best_orientation(img) -> bool:
    """True = альбомная, если так картинка выйдет крупнее."""
    sp = min((A4[0] - 2 * M) / img.width, (A4[1] - 2 * M - HEAD_H - 30) / img.height)
    sl = min((A4[1] - 2 * M) / img.width, (A4[0] - 2 * M - HEAD_H - 30) / img.height)
    return sl > sp * 1.05


def receipt_page(P: Pages, items):
    """items: 1 запись (своя страница) или 2 высокие записи рядом на альбомном листе."""
    if len(items) == 1:
        r, img = items[0]
        land = best_orientation(img)
        im, dr = P.new(land)
        w = im.width - 2 * M
        hh = _header(dr, r, M, M, w)
        _place(im, img, M, M + hh, w, im.height - 2 * M - hh - 30)
    else:
        im, dr = P.new(True)
        gap = 40; w = (im.width - 2 * M - gap) // 2
        for k, (r, img) in enumerate(items):
            x0 = M + k * (w + gap)
            hh = _header(dr, r, x0, M, w)
            _place(im, img, x0, M + hh, w, im.height - 2 * M - hh - 30)
        dr.line((im.width // 2, M, im.width // 2, im.height - M - 30), fill="#ccc", width=1)
    P.done(im)


def is_tall(img) -> bool:
    return img.width / img.height < 0.62


async def build(rows, start: date, end: date, out_dir: str, fetch, category="DJ Shop", log=None):
    """fetch(url) -> bytes | None. Возвращает сводку + пути к файлам."""
    inc, excl = select(rows, start, end, category)
    t = totals(inc)
    period = th_period(start, end)
    base = f"DJ_Shop_{start.year + 543}-{start.month:02d}-{start.day:02d}_{end.month:02d}-{end.day:02d}"
    os.makedirs(out_dir, exist_ok=True)
    xlsx = os.path.join(out_dir, base + ".xlsx")
    pdf = os.path.join(out_dir, base + ".pdf")
    with tempfile.TemporaryDirectory() as tmp:
        P = Pages(tmp, f"DJ Shop · {period}")
        # сначала качаем фото (по 4 параллельно), держим уменьшенными — памяти мало
        sem = asyncio.Semaphore(4)

        async def get(r):
            if not r["photo"]:
                return None
            async with sem:
                try:
                    b = await fetch(r["photo"])
                    im = Image.open(io.BytesIO(b)).convert("RGB")
                    im.thumbnail((2400, 2400))
                    p = os.path.join(tmp, f"i_{r['n']}.jpg"); im.save(p, "JPEG", quality=88)
                    return p
                except Exception as e:
                    if log:
                        log.warning("statement photo %s failed: %r", r["id"], e)
                    r["img_failed"] = True
                    return None

        paths = await asyncio.gather(*(get(r) for r in inc))
        summary_pages(P, inc, excl, t, period)
        queue = [(r, p) for r, p in zip(inc, paths) if p]
        i = 0
        while i < len(queue):
            r, p = queue[i]
            img = Image.open(p)
            if is_tall(img) and i + 1 < len(queue):
                img2 = Image.open(queue[i + 1][1])
                if is_tall(img2):
                    receipt_page(P, [(r, img), (queue[i + 1][0], img2)]); i += 2
                    continue
            receipt_page(P, [(r, img)]); i += 1
        P.write_pdf(pdf)
        n_pages = len(P.files)
    build_xlsx(inc, excl, t, period.replace("–", "-").replace(".", ""), xlsx)
    return {**t, "excl": excl, "ids": [r["id"] for r in inc], "rows": inc, "pdf": pdf, "xlsx": xlsx,
            "pages": n_pages, "period": period}
