#!/usr/bin/env python3
"""Build a small end-of-day price feed for Indian shares from the exchanges' public daily files.

What it makes (all in --out, default: the folder this script sits in):
  days/YYYY-MM-DD.csv.gz  one file per trading session, never rewritten. Columns:
                          s symbol, x exchange (N = NSE, B = BSE-only share, I = index), o h l c prices,
                          p previous close as printed by the exchange, v shares traded, t turnover in Rs crore
  actions.csv             s,d,purpose : NSE's own corporate-action notices (bonus, split, demerger) by ex-date
  adjust.csv              s,x,d,f,why : before date d multiply the share's prices by f and divide volume by f.
                          Built from actions.csv and checked against the price gap on the ex-date; a gap of
                          30% or more with no notice is also treated as an action ("inferred")
  renames.csv             old,new,d : a share that changed its ticker on date d (NSE's own list plus ISIN matches)
  events.csv              s,d,kind : board meetings called to approve financial results (kind = results)
  flags.csv               s,flags : shares on an NSE surveillance list today (GSM, ASM, ESM, insolvency)
  symbols.csv             s,x,isin,name,industry
  base.csv.gz             the last --sessions sessions for shares that trade enough to matter, in one file
                          (d,s,x,o,h,l,c,v,t ; raw prices, apply adjust.csv after loading)
  meta.json               last session, base date, the list of day files, "closed" (weekdays the exchange did not
                          trade) and "sig" (size in bytes of each recent day file, so a reader can tell a corrected file)

Sources (public, no login): NSE "CM-UDiFF" bhavcopy zip, the daily index close file, the daily "PR" report zip
(corporate actions and board meetings), the symbol-change list and the surveillance indicator file on
nsearchives.nseindia.com, and the BSE equity bhavcopy on bseindia.com. Standard library only.

Usage:
  python build_feed.py                 # top up to today (IST), rebuild base when asked or when missing
  python build_feed.py --backfill 330  # first run: walk back until 330 sessions are on disk
  python build_feed.py --rebase        # force base.csv.gz to be rebuilt
"""
from __future__ import annotations

import argparse
import csv
import datetime as dt
import gzip
import io
import json
import re
import statistics
import sys
import time
import urllib.error
import urllib.request
import zipfile
from pathlib import Path

UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
NSE_BHAV = "https://nsearchives.nseindia.com/content/cm/BhavCopy_NSE_CM_0_0_0_{ymd}_F_0000.csv.zip"
NSE_INDEX = "https://nsearchives.nseindia.com/content/indices/ind_close_all_{dmy}.csv"
BSE_BHAV = "https://www.bseindia.com/download/BhavCopy/Equity/BhavCopy_BSE_CM_0_0_0_{ymd}_F_0000.CSV"
NSE_LISTS = ["https://nsearchives.nseindia.com/content/indices/ind_niftytotalmarket_list.csv",
             "https://nsearchives.nseindia.com/content/indices/ind_nifty500list.csv"]
INDEX_NAMES = {"NIFTY 50": "NIFTY50", "NIFTY NEXT 50": "NIFTYNXT50", "NIFTY 500": "NIFTY500",
               "NIFTY MIDCAP 100": "NIFTYMID100", "NIFTY SMALLCAP 100": "NIFTYSML100", "NIFTY BANK": "NIFTYBANK",
               "INDIA VIX": "INDIAVIX"}        # matched without regard to case: the exchange changes its spelling
DAY_COLS = ["s", "x", "o", "h", "l", "c", "p", "v", "t"]
NSE_PR = "https://nsearchives.nseindia.com/archives/equities/bhavcopy/pr/PR{dmy6}.zip"
NSE_RENAMES = "https://nsearchives.nseindia.com/content/equities/symbolchange.csv"
NSE_FLAGS = "https://nsearchives.nseindia.com/content/cm/REG1_IND{dmy6}.csv"
FLAG_COLS = [("GSM", "GSM"), ("Long_Term_Additional_Surveillance_Measure", "ASM long term"),
             ("Short_Term_Additional_Surveillance_Measure", "ASM short term"), ("ESM", "ESM"),
             ("Insolvency_Resolution_Process", "insolvency")]
_BM = re.compile(r"^(.*\S)\s+(\S+)\s+:\s+(\d{2}-[A-Za-z]{3}-\d{4})\s+:\s+(.*)$")
BSE_MIN_CR = 5.0        # BSE-only group B shares need this much turnover on the day to be kept (group A: always)
KEEP_MIN_CR = 30.0      # base keeps shares whose 20-day median turnover reached this in the last 60 sessions
CLEAN = sorted({a / b for b in range(2, 21) for a in range(1, b)} | {1 / n for n in (25, 30, 40, 50, 100)})
_BONUS = re.compile(r"BONUS\s*(\d+)\s*:\s*(\d+)")
_SPLIT = re.compile(r"(?:SPL(?:I)?T|SUB-?DIVISION|CONSOLIDATION)\D*?(\d+(?:\.\d+)?)\D+?TO\D*?(\d+(?:\.\d+)?)")
_OTHER = re.compile(r"DEMERGER|SCHEME OF ARR|CAPITAL REDUCTION|REDUCTION OF CAPITAL")
IST = dt.timezone(dt.timedelta(hours=5, minutes=30))


def fetch(url: str, tries: int = 3, pause: float = 1.5) -> tuple[bytes | None, int]:
    """(bytes, 200), or (None, code): 404 / 403 = the exchange says the file does not exist, 0 = network trouble."""
    for k in range(tries):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "*/*"})
            with urllib.request.urlopen(req, timeout=40) as r:
                return r.read(), 200
        except urllib.error.HTTPError as e:
            if e.code in (403, 404):
                return None, e.code
        except Exception:  # noqa: BLE001 - network hiccup: wait and try again
            time.sleep(pause * (k + 1))
            continue
        time.sleep(pause * (k + 1))
    return None, 0


def get(url: str, tries: int = 3, pause: float = 1.5) -> bytes | None:
    """Bytes of a public file, None when it is not there (holiday, not published yet, or the network failed)."""
    return fetch(url, tries, pause)[0]


def num(x: str) -> float:
    try:
        return float(x)
    except (TypeError, ValueError):
        return 0.0


def fmt(x: float) -> str:
    return f"{x:.2f}".rstrip("0").rstrip(".")


def parse_udiff(text: str) -> list[dict]:
    return list(csv.DictReader(io.StringIO(text)))


def fetch_day(d: dt.date, want_bse: bool = True, need_index: bool = False):
    """(rows, info, "ok") for one session, info = {symbol: (exchange, isin, name)}.
    (None, None, "closed") when NSE has neither a price file nor an index file for that date (it did not trade);
    (None, None, "pending") when the files are not complete yet or the network failed."""
    raw, code = fetch(NSE_BHAV.format(ymd=d.strftime("%Y%m%d")))
    if not raw:
        if code == 404 and fetch(NSE_INDEX.format(dmy=d.strftime("%d%m%Y")), tries=2)[1] == 404:
            return None, None, "closed"
        return None, None, "pending"
    try:
        with zipfile.ZipFile(io.BytesIO(raw)) as z:
            text = z.read(z.namelist()[0]).decode("utf-8", "replace")
    except zipfile.BadZipFile:
        return None, None, "pending"
    nse = parse_udiff(text)
    if not nse or nse[0].get("TradDt") != d.isoformat():
        return None, None, "pending"
    rows, info, nse_isin = [], {}, set()
    for r in nse:
        nse_isin.add(r["ISIN"])
        if r["SctySrs"] != "EQ" or not r["ISIN"].startswith("INE"):
            continue
        s = r["TckrSymb"].strip()
        rows.append([s, "N", num(r["OpnPric"]), num(r["HghPric"]), num(r["LwPric"]), num(r["ClsPric"]),
                     num(r["PrvsClsgPric"]), int(num(r["TtlTradgVol"])), round(num(r["TtlTrfVal"]) / 1e7, 2)])
        info[s] = ("N", r["ISIN"], r["FinInstrmNm"].strip())
    if len(rows) < 500:
        return None, None, "pending"
    if want_bse:
        braw = get(BSE_BHAV.format(ymd=d.strftime("%Y%m%d")), tries=2)
        if braw and braw[:200].lstrip()[:1] != b"<":
            for r in parse_udiff(braw.decode("utf-8", "replace")):
                if r.get("TradDt") != d.isoformat() or r.get("SctySrs") not in ("A", "B"):
                    continue
                if not r["ISIN"].startswith("INE") or r["ISIN"] in nse_isin:
                    continue
                t = round(num(r["TtlTrfVal"]) / 1e7, 2)
                s = r["TckrSymb"].strip()
                if (r["SctySrs"] == "B" and t < BSE_MIN_CR) or s in info:
                    continue
                rows.append([s, "B", num(r["OpnPric"]), num(r["HghPric"]), num(r["LwPric"]), num(r["ClsPric"]),
                             num(r["PrvsClsgPric"]), int(num(r["TtlTradgVol"])), t])
                info[s] = ("B", r["ISIN"], r["FinInstrmNm"].strip())
    got_index = False
    iraw = get(NSE_INDEX.format(dmy=d.strftime("%d%m%Y")), tries=2)
    if iraw:
        for r in csv.DictReader(io.StringIO(iraw.decode("utf-8", "replace"))):
            name = " ".join((r.get("Index Name") or "").upper().split())
            if name in INDEX_NAMES:
                c = num(r.get("Closing Index Value"))
                if c <= 0:
                    continue
                got_index = got_index or INDEX_NAMES[name] == "NIFTY50"
                rows.append([INDEX_NAMES[name], "I", num(r.get("Open Index Value")), num(r.get("High Index Value")),
                             num(r.get("Low Index Value")), c, round(c - num(r.get("Points Change")), 2), 0, 0.0])
    if need_index and not got_index:
        return None, None, "pending"
    return rows, info, "ok"


def write_day(out: Path, d: dt.date, rows: list[list]) -> None:
    (out / "days").mkdir(parents=True, exist_ok=True)
    buf = io.StringIO()
    w = csv.writer(buf, lineterminator="\n")
    w.writerow(DAY_COLS)
    for r in sorted(rows, key=lambda r: (r[1], r[0])):
        w.writerow([r[0], r[1], fmt(r[2]), fmt(r[3]), fmt(r[4]), fmt(r[5]), fmt(r[6]), r[7], fmt(r[8])])
    with gzip.GzipFile(out / "days" / f"{d.isoformat()}.csv.gz", "wb", mtime=0) as g:
        g.write(buf.getvalue().encode())


def read_day(path: Path) -> list[list]:
    with gzip.open(path, "rt") as g:
        rd = csv.reader(g)
        next(rd)
        return [[r[0], r[1], float(r[2]), float(r[3]), float(r[4]), float(r[5]), float(r[6]), int(r[7]), float(r[8])]
                for r in rd]


def day_dates(out: Path) -> list[str]:
    return sorted(p.name[:10] for p in (out / "days").glob("*.csv.gz")) if (out / "days").exists() else []


def read_csv(path: Path) -> list[dict]:
    if not path.exists():
        return []
    with open(path, newline="") as f:
        return list(csv.DictReader(f))


def write_csv(path: Path, cols: list[str], rows: list[dict]) -> bool:
    """Write the file; True when its contents changed."""
    buf = io.StringIO()
    w = csv.DictWriter(buf, fieldnames=cols, lineterminator="\n")
    w.writeheader()
    w.writerows(rows)
    new = buf.getvalue().encode()
    if path.exists() and path.read_bytes() == new:
        return False
    path.write_bytes(new)
    return True


def industries() -> dict[str, str]:
    out: dict[str, str] = {}
    for url in NSE_LISTS:
        raw = get(url, tries=2)
        if not raw:
            continue
        for r in csv.DictReader(io.StringIO(raw.decode("utf-8", "replace"))):
            s, ind = (r.get("Symbol") or "").strip(), (r.get("Industry") or "").strip()
            if s and ind:
                out.setdefault(s, ind)
    return out


def action_factor(purpose: str) -> float | None:
    """What earlier prices are multiplied by: "BONUS 1:1" -> 0.5, "FVSPLT FRM RS 10 TO RE 1" -> 0.1. None when the
    notice does not change the share count (dividends, interest, rights)."""
    text, f = (purpose or "").upper(), 1.0
    for x, y in _BONUS.findall(text):
        x, y = int(x), int(y)
        if x > 0 and y > 0:
            f *= y / (x + y)
    for old, new in _SPLIT.findall(text):
        old, new = float(old), float(new)
        if old > 0 and new > 0:
            f *= new / old
    return None if abs(f - 1.0) < 1e-9 else f


def parse_meetings(text: str) -> list[dict]:
    """Board meetings called for financial results, from the free-text "bm" file: [{s, d, kind}]."""
    out = []
    for line in text.splitlines()[1:]:
        m = _BM.match(line)
        if not m:
            continue
        try:
            when = dt.datetime.strptime(m.group(3).title(), "%d-%b-%Y").date()
        except ValueError:
            continue
        if "financial result" in m.group(4)[:70].lower():
            out.append({"s": m.group(2).strip(), "d": when.isoformat(), "kind": "results"})
    return out


def parse_notices(text: str) -> list[dict]:
    """Corporate-action notices that change the share count: [{s, d (ex-date), purpose}]."""
    out = []
    for r in csv.DictReader(io.StringIO(text)):
        r = {(k or "").strip(): (v or "").strip() for k, v in r.items() if isinstance(v, str) or v is None}
        purpose, ex = r.get("PURPOSE", "").upper(), r.get("EX_DT", "")
        if r.get("SERIES") not in ("EQ", "BE", "BZ") or not ex:
            continue
        if not (action_factor(purpose) or _OTHER.search(purpose)):
            continue
        try:
            exd = dt.datetime.strptime(ex, "%d/%m/%Y").date() if "/" in ex else dt.date.fromisoformat(ex)
        except ValueError:
            continue
        out.append({"s": r.get("SYMBOL", ""), "d": exd.isoformat(), "purpose": " ".join(purpose.split())})
    return out


def fetch_pr(d: dt.date) -> tuple[list[dict], list[dict]] | None:
    """(corporate-action notices, results board meetings) from NSE's daily report zip; None when it is not out yet."""
    raw = get(NSE_PR.format(dmy6=d.strftime("%d%m%y")), tries=2)
    if not raw:
        return None
    try:
        with zipfile.ZipFile(io.BytesIO(raw)) as z:
            names = {n.lower(): n for n in z.namelist()}
            bc = next((names[n] for n in names if re.fullmatch(r"bc\d+\.csv", n)), None)
            bm = next((names[n] for n in names if re.fullmatch(r"bm\d+\.txt", n)), None)
            notices = parse_notices(z.read(bc).decode("utf-8", "replace")) if bc else []
            meetings = parse_meetings(z.read(bm).decode("utf-8", "replace")) if bm else []
    except zipfile.BadZipFile:
        return None
    return notices, meetings


def fetch_actions(d: dt.date) -> list[dict] | None:
    got = fetch_pr(d)
    return None if got is None else got[0]


def fetch_renames() -> list[dict] | None:
    """NSE's own list of ticker changes: [{old, new, d}]; None when it did not download."""
    raw = get(NSE_RENAMES, tries=2)
    if not raw:
        return None
    out = []
    for row in csv.reader(io.StringIO(raw.decode("utf-8", "replace"))):
        row = [c.strip() for c in row]
        if len(row) < 4 or not row[1] or not row[2] or row[1] == row[2]:
            continue
        try:
            when = dt.datetime.strptime(row[3].title(), "%d-%b-%Y").date()
        except ValueError:
            continue
        out.append({"old": row[1], "new": row[2], "d": when.isoformat()})
    return out or None


def parse_flags(text: str) -> list[dict] | None:
    """Shares on a surveillance list, from NSE's indicator file: [{s, flags}]. In that file 100 means "not on it"."""
    rd = csv.reader(io.StringIO(text))
    head = [h.strip() for h in next(rd, [])]
    if "Symbol" not in head or "Series" not in head:
        return None
    cols = [(label, i) for want, label in FLAG_COLS for i, h in enumerate(head) if h == want or h.startswith((want + " ", want + "("))]
    isym, iser = head.index("Symbol"), head.index("Series")
    out = []
    for r in rd:
        if len(r) <= max(i for _, i in cols) or r[iser].strip() not in ("EQ", "BE", "BZ"):
            continue
        tags = [f"{label} {r[i].strip()}" for label, i in cols if r[i].strip() not in ("", "100")]
        if tags:
            out.append({"s": r[isym].strip(), "flags": "; ".join(tags)})
    return out


def fetch_flags(newest: dt.date, back: int = 6) -> tuple[str, list[dict]] | None:
    """The latest surveillance file on or before a date: (its date, rows); None when none is found."""
    for k in range(back):
        d = newest - dt.timedelta(days=k)
        raw = get(NSE_FLAGS.format(dmy6=d.strftime("%d%m%y")), tries=2)
        if raw:
            rows = parse_flags(raw.decode("utf-8", "replace"))
            if rows is not None:
                return d.isoformat(), rows
    return None


def snap(r: float) -> float:
    """The nearest simple ratio (1/2, 1/5, 2/3 ...) when the gap is within 6% of one, else the gap itself."""
    best = min(CLEAN, key=lambda c: abs(r / c - 1))
    return best if abs(r / best - 1) <= 0.06 else r


def derive(out: Path) -> dict:
    """Read every day file once and rebuild adjust.csv from the notices and the prices.

    A notice with a known ratio is used when the opening gap on its ex-date agrees with it; a demerger uses the gap
    itself; a gap of 30% or more between two sessions in a row with no notice is taken as an unannounced action.
    If a large part of the market does not join up with the session before, a session is missing: stop."""
    dates = day_dates(out)
    acts: dict[str, list[tuple[str, str]]] = {}
    for r in read_csv(out / "actions.csv"):
        acts.setdefault(r["s"], []).append((r["d"], r["purpose"]))
    last: dict[tuple[str, str], tuple[float, int]] = {}
    adj: list[dict] = []
    odd_notes = []
    for i, ds in enumerate(dates):
        rows = read_day(out / "days" / f"{ds}.csv.gz")
        seen = odd = 0
        for s, x, o, _h, _l, c, p, _v, _t in rows:
            if x == "I":
                continue
            prev = last.get((s, x))
            if prev and prev[0] > 0 and o > 0:
                lc, li = prev
                if li == i - 1 and p > 0:
                    seen += 1
                    odd += abs(p / lc - 1) > 0.005
                gap = o / lc
                prev_day = dates[li]
                notes = [pp for (d, pp) in acts.get(s, []) if prev_day < d <= ds] if x == "N" else []
                f = None
                for pp in notes:
                    af = action_factor(pp)
                    if af:
                        f = (f or 1.0) * af
                why = "notice"
                if f is not None and not (0.72 <= gap / f <= 1.38):
                    odd_notes.append(f"{ds} {s}: notice says x{f:.4f}, opening gap x{gap:.4f}")
                    f = None
                if f is None and notes and any(_OTHER.search(pp) for pp in notes) and gap < 0.97:
                    f, why = gap, "demerger"
                if f is None and li == i - 1 and (gap <= 0.70 or gap >= 1.60):
                    f, why = snap(gap), "inferred"
                if f is not None:
                    adj.append({"s": s, "x": x, "d": ds, "f": f"{f:.6f}", "why": why})
            if c > 0:
                last[(s, x)] = (c, i)
        if seen and odd / seen > 0.05:
            raise SystemExit(f"{ds}: {odd} of {seen} shares do not join up with the session before; "
                             "a trading session is missing from days/. Nothing written.")
    write_csv(out / "adjust.csv", ["s", "x", "d", "f", "why"], adj)
    return {"sessions": len(dates), "adjustments": len(adj), "notice_mismatch": odd_notes[-5:]}


def rebuild_base(out: Path, sessions: int) -> dict:
    dates = day_dates(out)[-sessions:]
    data = {ds: read_day(out / "days" / f"{ds}.csv.gz") for ds in dates}
    recent = dates[-80:]
    turn: dict[tuple[str, str], dict[str, float]] = {}
    for ds in recent:
        for r in data[ds]:
            turn.setdefault((r[0], r[1]), {})[ds] = r[8]
    keep = set()
    for key, by in turn.items():
        if key[1] == "I":
            continue
        series = [by.get(ds, 0.0) for ds in recent]
        if any(statistics.median(series[i - 19:i + 1]) >= KEEP_MIN_CR for i in range(max(19, len(series) - 60), len(series))):
            keep.add(key)
    picked = sorted(((r[1], r[0], ds, r) for ds in dates for r in data[ds] if r[1] == "I" or (r[0], r[1]) in keep),
                    key=lambda q: q[:3])
    buf = io.StringIO()
    w = csv.writer(buf, lineterminator="\n")
    w.writerow(["d", "s", "x", "o", "h", "l", "c", "v", "t"])
    for x, s, ds, r in picked:
        w.writerow([ds, s, x, fmt(r[2]), fmt(r[3]), fmt(r[4]), fmt(r[5]), r[7], str(round(r[8])) if r[8] >= 10 else f"{r[8]:.1f}"])
    with gzip.GzipFile(out / "base.csv.gz", "wb", mtime=0) as g:
        g.write(buf.getvalue().encode())
    return {"base": dates[-1], "base_from": dates[0], "base_rows": len(picked), "base_symbols": len(keep)}


def settled(d: dt.date, now: dt.datetime) -> bool:
    """True once the exchange's evening files for date d would certainly be out (21:00 IST that day)."""
    return now >= dt.datetime.combine(d, dt.time(21, 0), IST)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--out", default=str(Path(__file__).resolve().parent))
    ap.add_argument("--backfill", type=int, default=0, help="walk back until this many sessions are on disk")
    ap.add_argument("--sessions", type=int, default=290, help="sessions kept in base.csv.gz")
    ap.add_argument("--actions-for-all", action="store_true", help="fetch corporate-action notices for every day file")
    ap.add_argument("--rebase", action="store_true", help="rebuild base.csv.gz now")
    ap.add_argument("--rebase-every", type=int, default=21, help="rebuild base when it is this many sessions old")
    ap.add_argument("--no-bse", action="store_true")
    ap.add_argument("--pause", type=float, default=0.25, help="seconds between downloads")
    ap.add_argument("--retry-days", type=int, default=10, help="calendar days looked back for a session that is missing")
    ap.add_argument("--pr-back", type=int, default=3, help="sessions whose notices and board meetings are read again")
    a = ap.parse_args(argv)
    out = Path(a.out)
    out.mkdir(parents=True, exist_ok=True)
    have = set(day_dates(out))
    now = dt.datetime.now(IST)
    today = now.date()
    meta_path = out / "meta.json"
    old_meta = json.loads(meta_path.read_text()) if meta_path.exists() else {}
    sym = {(r["s"], r["x"]): r for r in read_csv(out / "symbols.csv")}
    renames = {(r["old"], r["new"], r["d"]) for r in read_csv(out / "renames.csv")}
    by_isin = {r["isin"]: (r["s"], r["x"]) for r in sym.values()}
    added, rewritten, pending = [], [], []
    closed = {d for d in old_meta.get("closed", []) if d >= (today - dt.timedelta(days=45)).isoformat()}
    actions = {(r["s"], r["d"], r["purpose"]) for r in read_csv(out / "actions.csv")}
    events = {(r["s"], r["d"], r.get("kind", "results")) for r in read_csv(out / "events.csv")}
    newest_before = max(have) if have else ""

    def notices(d: dt.date) -> bool:
        got = fetch_pr(d)
        time.sleep(a.pause)
        if got is None:
            return False
        for r in got[0]:
            actions.add((r["s"], r["d"], r["purpose"]))
        for r in got[1]:
            events.add((r["s"], r["d"], r["kind"]))
        return True

    def take(d: dt.date, fresh: bool = False) -> str:
        rows, info, status = fetch_day(d, want_bse=not a.no_bse, need_index=fresh)
        time.sleep(a.pause)
        if status != "ok":
            return status
        write_day(out, d, rows)
        present = set(info)
        for s, (x, isin, name) in info.items():
            old = by_isin.get(isin)
            if old and old[0] != s and old[1] == x and old[0] not in present and d.isoformat() > newest_before:
                renames.add((old[0], s, d.isoformat()))
                sym.pop(old, None)
            by_isin[isin] = (s, x)
            sym[(s, x)] = {"s": s, "x": x, "isin": isin, "name": name, "industry": sym.get((s, x), {}).get("industry", "")}
        have.add(d.isoformat())
        added.append(d.isoformat())
        return status

    # forward: every calendar day after the newest file (special weekend sessions exist), plus any day in the last
    # few that is still missing (a download that failed is tried again on the next run)
    start = (dt.date.fromisoformat(max(have)) + dt.timedelta(days=1)) if have else today - dt.timedelta(days=7)
    if have:
        start = max(min(start, today - dt.timedelta(days=a.retry_days)), dt.date.fromisoformat(min(have)))
    d = start
    while d <= today:
        ds = d.isoformat()
        recheck = ds in closed and d >= today - dt.timedelta(days=2)
        if ds not in have and (ds not in closed or recheck):
            status = take(d, fresh=True)
            if status == "ok":
                closed.discard(ds)
            elif d.weekday() < 5:
                if status == "closed" and settled(d, now):
                    closed.add(ds)
                elif ds not in closed:
                    pending.append(ds)
        d += dt.timedelta(days=1)
    closed -= have
    if have:            # a day before the first file on disk says nothing about the exchange: the feed starts later
        closed = {x for x in closed if x > min(have)}
        pending = [x for x in pending if x > min(have)]
    # the BSE file can come out after the NSE one: a recent day file without BSE rows is fetched again
    if not a.no_bse:
        for ds in sorted(have)[-3:]:
            if ds in added or dt.date.fromisoformat(ds) < today - dt.timedelta(days=5):
                continue
            path = out / "days" / f"{ds}.csv.gz"
            if any(r[1] == "B" for r in read_day(path)):
                continue
            rows, _info, status = fetch_day(dt.date.fromisoformat(ds), want_bse=True, need_index=True)
            time.sleep(a.pause)
            if status == "ok" and any(r[1] == "B" for r in rows):
                write_day(out, dt.date.fromisoformat(ds), rows)
                rewritten.append(ds)
    # backward: fill until enough sessions are on disk
    if a.backfill and have:
        d = dt.date.fromisoformat(min(have)) - dt.timedelta(days=1)
        misses = 0
        while len(have) < a.backfill and misses < 12:
            if take(d) == "ok":
                misses = 0
                if len(added) % 25 == 0:
                    print(f"  {len(have)} sessions, back to {d}", flush=True)
            else:
                misses += 1
            d -= dt.timedelta(days=1)

    # notices and board meetings: the newest sessions are read again on every run (the exchange adds to them late)
    again = set(sorted(have)[-max(1, a.pr_back):]) | set(added)
    if a.actions_for_all:
        again = set(have)
    pr_missing = []
    for k, ds in enumerate(sorted(again)):
        if not notices(dt.date.fromisoformat(ds)):
            pr_missing.append(ds)
        if a.actions_for_all and k % 40 == 0:
            print(f"  notices to {ds}: {len(actions)}", flush=True)
    dirty = write_csv(out / "actions.csv", ["s", "d", "purpose"],
                      [{"s": s, "d": d, "purpose": pp} for s, d, pp in sorted(actions, key=lambda q: (q[1], q[0], q[2]))])
    keep_from = (today - dt.timedelta(days=60)).isoformat()
    dirty |= write_csv(out / "events.csv", ["s", "d", "kind"],
                       [{"s": s, "d": d, "kind": k} for s, d, k in sorted(events, key=lambda q: (q[1], q[0], q[2]))
                        if d >= keep_from])
    stats = derive(out)
    ind = industries()
    for key, r in sym.items():
        if ind.get(key[0]) and key[1] == "N":
            r["industry"] = ind[key[0]]
    dirty |= write_csv(out / "symbols.csv", ["s", "x", "isin", "name", "industry"],
                       sorted(sym.values(), key=lambda r: (r["x"], r["s"])))
    dates = day_dates(out)
    official = fetch_renames()
    first = dates[0] if dates else ""
    for r in official or []:
        if r["d"] > first:
            renames.add((r["old"], r["new"], r["d"]))
    dirty |= write_csv(out / "renames.csv", ["old", "new", "d"],
                       [{"old": o, "new": n, "d": d} for o, n, d in sorted(renames, key=lambda q: (q[2], q[0], q[1]))])
    flags_asof = old_meta.get("flags_asof")
    got = fetch_flags(dt.date.fromisoformat(dates[-1])) if dates else None
    if got:
        flags_asof = got[0]
        dirty |= write_csv(out / "flags.csv", ["s", "flags"], got[1])

    meta = {k: old_meta[k] for k in ("base", "base_from", "base_rows", "base_symbols") if k in old_meta}
    base_age = len([x for x in dates if x > meta.get("base", "")])
    if a.rebase or not (out / "base.csv.gz").exists() or base_age >= a.rebase_every:
        meta.update(rebuild_base(out, a.sessions))
    sig = {ds: (out / "days" / f"{ds}.csv.gz").stat().st_size for ds in dates[-12:]}
    meta.update({"schema": 2, "last": dates[-1] if dates else None, "days": dates, "closed": sorted(closed), "pending": pending,
                 "sig": sig, "flags_asof": flags_asof, **stats})
    # "built" moves only when something in the feed changed, so a run with nothing new leaves every file as it was
    same = not (dirty or added or rewritten) and {k: v for k, v in old_meta.items() if k != "built"} == meta
    meta["built"] = old_meta["built"] if same and old_meta.get("built") else dt.datetime.now(dt.UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    meta_path.write_text(json.dumps(meta, separators=(",", ":")) + "\n")
    shown = added if len(added) <= 6 else added[:3] + ["..."] + added[-3:]
    print(json.dumps({"added": shown, "rewritten": rewritten, "closed": sorted(closed), "pending": pending, "last": meta["last"],
                      "base": meta.get("base"), "events": len(events), "renames": len(renames), "flags_asof": flags_asof,
                      "notices_not_read": pr_missing, **stats}))
    return 0


if __name__ == "__main__":
    sys.exit(main())
