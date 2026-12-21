#KIND공시에서 RAW데이터를 가져오는 코드
import os
import re
import json
import time
from datetime import date, datetime, timedelta
from dataclasses import dataclass
from pathlib import Path
from typing import List, Optional, Tuple, Set
from urllib.parse import urlencode
from urllib.request import Request, urlopen

import feedparser
import pandas as pd
from bs4 import BeautifulSoup
import gspread
from playwright.sync_api import sync_playwright


BASE = "https://kind.krx.co.kr"
DEFAULT_RSS = (
    "https://kind.krx.co.kr/disclosure/rsstodaydistribute.do"
    "?method=searchRssTodayDistribute&repIsuSrtCd=&mktTpCd=0"
    "&searchCorpName=&currentPageSize=500"
)

RSS_URL = os.getenv("RSS_URL", DEFAULT_RSS)
DETAILS_URL = os.getenv(
    "DETAILS_URL", "https://kind.krx.co.kr/disclosure/details.do"
)

KEYWORDS = [
    x.strip()
    for x in os.getenv(
        "KEYWORDS",
        "유상증자결정,무상증자결정,유무상증자결정,전환사채권발행결정,교환사채권발행결정,신주인수권부사채권발행결정"
    ).split(",")
    if x.strip()
]

HEADLESS = os.getenv("HEADLESS", "true").lower() == "true"
LIMIT = int(os.getenv("LIMIT", "30"))
RUN_ONE_ACPTNO = os.getenv("RUN_ONE_ACPTNO", "").strip()
DETAIL_LOOKBACK_DAYS = max(int(os.getenv("DETAIL_LOOKBACK_DAYS", "2")), 0)
DETAIL_MAX_PAGES = max(int(os.getenv("DETAIL_MAX_PAGES", "10")), 1)
DETAIL_PAGE_SIZE = min(max(int(os.getenv("DETAIL_PAGE_SIZE", "100")), 15), 100)
DETAIL_FROM = os.getenv("KIND_BACKFILL_FROM", "").strip()
DETAIL_TO = os.getenv("KIND_BACKFILL_TO", "").strip()

GOOGLE_SHEET_ID = os.environ.get("GOOGLE_SHEET_ID", "").strip()
GOOGLE_CREDENTIALS_JSON = (
    os.environ.get("GOOGLE_CREDENTIALS_JSON", "").strip()
    or os.environ.get("GOOGLE_CREDS", "").strip()
)

DUMP_SHEET_NAME = os.getenv("DUMP_SHEET_NAME", "RAW_dump")
SEEN_SHEET_NAME = os.getenv("SEEN_SHEET_NAME", "seen")
RAW_LOCAL_PATH = os.getenv("RAW_LOCAL_PATH", "").strip()
IGNORE_SEEN = os.getenv("IGNORE_SEEN", "false").strip().lower() in {"1", "true", "yes", "y"}

OUTDIR = Path(os.getenv("OUTDIR", "out"))
DEBUGDIR = OUTDIR / "debug"


@dataclass
class Target:
    acpt_no: str
    title: str
    link: str


def _date_text(value: str) -> str:
    """Return a KIND-compatible YYYY-MM-DD date or an empty string."""
    text = (value or "").strip().replace(".", "-").replace("/", "-")
    text = re.sub(r"\s+", "", text)
    match = re.fullmatch(r"(\d{4})-(\d{1,2})-(\d{1,2})", text)
    if not match:
        raise ValueError(f"날짜 형식이 올바르지 않습니다: {value!r}")
    return date(int(match.group(1)), int(match.group(2)), int(match.group(3))).isoformat()


def detail_date_range() -> Tuple[str, str]:
    """Use an explicit backfill range, otherwise a small rolling safety window."""
    if bool(DETAIL_FROM) != bool(DETAIL_TO):
        raise ValueError("KIND_BACKFILL_FROM과 KIND_BACKFILL_TO를 함께 지정해야 합니다.")

    if DETAIL_FROM and DETAIL_TO:
        start = _date_text(DETAIL_FROM)
        end = _date_text(DETAIL_TO)
    else:
        end_date = date.today()
        start_date = end_date - timedelta(days=DETAIL_LOOKBACK_DAYS)
        start, end = start_date.isoformat(), end_date.isoformat()

    if start > end:
        raise ValueError(f"조회 시작일이 종료일보다 늦습니다: {start} > {end}")
    return start, end


def extract_acpt_no(text: str) -> Optional[str]:
    if not text:
        return None
    m = re.search(r"acptNo=(\d{14})", text or "", flags=re.I)
    if not m:
        m = re.search(r"acptno=(\d{14})", text or "", flags=re.I)
    return m.group(1) if m else None


def match_keyword(title: str) -> bool:
    return bool(title) and any(k in title for k in KEYWORDS)


def detect_category(title: str) -> str:
    for k in KEYWORDS:
        if k in (title or ""):
            return k
    return ""


def viewer_url(acpt_no: str, docno: str = "") -> str:
    url = f"{BASE}/common/disclsviewer.do?method=search&acptno={acpt_no}"
    if docno:
        url += f"&docno={docno}"
    return url


def ensure_sheet_size(ws, extra_rows_needed: int, min_cols: int):
    if ws.col_count < min_cols:
        ws.add_cols(min_cols - ws.col_count)

    target_rows = ws.row_count + max(extra_rows_needed, 0) + 50
    if ws.row_count < target_rows:
        ws.add_rows(target_rows - ws.row_count)


def parse_rss_targets() -> List[Target]:
    feed = feedparser.parse(RSS_URL)
    items = feed.entries or []
    targets: List[Target] = []

    for it in items:
        title = getattr(it, "title", "") or ""
        link = getattr(it, "link", "") or ""
        guid = getattr(it, "guid", "") or ""

        if not match_keyword(title):
            continue

        acpt_no = extract_acpt_no(link) or extract_acpt_no(guid)
        if not acpt_no:
            continue

        targets.append(Target(acpt_no=acpt_no, title=title, link=link))

    uniq = {}
    for t in targets:
        if t.acpt_no not in uniq:
            uniq[t.acpt_no] = t
    return list(uniq.values())


def _detail_target_from_row(row) -> Optional[Target]:
    """Parse a row from KIND 상세검색 결과."""
    viewer = row.find("a", href="#viewer", onclick=re.compile(r"openDisclsViewer"))
    if viewer is None:
        return None

    onclick = viewer.get("onclick", "")
    match = re.search(r"openDisclsViewer\(\s*['\"](\d{14})['\"]", onclick)
    if not match:
        return None

    cells = row.find_all("td")
    if len(cells) < 2:
        return None

    title = viewer.get("title") or viewer.get_text(" ", strip=True)
    title = re.sub(r"^\s*\[정정\]\s*", "[정정] ", title).strip()
    if not match_keyword(title):
        return None
    acpt_no = match.group(1)
    return Target(acpt_no=acpt_no, title=title, link=viewer_url(acpt_no))


def parse_detail_targets(from_date: str, to_date: str) -> List[Target]:
    """Query KIND 상세검색 for the target disclosure families.

    RSS is intentionally kept as the fast path, but it is a today-only feed.
    상세검색 provides the date-range path needed for reliability and backfill.
    """
    # KIND uses separate codes for 수시공시 and 신고사항. Both are needed for
    # 증자/감자 and 주식관련사채 because the same business event can be filed
    # under either family.
    form = [
        ("method", "searchDetailsSub"),
        ("currentPageSize", str(DETAIL_PAGE_SIZE)),
        ("orderMode", "1"),
        ("orderStat", "D"),
        ("forward", "details_sub"),
        ("fromDate", from_date),
        ("toDate", to_date),
        ("disclosureType01", "0145|0119"),  # 증자/감자, 주식관련사채
        ("pDisclosureType01", "0145|0119"),
        ("disclosureType04", "0427|0424"),  # 신고사항의 동일 분류
        ("pDisclosureType04", "0427|0424"),
        ("searchCorpName", ""),
        ("searchCodeType", ""),
        ("repIsuSrtCd", ""),
        ("allRepIsuSrtCd", ""),
        ("oldSearchCorpName", ""),
        ("business", ""),
        ("securities", ""),
        ("settlementMonth", ""),
        ("enterprise", ""),
        ("submitOblgNm", ""),
        ("reportNm", ""),
        ("reportCd", ""),
    ]

    targets: List[Target] = []
    for page_index in range(1, DETAIL_MAX_PAGES + 1):
        payload = list(form) + [("pageIndex", str(page_index))]
        request = Request(
            DETAILS_URL,
            data=urlencode(payload).encode("utf-8"),
            headers={
                "Content-Type": "application/x-www-form-urlencoded",
                "User-Agent": "DGVC-KIND-disclosure-collector/2.0",
            },
            method="POST",
        )
        with urlopen(request, timeout=30) as response:
            html = response.read().decode("utf-8", errors="replace")

        soup = BeautifulSoup(html, "lxml")
        page_rows = soup.select("table.list tbody tr")
        page_targets = []
        for row in page_rows:
            target = _detail_target_from_row(row)
            if target:
                page_targets.append(target)

        targets.extend(page_targets)
        # 관련 키워드로 걸러낸 page_targets 수가 아니라, 검색 결과의
        # 전체 행 수로 마지막 페이지를 판단해야 합니다. 기타 공시가
        # 섞인 페이지에서는 관련 건수만 보면 1페이지에서 조기 종료됩니다.
        if len(page_rows) < DETAIL_PAGE_SIZE:
            break

    uniq = {}
    for target in targets:
        uniq.setdefault(target.acpt_no, target)
    return list(uniq.values())


def collect_targets() -> Tuple[List[Target], int, int, str, str]:
    """Merge RSS and date-range results, keeping RSS as a fast source."""
    rss_targets = parse_rss_targets()
    detail_from, detail_to = detail_date_range()

    try:
        detail_targets = parse_detail_targets(detail_from, detail_to)
    except Exception as exc:
        # A temporary KIND search failure must not hide valid RSS results.
        print(f"[WARN] KIND 상세검색 실패: {exc}")
        detail_targets = []

    merged = {}
    for target in rss_targets + detail_targets:
        merged.setdefault(target.acpt_no, target)
    return list(merged.values()), len(rss_targets), len(detail_targets), detail_from, detail_to


def write_github_summary(message: str):
    summary_path = os.getenv("GITHUB_STEP_SUMMARY", "").strip()
    if not summary_path:
        return
    try:
        with open(summary_path, "a", encoding="utf-8") as handle:
            handle.write(message.rstrip() + "\n")
    except Exception as exc:
        print(f"[WARN] GitHub Summary 기록 실패: {exc}")


def is_block_page(html: str) -> bool:
    if not html:
        return True
    lower = html.lower()
    suspects = [
        "비정상", "접근이 제한", "차단", "권한", "error", "에러", "오류",
        "서비스를 이용", "잠시 후", "관리자에게"
    ]
    return any(s in lower for s in suspects) and ("<table" not in lower)


def frame_score(html: str) -> int:
    if not html:
        return -1
    lower = html.lower()
    tcnt = lower.count("<table")
    if tcnt == 0:
        return -1

    bonus_words = [
        "기준주가", "납입", "이사회", "할인", "할증", "발행", "청약",
        "사채", "교환", "전환", "유상", "신주인수권"
    ]
    bonus = sum(1 for w in bonus_words if w in lower)
    length_bonus = min(len(lower) // 2000, 50)

    return tcnt * 100 + bonus * 30 + length_bonus


def collect_candidate_htmls(page) -> List[str]:
    htmls = []

    try:
        htmls.append(page.content())
    except Exception:
        pass

    for fr in page.frames:
        try:
            html = fr.content()
            if html:
                htmls.append(html)
        except Exception:
            continue

    uniq = []
    seen = set()
    for html in htmls:
        key = re.sub(r"\s+", " ", (html or "")[:5000])
        if key not in seen:
            seen.add(key)
            uniq.append(html)

    return uniq


def extract_tables_from_html_robust(html: str) -> List[pd.DataFrame]:
    html = (html or "").replace("\x00", "")

    try:
        dfs = pd.read_html(html)
        return [df.where(pd.notnull(df), "") for df in dfs]
    except Exception:
        pass

    soup = BeautifulSoup(html, "lxml")
    for tag in soup(["script", "style", "noscript"]):
        tag.decompose()

    tables = soup.find_all("table")
    results: List[pd.DataFrame] = []

    for tbl in tables:
        try:
            one = pd.read_html(str(tbl))
            if one:
                df = one[0].where(pd.notnull(one[0]), "")
                results.append(df)
                continue
        except Exception:
            pass

        rows = []
        for tr in tbl.find_all("tr"):
            cells = tr.find_all(["th", "td"])
            row = [c.get_text(" ", strip=True) for c in cells]
            if row:
                rows.append(row)

        if rows:
            max_len = max(len(r) for r in rows)
            norm = [r + [""] * (max_len - len(r)) for r in rows]
            results.append(pd.DataFrame(norm))

    if not results:
        raise ValueError("No tables parsed (robust).")

    return results


def clean_text_line(s: str) -> str:
    s = (s or "").replace("\xa0", " ")
    s = re.sub(r"\s+", " ", s).strip()
    return s


def extract_text_blocks_as_df(html: str) -> List[pd.DataFrame]:
    soup = BeautifulSoup(html or "", "lxml")

    for tag in soup(["script", "style", "noscript"]):
        tag.decompose()

    texts = []

    for tag in soup.find_all(["p", "div", "span", "li", "td", "th"]):
        txt = clean_text_line(tag.get_text(" ", strip=True))
        if len(txt) < 8:
            continue
        texts.append(txt)

    uniq = []
    seen = set()
    for t in texts:
        key = re.sub(r"\s+", " ", t)
        if key not in seen:
            seen.add(key)
            uniq.append(t)

    important_keywords = [
        "옵션에 관한 사항",
        "Put Option",
        "Call Option",
        "조기상환청구권",
        "매도청구권",
        "전환청구기간",
        "교환청구기간",
        "권리행사기간",
        "발행회사 또는 발행회사가 지정하는 자",
        "본 사채의 사채권자는",
        "지급하여야 한다",
        "매도하여야 한다",
    ]

    important = [t for t in uniq if any(k in t for k in important_keywords)]

    if not important:
        return []

    return [pd.DataFrame({"text": important})]


def dedupe_dataframes(dfs: List[pd.DataFrame]) -> List[pd.DataFrame]:
    uniq = []
    seen = set()

    for df in dfs:
        try:
            sig = (
                tuple(str(c) for c in df.columns.tolist()),
                tuple(tuple(str(x) for x in row) for row in df.fillna("").astype(str).values.tolist()[:30])
            )
        except Exception:
            continue

        if sig not in seen:
            seen.add(sig)
            uniq.append(df)

    return uniq


def gs_open():
    if not GOOGLE_SHEET_ID or not GOOGLE_CREDENTIALS_JSON:
        raise RuntimeError("GOOGLE_SHEET_ID / GOOGLE_CREDS(또는 GOOGLE_CREDENTIALS_JSON)가 비어있습니다.")

    creds = json.loads(GOOGLE_CREDENTIALS_JSON)
    gc = gspread.service_account_from_dict(creds)
    sh = gc.open_by_key(GOOGLE_SHEET_ID)

    dump_ws = None
    if not RAW_LOCAL_PATH:
        try:
            dump_ws = sh.worksheet(DUMP_SHEET_NAME)
        except gspread.WorksheetNotFound:
            dump_ws = sh.add_worksheet(title=DUMP_SHEET_NAME, rows=3000, cols=250)

    try:
        seen_ws = sh.worksheet(SEEN_SHEET_NAME)
    except gspread.WorksheetNotFound:
        seen_ws = sh.add_worksheet(title=SEEN_SHEET_NAME, rows=2000, cols=3)
        seen_ws.update("A1:C2", [
            ["acptNo", "title", "processed_at"],
            ["(do not edit manually)", "", ""]
        ])

    return sh, dump_ws, seen_ws


def load_seen_from_sheet(seen_ws) -> Set[str]:
    col = seen_ws.col_values(1)
    vals = [x.strip() for x in col if x and x.strip().isdigit()]
    return set(vals)


def append_seen(seen_ws, acpt_no: str, title: str):
    seen_ws.append_row(
        [acpt_no, title, datetime.now().strftime("%Y-%m-%d %H:%M:%S")],
        value_input_option="RAW"
    )


def df_to_rowlists(df: pd.DataFrame) -> Tuple[List[str], List[List[str]]]:
    cols = [str(c) for c in list(df.columns)]
    values = []
    for _, row in df.iterrows():
        values.append([str(x) if x != "" else "" for x in row.tolist()])
    return cols, values


def build_dump_rows(acpt_no: str, title: str, src_url: str, category: str, dfs: List[pd.DataFrame], run_ts: str) -> List[List[str]]:
    rows: List[List[str]] = []

    rows.append([acpt_no, "", "META", category, title, src_url, run_ts])
    rows.append([acpt_no, "", "BLANK"])

    for i, df in enumerate(dfs):
        cols, data_rows = df_to_rowlists(df)

        rows.append([acpt_no, str(i), "TABLE_LABEL", f"tableIndex: {i}"])
        rows.append([acpt_no, str(i), "HEADER"] + cols)

        width = max(len(cols), max((len(r) for r in data_rows), default=0))
        for r in data_rows:
            r = r + [""] * (width - len(r))
            rows.append([acpt_no, str(i), "DATA"] + r)

        rows.append([acpt_no, "", "BLANK"])

    return rows


def append_rows_chunked(ws, rows: List[List[str]], min_cols: int = 220, chunk: int = 200):
    # Sheets append API가 필요한 행을 자동으로 확장하므로, 매 flush마다
    # 여분 행을 미리 추가하지 않습니다. 기존 방식은 RAW_dump가 커질수록
    # 불필요한 빈 셀을 계속 만들어 2,000만 셀 한도에 도달할 수 있습니다.
    for i in range(0, len(rows), chunk):
        ws.append_rows(rows[i:i + chunk], value_input_option="RAW")
        time.sleep(0.2)


def save_debug(acpt_no: str, page, html: str, reason: str):
    try:
        OUTDIR.mkdir(parents=True, exist_ok=True)
        DEBUGDIR.mkdir(parents=True, exist_ok=True)

        ts = datetime.now().strftime("%Y%m%d_%H%M%S")
        (DEBUGDIR / f"{acpt_no}_{ts}_{reason}.html").write_text(html or "", encoding="utf-8")

        try:
            page.screenshot(path=str(DEBUGDIR / f"{acpt_no}_{ts}_{reason}.png"), full_page=True)
        except Exception:
            pass
    except Exception:
        pass


def scrape_one(context, t: Target) -> Tuple[List[pd.DataFrame], str]:
    url = viewer_url(t.acpt_no)
    page = context.new_page()
    try:
        # KIND keeps background requests open, so ``networkidle`` may never
        # happen even though the disclosure document is already available.
        # Waiting for DOMContentLoaded can also stall on KIND's nested frames.
        # ``commit`` returns as soon as the navigation response is received;
        # the short settle period below gives the document frames time to fill.
        page.goto(url, wait_until="commit", timeout=15000)
        page.wait_for_timeout(3000)

        html_candidates = collect_candidate_htmls(page)

        all_dfs: List[pd.DataFrame] = []

        for html in html_candidates:
            if not html or is_block_page(html):
                continue

            try:
                dfs = extract_tables_from_html_robust(html)
                all_dfs.extend(dfs)
            except Exception:
                pass

            try:
                text_dfs = extract_text_blocks_as_df(html)
                all_dfs.extend(text_dfs)
            except Exception:
                pass

        all_dfs = dedupe_dataframes(all_dfs)

        if not all_dfs:
            save_debug(t.acpt_no, page, page.content(), "no_tables_no_text")
            raise RuntimeError("테이블/본문 텍스트를 모두 못 찾음")

        return all_dfs, url

    finally:
        try:
            page.close()
        except Exception:
            pass


def run():
    _, dump_ws, seen_ws = gs_open()
    seen_set = load_seen_from_sheet(seen_ws)

    if RAW_LOCAL_PATH:
        Path(RAW_LOCAL_PATH).write_text("[]", encoding="utf-8")

    if RUN_ONE_ACPTNO:
        targets = [Target(acpt_no=RUN_ONE_ACPTNO, title=f"MANUAL_{RUN_ONE_ACPTNO}", link="")]
        rss_count = 0
        detail_count = 0
        detail_from = detail_to = "manual"
    else:
        targets, rss_count, detail_count, detail_from, detail_to = collect_targets()
        if not IGNORE_SEEN:
            targets = [target for target in targets if target.acpt_no not in seen_set]
        if LIMIT > 0:
            targets = targets[:LIMIT]

    print(
        f"[CHECK] RSS={rss_count} / 상세검색={detail_count} / "
        f"신규={len(targets)} / 기존 seen={len(seen_set)} / "
        f"조회기간={detail_from}~{detail_to}"
    )

    if not targets:
        print("[WARN] 처리할 새 대상이 없습니다. 원본 조회는 성공했지만 시트 추가 건수는 0건입니다.")
        write_github_summary(
            "## KIND 수집 결과\n"
            f"- 원본 조회 기간: `{detail_from} ~ {detail_to}`\n"
            f"- RSS 대상: `{rss_count}`건\n"
            f"- 상세검색 대상: `{detail_count}`건\n"
            f"- 신규 처리: `0`건\n"
            "> 원본 조회는 완료되었지만 새 행은 추가되지 않았습니다.\n"
        )
        return

    run_ts = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

    with sync_playwright() as p:
        browser = p.chromium.launch(
            headless=HEADLESS,
            args=["--disable-blink-features=AutomationControlled", "--no-sandbox"],
        )
        context = browser.new_context(
            locale="ko-KR",
            user_agent="Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120 Safari/537.36",
            viewport={"width": 1400, "height": 900},
        )

        ok = 0
        pending_dump_rows: List[List[str]] = []
        all_local_raw_rows: List[List[str]] = []
        pending_seen_rows: List[List[str]] = []

        def flush_pending():
            if dump_ws is not None and pending_dump_rows:
                append_rows_chunked(dump_ws, pending_dump_rows, min_cols=220, chunk=200)
                pending_dump_rows.clear()
            if not RAW_LOCAL_PATH and pending_seen_rows:
                append_rows_chunked(seen_ws, pending_seen_rows, min_cols=3, chunk=200)
                pending_seen_rows.clear()

        for t in targets:
            try:
                dfs, src = scrape_one(context, t)
                category = detect_category(t.title)

                rows = build_dump_rows(
                    acpt_no=t.acpt_no,
                    title=t.title,
                    src_url=src,
                    category=category,
                    dfs=dfs,
                    run_ts=run_ts,
                )

                if RAW_LOCAL_PATH:
                    all_local_raw_rows.extend(rows)
                else:
                    pending_dump_rows.extend(rows)
                pending_seen_rows.append(
                    [t.acpt_no, t.title, datetime.now().strftime("%Y-%m-%d %H:%M:%S")]
                )
                ok += 1
                print(f"[OK] {t.acpt_no} tables={len(dfs)}")

                # 공시별 append 요청 대신 여러 공시를 묶어 Sheets API 호출 수를 줄입니다.
                if len(pending_seen_rows) >= 25:
                    flush_pending()

            except Exception as e:
                print(f"[FAIL] {t.acpt_no} {t.title} :: {e}")

            time.sleep(0.5)

        flush_pending()
        if RAW_LOCAL_PATH:
            Path(RAW_LOCAL_PATH).write_text(
                json.dumps(all_local_raw_rows, ensure_ascii=False),
                encoding="utf-8",
            )
            print(f"[LOCAL_RAW] rows={len(all_local_raw_rows)} path={RAW_LOCAL_PATH}")
        context.close()
        browser.close()

    total_seen = len(load_seen_from_sheet(seen_ws))
    print(f"[DONE] ok={ok} / attempted={len(targets)} / total_seen={total_seen}")
    write_github_summary(
        "## KIND 수집 결과\n"
        f"- 원본 조회 기간: `{detail_from} ~ {detail_to}`\n"
        f"- RSS 대상: `{rss_count}`건\n"
        f"- 상세검색 대상: `{detail_count}`건\n"
        f"- 처리 성공: `{ok}`건 / 시도: `{len(targets)}`건\n"
        f"- seen 누적: `{total_seen}`건\n"
    )


if __name__ == "__main__":
    run()
