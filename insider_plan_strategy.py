"""
임원·주요주주 특정증권 등 거래계획 선행 매매 전략 (DART + pykrx)

전략 요약:
  1. DART에서 '임원·주요주주특정증권등거래계획보고서' (매수 계획) 공시를 수집
  2. 공시 당일 종가 or 익일 시가에 매수 진입
  3. '임원·주요주주특정증권등소유상황보고서'에서 실제 매수 집행 확인 시 매도 청산
  4. 백테스트 성과 분석

의존 패키지:
  pip install requests finance-datareader pandas numpy matplotlib
"""

from __future__ import annotations

import io
import logging
import os
import re
import time
import zipfile
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Optional

import numpy as np
import pandas as pd
import requests

try:
    import FinanceDataReader as fdr
    FDR_AVAILABLE = True
except ImportError:
    FDR_AVAILABLE = False
    logging.warning("FinanceDataReader 미설치. pip install finance-datareader 실행 후 재시도하세요.")

# ---------------------------------------------------------------------------
# 로깅 설정
# ---------------------------------------------------------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# 설정
# ---------------------------------------------------------------------------
DART_API_KEY: str = os.environ.get("DART_API_KEY", "")  # .env / 환경변수로 주입 (하드코딩 금지)
DART_BASE = "https://opendart.fss.or.kr/api"


# ===========================================================================
# 데이터 클래스
# ===========================================================================

@dataclass
class TradingPlan:
    """거래계획보고서에서 추출한 정보"""
    rcept_no: str                     # 접수번호
    corp_code: str                    # DART 회사 코드
    corp_name: str                    # 회사명
    stock_code: str                   # 종목코드 (6자리)
    rcept_dt: str                     # 접수일자 (YYYYMMDD)
    trade_type: str                   # 거래 종류 (매수/매도)
    trade_method: str                 # 거래방법 (장내매수(+)/장외매도(-) 등 원문)
    security_type: str                # 특정증권 종류 (의결권있는보통주식 등, STR_KND)
    trade_purpose: str                # 거래 목적
    expected_price: Optional[float]   # 예상 거래가격
    plan_start_dt: str                # 거래계획 개시일 (YYYYMMDD)
    plan_end_dt: str                  # 거래계획 종료일 (YYYYMMDD)
    planned_qty: Optional[int]        # 계획 수량
    filer_name: str                   # 보고자 성명
    relation: str                     # 임원/주요주주 구분
    raw_text: str = field(default="", repr=False)


@dataclass
class TradeRecord:
    """백테스트 개별 거래 기록"""
    corp_name: str
    stock_code: str
    plan_rcept_dt: str
    entry_dt: str
    entry_price: float
    entry_type: str                   # "공시당일종가" | "익일시가"
    exit_dt: Optional[str]
    exit_price: Optional[float]
    exit_reason: str                  # "소유상황보고확인" | "계획종료일도달" | "홀딩중"
    pnl_pct: Optional[float]
    holding_days: Optional[int]
    plan_start_dt: str
    plan_end_dt: str
    filer_name: str
    relation: str                     # 임원/주요주주
    trade_type: str                   # 매수/매도
    trade_method: str                 # 장내매수(+)/장외매도(-) 원문
    security_type: str                # 특정증권 종류 (STR_KND)
    expected_price: Optional[float]   # 공시 취득/처분 단가
    planned_qty: Optional[int]        # 계획 수량
    trade_purpose: str


# ===========================================================================
# DART API 클라이언트
# ===========================================================================

class DARTClient:
    """DART Open API 클라이언트"""

    # DART report_nm 키워드 (부분 매칭 — 가운뎃점 변형·기재정정 접두어에 무관)
    PLAN_KEYWORD      = "거래계획보고서"
    OWNERSHIP_KEYWORD = "임원"  # 아래 fetch_ownership_filings에서 추가 조건으로 좁힘

    def __init__(self, api_key: str):
        self.api_key = api_key
        self.session = requests.Session()
        self.session.headers.update({"User-Agent": "Mozilla/5.0"})

    # ------------------------------------------------------------------ #
    #  공시 목록 조회
    # ------------------------------------------------------------------ #
    def _fetch_page(self, params: dict) -> tuple[int, list[dict], int, int]:
        """단일 페이지 요청 — 스레드에서 호출됨. (page_no, items, total_page, total_count) 반환"""
        page = params["page_no"]
        try:
            resp = self.session.get(f"{DART_BASE}/list.json", params=params, timeout=20)
            resp.raise_for_status()
            data = resp.json()
            status = data.get("status")
            if status != "000":
                # 013 = 조회된 데이터 없음 (종목별 조회에서 정상적으로 발생) → 조용히 처리
                if status != "013":
                    print(f"  [DART 오류] status={status!r}  message={data.get('message')!r}", flush=True)
                return page, [], 0, 0
            return page, data.get("list", []), data.get("total_page", 0), data.get("total_count", 0)
        except Exception as e:
            logger.error("DART list API 오류 (page %d): %s", page, e)
            return page, [], 0, 0

    def _fetch_chunk(
        self,
        start_date: str,
        end_date: str,
        pblntf_ty: str = "D",
        page_count: int = 100,
        workers: int = 8,
    ) -> list[dict]:
        """단일 3개월 이하 구간 전체 페이지를 병렬 수집"""
        base_params = {
            "crtfc_key": self.api_key,
            "bgn_de": start_date,
            "end_de": end_date,
            "pblntf_ty": pblntf_ty,
            "page_count": page_count,
        }

        # 1페이지로 전체 페이지 수 파악
        _, first_items, total_page, total_count = self._fetch_page({**base_params, "page_no": 1})
        if total_page == 0:
            return []

        print(f"  [DART] {start_date}~{end_date}  {total_count}건/{total_page}p", flush=True)

        if total_page == 1:
            return first_items

        # 나머지 페이지 병렬 수집
        page_params = [{**base_params, "page_no": p} for p in range(2, total_page + 1)]
        results: dict[int, list[dict]] = {1: first_items}

        with ThreadPoolExecutor(max_workers=workers) as executor:
            futures = {executor.submit(self._fetch_page, p): p["page_no"] for p in page_params}
            for future in as_completed(futures):
                page_no, items, _, _ = future.result()
                results[page_no] = items

        all_items: list[dict] = []
        for p in range(1, total_page + 1):
            all_items.extend(results.get(p, []))
        return all_items

    def _fetch_list(
        self,
        start_date: str,
        end_date: str,
        pblntf_ty: str = "D",
        page_count: int = 100,
        workers: int = 8,
    ) -> list[dict]:
        """
        DART API는 corp_code 없이 최대 3개월 조회 가능.
        기간이 길면 3개월 단위로 자동 분할 후 합산.
        """
        chunks = _split_quarters(start_date, end_date)
        all_items: list[dict] = []
        for s, e in chunks:
            items = self._fetch_chunk(s, e, pblntf_ty, page_count, workers)
            all_items.extend(items)
        print(f"  [DART] 전체 수집 완료: {len(all_items)}건", flush=True)
        return all_items

    def fetch_plan_filings(self, start_date: str, end_date: str) -> list[dict]:
        """거래계획보고서 공시 목록 반환 (철회보고서 제외)"""
        items = self._fetch_list(start_date, end_date, pblntf_ty="D")
        plans = [
            i for i in items
            if self.PLAN_KEYWORD in i.get("report_nm", "")
            and "철회" not in i.get("report_nm", "")
        ]
        logger.info("거래계획보고서: %d건 (기간 %s~%s)", len(plans), start_date, end_date)
        return plans

    def fetch_ownership_filings(
        self,
        start_date: str,
        end_date: str,
        corp_code: Optional[str] = None,
    ) -> list[dict]:
        """
        임원·주요주주 소유상황보고서 공시 목록 반환.

        corp_code가 주어지면 해당 회사 공시만 단일 요청으로 조회한다.
        (corp_code를 넘기면 DART 3개월 제한이 사라지고 결과가 수십 건으로 작아
         전 종목을 매번 다시 받는 비효율을 제거한다.)
        """
        if corp_code:
            items = self._fetch_corp_list(corp_code, start_date, end_date)
        else:
            items = self._fetch_list(start_date, end_date, pblntf_ty="D")
        return [
            i for i in items
            if "소유상황보고서" in i.get("report_nm", "")
            and "임원" in i.get("report_nm", "")
        ]

    def _fetch_corp_list(self, corp_code: str, start_date: str, end_date: str) -> list[dict]:
        """특정 회사(corp_code)의 지분공시 목록 — 기간 제한 없이 단일 페이지 루프"""
        all_items: list[dict] = []
        page = 1
        while True:
            params = {
                "crtfc_key": self.api_key,
                "corp_code": corp_code,
                "bgn_de": start_date,
                "end_de": end_date,
                "pblntf_ty": "D",
                "page_no": page,
                "page_count": 100,
            }
            pno, items, total_page, _ = self._fetch_page(params)
            all_items.extend(items)
            if page >= total_page or not items:
                break
            page += 1
        return all_items

    def diagnose(self, start_date: str, end_date: str, n: int = 30) -> None:
        """
        pblntf_ty=D 공시 목록에서 거래계획보고서 존재 여부를 빠르게 확인.
        Jupyter에서 dart.diagnose("20250101", "20250131") 형태로 호출하세요.
        """
        items = self._fetch_list(start_date, end_date, pblntf_ty="D")
        print(f"[진단] D(지분공시) 전체: {len(items)}건  ({start_date}~{end_date})")
        if not items:
            print("  → 응답이 비어있습니다. API 키·날짜 범위를 확인하세요.")
            return

        plan_hits = [i for i in items if "거래계획보고서" in i.get("report_nm", "")]
        own_hits  = [i for i in items if "소유상황보고서"  in i.get("report_nm", "") and "임원" in i.get("report_nm", "")]

        print(f"  거래계획보고서 건수 : {len(plan_hits)}")
        print(f"  소유상황보고서 건수 : {len(own_hits)}")

        if plan_hits:
            print(f"\n  [거래계획보고서 샘플 (최대 {n}건)]")
            for item in plan_hits[:n]:
                print(f"    {item['rcept_dt']}  {item['corp_name']:12s}  {item['report_nm']}  flr={item['flr_nm']}")
        else:
            print(f"\n  거래계획보고서 0건 — 해당 기간에 공시가 없거나 제도 시행 전입니다.")
            print(f"\n  [D공시 처음 {n}건 report_nm 샘플]")
            seen = set()
            for item in items:
                nm = item.get("report_nm", "")
                if nm not in seen:
                    seen.add(nm)
                    print(f"    {nm!r}")

    # ------------------------------------------------------------------ #
    #  공시 원문 파싱
    # ------------------------------------------------------------------ #
    def _fetch_document_text(self, rcept_no: str) -> str:
        """
        DART 공시 원문 XML 취득.

        엔드포인트는 document.json이 아니라 document.xml 이다 (.json은 미지원 URL).
        응답은 ZIP이며 내부에 {rcept_no}.xml 파일이 들어있다.
        """
        params = {"crtfc_key": self.api_key, "rcept_no": rcept_no}
        try:
            resp = self.session.get(f"{DART_BASE}/document.xml", params=params, timeout=30)
            resp.raise_for_status()
            with zipfile.ZipFile(io.BytesIO(resp.content)) as zf:
                for name in zf.namelist():
                    if name.endswith(".xml"):
                        raw = zf.read(name)
                        for enc in ("utf-8", "euc-kr", "cp949"):
                            try:
                                return raw.decode(enc)
                            except UnicodeDecodeError:
                                continue
        except zipfile.BadZipFile:
            logger.debug("ZIP 아님 (%s) — API 응답 확인 필요", rcept_no)
        except Exception as e:
            logger.warning("문서 취득 실패 (%s): %s", rcept_no, e)
        return ""

    def parse_plan_document(self, item: dict) -> Optional[TradingPlan]:
        """
        거래계획보고서 원문 파싱.

        DART 공시 XML은 모든 값을 ACODE / AUNIT 속성으로 코드화한다.
        핵심 표는 '다.(2) 거래수량 및 거래금액' (TABLE-GROUP ACLASS="TRAN_PLN"):
            MDF_STR_DT  거래개시일 (AUNITVALUE가 이미 YYYYMMDD)
            MDF_END_DT  거래종료일
            MDF_MT      거래방법  ("장내매수(+)" / "장외매도(-)")
            STR_STK_CNT 수량
            ACI_AMT2    취득/처분 단가
        거래방법 판별: 표시 텍스트에 (+) 포함 → 매수, (-) 포함 → 매도.
        """
        rcept_no   = item.get("rcept_no", "")
        corp_code  = item.get("corp_code", "")
        corp_name  = item.get("corp_name", "")
        stock_code = item.get("stock_code", "")
        rcept_dt   = item.get("rcept_dt", "")

        xml = self._fetch_document_text(rcept_no)
        if not xml:
            return None

        # 거래계획 핵심 표(TRAN_PLN) 블록만 격리 — 수량·단가·거래방법은
        # 다른 표(6개월 내역·거래규모)에도 중복 등장하므로 이 블록 안에서만 추출
        plan_block = _extract_tablegroup(xml, "TRAN_PLN") or xml


        # ── ① 거래방법 → 거래 종류 ──────────────────────────────────
        method_text = _by_aunit_text(plan_block, "MDF_MT", skip_dash=True)
        trade_type = ""
        if "(+)" in method_text:
            trade_type = "매수"
        elif "(-)" in method_text:
            trade_type = "매도"

        # ── ①' 특정증권 종류 (STR_KND: 의결권있는보통주식 등) ───────
        security_type = _by_aunit_text(plan_block, "STR_KND", skip_dash=True)

        # ── ② 거래개시일 / 거래종료일 (AUNITVALUE = YYYYMMDD) ───────
        plan_start_dt = _by_aunit_value(xml, "MDF_STR_DT")
        plan_end_dt   = _by_aunit_value(xml, "MDF_END_DT")

        # ── ③ 거래목적 ──────────────────────────────────────────────
        trade_purpose = _by_acode(xml, "TRAN_PPS")

        # ── ④ 거래 수량 / ⑤ 단가 (TRAN_PLN 블록 내) ─────────────────
        planned_qty    = _to_int(_by_acode(plan_block, "STR_STK_CNT", skip_dash=True))
        expected_price = _to_float(_by_acode(plan_block, "ACI_AMT2", skip_dash=True))

        # ── ⑥ 종목코드(CRP_CD) / 보고자(IFR_NM) / 관계 ──────────────
        if not stock_code:
            code_m = re.search(r"\d{6}", _by_acode(xml, "CRP_CD"))
            stock_code = code_m.group(0) if code_m else ""

        filer_name = _by_acode(xml, "IFR_NM") or item.get("flr_nm", "")

        stf = _by_aunit_text(xml, "STF_RYN")
        if stf and stf != "-":
            relation = "임원"
        elif _by_aunit_text(xml, "MAIN_SH") not in ("", "-"):
            relation = "주요주주"
        else:
            relation = ""

        return TradingPlan(
            rcept_no=rcept_no,
            corp_code=corp_code,
            corp_name=corp_name,
            stock_code=stock_code,
            rcept_dt=rcept_dt,
            trade_type=trade_type,
            trade_method=method_text,
            security_type=security_type,
            trade_purpose=trade_purpose,
            expected_price=expected_price,
            plan_start_dt=plan_start_dt,
            plan_end_dt=plan_end_dt,
            planned_qty=planned_qty,
            filer_name=filer_name,
            relation=relation,
            raw_text=trade_purpose[:200],
        )

    # ------------------------------------------------------------------ #
    #  구조화 API: 소유상황 (elestock)
    # ------------------------------------------------------------------ #
    def fetch_elestock(self, corp_code: str) -> list[dict]:
        """임원·주요주주 소유상황 보고서 구조화 데이터"""
        params = {"crtfc_key": self.api_key, "corp_code": corp_code}
        try:
            resp = self.session.get(f"{DART_BASE}/elestock.json", params=params, timeout=15)
            resp.raise_for_status()
            data = resp.json()
            if data.get("status") == "000":
                return data.get("list", [])
        except Exception as e:
            logger.warning("elestock 조회 실패 (%s): %s", corp_code, e)
        return []


# ===========================================================================
# 주가 데이터 (FinanceDataReader)
# ===========================================================================

class PriceDataProvider:
    """FinanceDataReader 기반 주가 데이터 제공자 (인증 불필요)"""

    _cache: dict[str, pd.DataFrame] = {}

    @classmethod
    def get_ohlcv(
        cls,
        stock_code: str,
        start_date: str,
        end_date: str,
    ) -> pd.DataFrame:
        """
        일봉 OHLCV 반환 (FinanceDataReader).
        index: DatetimeIndex, columns: open, high, low, close, volume
        """
        if not FDR_AVAILABLE:
            return pd.DataFrame()

        cache_key = f"{stock_code}_{start_date}_{end_date}"
        if cache_key in cls._cache:
            return cls._cache[cache_key]

        try:
            # fdr는 YYYYMMDD 또는 YYYY-MM-DD 모두 허용
            df = fdr.DataReader(stock_code, start_date, end_date)
            if df.empty:
                return df
            df.index = pd.to_datetime(df.index)
            # fdr 컬럼명: Open High Low Close Volume (대소문자 혼용 가능)
            df.columns = [c.lower() for c in df.columns]
            df = df[["open", "high", "low", "close", "volume"]]
            cls._cache[cache_key] = df
            return df
        except Exception as e:
            logger.warning("FDR 조회 실패 (%s %s~%s): %s", stock_code, start_date, end_date, e)
            return pd.DataFrame()

    @classmethod
    def get_close(cls, stock_code: str, date_str: str) -> Optional[float]:
        """특정 날짜 또는 직전 영업일 종가"""
        end = _parse_date(date_str)
        start = end - timedelta(days=15)
        df = cls.get_ohlcv(stock_code, _fmt_date(start), _fmt_date(end))
        if df.empty:
            return None
        target = pd.Timestamp(date_str)
        sub = df[df.index <= target]
        return float(sub["close"].iloc[-1]) if not sub.empty else None

    @classmethod
    def get_next_open(
        cls, stock_code: str, date_str: str
    ) -> tuple[Optional[str], Optional[float]]:
        """date_str 다음 영업일의 날짜와 시가"""
        start = _parse_date(date_str) + timedelta(days=1)
        end = start + timedelta(days=15)
        df = cls.get_ohlcv(stock_code, _fmt_date(start), _fmt_date(end))
        if df.empty:
            return None, None
        row = df.iloc[0]
        return row.name.strftime("%Y%m%d"), float(row["open"])

    @classmethod
    def get_close_on_or_after(cls, stock_code: str, date_str: str) -> tuple[Optional[str], Optional[float]]:
        """date_str 당일 또는 직후 영업일 종가"""
        start = _parse_date(date_str)
        end = start + timedelta(days=15)
        df = cls.get_ohlcv(stock_code, _fmt_date(start), _fmt_date(end))
        if df.empty:
            return None, None
        target = pd.Timestamp(date_str)
        sub = df[df.index >= target]
        if sub.empty:
            return None, None
        row = sub.iloc[0]
        return row.name.strftime("%Y%m%d"), float(row["close"])


# ===========================================================================
# 신호 생성 & 청산 판별
# ===========================================================================

def filter_buy_plans(plans: list[TradingPlan]) -> list[TradingPlan]:
    """
    유효한 매수 계획 공시만 선별.
    조건:
      - trade_type == "매수"
      - stock_code 6자리 정수 형태
      - plan_start_dt, plan_end_dt 존재
    """
    result = []
    for p in plans:
        if p.trade_type != "매수":
            continue
        if not re.fullmatch(r"\d{6}", p.stock_code or ""):
            continue
        if not p.plan_start_dt or not p.plan_end_dt:
            continue
        result.append(p)
    logger.info("매수 계획 필터링: %d → %d건", len(plans), len(result))
    return result


def find_exit_signal(
    dart: DARTClient,
    plan: TradingPlan,
    entry_dt: str,
    buffer_days: int = 5,
) -> tuple[Optional[str], str]:
    """
    해당 종목의 소유상황보고서 접수일 중
    진입일(entry_dt) 이후 첫 번째 접수일을 청산 신호로 사용.

    Returns
    -------
    (청산일 YYYYMMDD or None, 청산 사유)
    """
    search_start = _fmt_date(_parse_date(plan.plan_start_dt) - timedelta(days=buffer_days))
    search_end = plan.plan_end_dt

    ownership = dart.fetch_ownership_filings(
        search_start, search_end, corp_code=plan.corp_code
    )
    if not ownership:
        return None, "소유상황보고없음"

    for filing in sorted(ownership, key=lambda x: x.get("rcept_dt", "")):
        rcept_dt = filing.get("rcept_dt", "")
        if rcept_dt >= entry_dt:
            return rcept_dt, "소유상황보고확인"

    return None, "소유상황보고없음"


# ===========================================================================
# 백테스트 엔진
# ===========================================================================

class Backtester:
    def __init__(
        self,
        dart: DARTClient,
        entry_method: str = "익일시가",   # "공시당일종가" | "익일시가"
        max_holding_days: int = 60,
    ):
        self.dart = dart
        self.price = PriceDataProvider
        self.entry_method = entry_method
        self.max_holding_days = max_holding_days

    def run(self, start_date: str, end_date: str) -> pd.DataFrame:
        """
        전략 백테스트 실행.

        Parameters
        ----------
        start_date / end_date : "YYYYMMDD"

        Returns
        -------
        pd.DataFrame  각 거래 기록
        """
        logger.info("=== 백테스트 시작: %s ~ %s (진입: %s) ===",
                    start_date, end_date, self.entry_method)

        # 1. 공시 목록 수집
        raw = self.dart.fetch_plan_filings(start_date, end_date)

        # 2. 원문 파싱
        plans: list[TradingPlan] = []
        for item in raw:
            plan = self.dart.parse_plan_document(item)
            if plan:
                plans.append(plan)
            time.sleep(0.15)
        logger.info("파싱 완료: %d건", len(plans))

        # 3. 매수 계획 필터
        buy_plans = filter_buy_plans(plans)

        # 4. 거래 시뮬레이션
        trades: list[TradeRecord] = []
        for plan in buy_plans:
            rec = self._simulate(plan)
            if rec:
                trades.append(rec)
            time.sleep(0.1)

        logger.info("시뮬레이션 완료: %d건 거래", len(trades))
        return pd.DataFrame([t.__dict__ for t in trades]) if trades else pd.DataFrame()

    # ------------------------------------------------------------------ #
    def _simulate(self, plan: TradingPlan) -> Optional[TradeRecord]:
        # ── 진입 ─────────────────────────────────────────────────────
        if self.entry_method == "공시당일종가":
            entry_price = self.price.get_close(plan.stock_code, plan.rcept_dt)
            entry_dt = plan.rcept_dt
            entry_type = "공시당일종가"
        else:
            entry_dt, entry_price = self.price.get_next_open(plan.stock_code, plan.rcept_dt)
            entry_type = "익일시가"

        if entry_price is None or entry_dt is None or entry_price == 0:
            logger.warning("[%s %s] 진입가 조회 실패 또는 0원", plan.corp_name, plan.stock_code)
            return None

        # ── 청산일 결정 ───────────────────────────────────────────────
        exit_dt, exit_reason = find_exit_signal(self.dart, plan, entry_dt)

        if exit_dt is None:
            # 강제 청산: 계획 종료일 vs max_holding_days 중 이른 날
            force = min(
                _parse_date(plan.plan_end_dt),
                _parse_date(entry_dt) + timedelta(days=self.max_holding_days),
            )
            exit_dt = _fmt_date(force)
            exit_reason = "계획종료일도달"

        # 청산일이 진입일보다 빠르면 익일로 보정
        if exit_dt <= entry_dt:
            exit_dt = _fmt_date(_parse_date(entry_dt) + timedelta(days=1))

        # ── 청산가 ───────────────────────────────────────────────────
        actual_exit_dt, exit_price = self.price.get_close_on_or_after(plan.stock_code, exit_dt)

        # ── P&L ─────────────────────────────────────────────────────
        pnl_pct: Optional[float] = None
        holding_days: Optional[int] = None
        if exit_price and actual_exit_dt:
            pnl_pct = _log_return_pct(entry_price, exit_price)   # 로그수익률(%)
            holding_days = (_parse_date(actual_exit_dt) - _parse_date(entry_dt)).days

        return TradeRecord(
            corp_name=plan.corp_name,
            stock_code=plan.stock_code,
            plan_rcept_dt=plan.rcept_dt,
            entry_dt=entry_dt,
            entry_price=entry_price,
            entry_type=entry_type,
            exit_dt=actual_exit_dt or exit_dt,
            exit_price=exit_price,
            exit_reason=exit_reason,
            pnl_pct=pnl_pct,
            holding_days=holding_days,
            plan_start_dt=plan.plan_start_dt,
            plan_end_dt=plan.plan_end_dt,
            filer_name=plan.filer_name,
            relation=plan.relation,
            trade_type=plan.trade_type,
            trade_method=plan.trade_method,
            security_type=plan.security_type,
            expected_price=plan.expected_price,
            planned_qty=plan.planned_qty,
            trade_purpose=plan.trade_purpose,
        )


# ===========================================================================
# 성과 분석
# ===========================================================================

def analyze_performance(trades_df: pd.DataFrame) -> dict:
    """
    개별 거래 수익성 분석 지표.

    포트폴리오 차원(복리 누적·Sharpe·MDD)이 아니라 '거래 한 건당' 수익성에
    집중한다. 거래들이 시간상 겹치므로 복리 누적은 비현실적이라 사용하지 않으며,
    등가중 단순 합산(비복리)만 참고용으로 제공한다.

    반환 키:
      total_trades, win_rate, avg_return_pct, median_return_pct,
      std_return_pct, avg_win_pct, avg_loss_pct, profit_factor,
      best_pct, worst_pct, avg_holding_days, sum_return_pct
    """
    if trades_df.empty:
        return {}

    df = trades_df.dropna(subset=["pnl_pct"]).copy()
    if df.empty:
        return {}

    pnl = df["pnl_pct"].values
    wins = pnl[pnl > 0]
    losses = pnl[pnl < 0]

    gross_profit = float(wins.sum())
    gross_loss = float(-losses.sum())  # 양수로
    profit_factor = (gross_profit / gross_loss) if gross_loss > 0 else float("inf")

    return {
        "total_trades": len(df),
        "win_rate": round(len(wins) / len(df) * 100, 1),
        # 핵심: 거래당 평균 수익률 (등가중)
        "avg_return_pct": round(float(np.mean(pnl)), 2),
        "median_return_pct": round(float(np.median(pnl)), 2),
        "std_return_pct": round(float(np.std(pnl)), 2),
        "avg_win_pct": round(float(wins.mean()), 2) if len(wins) else 0.0,
        "avg_loss_pct": round(float(losses.mean()), 2) if len(losses) else 0.0,
        "profit_factor": round(profit_factor, 2) if np.isfinite(profit_factor) else None,
        "best_pct": round(float(pnl.max()), 2),
        "worst_pct": round(float(pnl.min()), 2),
        "avg_holding_days": round(float(df["holding_days"].mean()), 1),
        # 참고용: 등가중 단순 합산 (비복리). 각 거래에 동일 자본 1단위 가정
        "sum_return_pct": round(float(np.sum(pnl)), 2),
    }


def print_report(trades_df: pd.DataFrame) -> None:
    """콘솔 성과 리포트 출력"""
    metrics = analyze_performance(trades_df)
    if not metrics:
        print("거래 데이터가 없습니다.")
        return

    pf = metrics.get("profit_factor")
    pf_str = f"{pf:>8.2f}" if pf is not None else f"{'∞ (무손실)':>8}"

    sep = "=" * 56
    print(sep)
    print("  임원·주요주주 거래계획 선행 매매 — 개별 거래 수익성 분석")
    print(sep)
    print(f"  총 거래 수           : {metrics['total_trades']:>8}건")
    print(f"  승률                 : {metrics['win_rate']:>8.1f}%")
    print(f"  ▶ 평균 수익률(거래당): {metrics['avg_return_pct']:>+8.2f}%   ◀ 핵심")
    print(f"  중위 수익률          : {metrics['median_return_pct']:>+8.2f}%")
    print(f"  수익률 표준편차      : {metrics['std_return_pct']:>8.2f}%")
    print(f"  이긴 거래 평균       : {metrics['avg_win_pct']:>+8.2f}%")
    print(f"  진 거래 평균         : {metrics['avg_loss_pct']:>+8.2f}%")
    print(f"  손익비(Profit Factor): {pf_str}")
    print(f"  최고 / 최저          : {metrics['best_pct']:>+7.2f}% / {metrics['worst_pct']:>+7.2f}%")
    print(f"  평균 보유일          : {metrics['avg_holding_days']:>8.1f}일")
    print(f"  단순합산(비복리,참고): {metrics['sum_return_pct']:>+8.2f}%")
    print(sep)

    if not trades_df.empty:
        print("\n  [청산 사유 분포]")
        for reason, cnt in trades_df["exit_reason"].value_counts().items():
            print(f"    {reason}: {cnt}건")

        valid = trades_df.dropna(subset=["pnl_pct"])
        if len(valid) >= 1:
            print("\n  [상위 10개 수익 거래]")
            top = valid.nlargest(10, "pnl_pct")[
                ["corp_name", "stock_code", "entry_dt", "exit_dt", "pnl_pct", "holding_days"]
            ]
            print(top.to_string(index=False))


# ===========================================================================
# 세그먼트 / 보유기간 비교 분석
# ===========================================================================
#
# 세 가지 축으로 수익률이 어떻게 달라지는지 비교한다.
#   ① 특정증권 종류 (보통주 / 전환사채권 / 우선주 / 신주인수권 …)
#   ② 거래 목적 (가치제고 / 경영권강화 / 수증 / 기타) — 겹치면 중복 집계
#   ③ 보유 기간 (소유상황보고 청산 대신 진입 후 N일 고정 보유)
# ---------------------------------------------------------------------------

# 거래목적 분류 키워드 (공백 제거 후 부분일치). 한 공시가 여러 키워드를
# 가지면 해당 카테고리 모두에 중복 집계된다(예: "책임경영 및 기업가치 향상"
# → 경영권강화 + 가치제고). 어디에도 안 걸리면 '기타'.
PURPOSE_KEYWORDS: dict[str, tuple[str, ...]] = {
    "수증":     ("수증", "증여"),
    "경영권강화": (
        "경영권", "지배력", "지배구조", "지배지분", "지분확보",
        "책임경영", "경영안정", "경영안전", "경영참여", "경영참가", "경영지배",
        "지분확대", "지분추가", "지분취득", "지분율", "경영효율", "안정적경영",
    ),
    "가치제고": (
        "기업가치", "주주가치", "주가", "가치제고", "가치향상",
        "수익구조", "수익성", "주가안정", "주가부양", "투자수익", "시너지",
    ),
}
PURPOSE_ORDER = ["가치제고", "경영권강화", "수증", "기타"]


def categorize_purpose(purpose: str) -> list[str]:
    """거래목적 텍스트 → 카테고리 리스트(중복 가능). 미매칭 시 ['기타']."""
    text = re.sub(r"\s", "", purpose or "")
    cats = [
        cat for cat, kws in PURPOSE_KEYWORDS.items()
        if any(kw in text for kw in kws)
    ]
    return cats or ["기타"]


def _segment_metrics(pnl: "np.ndarray", holding: Optional["np.ndarray"] = None) -> dict:
    """수익률 배열(%) → 세그먼트 비교용 지표 한 줄."""
    pnl = np.asarray([p for p in pnl if p is not None and np.isfinite(p)], dtype=float)
    if len(pnl) == 0:
        return {"n": 0, "승률%": None, "평균%": None, "중위%": None,
                "표준편차%": None, "손익비": None, "최고%": None,
                "최저%": None, "평균보유일": None}
    wins, losses = pnl[pnl > 0], pnl[pnl < 0]
    gross_profit, gross_loss = float(wins.sum()), float(-losses.sum())
    pf = (gross_profit / gross_loss) if gross_loss > 0 else float("inf")
    avg_hold = None
    if holding is not None:
        h = np.asarray([x for x in holding if x is not None and np.isfinite(x)], float)
        avg_hold = round(float(h.mean()), 1) if len(h) else None
    return {
        "n": len(pnl),
        "승률%": round(len(wins) / len(pnl) * 100, 1),
        "평균%": round(float(pnl.mean()), 2),
        "중위%": round(float(np.median(pnl)), 2),
        "표준편차%": round(float(pnl.std()), 2),
        "손익비": round(pf, 2) if np.isfinite(pf) else None,
        "최고%": round(float(pnl.max()), 2),
        "최저%": round(float(pnl.min()), 2),
        "평균보유일": avg_hold,
    }


def analyze_by_security_type(trades_df: pd.DataFrame) -> pd.DataFrame:
    """① 특정증권 종류(security_type)별 수익성 비교."""
    df = trades_df.dropna(subset=["pnl_pct"])
    rows = []
    for sec, g in df.groupby("security_type"):
        rows.append({"구분": sec or "(미상)",
                     **_segment_metrics(g["pnl_pct"].values, g["holding_days"].values)})
    rows.append({"구분": "── 전체 ──",
                 **_segment_metrics(df["pnl_pct"].values, df["holding_days"].values)})
    out = pd.DataFrame(rows)
    # 전체 행을 맨 아래로, 나머지는 건수 내림차순
    body = out[out["구분"] != "── 전체 ──"].sort_values("n", ascending=False)
    return pd.concat([body, out[out["구분"] == "── 전체 ──"]], ignore_index=True)


def analyze_by_purpose(trades_df: pd.DataFrame) -> pd.DataFrame:
    """② 거래목적 카테고리별 수익성 비교 (겹치는 공시는 중복 집계)."""
    df = trades_df.dropna(subset=["pnl_pct"]).copy()
    df["_cats"] = df["trade_purpose"].apply(categorize_purpose)
    rows = []
    for cat in PURPOSE_ORDER:
        mask = df["_cats"].apply(lambda cs: cat in cs)
        g = df[mask]
        rows.append({"구분": cat,
                     **_segment_metrics(g["pnl_pct"].values, g["holding_days"].values)})
    rows.append({"구분": "── 전체(중복제거) ──",
                 **_segment_metrics(df["pnl_pct"].values, df["holding_days"].values)})
    return pd.DataFrame(rows)


def analyze_by_holding_period(
    trades_df: pd.DataFrame,
    horizons: tuple[int, ...] = (5, 10, 15, 20, 30, 45, 60, 90, 120),
    price=PriceDataProvider,
) -> pd.DataFrame:
    """
    ③ 보유기간별 수익성 비교.

    기존 청산(소유상황보고 최초공시)을 쓰지 않고, 진입일(entry_dt)·진입가
    (entry_price)를 그대로 둔 채 '진입 후 N영업일 경과일(달력 N일)의 종가'로
    청산했다고 가정해 horizon별 수익률을 재계산한다.

    각 종목은 [진입일 ~ 진입일+max(horizons)] 구간을 한 번만 내려받아 재사용.
    표본 끝(최근 공시)은 미래 데이터가 없어 긴 horizon에서 n이 줄어든다.

    맨 아래 '소유상황(기존)' 행은 기존 backtest의 pnl_pct를 그대로 집계해
    고정 보유기간들과 직접 비교할 수 있게 한다.
    """
    df = trades_df.dropna(subset=["entry_dt", "entry_price"]).copy()
    max_h = max(horizons)
    per_horizon: dict[int, list[float]] = {h: [] for h in horizons}

    for _, t in df.iterrows():
        code = str(t["stock_code"]).zfill(6)
        entry_dt = str(t["entry_dt"])
        entry_price = float(t["entry_price"])
        if entry_price == 0:
            continue
        start = entry_dt
        end = _fmt_date(_parse_date(entry_dt) + timedelta(days=max_h + 15))
        ohlcv = price.get_ohlcv(code, start, end)
        if ohlcv.empty:
            continue
        for h in horizons:
            target = pd.Timestamp(_parse_date(entry_dt) + timedelta(days=h))
            sub = ohlcv[ohlcv.index >= target]
            if sub.empty:                       # 미래 데이터 없음 → 표본 제외
                continue
            close = float(sub["close"].iloc[0])
            r = _log_return_pct(entry_price, close)   # 로그수익률(%)
            if r is not None:
                per_horizon[h].append(r)

    rows = [{"보유기간": f"{h}일", **_segment_metrics(np.array(per_horizon[h]))}
            for h in horizons]
    # 기존(소유상황보고 청산) 기준선
    rows.append({"보유기간": "소유상황(기존)",
                 **_segment_metrics(df["pnl_pct"].values, df["holding_days"].values)})
    return pd.DataFrame(rows)


def _print_segment_table(title: str, table: pd.DataFrame) -> None:
    print("\n" + "=" * 72)
    print(f"  {title}")
    print("=" * 72)
    fmt = table.copy()
    for col in fmt.columns:
        if col in ("구분", "보유기간"):
            continue
        fmt[col] = fmt[col].apply(
            lambda v: "" if v is None or (isinstance(v, float) and np.isnan(v)) else v
        )
    print(fmt.to_string(index=False))


def run_comparison(
    source: "str | pd.DataFrame" = "backtest_results.csv",
    horizons: tuple[int, ...] = (5, 10, 15, 20, 30, 45, 60, 90, 120),
    out_prefix: Optional[str] = "comparison",
    save_csv: bool = True,
    save_plot: bool = True,
) -> dict[str, pd.DataFrame]:
    """
    세 축(특정증권 종류 / 거래목적 / 보유기간)별 수익성 비교를 한 번에 실행·출력하고
    각각을 CSV + 그래프로 저장한다. 모든 수익률은 로그수익률(%) 기준.

    Parameters
    ----------
    source     : CSV 경로 또는 이미 로드된 거래 DataFrame
    horizons   : 보유기간 비교에 쓸 달력일 리스트
    out_prefix : 저장 파일 접두어 → {prefix}_security.csv/.png 등
    save_csv   : 표를 CSV로 저장할지
    save_plot  : 그래프를 PNG로 저장할지

    Returns
    -------
    {"security": df, "purpose": df, "holding": df}
    """
    trades_df = pd.read_csv(source) if isinstance(source, str) else source.copy()

    sec_tbl  = analyze_by_security_type(trades_df)
    pur_tbl  = analyze_by_purpose(trades_df)
    hold_tbl = analyze_by_holding_period(trades_df, horizons=horizons)

    print("\n※ 모든 수익률은 로그수익률(%) = 100·ln(청산가/진입가) 기준")
    _print_segment_table("① 특정증권 종류별 수익성", sec_tbl)
    _print_segment_table("② 거래목적 카테고리별 수익성 (겹치면 중복 집계)", pur_tbl)
    _print_segment_table("③ 보유기간별 수익성 (진입 후 N일 고정 보유)", hold_tbl)

    tables = {"security": sec_tbl, "purpose": pur_tbl, "holding": hold_tbl}

    if save_csv and out_prefix:
        for key, tbl in tables.items():
            path = f"{out_prefix}_{key}.csv"
            tbl.to_csv(path, index=False, encoding="utf-8-sig")
        print(f"\n[CSV 저장] {out_prefix}_security.csv / _purpose.csv / _holding.csv")

    if save_plot and out_prefix:
        try:
            _plot_segment_bar(sec_tbl, "구분",
                              "① 특정증권 종류별 거래당 로그수익률",
                              f"{out_prefix}_security.png", drop_label="── 전체 ──")
            _plot_segment_bar(pur_tbl, "구분",
                              "② 거래목적별 거래당 로그수익률 (중복 집계)",
                              f"{out_prefix}_purpose.png", drop_label="── 전체(중복제거) ──")
            _plot_holding_curve(hold_tbl, horizons, f"{out_prefix}_holding.png")
            print(f"[그래프 저장] {out_prefix}_security.png / _purpose.png / _holding.png")
        except Exception as e:
            logger.warning("그래프 저장 실패: %s", e)

    return tables


def _plot_segment_bar(
    table: pd.DataFrame,
    label_col: str,
    title: str,
    save_path: str,
    drop_label: Optional[str] = None,
) -> None:
    """세그먼트별 평균/중위 로그수익률 막대그래프 (막대 위 n·승률 주석)."""
    import matplotlib.pyplot as plt
    _setup_korean_font()
    plt.rcParams["axes.unicode_minus"] = False

    t = table[table[label_col] != drop_label].copy() if drop_label else table.copy()
    labels = t[label_col].tolist()
    x = np.arange(len(labels))
    width = 0.38

    fig, ax = plt.subplots(figsize=(max(7, len(labels) * 1.5), 5))
    avg = [v if v is not None else np.nan for v in t["평균%"]]
    med = [v if v is not None else np.nan for v in t["중위%"]]
    ax.bar(x - width / 2, avg, width, label="평균", color="#4C72B0")
    ax.bar(x + width / 2, med, width, label="중위", color="#DD8452")

    for xi, (n, wr, a) in enumerate(zip(t["n"], t["승률%"], avg)):
        if not (isinstance(a, float) and np.isnan(a)):
            ax.annotate(f"n={n}\n승률{wr:.0f}%",
                        (xi, a), textcoords="offset points", xytext=(0, 4),
                        ha="center", va="bottom", fontsize=8)

    ax.axhline(0, color="gray", lw=0.8)
    ax.set_xticks(x)
    ax.set_xticklabels(labels, rotation=12, ha="right")
    ax.set_ylabel("로그수익률 (%)")
    ax.set_title(title)
    ax.legend()
    ax.grid(axis="y", alpha=0.3)
    fig.tight_layout()
    fig.savefig(save_path, dpi=120)
    plt.close(fig)


def _plot_holding_curve(hold_tbl: pd.DataFrame, horizons: tuple[int, ...], save_path: str) -> None:
    """보유기간 vs 평균/중위 수익률 곡선."""
    import matplotlib.pyplot as plt
    _setup_korean_font()
    plt.rcParams["axes.unicode_minus"] = False

    fixed = hold_tbl[hold_tbl["보유기간"] != "소유상황(기존)"]
    base = hold_tbl[hold_tbl["보유기간"] == "소유상황(기존)"]

    fig, ax = plt.subplots(figsize=(9, 5))
    ax.plot(list(horizons), fixed["평균%"], "o-", label="평균 로그수익률")
    ax.plot(list(horizons), fixed["중위%"], "s--", label="중위 로그수익률")
    if not base.empty and base["평균%"].iloc[0] is not None:
        ax.axhline(base["평균%"].iloc[0], color="crimson", ls=":",
                   label=f"소유상황 청산 평균 ({base['평균%'].iloc[0]:+.2f}%)")
    ax.axhline(0, color="gray", lw=0.8)
    ax.set_xlabel("보유기간 (진입 후 달력일)")
    ax.set_ylabel("로그수익률 (%)")
    ax.set_title("보유기간별 거래당 평균/중위 로그수익률")
    ax.legend()
    ax.grid(alpha=0.3)
    fig.tight_layout()
    fig.savefig(save_path, dpi=120)
    plt.close(fig)


# ===========================================================================
# 시각화
# ===========================================================================

def _setup_korean_font() -> None:
    """matplotlib 한글 폰트 설정 (Windows: 맑은 고딕)"""
    import matplotlib.pyplot as plt
    from matplotlib import font_manager

    for cand in ("Malgun Gothic", "AppleGothic", "NanumGothic"):
        if any(cand in f.name for f in font_manager.fontManager.ttflist):
            plt.rcParams["font.family"] = cand
            break
    plt.rcParams["axes.unicode_minus"] = False  # 마이너스 부호 깨짐 방지


def simulate_capital_curve(
    trades_df: pd.DataFrame,
    fraction: float = 0.25,
    initial_capital: float = 1.0,
    verbose: bool = True,
) -> dict:
    """
    매 거래 시그널마다 '현재 시가평가 자본금'의 fraction(기본 25%)을 투입하는
    복리 포트폴리오 시뮬레이션.

    규칙
    ----
    - 진입 시점 자본금(equity) = 현금 + 보유 포지션의 시가평가액(진입일 종가 기준)
    - 1회 투입액 = min(fraction × equity, 보유현금)
        · 현금이 25%보다 적으면 남은 현금을 전부 투입
        · 현금이 0이면 진입 불가 → 경고 출력 후 스킵(skipped 기록)
    - 청산 시 현금 회수 = 보유주식수 × 청산가
    - 거래가 시간상 겹쳐도 동일 종목·동일 자본을 공유하는 단일 계좌로 가정

    청산가가 있는(이미 종료된) 거래만 대상으로 한다.

    Returns
    -------
    dict {
      "curve": DataFrame[date, equity, ret_pct, event],
      "final_return_pct": float,   # 최종 복리 수익률(%)
      "n_entered": int, "n_skipped": int,
      "skipped": list[(date, corp_name, stock_code)],
      "max_drawdown_pct": float,
    }
    """
    df = trades_df.dropna(subset=["pnl_pct", "entry_price", "exit_price", "exit_dt"]).copy()
    if df.empty:
        return {}

    df["stock_code"] = df["stock_code"].astype(str).str.zfill(6)
    df = df.sort_values("entry_dt").reset_index(drop=True)
    trades = df.to_dict("records")

    # 시가평가용 가격 패널 사전 로드 (종목별 1회) → MTM 조회를 로컬 pandas로 처리
    g_start = _fmt_date(min(_parse_date(str(t["entry_dt"])) for t in trades) - timedelta(days=5))
    g_end = _fmt_date(max(_parse_date(str(t["exit_dt"])) for t in trades) + timedelta(days=5))
    price_panel: dict[str, pd.DataFrame] = {}
    for code in df["stock_code"].unique():
        price_panel[code] = PriceDataProvider.get_ohlcv(code, g_start, g_end)

    def mtm_price(code: str, date_str: str, fallback: float) -> float:
        d = price_panel.get(code)
        if d is None or d.empty:
            return fallback
        sub = d[d.index <= pd.Timestamp(date_str)]
        return float(sub["close"].iloc[-1]) if not sub.empty else fallback

    # 이벤트 생성: 같은 날이면 청산(-1)을 진입(0)보다 먼저 처리해 현금을 먼저 확보
    events = []
    for i, t in enumerate(trades):
        events.append((str(t["entry_dt"]), 0, "entry", i))
        events.append((str(t["exit_dt"]), -1, "exit", i))
    events.sort(key=lambda x: (x[0], x[1]))

    cash = float(initial_capital)
    positions: dict[int, dict] = {}   # trade_idx -> 포지션
    curve: list[tuple] = []
    skipped: list[tuple] = []
    n_entered = 0

    def total_equity(date_str: str) -> float:
        eq = cash
        for p in positions.values():
            eq += p["shares"] * mtm_price(p["code"], date_str, p["entry_price"])
        return eq

    for date_str, _, kind, i in events:
        t = trades[i]
        if kind == "exit":
            p = positions.pop(i, None)
            if p:
                cash += p["shares"] * float(t["exit_price"])
        else:  # entry
            equity = total_equity(date_str)
            alloc = min(fraction * equity, cash)
            if cash <= 1e-9 or alloc <= 1e-9:
                skipped.append((date_str, t["corp_name"], t["stock_code"]))
                if verbose:
                    print(f"  ⚠️  현금 부족으로 진입 불가: {date_str} {t['corp_name']}({t['stock_code']}) "
                          f"— 보유현금 {cash/initial_capital*100:.1f}% / 시그널 스킵", flush=True)
            else:
                shares = alloc / float(t["entry_price"])
                cash -= alloc
                positions[i] = {
                    "code": str(t["stock_code"]).zfill(6),
                    "shares": shares,
                    "entry_price": float(t["entry_price"]),
                }
                n_entered += 1
        curve.append((date_str, total_equity(date_str), kind))

    cdf = pd.DataFrame(curve, columns=["date", "equity", "event"])
    cdf["date"] = pd.to_datetime(cdf["date"], format="%Y%m%d")
    cdf = cdf.sort_values("date").reset_index(drop=True)
    cdf["ret_pct"] = (cdf["equity"] / initial_capital - 1.0) * 100.0
    # 최대 낙폭 (포트폴리오 단일계좌이므로 의미 있음)
    running_max = cdf["equity"].cummax()
    drawdown = (cdf["equity"] / running_max - 1.0) * 100.0
    max_dd = float(drawdown.min()) if len(drawdown) else 0.0

    final_ret = float(cdf["ret_pct"].iloc[-1]) if not cdf.empty else 0.0

    if verbose:
        print(f"\n  [자본금 {fraction*100:.0f}% 복리] 최종 수익률 {final_ret:+.2f}%  "
              f"진입 {n_entered}건 / 스킵 {len(skipped)}건  MDD {max_dd:.2f}%", flush=True)

    return {
        "curve": cdf,
        "final_return_pct": round(final_ret, 2),
        "n_entered": n_entered,
        "n_skipped": len(skipped),
        "skipped": skipped,
        "max_drawdown_pct": round(max_dd, 2),
        "fraction": fraction,
    }


# ===========================================================================
# 포트폴리오 백테스트 (자본금·동시보유·고정보유 제약 반영)
# ===========================================================================

def backtest_portfolio(
    source: "str | pd.DataFrame" = "backtest_results.csv",
    start: str = "20250101",
    end: str = "20251231",
    initial_capital: float = 1000.0,
    max_positions: Optional[int] = 5,
    weight: float = 0.20,
    sizing: str = "equity",
    holding_days: int = 60,
    risk_free_rate: float = 0.035,
    security_keyword: Optional[str] = "보통주",
    purpose_category: Optional[str] = "가치제고",
    cost_pct: float = 0.0,
    plot_path: Optional[str] = "portfolio.png",
    verbose: bool = True,
) -> dict:
    """
    단일 계좌 포트폴리오 백테스트.

    전략 규칙
    ---------
    · 유니버스 : trade_type=매수 + security_type∋security_keyword
                 + purpose_category∈categorize_purpose(목적), 진입일이 [start,end]
    · 진입     : 공시 익일시가(기존 entry_dt/entry_price 재사용)
    · 사이징   : 동시 최대 max_positions 종목(None이면 무제한 → 슬롯 스킵 없음)
                 신규 진입액 = min(weight×base, 현금)
                   sizing="equity": base=현재평가자본 (겹침이 1/weight를 넘으면 현금 고갈→스킵)
                   sizing="cash"  : base=현재 보유현금 (항상 (1-weight)만큼 현금이 남아
                                    현금 고갈이 없음 → max_positions=None과 함께 쓰면
                                    '어떤 신호도 스킵하지 않음'을 보장)
                 슬롯이 차 있거나 현금이 없으면 해당 신호 스킵
    · 청산     : 진입 후 holding_days(달력일) 경과일의 종가 (고정 보유)
    · 비용     : 왕복 cost_pct% (매수·매도에 절반씩), 0이면 무비용
    · 유휴현금 : 무수익(0%)

    계좌 평가액(NAV)은 실제 주가 기반 산술 복리로 굴린다(실현 가능). 거래당
    수익률(closed)만 로그수익률로 보고한다.

    Returns
    -------
    dict { curve, trades, metrics(dict), params(dict) }
    """
    from collections import defaultdict

    df = pd.read_csv(source) if isinstance(source, str) else source.copy()
    df["stock_code"] = df["stock_code"].astype(str).str.zfill(6)
    df["entry_dt"] = df["entry_dt"].astype(str)

    # ── 유니버스 필터 ──────────────────────────────────────────────
    if "trade_type" in df.columns:
        df = df[df["trade_type"] == "매수"]
    if security_keyword:
        df = df[df["security_type"].fillna("").str.contains(security_keyword)]
    if purpose_category:
        df = df[df["trade_purpose"].apply(
            lambda p: purpose_category in categorize_purpose(p))]
    df = df[(df["entry_dt"] >= start) & (df["entry_dt"] <= end)]
    df = df.dropna(subset=["entry_dt", "entry_price"])
    df = df[df["entry_price"] > 0].sort_values("entry_dt").reset_index(drop=True)
    if df.empty:
        logger.warning("유니버스 필터 후 거래 없음")
        return {}

    # ── 고정 보유(holding_days) 청산 재계산 ────────────────────────
    trades = []
    for _, t in df.iterrows():
        code, e_dt, e_px = t["stock_code"], t["entry_dt"], float(t["entry_price"])
        tgt = _fmt_date(_parse_date(e_dt) + timedelta(days=holding_days))
        x_dt, x_px = PriceDataProvider.get_close_on_or_after(code, tgt)
        if not x_dt or not x_px:        # 청산일 주가 없음(미래) → 제외
            continue
        trades.append({"corp_name": t["corp_name"], "code": code,
                       "entry_dt": e_dt, "entry_price": e_px,
                       "exit_dt": x_dt, "exit_price": float(x_px)})
    if not trades:
        logger.warning("청산가 확보 가능한 거래 없음")
        return {}

    # ── 시가평가용 가격 패널 ───────────────────────────────────────
    codes = sorted({r["code"] for r in trades})
    g_lo = _fmt_date(_parse_date(min(r["entry_dt"] for r in trades)) - timedelta(days=5))
    g_hi = _fmt_date(_parse_date(max(r["exit_dt"]  for r in trades)) + timedelta(days=5))
    panel = {c: PriceDataProvider.get_ohlcv(c, g_lo, g_hi) for c in codes}
    timeline = sorted(set().union(*[set(p.index) for p in panel.values() if not p.empty]))
    lo, hi = pd.Timestamp(min(r["entry_dt"] for r in trades)), pd.Timestamp(max(r["exit_dt"] for r in trades))
    timeline = [d for d in timeline if lo <= d <= hi]

    entries, exits = defaultdict(list), defaultdict(list)
    for i, r in enumerate(trades):
        entries[pd.Timestamp(r["entry_dt"])].append(i)
        exits[pd.Timestamp(r["exit_dt"])].append(i)

    def mtm(code: str, d: pd.Timestamp, fallback: float) -> float:
        p = panel.get(code)
        if p is None or p.empty:
            return fallback
        sub = p[p.index <= d]
        return float(sub["close"].iloc[-1]) if not sub.empty else fallback

    cb = cost_pct / 100.0 / 2.0          # 한 다리(leg)당 비용률
    cash = float(initial_capital)
    positions: dict[int, dict] = {}
    closed_pnl: list[float] = []         # 거래당 로그수익률(%)
    n_enter = n_skip_full = n_skip_cash = 0
    curve: list[tuple] = []

    for d in timeline:
        # 청산 먼저 (현금·슬롯 확보)
        for i in exits.get(d, []):
            pos = positions.pop(i, None)
            if pos:
                px = trades[i]["exit_price"]
                cash += pos["shares"] * px * (1 - cb)
                closed_pnl.append(_log_return_pct(pos["entry_price"], px))
        # 진입
        for i in entries.get(d, []):
            r = trades[i]
            equity = cash + sum(p["shares"] * mtm(p["code"], d, p["entry_price"])
                                for p in positions.values())
            if max_positions is not None and len(positions) >= max_positions:
                n_skip_full += 1
                continue
            base = cash if sizing == "cash" else equity
            alloc = min(weight * base, cash)
            if alloc <= 1e-9:
                n_skip_cash += 1
                continue
            shares = (alloc - alloc * cb) / r["entry_price"]   # 매수비용만큼 주식수 차감
            cash -= alloc
            positions[i] = {"code": r["code"], "shares": shares, "entry_price": r["entry_price"]}
            n_enter += 1
        invested = sum(p["shares"] * mtm(p["code"], d, p["entry_price"])
                       for p in positions.values())
        curve.append((d, cash + invested, cash, invested, len(positions)))

    cdf = pd.DataFrame(curve, columns=["date", "equity", "cash", "invested", "n_pos"])
    cdf["ret_pct"] = (cdf["equity"] / initial_capital - 1.0) * 100.0
    running_max = cdf["equity"].cummax()
    cdf["drawdown_pct"] = (cdf["equity"] / running_max - 1.0) * 100.0

    final_eq = float(cdf["equity"].iloc[-1])
    daily_ret = cdf["equity"].pct_change().dropna()
    days = (cdf["date"].iloc[-1] - cdf["date"].iloc[0]).days
    years = days / 365.25 if days else 0
    wins = [p for p in closed_pnl if p is not None and p > 0]

    # 위험조정지표는 일별 '초과수익률(daily − rf_daily)' 기준. Sharpe/Sortino는
    # 산술 일별수익률에 √252 연율화(로그 혼용 시 연율화가 어긋남). Calmar는 표준식(CAGR/|MDD|).
    rf_daily = (1 + risk_free_rate) ** (1 / 252) - 1
    excess = daily_ret - rf_daily
    std = float(daily_ret.std())
    cagr = ((final_eq / initial_capital) ** (1 / years) - 1) if years > 0 else None
    mdd = float(cdf["drawdown_pct"].min())
    sharpe = float(excess.mean() / std * np.sqrt(252)) if std > 0 else None
    dn = excess[excess < 0]
    sortino = (float(excess.mean() / dn.std() * np.sqrt(252))
               if len(dn) and dn.std() > 0 else None)
    calmar = (cagr * 100 / abs(mdd)) if (cagr is not None and mdd) else None

    metrics = {
        "초기자본": initial_capital,
        "최종자본": round(final_eq, 2),
        "기간(년)": round(years, 2),
        "총수익률%": round((final_eq / initial_capital - 1) * 100, 2),
        "로그수익률%": round(float(np.log(final_eq / initial_capital) * 100), 2),
        "연율화로그%": round(float(np.log(final_eq / initial_capital) / years * 100), 2) if years > 0 else None,
        "CAGR%": round(cagr * 100, 2) if cagr is not None else None,
        "MDD%": round(mdd, 2),
        f"Sharpe(rf={risk_free_rate*100:.1f}%)": round(sharpe, 2) if sharpe is not None else None,
        f"Sortino(rf={risk_free_rate*100:.1f}%)": round(sortino, 2) if sortino is not None else None,
        "Calmar(CAGR/MDD)": round(calmar, 2) if calmar is not None else None,
        "진입건수": n_enter,
        "청산건수": len(closed_pnl),
        "스킵(슬롯풀)": n_skip_full,
        "스킵(현금부족)": n_skip_cash,
        "거래승률%": round(len(wins) / len(closed_pnl) * 100, 1) if closed_pnl else None,
        "평균노출도%": round(float((cdf["invested"] / cdf["equity"]).mean() * 100), 1),
        "동시보유최대": int(cdf["n_pos"].max()),
        "후보신호수": len(trades),
    }

    if verbose:
        cap = "무제한" if max_positions is None else f"{max_positions}종목"
        size_desc = "현금%" if sizing == "cash" else "평가자본%"
        print("=" * 56)
        print("  포트폴리오 백테스트  (단일 계좌, 실현 가능)")
        print(f"  기간 {start}~{end} · 자본 {initial_capital:.0f} · "
              f"동시{cap}×{weight*100:.0f}%({size_desc}) · {holding_days}일보유 · "
              f"비용 {cost_pct:.2f}%")
        print("=" * 56)
        for k, v in metrics.items():
            print(f"  {k:<12}: {v}")
        print("=" * 56)

    if plot_path:
        try:
            _plot_portfolio(cdf, metrics, initial_capital, plot_path)
            if verbose:
                print(f"[그래프 저장] {plot_path}")
        except Exception as e:
            logger.warning("포트폴리오 그래프 저장 실패: %s", e)

    return {"curve": cdf, "trades": pd.DataFrame(trades),
            "metrics": metrics, "closed_pnl": closed_pnl}


def _plot_portfolio(cdf: pd.DataFrame, metrics: dict, initial_capital: float, save_path: str) -> None:
    """자본곡선 + 낙폭 + 동시보유 종목수 3패널."""
    import matplotlib.pyplot as plt
    _setup_korean_font()
    plt.rcParams["axes.unicode_minus"] = False

    fig, (ax1, ax2, ax3) = plt.subplots(
        3, 1, figsize=(11, 8), sharex=True,
        gridspec_kw={"height_ratios": [3, 1.2, 1]})

    ax1.plot(cdf["date"], cdf["equity"], color="#2C6E9B", lw=1.6, label="평가자본(NAV)")
    ax1.fill_between(cdf["date"], cdf["cash"], color="#BBBBBB", alpha=0.4, label="현금")
    ax1.axhline(initial_capital, color="gray", ls="--", lw=0.8)
    ax1.set_ylabel("자본")
    sharpe_v = next((v for k, v in metrics.items() if k.startswith("Sharpe")), None)
    ax1.set_title(f"포트폴리오 자본곡선  (최종 {metrics['총수익률%']:+.1f}% · "
                  f"MDD {metrics['MDD%']:.1f}% · Sharpe {sharpe_v})")
    ax1.legend(loc="upper left")
    ax1.grid(alpha=0.3)

    ax2.fill_between(cdf["date"], cdf["drawdown_pct"], color="crimson", alpha=0.4)
    ax2.set_ylabel("낙폭 %")
    ax2.grid(alpha=0.3)

    ax3.step(cdf["date"], cdf["n_pos"], where="post", color="#4C8C4A")
    ax3.set_ylabel("동시보유")
    ax3.set_xlabel("날짜")
    ax3.grid(alpha=0.3)

    fig.tight_layout()
    fig.savefig(save_path, dpi=120)
    plt.close(fig)


def plot_results(
    trades_df: pd.DataFrame,
    save_path: Optional[str] = None,
    show: bool = True,
    fraction: float = 0.25,
):
    """
    개별 거래 수익성 시각화 (4개 패널).

      ① 거래별 수익률 막대 (진입일순, 수익/손실 색 구분)
      ② 수익률 분포 히스토그램 (평균·중위선)
      ③ 보유일 vs 수익률 산점도
      ④ 자본금 fraction(기본 25%) 복리 곡선 — 단일 계좌·시가평가 기준
         (simulate_capital_curve 참조)

    Parameters
    ----------
    trades_df : Backtester.run() 결과
    save_path : 지정 시 PNG로 저장
    show      : True면 화면 출력
    """
    import matplotlib.pyplot as plt

    df = trades_df.dropna(subset=["pnl_pct"]).copy()
    if df.empty:
        print("시각화할 거래 데이터가 없습니다.")
        return None

    _setup_korean_font()

    # 진입일 기준 정렬
    df = df.sort_values("entry_dt").reset_index(drop=True)
    pnl = df["pnl_pct"].values

    metrics = analyze_performance(trades_df)
    # 자본금 fraction 복리 시뮬레이션 (패널 ④용)
    cap = simulate_capital_curve(trades_df, fraction=fraction, verbose=True)
    x = np.arange(1, len(df) + 1)

    fig, axes = plt.subplots(2, 2, figsize=(15, 10))
    fig.suptitle(
        "임원·주요주주 거래계획 선행 매매 — 개별 거래 수익성 분석",
        fontsize=15, fontweight="bold",
    )

    # ① 거래별 수익률 막대
    ax1 = axes[0, 0]
    colors = ["#2ca02c" if v > 0 else "#d62728" for v in pnl]
    ax1.bar(x, pnl, color=colors, alpha=0.8)
    ax1.axhline(0, color="gray", linewidth=0.8)
    ax1.axhline(metrics["avg_return_pct"], color="#1f77b4", linestyle="--",
                linewidth=1.5, label=f"평균 {metrics['avg_return_pct']:+.1f}%")
    ax1.set_title(f"거래별 수익률  (승률 {metrics['win_rate']:.0f}%)", fontsize=11)
    ax1.set_xlabel("거래 순번 (진입일순)"); ax1.set_ylabel("수익률 (%)")
    ax1.grid(alpha=0.3, axis="y"); ax1.legend(loc="upper right")

    # ② 수익률 분포
    ax2 = axes[0, 1]
    ax2.hist(pnl, bins=min(20, max(5, len(df) // 2)),
             color="#1f77b4", alpha=0.7, edgecolor="white")
    ax2.axvline(pnl.mean(), color="#d62728", linestyle="--", linewidth=1.5,
                label=f"평균 {pnl.mean():+.1f}%")
    ax2.axvline(np.median(pnl), color="#2ca02c", linestyle="--", linewidth=1.5,
                label=f"중위 {np.median(pnl):+.1f}%")
    ax2.set_title("수익률 분포", fontsize=11)
    ax2.set_xlabel("수익률 (%)"); ax2.set_ylabel("빈도")
    ax2.grid(alpha=0.3, axis="y"); ax2.legend()

    # ③ 보유일 vs 수익률
    ax3 = axes[1, 0]
    sc = ax3.scatter(df["holding_days"], pnl, c=pnl, cmap="RdYlGn",
                     s=70, edgecolor="black", linewidth=0.5,
                     vmin=-abs(pnl).max(), vmax=abs(pnl).max())
    ax3.axhline(0, color="gray", linewidth=0.8, linestyle="--")
    ax3.set_title("보유일 vs 수익률", fontsize=11)
    ax3.set_xlabel("보유일 (일)"); ax3.set_ylabel("수익률 (%)")
    ax3.grid(alpha=0.3)
    fig.colorbar(sc, ax=ax3, label="수익률 (%)")

    # ④ 자본금 fraction 복리 곡선 (단일 계좌, 시가평가 기준)
    ax4 = axes[1, 1]
    if cap and not cap["curve"].empty:
        cc = cap["curve"]
        ret = cc["ret_pct"].values
        ax4.plot(cc["date"], ret, color="#1f77b4", linewidth=2)
        ax4.axhline(0, color="gray", linewidth=0.8, linestyle="--")
        ax4.fill_between(cc["date"], ret, 0, where=(ret >= 0), color="#1f77b4", alpha=0.12)
        ax4.fill_between(cc["date"], ret, 0, where=(ret < 0), color="#d62728", alpha=0.12)
        skip_txt = f" / 스킵 {cap['n_skipped']}건" if cap["n_skipped"] else ""
        ax4.set_title(
            f"자본금 {fraction*100:.0f}% 복리 (최종 {cap['final_return_pct']:+.1f}%, "
            f"MDD {cap['max_drawdown_pct']:.1f}%{skip_txt})",
            fontsize=11,
        )
        ax4.set_xlabel("날짜"); ax4.set_ylabel("누적 수익률 (%)")
        ax4.tick_params(axis="x", rotation=30)
    else:
        ax4.text(0.5, 0.5, "복리 시뮬레이션 데이터 없음", ha="center", va="center")
    ax4.grid(alpha=0.3)

    plt.tight_layout(rect=(0, 0, 1, 0.97))

    if save_path:
        fig.savefig(save_path, dpi=120, bbox_inches="tight")
        logger.info("그래프 저장 완료: %s", save_path)

    if show:
        plt.show()

    return fig


# ===========================================================================
# 유틸리티
# ===========================================================================

# ── DART 공시 XML 파싱 헬퍼 (ACODE / AUNIT 속성 기반) ──────────────────────

def _strip_tags(s: str) -> str:
    """내부 <SPAN> 등 태그 제거 후 공백 정리"""
    s = re.sub(r"<[^>]+>", " ", s)
    return re.sub(r"\s+", " ", s).strip()


def _extract_tablegroup(xml: str, aclass: str) -> str:
    """<TABLE-GROUP ACLASS="..."> ... </TABLE-GROUP> 블록 1개를 잘라서 반환"""
    m = re.search(
        r'<TABLE-GROUP\s+ACLASS="' + re.escape(aclass) + r'".*?</TABLE-GROUP>',
        xml, re.DOTALL,
    )
    return m.group(0) if m else ""


def _by_acode(xml: str, code: str, skip_dash: bool = False) -> str:
    """
    ACODE="..." 셀의 텍스트 값 반환.
    skip_dash=True면 '-' 값은 건너뛰고 다음 동일 ACODE 셀을 찾는다.
    """
    for m in re.finditer(
        r'ACODE="' + re.escape(code) + r'"[^>]*>(.*?)</T[A-Z]+>',
        xml, re.DOTALL,
    ):
        val = _strip_tags(m.group(1))
        if skip_dash and val in ("", "-"):
            continue
        return val
    return ""


def _by_aunit_value(xml: str, unit: str) -> str:
    """AUNIT="..." 셀의 AUNITVALUE 속성값 반환 (날짜는 YYYYMMDD 형태)"""
    m = re.search(
        r'AUNIT="' + re.escape(unit) + r'"\s+AUNITVALUE="([^"]*)"',
        xml,
    )
    val = m.group(1).strip() if m else ""
    return "" if val in ("-", "") else val


def _by_aunit_text(xml: str, unit: str, skip_dash: bool = False) -> str:
    """AUNIT="..." 셀의 표시 텍스트 반환"""
    for m in re.finditer(
        r'AUNIT="' + re.escape(unit) + r'"[^>]*>(.*?)</T[A-Z]+>',
        xml, re.DOTALL,
    ):
        val = _strip_tags(m.group(1))
        if skip_dash and val in ("", "-"):
            continue
        return val
    return ""


def _to_int(s: str) -> Optional[int]:
    s = (s or "").replace(",", "").strip()
    try:
        return int(s)
    except (ValueError, TypeError):
        return None


def _to_float(s: str) -> Optional[float]:
    s = (s or "").replace(",", "").strip()
    try:
        return float(s)
    except (ValueError, TypeError):
        return None


def _log_return_pct(entry: Optional[float], exit_: Optional[float]) -> Optional[float]:
    """
    로그수익률(%) = 100 · ln(청산가 / 진입가).

    이 프로젝트의 모든 수익률은 로그수익률로 계산한다(연산 누적 오류 방지·시간
    가산성 확보). 가격이 None·0·음수면 계산 불가 → None.
    """
    if not entry or not exit_ or entry <= 0 or exit_ <= 0:
        return None
    return float(np.log(exit_ / entry) * 100)


def _split_quarters(start_date: str, end_date: str) -> list[tuple[str, str]]:
    """전체 기간을 90일 이하 구간으로 분할 (DART 3개월 제한 대응)"""
    chunks = []
    cur = _parse_date(start_date)
    end = _parse_date(end_date)
    while cur <= end:
        chunk_end = min(cur + timedelta(days=89), end)
        chunks.append((_fmt_date(cur), _fmt_date(chunk_end)))
        cur = chunk_end + timedelta(days=1)
    return chunks


def _normalize_date(raw: str) -> str:
    """다양한 날짜 형식 → YYYYMMDD"""
    digits = re.sub(r"[^\d]", "", raw)
    if len(digits) == 8:
        return digits
    if len(digits) == 6:
        return "20" + digits
    return ""


def _parse_date(date_str: str) -> datetime:
    # YYYYMMDD 우선, ISO(YYYY-MM-DD)도 허용
    s = (date_str or "").strip()
    for fmt in ("%Y%m%d", "%Y-%m-%d"):
        try:
            return datetime.strptime(s, fmt)
        except ValueError:
            continue
    raise ValueError(f"날짜 형식 인식 실패: {date_str!r}")


def _fmt_date(dt: datetime) -> str:
    return dt.strftime("%Y%m%d")


def _extract_stock_code(text: str) -> str:
    """텍스트에서 6자리 숫자 종목코드 추출"""
    for c in re.findall(r"\b([0-9]{6})\b", text):
        if c[0].isdigit():
            return c
    return ""


# CSV 컬럼 순서 (앞쪽 = 핵심 성과, 뒤쪽 = 공시 메타정보)
_CSV_COLUMNS = [
    "corp_name", "stock_code",
    "entry_dt", "entry_price", "entry_type",
    "exit_dt", "exit_price", "exit_reason",
    "pnl_pct", "holding_days",
    # ── 공시 원문에서 추출한 부가 정보 ──
    "trade_type", "trade_method", "security_type",
    "expected_price", "planned_qty", "trade_purpose",
    "relation", "filer_name",
    "plan_rcept_dt", "plan_start_dt", "plan_end_dt",
]


def save_results(trades_df: pd.DataFrame, filepath: str = "backtest_results.csv") -> None:
    """거래별 전체 정보를 CSV로 저장. 수익률 내림차순 정렬(미청산 NaN은 맨 뒤)."""
    df = trades_df.copy()
    # 정의된 컬럼만, 정의된 순서로 (없는 컬럼은 무시, 추가 컬럼은 뒤에 보존)
    cols = [c for c in _CSV_COLUMNS if c in df.columns]
    cols += [c for c in df.columns if c not in cols]
    df = df[cols]
    # 수익률 높은 순 정렬, 미청산(NaN)은 맨 아래로
    if "pnl_pct" in df.columns:
        df = df.sort_values("pnl_pct", ascending=False, na_position="last")
    df.to_csv(filepath, index=False, encoding="utf-8-sig")
    logger.info("결과 저장 완료: %s (%d건, %d컬럼)", filepath, len(df), len(cols))


# ===========================================================================
# 공개 진입점
# ===========================================================================

def run_strategy(
    start_date: str = "20240101",
    end_date: str = "20241231",
    entry_method: str = "익일시가",
    output_csv: str = "backtest_results.csv",
    plot: bool = True,
    plot_path: Optional[str] = None,
) -> pd.DataFrame:
    """
    전략 전체 파이프라인.

    Parameters
    ----------
    start_date   : 공시 수집 시작일 (YYYYMMDD)
    end_date     : 공시 수집 종료일 (YYYYMMDD)
    entry_method : "익일시가" | "공시당일종가"
    output_csv   : 결과 저장 경로 (빈 문자열이면 저장 안 함)
    plot         : True면 결과 그래프 출력
    plot_path    : 지정 시 그래프를 PNG로 저장

    Returns
    -------
    pd.DataFrame  거래 기록 전체
    """
    dart = DARTClient(api_key=DART_API_KEY)
    backtester = Backtester(dart=dart, entry_method=entry_method)

    trades_df = backtester.run(start_date=start_date, end_date=end_date)
    print_report(trades_df)

    if not trades_df.empty and output_csv:
        save_results(trades_df, output_csv)

    if plot and not trades_df.empty:
        plot_results(trades_df, save_path=plot_path)

    return trades_df


# ===========================================================================
# CLI 진입점
# ===========================================================================

if __name__ == "__main__":
    import argparse

    # Jupyter 커널은 --f= 같은 자체 인수를 전달하므로 known_args만 파싱
    parser = argparse.ArgumentParser(description="임원 거래계획 선행 매매 백테스트")
    parser.add_argument("--start",  default="20240101",           help="시작일 YYYYMMDD")
    parser.add_argument("--end",    default="20241231",           help="종료일 YYYYMMDD")
    parser.add_argument("--entry",  default="익일시가",
                        choices=["익일시가", "공시당일종가"],      help="진입 방법")
    parser.add_argument("--output", default="backtest_results.csv", help="결과 CSV 경로")
    args, _ = parser.parse_known_args()

    run_strategy(
        start_date=args.start,
        end_date=args.end,
        entry_method=args.entry,
        output_csv=args.output,
    )
