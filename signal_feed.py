"""
신호 피드 (Phase 2) — DART 거래계획보고서에서 '신규 매수 신호'를 뽑아낸다.

insider_plan_strategy 의 DARTClient/파서/필터를 그대로 재사용하는 얇은 계층이다.
백테스트 코드(Backtester·FDR·성과분석)는 쓰지 않는다.

핵심 메서드:
    SignalFeed.get_new_buy_plans(date, seen_rcept_nos) -> list[TradingPlan]
      · date(YYYYMMDD) 당일 접수된 거래계획보고서를 수집·파싱
      · 매수 계획만 필터(filter_buy_plans)
      · 유니버스 필터(특정증권 종류·거래목적) 적용 — 설정으로 on/off
      · 이미 처리한 접수번호(seen_rcept_nos)는 제외 → dedup

EOD 배치에서 "오늘 새로 뜬 매수 신호"를 받는 용도. dedup 영속화(state_store)는
Phase 3 에서 연결하고, 여기서는 호출자가 넘긴 집합으로 중복을 거른다.
"""

from __future__ import annotations

import logging
import time
from dataclasses import dataclass
from typing import Iterable, Optional

from insider_plan_strategy import (
    DARTClient,
    TradingPlan,
    categorize_purpose,
    filter_buy_plans,
)
from config import dart_api_key

logger = logging.getLogger(__name__)


@dataclass
class SignalFeedConfig:
    """유니버스 필터 설정. None 으로 두면 해당 필터를 끈다."""
    security_keyword: Optional[str] = "보통주"    # security_type 에 이 문자열 포함 요구
    purpose_category: Optional[str] = "가치제고"   # categorize_purpose 결과에 이 카테고리 포함 요구
    parse_sleep: float = 0.15                      # DART 원문 조회 간 예의상 간격(초)


class SignalFeed:
    def __init__(
        self,
        dart: Optional[DARTClient] = None,
        cfg: Optional[SignalFeedConfig] = None,
    ):
        self.dart = dart or DARTClient(api_key=dart_api_key())
        self.cfg = cfg or SignalFeedConfig()

    # ------------------------------------------------------------------ #
    def get_new_buy_plans(
        self,
        date: str,
        seen_rcept_nos: Optional[Iterable[str]] = None,
    ) -> list[TradingPlan]:
        """date(YYYYMMDD) 당일 신규 매수 계획 신호 목록."""
        return self.get_buy_plans_range(date, date, seen_rcept_nos)

    def get_buy_plans_range(
        self,
        start_date: str,
        end_date: str,
        seen_rcept_nos: Optional[Iterable[str]] = None,
    ) -> list[TradingPlan]:
        """[start_date, end_date] 구간 매수 계획 신호 목록 (백필/테스트용)."""
        seen = set(seen_rcept_nos or [])

        items = self.dart.fetch_plan_filings(start_date, end_date)
        new_items = [i for i in items if i.get("rcept_no", "") not in seen]
        logger.info("거래계획 공시 %d건 중 신규 %d건 (dedup 제외 %d건)",
                    len(items), len(new_items), len(items) - len(new_items))

        plans: list[TradingPlan] = []
        for item in new_items:
            plan = self.dart.parse_plan_document(item)
            if plan:
                plans.append(plan)
            time.sleep(self.cfg.parse_sleep)

        buy_plans = filter_buy_plans(plans)
        universe = [p for p in buy_plans if self._passes_universe(p)]
        logger.info("매수 신호: %d건 → 유니버스 필터 후 %d건", len(buy_plans), len(universe))
        return universe

    # ------------------------------------------------------------------ #
    def _passes_universe(self, p: TradingPlan) -> bool:
        """특정증권 종류·거래목적 유니버스 필터."""
        if self.cfg.security_keyword:
            if self.cfg.security_keyword not in (p.security_type or ""):
                return False
        if self.cfg.purpose_category:
            if self.cfg.purpose_category not in categorize_purpose(p.trade_purpose):
                return False
        return True


def _print_plans(plans: list[TradingPlan]) -> None:
    if not plans:
        print("  (해당 조건의 매수 신호 없음)")
        return
    print(f"  {'접수일':<8} {'종목':<8} {'회사명':<14} {'수량':>9} {'단가':>9}  {'증권종류':<10} 목적")
    for p in plans:
        qty = f"{p.planned_qty:,}" if p.planned_qty else "-"
        px = f"{p.expected_price:,.0f}" if p.expected_price else "-"
        cats = "/".join(categorize_purpose(p.trade_purpose))
        print(f"  {p.rcept_dt:<8} {p.stock_code:<8} {p.corp_name[:14]:<14} "
              f"{qty:>9} {px:>9}  {p.security_type[:10]:<10} {cats}")


if __name__ == "__main__":
    import argparse
    import sys

    for _s in (sys.stdout, sys.stderr):
        try:
            _s.reconfigure(encoding="utf-8")
        except (AttributeError, ValueError):
            pass

    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s [%(levelname)s] %(message)s",
                        datefmt="%H:%M:%S")

    ap = argparse.ArgumentParser(description="DART 매수 신호 피드 테스트")
    ap.add_argument("--date", help="단일 접수일 YYYYMMDD")
    ap.add_argument("--start", help="구간 시작 YYYYMMDD")
    ap.add_argument("--end", help="구간 종료 YYYYMMDD")
    ap.add_argument("--no-filter", action="store_true",
                    help="유니버스 필터(보통주/가치제고) 끄기")
    args = ap.parse_args()

    cfg = SignalFeedConfig()
    if args.no_filter:
        cfg = SignalFeedConfig(security_keyword=None, purpose_category=None)

    feed = SignalFeed(cfg=cfg)

    if args.date:
        start = end = args.date
    elif args.start and args.end:
        start, end = args.start, args.end
    else:
        ap.error("--date 또는 --start/--end 를 지정하세요.")

    flt = "OFF" if args.no_filter else f"보통주={cfg.security_keyword}, 목적={cfg.purpose_category}"
    print("=" * 72)
    print(f"  DART 매수 신호 피드  ·  {start}~{end}  ·  유니버스필터: {flt}")
    print("=" * 72)
    plans = feed.get_buy_plans_range(start, end)
    _print_plans(plans)
