r"""
일일 실행기 (Phase 5) — 프리오픈 배치 진입점.

매 거래일 **장 시작 전(예: 08:30 KST)** 1회 실행한다. 시장가 주문은 당일 09:00 시가에
체결된다. 전날 저녁/밤·주말 공시를 놓치지 않도록 트레이더가 최근 며칠 구간을 재조회한다.

수행:
  Trader.run_eod() →  reconcile(체결동기화) → 청산(60일만료) → 진입(신규신호)
  결과를 logs/trading_YYYYMMDD.log 와 logs/summary.log 에 기록.

실행:
  py daily_runner.py            # 실제 모의계좌 주문
  py daily_runner.py --dry-run  # 주문/DB변경 없이 점검

Windows 작업 스케줄러 등록(매주 평일 08:30):
  schtasks /Create /TN "InsiderTrader" /SC WEEKLY /D MON,TUE,WED,THU,FRI ^
    /ST 08:30 /TR "py \"<이 폴더>\daily_runner.py\""
"""

from __future__ import annotations

import logging
import sys
from datetime import datetime
from pathlib import Path

from config import BASE_DIR
from kis_client import KISClient
from signal_feed import SignalFeed, SignalFeedConfig
from state_store import StateStore
from trader import Trader, TraderConfig

# ── 확정 운영 파라미터 (백테스트 최적값) ──────────────────────────────
TRADER_CONFIG = TraderConfig(
    holding_days=60,          # 2개월 고정 보유
    weight=0.10,              # 1회 진입 = 평가자본의 10%
    max_positions=10,         # 동시 최대 10종목
    sizing="equity",          # MTM 평가자본 기준 (백테스트 sizing="equity")
    order_type="01",          # 시장가
    signal_lookback_days=4,   # 전날 저녁/밤 + 주말 공시 커버
)
FEED_CONFIG = SignalFeedConfig(
    security_keyword="보통주",
    purpose_category="가치제고",
)

LOG_DIR = BASE_DIR / "logs"


def _setup_logging(date: str) -> None:
    for _s in (sys.stdout, sys.stderr):
        try:
            _s.reconfigure(encoding="utf-8")
        except (AttributeError, ValueError):
            pass
    LOG_DIR.mkdir(exist_ok=True)
    handlers = [
        logging.StreamHandler(sys.stdout),
        logging.FileHandler(LOG_DIR / f"trading_{date}.log", encoding="utf-8"),
    ]
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
        handlers=handlers,
        force=True,
    )


def _append_summary(line: str) -> None:
    LOG_DIR.mkdir(exist_ok=True)
    with open(LOG_DIR / "summary.log", "a", encoding="utf-8") as f:
        f.write(line + "\n")


def run(dry_run: bool = False) -> dict:
    date = datetime.now().strftime("%Y%m%d")
    _setup_logging(date)
    logger = logging.getLogger("daily_runner")

    logger.info("########## 일일 실행기 시작 (%s, dry_run=%s) ##########", date, dry_run)
    try:
        trader = Trader(
            kis=KISClient(),
            store=StateStore(),
            feed=SignalFeed(cfg=FEED_CONFIG),
            cfg=TRADER_CONFIG,
        )
        result = trader.run_eod(date=date, dry_run=dry_run)
        trader.store.close()
    except Exception:
        logger.exception("일일 실행 중 예외 발생")
        _append_summary(f"{date}  ERROR  (예외 — trading_{date}.log 참조)")
        raise

    tag = "DRY" if dry_run else "LIVE"
    _append_summary(
        f"{date}  {tag}  매도 {result['sold']} · 매수 {result['bought']} · "
        f"활성 {result['active']}"
    )
    logger.info("########## 일일 실행기 종료 ##########")
    return result


if __name__ == "__main__":
    import argparse

    ap = argparse.ArgumentParser(description="임원 거래계획 추종 — 일일 프리오픈 실행기")
    ap.add_argument("--dry-run", action="store_true",
                    help="주문/DB변경 없이 무엇을 매매할지 로그만 출력")
    args = ap.parse_args()

    result = run(dry_run=args.dry_run)
    print("\n결과:", result)
