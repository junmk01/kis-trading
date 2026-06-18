"""
트레이더 (Phase 4) — 신호·상태·집행을 연결하는 오케스트레이션.

실행 시점: **장 시작 전(프리오픈, 예: 08:30 KST)**. 시장가 주문은 당일 시가에 체결된다.
DART 공시는 장 마감 후·심야에도 접수되므로, '오늘 하루'만 보면 전날 저녁/밤 공시를
놓친다. 따라서 매 실행 시 최근 며칠(signal_lookback_days) 구간을 다시 조회하고
state_store 의 rcept_no dedup 으로 '이미 처리한 공시'를 걸러 **각 공시를 정확히 한 번,
접수 후 첫 장 시가에** 진입한다(주말·공휴일 자동 커버).

run_eod() 수행 순서:
  1. reconcile()        : KIS 잔고/체결로 DB 동기화 (pending_entry→open, pending_exit→closed)
  2. process_exits()    : 보유기간(60일) 만료 포지션 매도 주문 (현금·슬롯 먼저 확보)
  3. process_signals()  : [today-lookback, today] 구간 신규 매수 신호 진입 주문

핵심 규칙 (사용자 확정):
  · 종목당 활성 포지션 1개 — 같은 종목 추가 신호는 무시 (state_store 가 강제)
  · 거래규모 무시, 신호 수에 따른 추가매수 없음
  · 사이징: 기본 '현재 평가자본(MTM equity)의 weight'  (백테스트 sizing="equity" 와 동일)
  · 보유기간: 진입일 + holding_days(달력일) → 만료 시 매도
  · 현금/슬롯 부족 신호는 그 자리에서 포기(forfeit) — 처리완료로 기록해 재시도하지 않음
    (백테스트의 스킵 동작과 일치)
"""

from __future__ import annotations

import logging
import math
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Optional

from kis_client import KISClient
from signal_feed import SignalFeed
from state_store import ACTIVE_STATUSES, Position, StateStore

logger = logging.getLogger(__name__)


def _today() -> str:
    return datetime.now().strftime("%Y%m%d")


def _add_days(yyyymmdd: str, days: int) -> str:
    return (datetime.strptime(yyyymmdd, "%Y%m%d") + timedelta(days=days)).strftime("%Y%m%d")


def _log_return_pct(entry: Optional[float], exit_: Optional[float]) -> Optional[float]:
    """로그수익률(%) = 100·ln(청산가/진입가). 백테스트와 동일 기준."""
    if not entry or not exit_ or entry <= 0 or exit_ <= 0:
        return None
    return round(math.log(exit_ / entry) * 100, 2)


def _to_num(v, cast=float):
    try:
        return cast(float(v))
    except (TypeError, ValueError):
        return None


@dataclass
class TraderConfig:
    holding_days: int = 60          # 보유기간 (달력일)
    weight: float = 0.10            # 1회 진입 비중
    max_positions: int = 10         # 동시 보유 상한
    sizing: str = "equity"          # "equity"(MTM평가자본) | "cash"(보유현금) | "initial"(초기자본)
    order_type: str = "01"          # "01"=시장가, "00"=지정가
    initial_capital: Optional[float] = None  # sizing="initial" 일 때 기준 (None이면 첫 평가자본)
    kill_switch: bool = False       # True면 신규 매수 중단 (청산은 계속)
    signal_lookback_days: int = 4   # 신호 조회 구간 = [today-N, today]. 전날 저녁/밤 공시 + 주말 커버


class Trader:
    def __init__(
        self,
        kis: KISClient,
        store: StateStore,
        feed: SignalFeed,
        cfg: Optional[TraderConfig] = None,
    ):
        self.kis = kis
        self.store = store
        self.feed = feed
        self.cfg = cfg or TraderConfig()

    # ------------------------------------------------------------------ #
    #  계좌 상태
    # ------------------------------------------------------------------ #
    def _account(self) -> tuple[float, float, dict]:
        """(평가자본 equity, 주문가능현금 cash, 보유종목 dict[code]->holding) 반환."""
        bal = self.kis.get_balance()
        cash = float(self.kis.cash_available())
        holdings = {}
        invested = 0.0
        for h in bal["holdings"]:
            code = h.get("pdno", "")
            holdings[code] = h
            invested += _to_num(h.get("evlu_amt")) or 0.0
        equity = cash + invested
        return equity, cash, holdings

    def _active_count(self) -> int:
        return sum(len(self.store.list_positions(s)) for s in ACTIVE_STATUSES)

    def _sizing_base(self, equity: float, cash: float) -> float:
        if self.cfg.sizing == "cash":
            return cash
        if self.cfg.sizing == "initial":
            return float(self.cfg.initial_capital or equity)
        return equity  # "equity" (기본)

    # ------------------------------------------------------------------ #
    #  1) 동기화 (체결 반영)
    # ------------------------------------------------------------------ #
    def reconcile(self, date: Optional[str] = None) -> None:
        """KIS 잔고/체결로 DB 상태를 맞춘다. (모의는 익일 시가 체결 → 다음 run 에서 확정)"""
        date = date or _today()
        _, _, holdings = self._account()

        # pending_entry → open : '실제 체결 수량'으로 확정.
        # 모의(및 실거래)는 주문일 장중 LOB 유동성에 따라 분할 체결되므로, 체결 세션이
        # 끝난 다음 실행(entry_dt < date)에서만 확정한다. 당일(entry_dt>=date)은 보류.
        for pos in self.store.list_positions("pending_entry"):
            if pos.entry_dt and pos.entry_dt >= date:
                continue  # 아직 같은 날 — 장중 체결 진행 중일 수 있어 확정 보류
            h = holdings.get(pos.stock_code)
            filled = (_to_num(h.get("hldg_qty"), int) if h else 0) or 0
            entry_dt = pos.entry_dt or date
            if filled > 0:
                avg = _to_num(h.get("pchs_avg_pric")) or pos.entry_price
                # 부분체결이면 filled < 주문수량 → 실제 보유분만 포지션으로 확정
                self.store.set_entry_filled(pos.id, entry_dt, filled, avg,
                                            order_no=pos.kis_entry_order_no)
                self.store._update(pos.id, planned_exit_dt=_add_days(entry_dt, self.cfg.holding_days))
                logger.info("진입 체결 확정(실수량 %d주) @ %.0f: %s %s",
                            filled, avg or 0, pos.corp_name, pos.stock_code)
            else:
                # 세션 종료 후에도 0주 → 유동성/만료로 미체결 → 슬롯 해제(영구 포기)
                self.store.set_status(pos.id, "rejected")
                logger.warning("진입 미체결(만료) → rejected: %s %s", pos.corp_name, pos.stock_code)

        # pending_exit → closed : 잔고에서 사라지면(또는 0주) 체결로 간주
        ccld = None
        for pos in self.store.list_positions("pending_exit"):
            h = holdings.get(pos.stock_code)
            still = (_to_num(h.get("hldg_qty"), int) if h else 0) or 0
            if still > 0:
                continue  # 아직 미체결
            if ccld is None:
                ccld = self.kis.get_daily_ccld(date, date)
            exit_px = self._ccld_avg_price(ccld, pos.stock_code, sell=True) or self.kis.get_price(pos.stock_code)
            pnl = _log_return_pct(pos.entry_price, exit_px)
            self.store.set_exit_filled(pos.id, date, pos.entry_qty or 0, exit_px or 0.0,
                                       pnl_pct=pnl, order_no=pos.kis_exit_order_no)
            logger.info("청산 체결 확정: %s %s @ %s (pnl %s%%)",
                        pos.corp_name, pos.stock_code, exit_px, pnl)

    @staticmethod
    def _ccld_avg_price(ccld: list[dict], stock_code: str, sell: bool) -> Optional[float]:
        """체결 내역에서 종목·방향(매도/매수) 평균 체결가 산출."""
        want = "01" if sell else "02"  # 01=매도, 02=매수
        tot_amt = tot_qty = 0.0
        for r in ccld or []:
            if r.get("pdno") != stock_code or r.get("sll_buy_dvsn_cd") != want:
                continue
            tot_amt += _to_num(r.get("tot_ccld_amt")) or 0.0
            tot_qty += _to_num(r.get("tot_ccld_qty")) or 0.0
        return (tot_amt / tot_qty) if tot_qty > 0 else None

    # ------------------------------------------------------------------ #
    #  2) 청산 (보유기간 만료)
    # ------------------------------------------------------------------ #
    def process_exits(self, today: Optional[str] = None, dry_run: bool = False) -> int:
        today = today or _today()
        # 청산 대상 = 보유기간 만료된 open + 아직 청산 진행 중(잔여보유)인 pending_exit.
        # 매도도 유동성 따라 분할 체결되므로, 잔여 보유수량을 매 실행 재매도해 flat 까지 반복.
        targets = self.store.positions_due_for_exit(today) + self.store.list_positions("pending_exit")
        if dry_run:
            for pos in targets:
                logger.info("[DRY] 매도 예정: %s %s %s주 (만료 %s)",
                            pos.corp_name, pos.stock_code, pos.entry_qty, pos.planned_exit_dt)
            return len(targets)

        _, _, holdings = self._account()
        n = 0
        for pos in targets:
            h = holdings.get(pos.stock_code)
            sellable = (_to_num(h.get("ord_psbl_qty"), int) if h else 0) or 0
            if sellable < 1:
                continue  # 팔 수량 없음(전량 체결 대기 등) → reconcile 가 flat 시 closed 처리
            order = self.kis.sell(pos.stock_code, sellable, order_type=self.cfg.order_type)
            if order.success:
                self.store.mark_exit_pending(pos.id, order_no=order.order_no)
                logger.info("매도 주문(잔여 %d주): %s %s → 주문번호 %s",
                            sellable, pos.corp_name, pos.stock_code, order.order_no)
                n += 1
            else:
                logger.warning("매도 주문 실패: %s %s — %s", pos.corp_name, pos.stock_code, order.message)
        return n

    # ------------------------------------------------------------------ #
    #  3) 진입 (신규 매수 신호)
    # ------------------------------------------------------------------ #
    def process_signals(self, date: Optional[str] = None, dry_run: bool = False) -> int:
        date = date or _today()
        if self.cfg.kill_switch:
            logger.warning("킬스위치 ON — 신규 매수 건너뜀")
            return 0

        # 전날 저녁/밤 공시 + 주말을 놓치지 않도록 [today-lookback, today] 구간을 조회.
        # 이미 처리한 rcept_no 는 dedup 으로 걸러져 각 공시는 첫 장 시가에 한 번만 진입.
        start = _add_days(date, -max(0, self.cfg.signal_lookback_days))
        signals = self.feed.get_buy_plans_range(
            start, date, seen_rcept_nos=self.store.processed_rcept_nos())
        equity, cash, _ = self._account()
        active = self._active_count()
        entered = 0
        acted: set[str] = set()   # 이번 배치에서 진입한 종목 (배치 내 중복 차단)

        def mark(plan):
            # 공시를 '처리완료'로 기록 → 재조회 구간에서 다시 평가하지 않음(=포기/확정).
            # 일시적 실패(시세 조회·일시적 주문거부)에는 호출하지 않아 다음 실행에서 재시도.
            if not dry_run:
                self.store.mark_filing_processed(plan.rcept_no, plan.stock_code, plan.corp_name, date)

        for plan in signals:
            # ① 보유중/배치내 중복 → 무시(확정)
            if plan.stock_code in acted or self.store.has_active_position(plan.stock_code):
                logger.info("보유중/중복 종목 신호 무시: %s %s", plan.corp_name, plan.stock_code)
                mark(plan)
                continue
            # ② 슬롯 가득 → 포기(확정, 백테스트 스킵과 동일)
            if active >= self.cfg.max_positions:
                logger.info("슬롯 가득(%d) — 신호 스킵: %s %s",
                            self.cfg.max_positions, plan.corp_name, plan.stock_code)
                mark(plan)
                continue

            # ③ 시세 조회 실패 → 일시적일 수 있음 → 미기록(다음 실행 재시도)
            price = self.kis.get_price(plan.stock_code)
            if not price:
                logger.warning("현재가 조회 실패 — 재시도 보류: %s %s", plan.corp_name, plan.stock_code)
                continue

            # ④ 현금/사이징 부족 → 포기(확정, 백테스트 스킵과 동일)
            base = self._sizing_base(equity, cash)
            alloc = min(self.cfg.weight * base, cash)
            qty = int(alloc // price)
            if qty < 1:
                logger.info("현금 부족 — 스킵: %s %s (alloc %.0f / 가격 %d)",
                            plan.corp_name, plan.stock_code, alloc, price)
                mark(plan)
                continue

            planned_exit = _add_days(date, self.cfg.holding_days)
            if dry_run:
                logger.info("[DRY] 매수 예정: %s %s %d주 @ ~%d (≈%.0f원, 만료 %s)",
                            plan.corp_name, plan.stock_code, qty, price, qty * price, planned_exit)
                cash -= qty * price
                active += 1
                entered += 1
                acted.add(plan.stock_code)
                continue

            order = self.kis.buy(plan.stock_code, qty, order_type=self.cfg.order_type)
            if not order.success:
                # 매매불가/거래정지 = 영구 → 확정 포기. 그 외(일시적 거부)는 재시도 위해 미기록.
                permanent = any(k in (order.message or "") for k in ("매매불가", "거래정지", "정지종목"))
                logger.warning("매수 주문 %s: %s %s — %s",
                               "불가(영구제외)" if permanent else "실패(재시도보류)",
                               plan.corp_name, plan.stock_code, order.message)
                if permanent:
                    mark(plan)
                continue

            pos = Position(
                stock_code=plan.stock_code, corp_name=plan.corp_name,
                signal_rcept_no=plan.rcept_no, signal_dt=plan.rcept_dt,
                planned_exit_dt=planned_exit, status="pending_entry",
                entry_dt=date, entry_qty=qty, entry_price=float(price),
                kis_entry_order_no=order.order_no,
            )
            pid = self.store.create_position(pos)
            if pid is None:
                logger.warning("포지션 등록 거부(이미 활성): %s %s", plan.corp_name, plan.stock_code)
                mark(plan)
                continue
            mark(plan)   # 진입 성공 → 확정 기록
            cash -= qty * price
            active += 1
            entered += 1
            acted.add(plan.stock_code)
            logger.info("매수 주문: %s %s %d주 @ ~%d → 주문번호 %s (만료 %s)",
                        plan.corp_name, plan.stock_code, qty, price, order.order_no, planned_exit)
        return entered

    # ------------------------------------------------------------------ #
    #  일일 실행
    # ------------------------------------------------------------------ #
    def run_eod(self, date: Optional[str] = None, dry_run: bool = False) -> dict:
        date = date or _today()
        logger.info("===== 프리오픈 실행 %s (dry_run=%s, sizing=%s, 보유 %d일, 신호조회 -%d일) =====",
                    date, dry_run, self.cfg.sizing, self.cfg.holding_days, self.cfg.signal_lookback_days)
        if not dry_run:
            self.reconcile(date)
        sold = self.process_exits(date, dry_run=dry_run)
        bought = self.process_signals(date, dry_run=dry_run)
        active = self._active_count()
        logger.info("EOD 완료 — 매도 %d · 매수 %d · 활성 포지션 %d", sold, bought, active)
        return {"date": date, "sold": sold, "bought": bought, "active": active}


# ---------------------------------------------------------------------------
if __name__ == "__main__":
    import argparse
    import sys

    for _s in (sys.stdout, sys.stderr):
        try:
            _s.reconfigure(encoding="utf-8")
        except (AttributeError, ValueError):
            pass

    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s [%(levelname)s] %(message)s", datefmt="%H:%M:%S")

    ap = argparse.ArgumentParser(description="트레이더 EOD 실행")
    ap.add_argument("--date", default=_today(), help="신호 기준 접수일 YYYYMMDD (기본: 오늘)")
    ap.add_argument("--dry-run", action="store_true",
                    help="주문/DB변경 없이 무엇을 매매할지 로그만 출력")
    ap.add_argument("--holding", type=int, default=60, help="보유기간(달력일)")
    ap.add_argument("--weight", type=float, default=0.10, help="1회 진입 비중")
    ap.add_argument("--max-pos", type=int, default=10, help="동시 보유 상한")
    ap.add_argument("--sizing", default="equity", choices=["equity", "cash", "initial"])
    ap.add_argument("--lookback", type=int, default=4, help="신호 조회 구간(일) = [today-N, today]")
    args = ap.parse_args()

    cfg = TraderConfig(holding_days=args.holding, weight=args.weight,
                       max_positions=args.max_pos, sizing=args.sizing,
                       signal_lookback_days=args.lookback)
    trader = Trader(KISClient(), StateStore(), SignalFeed(), cfg)
    result = trader.run_eod(date=args.date, dry_run=args.dry_run)
    print("\n결과:", result)
