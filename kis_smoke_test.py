"""
Phase 1 인수 테스트 — KIS 모의투자 실행 계층 검증.

기본(읽기 전용):
    py kis_smoke_test.py
      → 토큰 발급 · 잔고 · 현재가 조회만 수행 (주문 없음)

매매 왕복 테스트(모의계좌에 실제 주문):
    py kis_smoke_test.py --trade
      → 삼성전자(005930) 1주 시장가 매수 → 체결 확인 → 1주 시장가 매도
      ※ 모의투자는 장중(09:00~15:30)에만 체결됩니다.

종목/수량 변경:
    py kis_smoke_test.py --trade --code 005930 --qty 1
"""

from __future__ import annotations

import argparse
import logging
import sys
import time

# Windows 콘솔(cp949)에서 이모지·한글이 깨지지 않도록 UTF-8 로 강제
for _stream in (sys.stdout, sys.stderr):
    try:
        _stream.reconfigure(encoding="utf-8")
    except (AttributeError, ValueError):
        pass

from kis_client import KISClient

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%H:%M:%S",
)


def _fmt_won(v) -> str:
    try:
        return f"{int(float(v)):,}원"
    except (ValueError, TypeError):
        return str(v)


def main() -> int:
    ap = argparse.ArgumentParser(description="KIS 모의투자 인수 테스트")
    ap.add_argument("--trade", action="store_true", help="실제 매수→매도 왕복 주문 수행")
    ap.add_argument("--code", default="005930", help="테스트 종목코드 (기본 삼성전자)")
    ap.add_argument("--qty", type=int, default=1, help="테스트 수량 (기본 1주)")
    args = ap.parse_args()

    kis = KISClient()
    print("=" * 56)
    print(f"  KIS {'모의투자' if kis.cfg.mock else '⚠️ 실전투자'} 인수 테스트")
    print(f"  계좌 {kis.cfg.cano}-{kis.cfg.acnt_prdt_cd}  ·  {kis.cfg.base_url}")
    print("=" * 56)

    # 1) 인증
    kis.ensure_token()
    print("✅ [1/4] 토큰 발급/캐시 OK")

    # 2) 잔고
    bal = kis.get_balance()
    cash = kis.cash_available()
    print(f"✅ [2/4] 잔고 조회 OK  ·  주문가능현금 {_fmt_won(cash)}  ·  보유 {len(bal['holdings'])}종목")
    for h in bal["holdings"]:
        print(f"        - {h.get('prdt_name')} ({h.get('pdno')}) "
              f"{h.get('hldg_qty')}주 @ 평단 {_fmt_won(h.get('pchs_avg_pric'))} "
              f"평가손익 {_fmt_won(h.get('evlu_pfls_amt'))}")

    # 3) 현재가
    price = kis.get_price(args.code)
    print(f"✅ [3/4] 현재가 조회 OK  ·  {args.code} = {_fmt_won(price)}")

    if not args.trade:
        print("\nℹ️  읽기 전용 모드 완료. 매매 왕복까지 검증하려면 --trade 를 붙여 실행하세요.")
        return 0

    if not kis.cfg.mock:
        print("\n⛔ 실전투자 환경에서는 인수 테스트 주문을 막습니다. KIS_MOCK=1 로 설정하세요.")
        return 1

    # 4) 매수 → 체결 확인 → 매도
    print(f"\n▶ [4/4] 매매 왕복 테스트: {args.code} {args.qty}주 시장가")
    buy = kis.buy(args.code, args.qty, order_type="01")
    print(f"   매수 주문 → {'성공' if buy.success else '실패'}  "
          f"주문번호={buy.order_no or '-'}  msg={buy.message}")
    if not buy.success:
        print("   ⛔ 매수 주문 실패. (장 시간 외이거나 현금/증거금 부족일 수 있음)")
        return 1

    time.sleep(2)  # 체결 반영 대기
    sell = kis.sell(args.code, args.qty, order_type="01")
    print(f"   매도 주문 → {'성공' if sell.success else '실패'}  "
          f"주문번호={sell.order_no or '-'}  msg={sell.message}")

    print("\n✅ 매매 왕복 테스트 종료 — KIS 체결내역(또는 HTS)에서 주문 상태를 확인하세요.")
    return 0 if (buy.success and sell.success) else 1


if __name__ == "__main__":
    raise SystemExit(main())
