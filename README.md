# 임원·주요주주 거래계획 추종 자동매매 (DART → KIS 모의투자)

DART 전자공시의 **임원·주요주주 특정증권등 거래계획보고서**(내부자가 매매 *예정*임을
사전 신고하는 공시)를 매수 신호로 삼아, **한국투자증권(KIS) Open API 모의투자 계좌**에
자동으로 주문을 내는 EOD(장 시작 전 배치) 트레이딩 시스템.

> ⚠️ **교육·연구용 / 모의투자 전용.** 투자 권유가 아니며, 실거래 사용 시 모든 책임은 사용자에게 있습니다.

---

## 전략 한눈에

| 단계 | 내용 |
|---|---|
| **신호** | DART `임원·주요주주특정증권등거래계획보고서` 중 **매수(`장내매수(+)`)** 계획 |
| **유니버스** | 특정증권 = 보통주, 거래목적 = 가치제고 (설정으로 on/off) |
| **진입** | 공시 접수 후 **첫 장 시가**에 시장가 매수 |
| **사이징** | 1종목 = 현재 **평가자본(MTM)의 10%**, 동시 최대 **10종목**, 종목당 1포지션 |
| **청산** | 진입 후 **60일(달력)** 경과 시 시장가 매도 |

백테스트(`insider_plan_strategy.py`)에서 도출한 파라미터를 그대로 운영에 사용합니다.

## 동작 방식

매 거래일 **장 시작 전(08:30)** `daily_runner.py` 가 1회 실행됩니다.

```
daily_runner (프리오픈 스케줄)
  ├─ reconcile()       KIS 잔고로 체결 동기화 (pending_entry→open, pending_exit→closed)
  ├─ process_exits()   보유 60일 만료분 매도 (잔여수량 flat 까지 반복)
  └─ process_signals() [today-4일, today] 신규 매수계획 진입 (rcept_no dedup)
```

DART 공시는 심야에도 접수되므로, 매 실행 시 **최근 며칠 구간을 다시 조회 + 접수번호
dedup** 하여 각 공시를 *접수 후 첫 장 시가에 정확히 한 번* 매수합니다(주말·공휴일 자동 커버).

## 모듈 구성

| 파일 | 역할 |
|---|---|
| `config.py` | `.env` 로더, KIS/DART 설정 (모의/실전 도메인 선택) |
| `kis_client.py` | KIS Open API 래퍼 (토큰·시세·잔고·주문·체결, 유량제한 스로틀+재시도) |
| `signal_feed.py` | DART 매수계획 신호 피드 (dedup + 유니버스 필터) |
| `state_store.py` | SQLite 포지션/공시 dedup (종목당 활성 포지션 1개 강제) |
| `trader.py` | 오케스트레이션 (reconcile → 청산 → 진입), 부분/0 체결 대응 |
| `daily_runner.py` | 프리오픈 진입점 + 로깅 (운영 진입점) |
| `kis_smoke_test.py` | KIS 실행 계층 인수 테스트 |
| `insider_plan_strategy.py` | 백테스트 (신호 정의·파싱 원본) |
| `PROJECT.md` | 사양·설계 결정·진행 로그 (상세 문서) |

## 설치 & 설정

```bash
pip install requests pandas numpy finance-datareader matplotlib
```

자격증명은 `.env` 로 주입합니다 (`.env` 는 절대 커밋하지 마세요 — `.gitignore` 처리됨):

```bash
cp .env.example .env        # 이후 .env 에 실제 키 입력
```

| 변수 | 설명 |
|---|---|
| `KIS_APP_KEY` / `KIS_APP_SECRET` | KIS 모의투자 앱키/시크릿 ([apiportal.koreainvestment.com](https://apiportal.koreainvestment.com)) |
| `KIS_CANO` / `KIS_ACNT_PRDT_CD` | 모의계좌 번호(앞 8자리) / 상품코드(보통 `01`) |
| `KIS_MOCK` | `1`=모의투자 (실전은 `0`, 현재는 모의 전용) |
| `DART_API_KEY` | OpenDART API 키 ([opendart.fss.or.kr](https://opendart.fss.or.kr)) |

> Windows 에서는 `python` 대신 `py` 런처 사용을 권장합니다.

## 사용법

```bash
# KIS 실행 계층 점검
py kis_smoke_test.py            # 읽기 전용 (토큰·잔고·시세)
py kis_smoke_test.py --trade    # 매매 왕복 (장중에만 체결)

# 신호 피드 단독 확인
py signal_feed.py --date 20250409
py signal_feed.py --start 20250407 --end 20250409 --no-filter

# 트레이더 dry-run (주문/DB변경 없음)
py trader.py --date 20250409 --dry-run

# 일일 실행기 (운영 진입점)
py daily_runner.py --dry-run    # 점검
py daily_runner.py              # 실제 모의 주문
```

**스케줄 등록 (Windows, 매 평일 08:30):**
```powershell
$py = (Get-Command py).Source
$dir = $PWD.Path
$action  = New-ScheduledTaskAction -Execute $py -Argument "`"$dir\daily_runner.py`"" -WorkingDirectory $dir
$trigger = New-ScheduledTaskTrigger -Weekly -DaysOfWeek Monday,Tuesday,Wednesday,Thursday,Friday -At 8:30AM
Register-ScheduledTask -TaskName "InsiderTrader" -Action $action -Trigger $trigger -Force
```
로그는 `logs/trading_YYYYMMDD.log` 와 `logs/summary.log` 에 기록됩니다.

## 알아둘 점 (모의투자 한계 = 시장충격 반영)

KIS 모의투자는 비현실적 대량체결을 막는 장치가 있어, 백테스트의 '전량 단일가 체결' 가정과
다릅니다. 이는 시스템이 의도적으로 수용하는 **현실적 제약**입니다.

- **발행주식수 10만주 미만 종목 = 매매 금지.** 거래정지·변경상장 등 일부 종목도 제외(`매매불가`).
- **실제 시장 체결(틱)에 연동된 부분 체결** — 유동성 낮은 소형주 대량주문은 장중 분할 체결.
- 따라서 진입은 *실제 체결 수량*으로 확정(부분체결 허용), 청산은 *잔여 보유분*을 flat 까지 재매도.
- 모의는 체결/미체결 조회 API 미지원 → 상태 동기화는 **잔고(holdings)** 기준.

자세한 설계 결정·진행 로그·이슈는 [`PROJECT.md`](PROJECT.md) 참고.

## 면책

본 저장소는 학습/연구 목적의 모의투자 자동화 예제입니다. 어떠한 투자수익도 보장하지 않으며,
실거래 적용으로 인한 손실에 대해 작성자는 책임지지 않습니다.
