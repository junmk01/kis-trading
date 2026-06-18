# 임원·주요주주 거래계획 추종 자동매매 시스템

DART 공시를 매매 신호로, 한국투자증권(KIS) 모의투자 계좌를 집행 채널로 사용하는
EOD(장 마감 후 배치) 자동매매 시스템.

---

## 1. 목표 (Objectives)

- **신호**: DART OpenAPI에서 `임원·주요주주특정증권등거래계획보고서`(선행 공시)를 수집해
  **매수 계획**을 진입 신호로 사용한다.
- **집행**: KIS 모의투자 Open API로 실제 주문을 낸다(모의계좌, 실전 아님).
- **청산**: 고정 보유기간(진입 후 N영업일) 경과 시 매도.
- **운영**: 매 영업일 장 마감 후 1회 배치 실행 → 당일 신규 신호를 다음 장 시가에 매수,
  보유기간이 찬 종목을 매도.

백테스트 로직과 신호 정의의 원본은 [insider_plan_strategy.py](insider_plan_strategy.py).
이 프로젝트는 그 백테스트를 **실시간 모의 집행 시스템**으로 옮기는 것이다.

---

## 2. 핵심 설계 결정 (Design Decisions)

| 항목 | 결정 | 근거 |
|---|---|---|
| 실행 주기 | **프리오픈 배치** (장 시작 전 1회) | 모의투자는 장중에만 체결. DART 공시는 심야에도 접수되므로, 마감 후가 아닌 **장 시작 전(예 08:30)**에 최근 며칠치 공시를 재조회(dedup)해 당일 시가 진입. 각 공시는 '접수 후 첫 장 시가'에 한 번만 매수. |
| 청산 규칙 | **고정 보유기간** | 결정적이고 모의계좌 검증 용이. 두 번째 공시(소유상황보고) 도착에 의존하지 않음. |
| 초기 구현 범위 | **KIS 실행 계층 우선** | 집행 계층을 모의계좌에 대해 독립 검증한 뒤 신호 피드를 연결. |

---

## 3. 전략 사양 (Strategy Spec)

### 신호 (진입)
- 공시명: `임원·주요주주특정증권등거래계획보고서` (철회보고서 제외)
- DART XML은 값을 `ACODE`/`AUNIT` 속성으로 코드화. 핵심 표 `TABLE-GROUP ACLASS="TRAN_PLN"`:
  - `MDF_MT` 거래방법 → `(+)` 매수 / `(-)` 매도
  - `STR_STK_CNT` 수량, `ACI_AMT2` 단가
  - `MDF_STR_DT` / `MDF_END_DT` 거래개시/종료일 (YYYYMMDD)
- 필터: `trade_type==매수` + 6자리 종목코드 + 개시·종료일 존재
  (옵션: `security_type ∋ 보통주`, 거래목적 `가치제고` — 백테스트 최적 세그먼트)

### 진입
- **장 시작 전** 실행 → 당일 **시가** 시장가 매수.
- 신호 조회 구간 = `[today - signal_lookback_days, today]`(기본 4일). 전날 저녁/밤·주말 공시를
  놓치지 않으며, `rcept_no` dedup 으로 각 공시는 접수 후 첫 장 시가에 **한 번만** 진입.
- 체결가 반영: 주문 시점엔 호가 추정치를 임시 저장(`pending_entry`), 이후 `reconcile`이
  잔고의 **실제 평단(`pchs_avg_pric`)·실제 수량(`hldg_qty`)**으로 덮어쓰고 보유기간 기산일을
  실제 진입일로 재설정. 청산가는 체결내역(`ccld`)의 실제 체결가 사용.

### 청산
- 진입 후 **N일(달력일) 경과 시 시장가 매도**.

### 운영 파라미터 (백테스트 최적값 확정)
| 파라미터 | 값 | 비고 |
|---|---|---|
| 보유기간 | **60일(달력)** | 약 2개월 |
| 사이징 | **MTM 평가자본의 10%** | `sizing="equity"`, 백테스트 기본과 동일(초기자본 아님) |
| 동시 보유 상한 | **10종목** | 가득 차면 신규 신호 스킵 |
| 주문유형 | 시장가(`01`) | 설정 가능 |
- 사이징 기준: 진입액 = `min(0.10 × 현재평가자본, 주문가능현금)`. 평가자본 = 현금 + 보유주식 시가평가.

### 포지션 규칙 (종목 중복 방지)
- **종목당 활성 포지션 1개.** 같은 종목·같은 날 여러 임원이 각각 공시해도 **첫 신호 하나만**
  진입하고 나머지는 무시.
- 보유 중(또는 주문 진행 중)인 종목의 신규 신호는 **보유기간 만료·청산 전까지 전부 무시.**
- 거래규모(임원 매수금액)를 신호 강도로 쓰지 않음 → 신호 수에 따른 추가매수(물타기/불타기) 없음.
- 이 불변식은 `state_store.create_position` 이 `has_active_position` 으로 강제(중복 시 등록 거부).

---

## 4. 아키텍처 (Architecture)

```
daily_runner.py (프리오픈 스케줄러, 장 시작 전 ≈08:30)
   ├─ signal_feed.py   DART 신규 매수계획 (DARTClient 재사용)
   ├─ state_store.py   포지션 + 처리완료 공시 dedup (SQLite)
   ├─ trader.py        신호→매수, 보유기간→매도, 사이징/리스크
   └─ kis_client.py    KIS 모의 API (토큰/시세/잔고/주문/체결)
```

### 모듈별 상태
| 파일 | 역할 | 상태 |
|---|---|---|
| [config.py](config.py) | `.env` 로더, KIS/DART 설정 | ✅ 완료 |
| [kis_client.py](kis_client.py) | KIS 모의 API 래퍼 | ✅ 완료 (Phase 1) |
| [kis_smoke_test.py](kis_smoke_test.py) | Phase 1 인수 테스트 | ✅ 완료 |
| [signal_feed.py](signal_feed.py) | DART 신규 매수계획 피드 | ✅ 완료 (Phase 2) |
| [state_store.py](state_store.py) | 포지션/dedup 영속화 (SQLite) | ✅ 완료 (Phase 3) |
| [trader.py](trader.py) | 매매 오케스트레이션 | ✅ 완료 (Phase 4) |
| [daily_runner.py](daily_runner.py) | 프리오픈 진입점·로깅 | ✅ 완료 (Phase 5) |

---

## 5. 기술 사양 — KIS API

- 모의 도메인: `https://openapivts.koreainvestment.com:29443`
- 인증 헤더: `authorization: Bearer <token>`, `appkey`, `appsecret`, `tr_id`, `custtype: P`
- 계좌: `CANO`(앞 8자리) + `ACNT_PRDT_CD`(뒤 2자리, 보통 `01`)

| 기능 | Method / Path | tr_id (모의) |
|---|---|---|
| 토큰 | `POST /oauth2/tokenP` | — (24h 캐시: `.kis_token.json`) |
| 해시키 | `POST /uapi/hashkey` | — |
| 현재가 | `GET /uapi/domestic-stock/v1/quotations/inquire-price` | `FHKST01010100` |
| 현금주문 | `POST /uapi/domestic-stock/v1/trading/order-cash` | 매수 `VTTC0802U` / 매도 `VTTC0801U` |
| 잔고 | `GET .../trading/inquire-balance` | `VTTC8434R` |
| 당일체결 | `GET .../trading/inquire-daily-ccld` | `VTTC8001R` |

- 주문 본문: `PDNO`(종목), `ORD_DVSN`(`00`지정가/`01`시장가), `ORD_QTY`, `ORD_UNPR`.

### 환경변수 (`.env`)
`KIS_APP_KEY`, `KIS_APP_SECRET`, `KIS_CANO`, `KIS_ACNT_PRDT_CD`, `KIS_MOCK`(=1), `DART_API_KEY`.
템플릿: [.env.example](.env.example).

---

## 6. 실행 방법 (How to run)

```powershell
# 읽기 전용 점검 (토큰·잔고·현재가, 주문 없음) — 아무 때나
py kis_smoke_test.py
py kis_smoke_test.py --trade        # 매매 왕복(삼성전자 1주), 장중에만 체결

# 신호 피드 단독 점검
py signal_feed.py --date 20250409          # 단일일
py signal_feed.py --start 20250407 --end 20250409 --no-filter

# 상태저장소 자기검증 (외부 의존 없음)
py state_store.py

# 트레이더 단독 dry-run (주문/DB변경 없음)
py trader.py --date 20250409 --dry-run

# ── 일일 실행기 (운영 진입점) ──
py daily_runner.py --dry-run        # 점검 (주문/DB변경 없음)
py daily_runner.py                  # 실제 모의계좌 주문 (장 시작 전 실행)
```

스케줄 등록 (매주 평일 08:30, 장 시작 전):
```powershell
schtasks /Create /TN "InsiderTrader" /SC WEEKLY /D MON,TUE,WED,THU,FRI /ST 08:30 `
  /TR "py `"$PWD\daily_runner.py`""
```

> Python 은 `py` 런처 사용 (`python`/`python3` 는 Microsoft Store 스텁).

---

## 7. 알려진 이슈 / 운영 노트

- **EGW00201 (초당 거래건수 초과)**: KIS 모의 게이트웨이가 저부하에서도 종종 500/EGW00201
  을 반환. → 클라이언트가 (a) 호출 간 최소 간격 `_min_interval`(모의 0.5s) 스로틀,
  (b) 5xx 시 GET 자동 재시도(최대 3회, 백오프)로 흡수. **주문 POST 는** 원칙적으로
  재시도하지 않지만, EGW00201 은 *게이트웨이 거부=주문 미접수*가 확정이므로 이 경우에 한해
  재전송한다(`_is_rate_limited`, 중복체결 위험 없음).
- **매매불가 종목 (모의투자 개별 제외)**: KIS 모의투자는 원칙적으로 코스피/코스닥 전종목 +
  ETF/ETN/ELW 거래가능하나, **거래정지·변경상장(신주권) 등 일부 종목은 모의 주문 유니버스에서
  제외**된다. 예: 웰킵스하이텍(043590) — 2026-05 액면병합 변경상장 후 모의에서 `매매불가`
  (시세는 조회되지만 시장가·지정가 1주 주문 모두 거부). 실전은 무관. → 트레이더는
  `매매불가/거래정지` 거부 시 **영구 포기(처리완료 기록)**, 그 외 일시적 거부·시세조회 실패는
  **미기록(다음 실행 재시도)**. (이전: 주문 전 무조건 기록 → 실패 시 영구 손실되던 버그 수정.)
- **모의 체결 = 실제 LOB 유동성 연동(시장충격 반영)**: 모의투자는 시장충격 회피를 막는
  장치가 있어 **호가·거래량 범위 내에서만 체결**된다.
  1. **발행주식수 10만주 미만 종목 = 매매 완전 금지.**
  2. **실제 체결(틱) 발생 시에만 모의 체결**, 실제 호가창 체결 범위 내에서 **부분 체결**.
  3. 상/하한가 주문은 `모투체결량 = (실제체결/실시간총잔량) × 주문수량 × 0.1` 로 소량만 체결.
  → 결과: 1주 등 소량은 즉시, 대량(예 6,604주)은 유동성 낮은 종목에서 **장중 분할로 천천히**
  체결되고 **체결분만큼 현금 차감**(미체결 동안 현금·보유 변화 없음 → '거부'로 오인 주의).
  알톤(123750)으로 확인: 보유 1→99주 증가하며 현금 차감.
  ⇒ **백테스트는 전량 1가격 체결을 가정**했으나 실거래(및 모의)는 **부분·분할 체결**이 정상.
  트레이더는 이를 수용하도록 보강: 진입은 *실제 체결 수량*으로 확정(부분체결 OK), 0체결은
  rejected(슬롯해제); 청산은 *잔여 보유수량*을 매 실행 재매도해 flat 까지 반복.
- **모의 조회 API 제약**: `inquire-daily-ccld`(체결내역)가 빈 응답, `inquire-psbl-rvsecncl`
  (미체결/정정취소가능)는 *모의 미지원*. → 체결 확인은 **잔고(holdings)** 로만 가능.
  `reconcile` 가 잔고 기준으로 동작하는 이유. **부분체결 주의**: 대량 주문이 분할 체결되는
  동안 `reconcile` 가 그 시점 보유수량으로 entry_qty 를 확정→open 처리하면 실제보다 적게
  기록될 수 있음(개선 여지, 현재는 허용).
- **모의계좌 설정 체크리스트** (주문 시 `ID와 사용자정보가 상이` / 주문 거부 대응):
  1. 사용하는 `KIS_APP_KEY` 가 포털 **모의투자** 앱에서 발급된 것인지 (실전 앱과 별개).
  2. 그 앱에 **등록된 계좌번호 = `.env` 의 `KIS_CANO`** 인지 (불일치가 가장 흔한 원인).
     잔고/시세는 통과해도 **주문은 등록계좌-앱키-사용자 일치를 엄격 검증**.
  3. 모의계좌를 만든 KIS ID 와 앱키 발급 ID 가 동일한지.
  4. 변경 후엔 `.env` 갱신 → `Remove-Item .kis_token.json -Force` → 재실행.
- **체결 시간**: 모의투자는 실제 장중에만 지연·모의 체결. 프리오픈 실행 → 당일 시가 체결,
  익일 실행의 `reconcile` 에서 체결 확정. 비거래일에 실행돼도 다음 영업일 `reconcile` 가 정리.
- **콘솔 인코딩**: Windows cp949 콘솔에서 이모지/한글 깨짐 → 스크립트에서 stdout/stderr
  를 UTF-8 로 reconfigure.
- **보안**: `.env`, `.kis_token.json` 은 [.gitignore](.gitignore) 처리. ⚠️ 현재
  `.env.example` 에 실제 키가 들어가 있으니 공유 전 placeholder 로 되돌릴 것.

---

## 8. 진행 로그 (Progress Log)

- **2026-06-09** — 프로젝트 계획 확정 (EOD / 고정보유 / 실행계층 우선).
  Phase 1 KIS 모의 실행 계층 구현: `config.py`, `kis_client.py`, `kis_smoke_test.py`.
  읽기 전용 인수 테스트 통과(토큰·잔고 ₩10,000,000·현재가). 유량제한 스로틀+재시도,
  UTF-8 콘솔, `.gitignore` 추가. **잔여: 장중 `--trade` 왕복 체결 확인.**
- **2026-06-09** — Phase 2 `signal_feed.py` 구현·검증. DARTClient 재사용한 얇은 피드
  (`get_new_buy_plans` / `get_buy_plans_range` + dedup + 유니버스 필터). 실데이터 테스트
  (20250407~09): 거래계획 14건 → 매수 8건 → 유니버스(보통주·가치제고) 6건. 정상.
  **관찰**: 같은 종목·같은 날 복수 임원이 각각 공시(한성크린텍·셀트리온 등) → Phase 4
  trader 에서 종목코드 기준 집계/중복주문 방지 필요.
- **2026-06-09** — Phase 3 `state_store.py` 구현·검증 (SQLite). `processed_filings`(dedup),
  `positions`(상태머신: pending_entry→open→pending_exit→closed). **종목당 활성 포지션 1개**
  불변식을 `create_position`+`has_active_position` 으로 강제. 자기검증 전부 통과(중복 신호
  차단·만료 청산 조회·청산 후 재진입). 사용자 결정: 거래규모 무시, 신호 1건만 진입.
- **2026-06-09** — Phase 4 `trader.py` 구현·검증. `reconcile`(잔고/체결 동기화) →
  `process_exits`(60일 만료 매도) → `process_signals`(신규 매수) 순서. 파라미터 확정:
  보유 60일·MTM평가자본 10%·동시 10종목·시장가. dry-run(20250409) 검증: 신호 6건
  (한성크린텍·셀트리온 각 3건) → **종목당 1건만 진입 2건**, 사이징 ≈₩1M(평가자본 10%) 정상.
  배치 내 중복은 `acted` 집합으로, 영속 중복은 state_store 로 차단.
- **2026-06-09** — Phase 5 `daily_runner.py` 구현·검증 + 사이클 시점 보정. (1) **프리오픈
  전환**: 마감 후가 아니라 장 시작 전 실행, 신호 조회를 `[today-4, today]` 구간으로
  확장 → 전날 저녁/밤·주말 공시 누락 방지(dedup 으로 1회만 진입). (2) **체결가 정합**:
  `reconcile` 이 실제 평단·수량으로 포지션 보정함을 확인. (3) **현금 고갈 안전**: 진입액이
  1주 미만이면 크래시 없이 포기(forfeit). dry-run(20260609) 검증: 최근 4일 12건 →
  유니버스 1건(웰킵스하이텍) 매수 예정, 사이징 ₩1M 정상. logs/ 에 일자별 로그+summary 기록.
- **2026-06-10** — Phase 1 매매 왕복 **실거래(모의) 검증 완료**. 삼성전자 1주 시장가
  매수(주문 0000025973)→매도(0000025979) 체결 성공.
  - 막힘①: 주문 시 `모의투자 처리계좌의 ID와 사용자정보가 상이` → **원인: .env 의
    KIS_CANO 가 앱키에 등록된 모의계좌와 불일치.** 잔고/시세는 통과해도 주문은 엄격 검증.
    포털에서 앱에 등록된 계좌번호로 KIS_CANO 교정 후 해결(해당 계좌 시드 ₩100,000,000).
  - 막힘②: 주문 POST 가 `EGW00201 초당 거래건수 초과`로 거부 → **EGW00201 은
    게이트웨이 거부=주문 미접수 확정**이므로 그 경우에 한해 주문 재전송(중복체결 위험 없음).
    `_is_rate_limited` + 선별 재시도 추가, 모의 throttle 0.3→0.5s.
- **2026-06-10** — 트레이더 첫 실거래(모의) 실행 (신호창 = 06-09 하루, 12:48 시장가).
  유니버스 신호 1건(웰킵스하이텍 043590) → 주문이 **`매매불가 종목`으로 거부**.
  발견: KIS 모의는 거래가능 종목 제한 → 소형 코스닥 신호 다수 체결 불가(실전은 무관).
  주문 경로 자체는 정상(스모크테스트 005930 체결 + 본 건은 종목사유 거부). **버그 수정**:
  공시 처리완료 기록 시점을 '주문 전 무조건' → '확정 사유(진입성공/슬롯·현금부족/중복/
  매매불가)에서만'으로 변경. 일시적 실패(시세조회·일시적 거부)는 미기록→재시도.
  *주의*: DART 목록 API 는 접수일(날짜)만 제공하고 시각이 없어 '9시 경계' 정밀 필터 불가 →
  당일 9시 이후 공시 혼입을 피하려 전일(06-09)만 조회함.
- **2026-06-10** — 최근 필터통과 신호 탐색·체결 검증. 최근 2주(0527~0610) 필터통과 5건 중
  최신 거래가능 종목 = **알톤(123750, 06-01, 가치제고)**. 트레이더로 추종 매수 성공
  (6,604주 @ ~1,514, 주문 0000031018, `create_position`→pending_entry, 만료 0731).
  발견: (1) 043590 은 모의 개별제외 종목, (2) 모의 체결은 실시간 거래량 따라 점진 체결,
  (3) 모의는 체결/미체결 조회 미지원 → 잔고로만 확인. 검증용 다회 주문으로 모의계좌가
  지저분해짐 → **운영 전 모의계좌 시드 초기화 + `trading_state.db` 삭제 권장**.
- **2026-06-10** — 모의 체결의 LOB 유동성·시장충격 제약 확인(발행 10만주 미만 금지·실제틱
  연동 부분체결·상하한가 0.1 공식) → **부분/0 체결 대응으로 트레이더 보강**:
  · reconcile 진입 확정을 *주문일 다음 실행*(entry_dt<date)으로 미루고 **실제 체결수량**으로
    open 처리, 세션 종료 후 0체결은 rejected(슬롯해제).
  · process_exits 를 *due open + pending_exit* 대상 **잔여 보유수량 재매도(flat 까지 반복)**
    구조로 변경(매도 분할체결 대응).
  교훈(리포트용): 백테스트의 '전량 단일가 체결' 가정은 비현실적 — 소형주 신호는 모의/실거래
  에서 부분체결로 목표비중 미달 가능. 시장충격이 전략 실현수익에 영향.
- **2026-06-10** — 운영 배포. `trading_state.db` 삭제 + 모의계좌 초기화(사용자) → 클린 스타트.
  Windows 작업 스케줄러 `InsiderTrader` 등록(평일 08:30, 실제 `python.exe daily_runner.py`,
  작업폴더=프로젝트). 실제 python.exe 로 dry-run 검증 통과(로그 생성 OK). **첫 자동 실행
  2026-06-11 08:30.** 관리: `Disable-ScheduledTask` / `Enable-ScheduledTask` /
  `Unregister-ScheduledTask -TaskName InsiderTrader`, 즉시실행 `Start-ScheduledTask -TaskName InsiderTrader`.

## 9. 다음 단계 (Open Items)

- [x] 장중 `py kis_smoke_test.py --trade` 매수→매도 왕복 체결 확인 (2026-06-10 완료)
- [x] Phase 2: `signal_feed.py` — DARTClient 위 "오늘 신규 매수계획" 피드 + dedup
- [x] Phase 3: `state_store.py` — SQLite 포지션/처리공시 (종목당 활성 1개 불변식)
- [x] Phase 4: `trader.py` — 신호→매수(종목당 1개, state_store 게이트), 보유기간→매도, 사이징(평가자본 10%·10종목), 킬스위치
- [x] Phase 5: `daily_runner.py` — 프리오픈 진입점, logs/ 일자별 로그+summary
- [x] Windows 작업 스케줄러 등록: `InsiderTrader`, 매주 평일 **08:30** `python.exe daily_runner.py`
      (첫 실행 2026-06-11 08:30). 로그온 상태에서만 실행 / 미실행 시 다음날 lookback 으로 보완.
- [x] 로컬 상태 초기화: `trading_state.db` 삭제 + 모의계좌 시드 초기화(사용자) 완료.
- [ ] 첫 자동 실행(2026-06-11) 결과 확인: `logs/trading_20260611.log`, `logs/summary.log`,
      `Get-ScheduledTaskInfo -TaskName InsiderTrader` (LastTaskResult=0)
- [ ] 60일 후 청산 동작 최종 확인(첫 진입 종목 만료 시)
