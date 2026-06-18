# 개발 세션 기록 — 2026-06-09

DART 공시 신호 → KIS 모의투자 집행 자동매매 시스템 구축 (Claude Code 와의 작업 로그).
프로젝트 사양·진행상황의 정식 문서는 [PROJECT.md](PROJECT.md). 이 파일은 **대화 흐름과
의사결정 맥락**을 시간순으로 남긴 핸드오프 노트다.

---

## 0. 출발점

- 사용자가 기존 백테스트 코드 [insider_plan_strategy.py](insider_plan_strategy.py)를 보유.
  - 신호: `임원·주요주주특정증권등거래계획보고서`(선행 공시) → 매수 계획 추출
  - 청산 신호(백테스트): `소유상황보고서`(실제 집행 확인) 또는 보유기간
  - DART XML 을 `ACODE`/`AUNIT` 속성으로 파싱(`MDF_MT`, `STR_STK_CNT`, `ACI_AMT2`,
    `MDF_STR_DT/END_DT`).
- 목표: 이 백테스트를 **실시간 모의 집행 시스템**으로 전환 (DART 신호 → KIS 모의 주문).

---

## 1. 초기 설계 결정 (질문→답변)

세 가지 갈림길을 사용자에게 물어 확정:

| 항목 | 선택 |
|---|---|
| 실행 주기 | **EOD 배치** (이후 §5에서 *프리오픈*으로 보정) |
| 청산 규칙 | **고정 보유기간** |
| 초기 구현 범위 | **KIS 실행 계층 우선** |

---

## 2. Phase 1 — KIS 모의 실행 계층

생성: `config.py`, `kis_client.py`, `kis_smoke_test.py`, `.env.example`, `.gitignore`.

- `config.py`: `.env` 직접 파싱(python-dotenv 불필요), `KISConfig`가 모의/실전 도메인 선택.
- `kis_client.py`: 토큰 발급/디스크 캐싱, 현재가, 잔고/현금, 현금주문(매수·매도, 해시키),
  당일체결 조회. 모의 tr_id(`VTTC…`) 자동 선택.
- 환경: Python 은 `py` 런처로 실행(`python`/`python3` 는 MS Store 스텁).

### 막힌 지점과 해결
- 사용자가 `.env` 채운 뒤 **잔고조회 HTTP 500** 발생.
  - 진단: `raise_for_status` 가 본문을 버려서 원인 은폐 → 임시 진단 스크립트로 본문 확인.
  - **근본 원인**: `EGW00201 초당 거래건수 초과` (KIS 모의 게이트웨이의 공격적 유량제한,
    첫 호출에도 종종 발생).
  - **해결**: (a) 호출 간 최소 간격 스로틀 `_min_interval`(모의 0.3s), (b) GET 5xx 자동
    재시도(최대 3회 백오프), (c) 오류 본문 로깅. POST 주문은 중복체결 방지 위해 재시도 안 함.
- **콘솔 인코딩**: Windows cp949 콘솔에서 이모지(✅) 인코딩 에러 → 스크립트에서 stdout/stderr
  를 UTF-8 로 reconfigure.

### 검증 결과 (읽기 전용)
- 토큰 OK · 잔고 ₩10,000,000(시드) · 현재가(삼성전자 322,000) 정상.
- ⚠️ **매매 왕복(`--trade`)은 미검증** — 장 시간(09:00~15:30)에만 체결되어 보류.

---

## 3. Phase 2 — 신호 피드

생성: `signal_feed.py` (기존 `DARTClient`/파서/필터 재사용하는 얇은 계층).

- `get_new_buy_plans(date, seen_rcept_nos)` / `get_buy_plans_range(...)` — dedup + 유니버스 필터.
- 유니버스 필터(설정 on/off): 특정증권 `보통주` + 거래목적 `가치제고`.
- **검증**(20250407~09): 거래계획 14건 → 매수 8건 → 필터 후 6건. 필터 ON/OFF 모두 정상.
- **관찰**: 같은 종목·같은 날 복수 임원이 각각 공시(한성크린텍·셀트리온 각 3건).

---

## 4. Phase 3 — 상태 저장소 + 핵심 포지션 규칙

생성: `state_store.py` (SQLite, 외부 의존 없음).

- 사용자 결정(중요): **종목당 활성 포지션 1개.** 같은 종목의 추가 신호는 전부 무시하고,
  보유기간 만료·청산 전까지 재진입 불가. **거래규모를 신호강도로 쓰지 않음**(물타기/불타기 없음).
  근거: 임원 거래금액을 고려하지 않으므로 신호 수만으로 더 살 정당성이 없음 + 집중 회피.
- 구현: `processed_filings`(rcept_no dedup) + `positions`(상태머신
  `pending_entry→open→pending_exit→closed`). 불변식은 `create_position` 이
  `has_active_position` 으로 강제(중복 시 등록 거부).
- **자기검증 전부 통과**: dedup · 중복신호 차단 · 만료 청산 조회 · 청산 후 재진입.

---

## 5. Phase 4 — 트레이더 + Phase 5 — 일일 실행기 + 사이클 보정

생성: `trader.py`, `daily_runner.py`.

### 운영 파라미터 (사용자 = 백테스트 최적값으로 확정)
- 보유기간 **60일(달력)**, 사이징 **MTM 평가자본의 10%**(초기자본 아님 — 백테스트
  `sizing="equity"` 와 동일), 동시 보유 **최대 10종목**, **시장가** 주문.
- 사이징 질문 답변: "10%"는 *현재 평가자본(현금+보유시가)* 기준. 10%×10슬롯 → 가득 차면 ≈100% 투자.

### trader.run_eod 순서
`reconcile`(체결동기화) → `process_exits`(60일 만료 매도) → `process_signals`(신규 매수).

### 사용자 요청 3건 반영
1. **현금 고갈 안전**: 진입액이 1주 미만이면 크래시 없이 포기(forfeit). 검증 완료.
2. **실제 체결가 사용**: 주문 시점엔 호가 추정치(`pending_entry`), 이후 `reconcile` 이
   잔고 실제 평단(`pchs_avg_pric`)·실제 수량(`hldg_qty`)으로 덮어쓰고 보유기간 기산일을
   실제 진입일로 재설정. 청산가는 체결내역(`ccld`) 실제값.
3. **심야 공시 누락 방지 (사이클 보정)**: EOD(마감 후) → **프리오픈(장 시작 전)** 전환.
   매 실행 시 `[today-4, today]` 구간을 재조회하고 `rcept_no` dedup → 각 공시를 **접수 후
   첫 장 시가에 한 번만** 진입(주말·공휴일 자동 커버).

### 중복 차단 2중화
배치 내 중복은 `acted` 집합, 영속 중복은 `state_store` 가 차단.

### 검증 (dry-run, 주문/DB변경 없음)
- 20250409: 신호 6건(한성크린텍·셀트리온 각 3) → **종목당 1건만 진입 2건**, 사이징 ≈₩1M 정상.
- 20260609(실데이터, 최근 4일): 12건 → 유니버스 1건(웰킵스하이텍) 매수 예정, ₩1M, 만료 20260808.
- `daily_runner.py`: logs/trading_YYYYMMDD.log + logs/summary.log 기록 확인.

---

## 6. 최종 산출물

| 파일 | 역할 |
|---|---|
| `config.py` | `.env` 로더 / KIS·DART 설정 |
| `kis_client.py` | KIS 모의 API (토큰·시세·잔고·주문·체결, 스로틀+재시도) |
| `kis_smoke_test.py` | Phase 1 인수 테스트 |
| `signal_feed.py` | DART 신규 매수계획 피드 (dedup·유니버스 필터) |
| `state_store.py` | SQLite 포지션/dedup (종목당 활성 1개 강제) |
| `trader.py` | 오케스트레이션 (reconcile→청산→진입) |
| `daily_runner.py` | 프리오픈 진입점 + 로깅 (운영 진입점) |
| `PROJECT.md` | 사양·진행 정식 문서 |
| `insider_plan_strategy.py` | (기존) 백테스트 — 신호 정의 원본 |

전 모듈 컴파일 클린(SyntaxWarning 0).

---

## 7. 남은 일 (다음 세션 — 사용자가 내일 진행 예정)

1. **`kis_client` 매매 동작 확인** ← 사용자가 먼저 할 일.
   - `py kis_smoke_test.py --trade` (장중 09:00~15:30 KST). 삼성전자 1주 매수→매도 왕복 체결 확인.
2. **Windows 작업 스케줄러 등록**: 매주 평일 08:30 `py daily_runner.py` (장 시작 전).
   - `schtasks` 명령은 PROJECT.md §6 참조.
3. **장중 실거래(모의) 검증**: `py daily_runner.py` 1회 → 익일 `reconcile` 체결확정 →
   60일 후 매도까지 추적.

### 제안(미구현, 사용자 선택 대기)
- `status` 명령: DB의 현재 보유 포지션·실현 손익 출력.
- 백필 모드: 과거 일자부터 시스템 시드.

---

## 8. 운영 메모

- 실행: 항상 `py` 런처. 모든 스크립트에 `--dry-run`(또는 읽기 전용) 점검 모드 존재.
- 보안: `.env`, `.kis_token.json`, `*.db` 는 `.gitignore` 처리.
  ⚠️ `.env.example` 에 실제 키가 들어가 있음 → 공유 전 placeholder 로 되돌릴 것.
- KIS 모의계좌: (계좌번호는 `.env` 의 `KIS_CANO` 참조), 시드 ₩10,000,000, `KIS_MOCK=1`.
