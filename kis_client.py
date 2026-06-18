"""
한국투자증권(KIS) Open API 클라이언트 — 모의투자 전용으로 기본 설정.

제공 기능 (Phase 1 실행 계층):
  - OAuth 토큰 발급/캐싱 (디스크에 저장해 24h 재사용, 1분당 1회 발급 제한 회피)
  - 현재가 조회        inquire-price        (FHKST01010100)
  - 잔고/현금 조회     inquire-balance      (VTTC8434R / TTTC8434R)
  - 현금 주문(매수/매도) order-cash           (VTTC0802U·VTTC0801U / TTTC…)
  - 당일 체결 조회     inquire-daily-ccld   (VTTC8001R / TTTC8001R)

주의:
  - 모의투자(mock=True)는 실제 장중에만 체결되며 지연·모의 체결을 사용한다.
  - 모든 금액/수량 파라미터는 문자열로 전송한다(KIS 규격).

의존: pip install requests
"""

from __future__ import annotations

import json
import logging
import time
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Optional

import requests

from config import KISConfig, BASE_DIR

logger = logging.getLogger(__name__)

_TOKEN_CACHE = BASE_DIR / ".kis_token.json"


@dataclass
class OrderResult:
    """주문 응답 요약"""
    success: bool
    order_no: str          # ODNO (주문번호)
    org_no: str            # KRX_FWDG_ORD_ORGNO
    message: str
    raw: dict


class KISClient:
    # tr_id 모음: (모의, 실전)
    _TR_ORDER_BUY = ("VTTC0802U", "TTTC0802U")
    _TR_ORDER_SELL = ("VTTC0801U", "TTTC0801U")
    _TR_BALANCE = ("VTTC8434R", "TTTC8434R")
    _TR_CCLD = ("VTTC8001R", "TTTC8001R")
    _TR_PRICE = ("FHKST01010100", "FHKST01010100")

    def __init__(self, cfg: Optional[KISConfig] = None):
        self.cfg = cfg or KISConfig.from_env()
        self.session = requests.Session()
        self._token: Optional[str] = None
        self._token_expiry: float = 0.0
        # KIS 유량제한: 모의투자는 초당 호출이 매우 빡빡(EGW00201). 호출 간 최소 간격 확보.
        self._min_interval = 0.5 if self.cfg.mock else 0.06
        self._last_request_ts = 0.0

    @staticmethod
    def _is_rate_limited(data: dict) -> bool:
        """EGW00201(초당 거래건수 초과) 응답인지 — 게이트웨이 거부=주문 미접수 확정."""
        if (data or {}).get("msg_cd") == "EGW00201":
            return True
        msg = (data or {}).get("msg1", "") or ""
        return "초당 거래건수" in msg

    def _throttle(self) -> None:
        """직전 요청과의 간격이 _min_interval 미만이면 대기 (유량제한 예방)."""
        gap = time.time() - self._last_request_ts
        if gap < self._min_interval:
            time.sleep(self._min_interval - gap)
        self._last_request_ts = time.time()

    # ------------------------------------------------------------------ #
    #  인증
    # ------------------------------------------------------------------ #
    def _tr(self, pair: tuple[str, str]) -> str:
        """모의/실전 환경에 맞는 tr_id 선택"""
        return pair[0] if self.cfg.mock else pair[1]

    def _load_cached_token(self) -> bool:
        if not _TOKEN_CACHE.exists():
            return False
        try:
            data = json.loads(_TOKEN_CACHE.read_text(encoding="utf-8"))
        except (json.JSONDecodeError, OSError):
            return False
        # 환경(모의/실전)과 앱키가 같을 때만 재사용
        if data.get("app_key") != self.cfg.app_key or data.get("mock") != self.cfg.mock:
            return False
        # 만료 60초 전이면 무효 처리
        if data.get("expiry", 0) - 60 <= time.time():
            return False
        self._token = data.get("token")
        self._token_expiry = data.get("expiry", 0)
        return bool(self._token)

    def _save_cached_token(self) -> None:
        try:
            _TOKEN_CACHE.write_text(
                json.dumps({
                    "token": self._token,
                    "expiry": self._token_expiry,
                    "app_key": self.cfg.app_key,
                    "mock": self.cfg.mock,
                }),
                encoding="utf-8",
            )
        except OSError as e:
            logger.warning("토큰 캐시 저장 실패: %s", e)

    def ensure_token(self) -> str:
        """유효한 access_token 반환 (캐시 → 신규 발급 순)."""
        if self._token and self._token_expiry - 60 > time.time():
            return self._token
        if self._load_cached_token():
            logger.info("KIS 토큰 캐시 재사용 (만료 %s)",
                        datetime.fromtimestamp(self._token_expiry))
            return self._token  # type: ignore[return-value]

        url = f"{self.cfg.base_url}/oauth2/tokenP"
        body = {
            "grant_type": "client_credentials",
            "appkey": self.cfg.app_key,
            "appsecret": self.cfg.app_secret,
        }
        resp = self.session.post(url, json=body, timeout=15)
        resp.raise_for_status()
        data = resp.json()
        token = data.get("access_token")
        if not token:
            raise RuntimeError(f"토큰 발급 실패: {data}")
        self._token = token
        # expires_in(초) 기준 만료시각 계산 (보통 86400)
        self._token_expiry = time.time() + float(data.get("expires_in", 86400))
        self._save_cached_token()
        logger.info("KIS 토큰 신규 발급 완료")
        return token

    def _hashkey(self, body: dict) -> str:
        """주문 본문 해시키 발급"""
        url = f"{self.cfg.base_url}/uapi/hashkey"
        headers = {
            "content-type": "application/json; charset=utf-8",
            "appkey": self.cfg.app_key,
            "appsecret": self.cfg.app_secret,
        }
        self._throttle()
        resp = self.session.post(url, headers=headers, data=json.dumps(body), timeout=15)
        resp.raise_for_status()
        return resp.json().get("HASH", "")

    def _headers(self, tr_id: str, *, hashkey: Optional[str] = None) -> dict:
        h = {
            "content-type": "application/json; charset=utf-8",
            "authorization": f"Bearer {self.ensure_token()}",
            "appkey": self.cfg.app_key,
            "appsecret": self.cfg.app_secret,
            "tr_id": tr_id,
            "custtype": "P",
        }
        if hashkey:
            h["hashkey"] = hashkey
        return h

    _MAX_RETRY = 3

    def _get_json(self, path: str, tr_id: str, params: dict) -> dict:
        """
        GET 요청 + JSON 파싱.

        KIS 게이트웨이는 정상 요청에도 간헐적으로 5xx(특히 토큰 발급 직후)를
        반환한다. 5xx 에 한해 짧은 백오프로 재시도한다. GET 은 멱등이라 안전.
        """
        url = f"{self.cfg.base_url}{path}"
        endpoint = path.rsplit("/", 1)[-1]
        last_text = ""
        for attempt in range(1, self._MAX_RETRY + 1):
            try:
                self._throttle()
                resp = self.session.get(url, headers=self._headers(tr_id),
                                        params=params, timeout=15)
            except requests.RequestException as e:
                last_text = str(e)
                logger.warning("KIS GET %s 통신오류 (재시도 %d/%d): %s",
                               endpoint, attempt, self._MAX_RETRY, e)
                time.sleep(0.5 * attempt)
                continue
            if resp.status_code < 500:
                try:
                    return resp.json()
                except ValueError:
                    return {}
            last_text = resp.text[:300]
            logger.warning("KIS GET %s → HTTP %d (재시도 %d/%d): %s",
                           endpoint, resp.status_code, attempt, self._MAX_RETRY, last_text)
            time.sleep(0.5 * attempt)
        logger.error("KIS GET %s 재시도 소진: %s", endpoint, last_text)
        return {}

    # ------------------------------------------------------------------ #
    #  시세
    # ------------------------------------------------------------------ #
    def get_price(self, stock_code: str) -> Optional[int]:
        """현재가(원) 조회. 실패 시 None."""
        data = self._get_json(
            "/uapi/domestic-stock/v1/quotations/inquire-price",
            self._tr(self._TR_PRICE),
            {"FID_COND_MRKT_DIV_CODE": "J", "FID_INPUT_ISCD": stock_code},
        )
        if data.get("rt_cd") != "0":
            logger.warning("현재가 조회 실패 (%s): %s", stock_code, data.get("msg1"))
            return None
        price = data.get("output", {}).get("stck_prpr")
        return int(price) if price else None

    # ------------------------------------------------------------------ #
    #  잔고
    # ------------------------------------------------------------------ #
    def get_balance(self) -> dict:
        """
        잔고 조회 → {"holdings": [...], "summary": {...}} 반환.
        holdings: 보유종목 리스트(output1), summary: 예수금 등(output2 첫 행).
        """
        data = self._get_json(
            "/uapi/domestic-stock/v1/trading/inquire-balance",
            self._tr(self._TR_BALANCE),
            {
                "CANO": self.cfg.cano,
                "ACNT_PRDT_CD": self.cfg.acnt_prdt_cd,
                "AFHR_FLPR_YN": "N",
                "OFL_YN": "",
                "INQR_DVSN": "02",
                "UNPR_DVSN": "01",
                "FUND_STTL_ICLD_YN": "N",
                "FNCG_AMT_AUTO_RDPT_YN": "N",
                "PRCS_DVSN": "00",
                "CTX_AREA_FK100": "",
                "CTX_AREA_NK100": "",
            },
        )
        if data.get("rt_cd") != "0":
            logger.warning("잔고 조회 실패: %s", data.get("msg1"))
            return {"holdings": [], "summary": {}}
        holdings = [h for h in data.get("output1", []) if int(h.get("hldg_qty", 0) or 0) > 0]
        summary = (data.get("output2") or [{}])[0]
        return {"holdings": holdings, "summary": summary}

    def cash_available(self) -> int:
        """주문 가능 현금(예수금, 원) — D+2 예수금 기준."""
        summary = self.get_balance()["summary"]
        # prvs_rcdl_excc_amt: 가수도정산금액(주문가능현금에 가까움), dnca_tot_amt: 예수금총액
        for key in ("prvs_rcdl_excc_amt", "dnca_tot_amt"):
            val = summary.get(key)
            if val is not None:
                return int(float(val))
        return 0

    # ------------------------------------------------------------------ #
    #  주문
    # ------------------------------------------------------------------ #
    def order_cash(
        self,
        stock_code: str,
        qty: int,
        side: str,                 # "buy" | "sell"
        order_type: str = "01",    # "00"=지정가, "01"=시장가
        price: int = 0,
    ) -> OrderResult:
        """현금 매수/매도 주문."""
        if side not in ("buy", "sell"):
            raise ValueError("side 는 'buy' 또는 'sell' 이어야 합니다.")
        if qty <= 0:
            raise ValueError("주문 수량은 1 이상이어야 합니다.")

        tr_pair = self._TR_ORDER_BUY if side == "buy" else self._TR_ORDER_SELL
        tr_id = self._tr(tr_pair)

        body = {
            "CANO": self.cfg.cano,
            "ACNT_PRDT_CD": self.cfg.acnt_prdt_cd,
            "PDNO": stock_code,
            "ORD_DVSN": order_type,
            "ORD_QTY": str(int(qty)),
            "ORD_UNPR": str(int(price)) if order_type == "00" else "0",
        }
        url = f"{self.cfg.base_url}/uapi/domestic-stock/v1/trading/order-cash"
        # 주문(POST)은 멱등이 아니라 일반적으로 재시도하지 않는다(중복 체결 위험).
        # 단, EGW00201(초당 거래건수 초과)은 '게이트웨이 거부 = 주문 미접수'가 확정이므로
        # 이 경우에 한해 재전송해도 중복체결 위험이 없다 → 선별 재시도.
        data: dict = {}
        for attempt in range(1, self._MAX_RETRY + 1):
            hashkey = self._hashkey(body)
            self._throttle()
            resp = self.session.post(url, headers=self._headers(tr_id, hashkey=hashkey),
                                     data=json.dumps(body), timeout=15)
            try:
                data = resp.json()
            except ValueError:
                data = {}
            if data.get("rt_cd") == "0":
                break
            if self._is_rate_limited(data):
                logger.warning("주문 유량제한(EGW00201) 재시도 %d/%d: %s %s x%d",
                               attempt, self._MAX_RETRY, side, stock_code, qty)
                time.sleep(0.6 * attempt)
                continue
            # 유량제한이 아닌 실패는 즉시 중단 (재시도하면 중복체결 위험)
            if resp.status_code >= 400 and not data:
                logger.error("[주문 HTTP %d] %s %s x%d: %s",
                             resp.status_code, side, stock_code, qty, resp.text[:300])
            break

        ok = data.get("rt_cd") == "0"
        out = data.get("output", {}) or {}
        if not ok:
            logger.warning("[주문 실패] %s %s x%d: %s", side, stock_code, qty, data.get("msg1"))
        return OrderResult(
            success=ok,
            order_no=out.get("ODNO", ""),
            org_no=out.get("KRX_FWDG_ORD_ORGNO", ""),
            message=data.get("msg1", ""),
            raw=data,
        )

    def buy(self, stock_code: str, qty: int, order_type: str = "01", price: int = 0) -> OrderResult:
        return self.order_cash(stock_code, qty, "buy", order_type, price)

    def sell(self, stock_code: str, qty: int, order_type: str = "01", price: int = 0) -> OrderResult:
        return self.order_cash(stock_code, qty, "sell", order_type, price)

    # ------------------------------------------------------------------ #
    #  체결 조회
    # ------------------------------------------------------------------ #
    def get_daily_ccld(self, start_date: str, end_date: str) -> list[dict]:
        """당일/기간 체결 내역 조회 (start_date·end_date: YYYYMMDD)."""
        data = self._get_json(
            "/uapi/domestic-stock/v1/trading/inquire-daily-ccld",
            self._tr(self._TR_CCLD),
            {
                "CANO": self.cfg.cano,
                "ACNT_PRDT_CD": self.cfg.acnt_prdt_cd,
                "INQR_STRT_DT": start_date,
                "INQR_END_DT": end_date,
                "SLL_BUY_DVSN_CD": "00",   # 00=전체
                "INQR_DVSN": "00",
                "PDNO": "",
                "CCLD_DVSN": "00",         # 00=전체
                "ORD_GNO_BRNO": "",
                "ODNO": "",
                "INQR_DVSN_3": "00",
                "INQR_DVSN_1": "",
                "CTX_AREA_FK100": "",
                "CTX_AREA_NK100": "",
            },
        )
        if data.get("rt_cd") != "0":
            logger.warning("체결 조회 실패: %s", data.get("msg1"))
            return []
        return data.get("output1", []) or []
