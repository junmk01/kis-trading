"""
설정 로더 — .env 파일과 환경변수에서 자격증명/파라미터를 읽는다.

python-dotenv 의존성 없이 동작하도록 .env 를 직접 파싱한다.
환경변수가 이미 설정돼 있으면 .env 값보다 우선한다.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent
ENV_PATH = BASE_DIR / ".env"


def _load_env_file(path: Path) -> None:
    """.env 파일을 읽어 os.environ 에 채운다(기존 환경변수는 덮어쓰지 않음)."""
    if not path.exists():
        return
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, val = line.partition("=")
        key, val = key.strip(), val.strip().strip('"').strip("'")
        os.environ.setdefault(key, val)


_load_env_file(ENV_PATH)


def _require(key: str) -> str:
    val = os.environ.get(key, "").strip()
    if not val or val.startswith("여기에"):
        raise RuntimeError(
            f"환경변수 {key} 가 설정되지 않았습니다. "
            f".env.example 을 .env 로 복사한 뒤 값을 채우세요."
        )
    return val


@dataclass(frozen=True)
class KISConfig:
    app_key: str
    app_secret: str
    cano: str
    acnt_prdt_cd: str
    mock: bool

    @property
    def base_url(self) -> str:
        # 모의투자 / 실전투자 도메인
        return (
            "https://openapivts.koreainvestment.com:29443"
            if self.mock
            else "https://openapi.koreainvestment.com:9443"
        )

    @classmethod
    def from_env(cls) -> "KISConfig":
        return cls(
            app_key=_require("KIS_APP_KEY"),
            app_secret=_require("KIS_APP_SECRET"),
            cano=_require("KIS_CANO"),
            acnt_prdt_cd=os.environ.get("KIS_ACNT_PRDT_CD", "01").strip(),
            mock=os.environ.get("KIS_MOCK", "1").strip() != "0",
        )


def dart_api_key() -> str:
    return _require("DART_API_KEY")
