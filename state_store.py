"""
상태 저장소 (Phase 3) — 포지션과 처리완료 공시를 SQLite 에 영속화한다.

두 가지 책임:
  1. dedup: 이미 평가한 거래계획 공시(rcept_no)를 기록 → 재처리 방지.
  2. 포지션 게이트키퍼: 종목당 활성 포지션은 하나만. 트레이더는 주문 전
     has_active_position(stock_code) 로 '이미 보유/주문중인지'를 확인한다.
     활성(미청산) 동안 같은 종목의 신규 신호는 모두 무시된다.

포지션 상태(status) 흐름:
    pending_entry → open → pending_exit → closed
                  └→ rejected (주문 실패/거부)
활성 상태 = (pending_entry, open, pending_exit). 이 동안 신규 신호 차단.
"""

from __future__ import annotations

import sqlite3
from dataclasses import dataclass, fields
from datetime import datetime
from pathlib import Path
from typing import Optional

from config import BASE_DIR

DEFAULT_DB = BASE_DIR / "trading_state.db"
ACTIVE_STATUSES = ("pending_entry", "open", "pending_exit")


def _today() -> str:
    return datetime.now().strftime("%Y%m%d")


@dataclass
class Position:
    stock_code: str
    corp_name: str
    signal_rcept_no: str          # 진입 근거가 된 거래계획 공시 접수번호
    signal_dt: str                # 공시 접수일 YYYYMMDD
    planned_exit_dt: str          # 고정 보유기간 만료일 YYYYMMDD
    status: str = "pending_entry"
    entry_dt: Optional[str] = None
    entry_qty: Optional[int] = None
    entry_price: Optional[float] = None
    exit_dt: Optional[str] = None
    exit_qty: Optional[int] = None
    exit_price: Optional[float] = None
    pnl_pct: Optional[float] = None
    kis_entry_order_no: Optional[str] = None
    kis_exit_order_no: Optional[str] = None
    created_at: Optional[str] = None
    updated_at: Optional[str] = None
    id: Optional[int] = None


_POSITION_FIELDS = [f.name for f in fields(Position)]


class StateStore:
    def __init__(self, db_path: "str | Path" = DEFAULT_DB):
        self.db_path = str(db_path)
        self.conn = sqlite3.connect(self.db_path)
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA journal_mode=WAL")
        self._init_schema()

    def close(self) -> None:
        self.conn.close()

    def __enter__(self) -> "StateStore":
        return self

    def __exit__(self, *exc) -> None:
        self.close()

    # ------------------------------------------------------------------ #
    def _init_schema(self) -> None:
        self.conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS processed_filings (
                rcept_no   TEXT PRIMARY KEY,
                stock_code TEXT,
                corp_name  TEXT,
                seen_dt    TEXT
            );

            CREATE TABLE IF NOT EXISTS positions (
                id                 INTEGER PRIMARY KEY AUTOINCREMENT,
                stock_code         TEXT NOT NULL,
                corp_name          TEXT,
                signal_rcept_no    TEXT,
                signal_dt          TEXT,
                planned_exit_dt    TEXT,
                status             TEXT NOT NULL,
                entry_dt           TEXT,
                entry_qty          INTEGER,
                entry_price        REAL,
                exit_dt            TEXT,
                exit_qty           INTEGER,
                exit_price         REAL,
                pnl_pct            REAL,
                kis_entry_order_no TEXT,
                kis_exit_order_no  TEXT,
                created_at         TEXT,
                updated_at         TEXT
            );

            CREATE INDEX IF NOT EXISTS idx_positions_status
                ON positions(status);
            CREATE INDEX IF NOT EXISTS idx_positions_stock_status
                ON positions(stock_code, status);
            """
        )
        self.conn.commit()

    # ------------------------------------------------------------------ #
    #  공시 dedup
    # ------------------------------------------------------------------ #
    def mark_filing_processed(
        self,
        rcept_no: str,
        stock_code: str = "",
        corp_name: str = "",
        seen_dt: Optional[str] = None,
    ) -> None:
        self.conn.execute(
            "INSERT OR IGNORE INTO processed_filings(rcept_no, stock_code, corp_name, seen_dt) "
            "VALUES (?,?,?,?)",
            (rcept_no, stock_code, corp_name, seen_dt or _today()),
        )
        self.conn.commit()

    def is_filing_processed(self, rcept_no: str) -> bool:
        cur = self.conn.execute(
            "SELECT 1 FROM processed_filings WHERE rcept_no=? LIMIT 1", (rcept_no,)
        )
        return cur.fetchone() is not None

    def processed_rcept_nos(self) -> set[str]:
        cur = self.conn.execute("SELECT rcept_no FROM processed_filings")
        return {row["rcept_no"] for row in cur.fetchall()}

    # ------------------------------------------------------------------ #
    #  포지션 게이트키퍼
    # ------------------------------------------------------------------ #
    def has_active_position(self, stock_code: str) -> bool:
        """종목에 미청산(활성) 포지션이 있으면 True → 신규 신호 차단 대상."""
        placeholders = ",".join("?" * len(ACTIVE_STATUSES))
        cur = self.conn.execute(
            f"SELECT 1 FROM positions WHERE stock_code=? AND status IN ({placeholders}) LIMIT 1",
            (stock_code, *ACTIVE_STATUSES),
        )
        return cur.fetchone() is not None

    def get_active_position(self, stock_code: str) -> Optional[Position]:
        placeholders = ",".join("?" * len(ACTIVE_STATUSES))
        cur = self.conn.execute(
            f"SELECT * FROM positions WHERE stock_code=? AND status IN ({placeholders}) "
            f"ORDER BY id DESC LIMIT 1",
            (stock_code, *ACTIVE_STATUSES),
        )
        row = cur.fetchone()
        return self._row_to_position(row) if row else None

    # ------------------------------------------------------------------ #
    #  포지션 생성 / 갱신
    # ------------------------------------------------------------------ #
    def create_position(self, pos: Position) -> Optional[int]:
        """
        신규 포지션 등록. 같은 종목에 활성 포지션이 이미 있으면 거부(None 반환).
        '종목당 활성 포지션 1개' 불변식을 여기서 강제한다.
        """
        if self.has_active_position(pos.stock_code):
            return None
        now = datetime.now().isoformat(timespec="seconds")
        cur = self.conn.execute(
            """
            INSERT INTO positions
                (stock_code, corp_name, signal_rcept_no, signal_dt, planned_exit_dt,
                 status, entry_dt, entry_qty, entry_price,
                 kis_entry_order_no, created_at, updated_at)
            VALUES (?,?,?,?,?,?,?,?,?,?,?,?)
            """,
            (pos.stock_code, pos.corp_name, pos.signal_rcept_no, pos.signal_dt,
             pos.planned_exit_dt, pos.status, pos.entry_dt, pos.entry_qty,
             pos.entry_price, pos.kis_entry_order_no, now, now),
        )
        self.conn.commit()
        return cur.lastrowid

    def _update(self, pos_id: int, **fields_) -> None:
        fields_["updated_at"] = datetime.now().isoformat(timespec="seconds")
        cols = ", ".join(f"{k}=?" for k in fields_)
        self.conn.execute(
            f"UPDATE positions SET {cols} WHERE id=?",
            (*fields_.values(), pos_id),
        )
        self.conn.commit()

    def set_entry_filled(
        self, pos_id: int, entry_dt: str, qty: int, price: float,
        order_no: Optional[str] = None,
    ) -> None:
        """매수 체결 확정 → status=open."""
        upd = dict(status="open", entry_dt=entry_dt, entry_qty=qty, entry_price=price)
        if order_no is not None:
            upd["kis_entry_order_no"] = order_no
        self._update(pos_id, **upd)

    def mark_exit_pending(self, pos_id: int, order_no: Optional[str] = None) -> None:
        upd = dict(status="pending_exit")
        if order_no is not None:
            upd["kis_exit_order_no"] = order_no
        self._update(pos_id, **upd)

    def set_exit_filled(
        self, pos_id: int, exit_dt: str, qty: int, price: float,
        pnl_pct: Optional[float] = None, order_no: Optional[str] = None,
    ) -> None:
        """매도 체결 확정 → status=closed."""
        upd = dict(status="closed", exit_dt=exit_dt, exit_qty=qty,
                   exit_price=price, pnl_pct=pnl_pct)
        if order_no is not None:
            upd["kis_exit_order_no"] = order_no
        self._update(pos_id, **upd)

    def set_status(self, pos_id: int, status: str) -> None:
        self._update(pos_id, status=status)

    # ------------------------------------------------------------------ #
    #  조회
    # ------------------------------------------------------------------ #
    def positions_due_for_exit(self, today: Optional[str] = None) -> list[Position]:
        """보유기간이 만료된 open 포지션 목록 (planned_exit_dt <= today)."""
        today = today or _today()
        cur = self.conn.execute(
            "SELECT * FROM positions WHERE status='open' AND planned_exit_dt<=? "
            "ORDER BY planned_exit_dt",
            (today,),
        )
        return [self._row_to_position(r) for r in cur.fetchall()]

    def list_positions(self, status: Optional[str] = None) -> list[Position]:
        if status:
            cur = self.conn.execute(
                "SELECT * FROM positions WHERE status=? ORDER BY id", (status,)
            )
        else:
            cur = self.conn.execute("SELECT * FROM positions ORDER BY id")
        return [self._row_to_position(r) for r in cur.fetchall()]

    # ------------------------------------------------------------------ #
    @staticmethod
    def _row_to_position(row: sqlite3.Row) -> Position:
        data = {k: row[k] for k in row.keys() if k in _POSITION_FIELDS}
        return Position(**data)


# ---------------------------------------------------------------------------
# 자기검증 (외부 의존 없음) — py state_store.py
# ---------------------------------------------------------------------------
if __name__ == "__main__":
    import sys
    import tempfile

    for _s in (sys.stdout, sys.stderr):
        try:
            _s.reconfigure(encoding="utf-8")
        except (AttributeError, ValueError):
            pass

    tmp = Path(tempfile.gettempdir()) / "state_store_selftest.db"
    if tmp.exists():
        tmp.unlink()

    store = StateStore(tmp)
    print("=" * 56)
    print("  state_store 자기검증")
    print("=" * 56)

    # 1) dedup
    store.mark_filing_processed("20250409000001", "068270", "셀트리온")
    assert store.is_filing_processed("20250409000001")
    assert not store.is_filing_processed("99999999999999")
    print("✅ 공시 dedup OK  ·  처리완료:", store.processed_rcept_nos())

    # 2) 포지션 생성 + 종목당 1개 불변식
    p = Position(stock_code="068270", corp_name="셀트리온",
                 signal_rcept_no="20250409000001", signal_dt="20250409",
                 planned_exit_dt="20250509")
    pid = store.create_position(p)
    assert pid is not None
    assert store.has_active_position("068270")
    print(f"✅ 포지션 생성 OK  ·  id={pid}, 활성 여부={store.has_active_position('068270')}")

    dup = store.create_position(Position(
        stock_code="068270", corp_name="셀트리온(중복신호)",
        signal_rcept_no="20250409000002", signal_dt="20250409",
        planned_exit_dt="20250509"))
    assert dup is None
    print("✅ 중복 신호 차단 OK  ·  같은 종목 2번째 create_position →", dup)

    # 3) 체결 → 보유기간 만료 → 청산
    store.set_entry_filled(pid, entry_dt="20250410", qty=10, price=163100.0, order_no="A1")
    assert store.has_active_position("068270")
    due = store.positions_due_for_exit(today="20250510")
    assert len(due) == 1 and due[0].id == pid
    print(f"✅ 만료 청산 대상 조회 OK  ·  {due[0].stock_code} 보유만료 {due[0].planned_exit_dt}")

    store.set_exit_filled(pid, exit_dt="20250510", qty=10, price=170000.0,
                          pnl_pct=4.13, order_no="B1")
    assert not store.has_active_position("068270")
    print("✅ 청산 OK  ·  closed 후 활성 여부:", store.has_active_position("068270"))

    # 4) 청산 후 같은 종목 신규 신호 다시 진입 가능
    pid2 = store.create_position(Position(
        stock_code="068270", corp_name="셀트리온(재진입)",
        signal_rcept_no="20250601000001", signal_dt="20250601",
        planned_exit_dt="20250701"))
    assert pid2 is not None and pid2 != pid
    print(f"✅ 청산 후 재진입 가능 OK  ·  새 id={pid2}")

    print("\n  [전체 포지션]")
    for pos in store.list_positions():
        print(f"   id={pos.id} {pos.stock_code} {pos.status:<13} "
              f"진입 {pos.entry_dt} 청산 {pos.exit_dt} pnl {pos.pnl_pct}")

    store.close()
    tmp.unlink()
    print("\n✅ 자기검증 전부 통과")
