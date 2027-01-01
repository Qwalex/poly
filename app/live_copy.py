"""Реальная (живая) копитрейдинг-торговля на Polymarket CLOB V2 по белому списку лидеров.

Изолирована от бумажных баз (собственная БД live_copy.sqlite).
Жёсткие предохранители:
- Торгует ТОЛЬКО белый список Счёта 1: ComTruise (paper-23). Прежние лидеры
  wangyou1288 и fountaim с 01.01.2027 не копируются; их закрытые сделки остаются в истории.
- Размер входа — от всего свободного баланса кошелька Счёта 1; кто раньше прислал сигнал, тот занимает остаток. `budget` — база PnL/ROI.
- Идемпотентность по dedupe_key (сначала запись-резерв в SQLite, затем ордер на биржу).
- Только рыночный BUY (FAK) с защитой от слиппеджа (<= 3¢ от цены лидера, лимит ask + 1¢).
- Рубильник ВКЛ / ПАУЗА через API и дашборд /live.
"""

from __future__ import annotations

import logging
import math
import os
import sqlite3
import threading
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import httpx

try:
    from app.copytrade import (
        CLOB_BASE,
        _cents,
        _is_hft_market,
        calc_taker_fee,
        estimate_taker_fee_rate,
        fetch_clob_quotes,
    )
    from app.perf_metrics import compute_perf
except ImportError:
    from copytrade import (
        CLOB_BASE,
        _cents,
        _is_hft_market,
        calc_taker_fee,
        estimate_taker_fee_rate,
        fetch_clob_quotes,
    )
    from perf_metrics import compute_perf


def _is_valid_price(p: float | None) -> bool:
    return p is not None and math.isfinite(p) and 0.0 < p < 1.0

GAMMA_BASE = "https://gamma-api.polymarket.com"


def fetch_market_resolution(condition_id: str) -> dict[str, float] | None:
    """Возвращает {token_id: 1.0/0.0} если рынок решён на Gamma/CLOB, иначе None."""
    if not condition_id:
        return None
    try:
        r = httpx.get(f"{CLOB_BASE}/markets/{condition_id}", timeout=8.0)
        if r.status_code != 200:
            return None
        data = r.json()
        if not isinstance(data, dict) or not data.get("closed"):
            return None
        tokens = data.get("tokens") or []
        out: dict[str, float] = {}
        has_winner = False
        for t in tokens:
            tid = str(t.get("token_id") or "").strip()
            if not tid:
                continue
            win = bool(t.get("winner"))
            if win:
                has_winner = True
            out[tid] = 1.0 if win else 0.0
        return out if (out and has_winner) else None
    except Exception:
        return None

log = logging.getLogger("app.live_copy")

# Счёт 1 с 01.01.2027 копирует ComTruise (paper-23). Прежний основной лидер
# wangyou1288 и fountaim (paper-26, архивный кошелёк _2) больше не копируются:
# в бумаге они давали слишком мало филлов из-за слиппеджа и цен вне коридора.
DEFAULT_LEADER_WALLET = "0xeee92f1cc6d6e0ad0b4ffda20b01cf3678e27ecb"
DEFAULT_LEADER_NAME = "ComTruise"
DEFAULT_LEADER_SLOT = "paper-23"
# Прежние лидеры Счёта 1: строки без leader_wallet/leader_name в старой базе — их сделки.
LEGACY_LEADER_WALLET = "0x92839e2d4f467ae41dc141913585afad1d474277"
LEGACY_LEADER_NAME = "wangyou1288"
DEFAULT_BUDGET = 67.0
DEFAULT_BUDGET_CAP = 67.0
# Счёт 2 (_2): до 23.12.2026 вёл живое копирование fountaim. С 23.12.2026
# кошелёк _2 отдан реальному Deribit IV (app/barrier_live.py). live_copy_3.sqlite — архив.
THIRD_LEADER_WALLET = "0x4b72b21f7e9999d568d9b93f0be110257d9938d5"
THIRD_LEADER_NAME = "fountaim"
THIRD_LEADER_SLOT = "paper-26"
THIRD_BUDGET = 42.0
THIRD_BUDGET_CAP = 50.0
# Счёт 3 (_3): с 20.12.2026 вместо live copy justdance его занимает
# реальный погодный ансамбль (app/weather_live.py). История justdance оставлена
# в live_copy_2.sqlite как архив, книга не смешивается с новой стратегией.
MIN_STAKE = 1.05          # $1.00 минимум CLOB V2 + буфер $0.05 на комиссию/округление
ACCUM_FLOOR = 0.75        # на малом бюджете округляем долю >= $0.75 до MIN_STAKE, чтобы не пропускать входы
MAX_POS_SHARE = 0.35      # макс. 35% бюджета на один токен (чтобы 5× conviction-ставка лидера не обрезалась)
MAX_EVENT_POSITIONS = 2   # макс. 2 активные позиции на одно событие
MAX_EVENT_SHARE = 0.50    # макс. 50% бюджета на одно событие (многокартовые матчи)
DECIDED_LOW = 0.03        # марк <= 0.03 или >= 0.97: карта фактически решена, ждёт on-chain резолва
DECIDED_HIGH = 0.97
BUY_MIN_PX = 0.03
BUY_MAX_PX = 0.90
MAX_SLIPPAGE = 0.03       # макс. слиппедж относительно цены лидера
ORDER_SLIPPAGE = 0.01     # допуск выше лучшего ask при отправке FAK
MAX_SIGNAL_AGE_SEC = 180  # сигнал старше 3 мин (рестарт воркера, простой) не исполняем: цена и стакан уже другие

_INIT_LOCK = threading.Lock()
_INITIALIZED: set[str] = set()
_PATH_LOCKS: dict[str, threading.Lock] = {}
_EXCHANGE_LOCK = threading.Lock()
_EXCHANGES: dict[str, Any] = {}


@dataclass(frozen=True)
class LiveAccount:
    """Один реальный счёт: своя база, свой лидер и свой кошелёк Polymarket."""

    id: str
    db_name: str
    leader_wallet: str
    leader_name: str
    leader_slot: str
    env_suffix: str
    label: str
    max_pos_share: float
    max_event_share: float
    max_event_positions: int
    # Дополнительные разрешённые лидеры: (wallet, name, slot). Первый лидер — leader_wallet/name/slot.
    leaders: tuple[tuple[str, str, str], ...] = field(default_factory=tuple)


def live_accounts() -> dict[str, LiveAccount]:
    """Активные счета живой копии. Счёт 1 копирует ComTruise в один кошелёк.
    Счёт 2 (justdance, live_copy_2.sqlite) и Счёт 3 (fountaim, live_copy_3.sqlite) — архивы:
    кошелёк _3 занят погодным ансамблем, кошелёк _2 — реальным Deribit IV (barrier_live)."""
    return {
        "1": LiveAccount(
            id="1",
            db_name="live_copy.sqlite",
            leader_wallet=DEFAULT_LEADER_WALLET,
            leader_name=DEFAULT_LEADER_NAME,
            leader_slot=DEFAULT_LEADER_SLOT,
            env_suffix="",
            label="Счёт 1 · ComTruise",
            max_pos_share=MAX_POS_SHARE,
            max_event_share=MAX_EVENT_SHARE,
            max_event_positions=MAX_EVENT_POSITIONS,
            leaders=(),
        ),
    }


def account_budget(account_id: str) -> float:
    """Бюджет архивного счёта 3 читается из LIVE_COPY_3_BUDGET (потолок $50), счёта 1 — из LIVE_COPY_1_BUDGET (потолок $67)."""
    if str(account_id) == "3":
        raw = (os.environ.get("LIVE_COPY_3_BUDGET") or "").strip()
        default, cap = THIRD_BUDGET, THIRD_BUDGET_CAP
    elif str(account_id) == "1":
        raw = (os.environ.get("LIVE_COPY_1_BUDGET") or "").strip()
        default, cap = DEFAULT_BUDGET, DEFAULT_BUDGET_CAP
    else:
        return DEFAULT_BUDGET
    try:
        value = float(raw) if raw else default
    except ValueError:
        value = default
    if not math.isfinite(value):
        value = default
    return max(MIN_STAKE, min(cap, value))


def account_choices() -> list[dict]:
    out = []
    for spec in live_accounts().values():
        names = [spec.leader_name] + [name for _w, name, _s in spec.leaders]
        out.append({
            "id": spec.id,
            "label": spec.label,
            "leader": " + ".join(names),
            "wallet": spec.leader_wallet,
            "wallets": [spec.leader_wallet] + [w for w, _n, _s in spec.leaders],
            "budget": account_budget(spec.id),
        })
    return out


def _lock_for(path: Path) -> threading.Lock:
    key = str(path.resolve())
    with _INIT_LOCK:
        lock = _PATH_LOCKS.get(key)
        if lock is None:
            lock = threading.Lock()
            _PATH_LOCKS[key] = lock
        return lock


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _signal_age_sec(traded_at: Any) -> float | None:
    """Возраст сделки лидера в секундах; None, если время не разобрать."""
    try:
        if isinstance(traded_at, (int, float)):
            ts = float(traded_at)
            return time.time() - (ts / 1000.0 if ts > 1e11 else ts)
        dt = datetime.fromisoformat(str(traded_at).strip().replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return (datetime.now(timezone.utc) - dt).total_seconds()
    except (TypeError, ValueError):
        return None


def db_path(name: str | None = None) -> Path:
    """Первый счёт по-прежнему уважает LIVE_COPY_DB. Второй файл живёт рядом и не подменяется."""
    if name is None:
        raw = os.environ.get("LIVE_COPY_DB")
        if raw:
            return Path(raw)
        name = "live_copy.sqlite"
    data = Path(os.environ.get("POLY_DATA_DIR") or (Path(__file__).resolve().parent.parent / "data"))
    return data / name


def get_exchange(env_suffix: str = ""):
    """Отдельный клиент CLOB на каждый кошелёк. Ключи первого счёта не уходят во второй."""
    suffix = str(env_suffix or "")
    with _EXCHANGE_LOCK:
        client = _EXCHANGES.get(suffix)
        if client is None:
            from app.trading import Exchange
            client = Exchange(env_suffix=suffix)
            _EXCHANGES[suffix] = client
        return client


_FAIL_DECISIONS = frozenset({"rejected", "error", "unconfirmed", "skipped"})


def _clip_market(title: str, outcome: str) -> str:
    head = " · ".join(part for part in (str(outcome or "").strip(), str(title or "").strip()) if part)
    head = " ".join(head.split())
    if len(head) > 180:
        head = head[:179] + "…"
    return head or "—"


def _safe_reason(reason: str) -> str:
    text = str(reason or "")
    try:
        from app.trading import _safe
        text = _safe(text)
    except Exception:
        text = text[:280]
    token = (os.environ.get("TG_TOKEN") or os.environ.get("TELEGRAM_BOT_TOKEN") or "").strip()
    if token and len(token) >= 8:
        text = text.replace(token, "***")
    return " ".join(text.split())[:280]


def fill_text(
    *,
    title: str,
    outcome: str,
    side: str,
    stake: float,
    price: float,
    leader: float | None,
    delayed: bool = False,
    prefix: str = "",
) -> str:
    head = "Живая копия: отложенный ордер исполнился" if delayed else f"Живая копия: купил {side or 'BUY'}"
    lines = [f"{prefix}{head}", _clip_market(title, outcome), f"{float(stake):.2f} $ @ {float(price):.3f}"]
    if leader is not None:
        try:
            leader_px = float(leader)
        except (TypeError, ValueError):
            leader_px = None
        if leader_px is not None and math.isfinite(leader_px):
            lines.append(f"лидер {leader_px:.3f}")
    if delayed:
        lines.append("подтверждено по трейдам CLOB")
    return "\n".join(lines)


def fail_text(*, title: str, outcome: str, reason: str, prefix: str = "") -> str:
    why = _safe_reason(reason) or "без текста"
    return "\n".join([
        f"{prefix}Живая копия: ордер не исполнен",
        _clip_market(title, outcome),
        f"причина: {why}",
    ])


def settle_text(
    *,
    title: str,
    outcome: str,
    pnl: float,
    stake: float,
    proceeds: float,
    won: bool,
    prefix: str = "",
) -> str:
    word = "выигрыш" if won else "проигрыш"
    return "\n".join([
        f"{prefix}Живая копия: {word} {float(pnl):+.2f} $",
        _clip_market(title, outcome),
        f"ставка {float(stake):.2f} $ · выплата {float(proceeds):.2f} $",
    ])


def toggle_text(enabled: bool, prefix: str = "") -> str:
    word = "включена" if enabled else "на паузе"
    return f"{prefix}Живая копия: {word}"


def _deliver(text: str) -> None:
    try:
        from app.telegram_bot import notify_text
        notify_text(text)
    except Exception:
        log.info("живая копия: телеграм не отправлен")


def _ping(text: str) -> None:
    """После записи в SQLite. Сеть к Telegram не стоит на пути ордера."""
    threading.Thread(target=_deliver, args=(text,), daemon=True, name="live-tg").start()


class LiveCopyBook:
    """Изолированная книга реальной торговли по одному проверенному лидеру.

    account="1" — ComTruise, live_copy.sqlite, ключи Счёта 1.
    account="3" (fountaim) — архив live_copy_3.sqlite: кошелёк _2 с 23.12.2026
    ведёт реальный Deribit IV (app/barrier_live.py).
    account="2" (justdance) — архив live_copy_2.sqlite: кошелёк _3 с 20.12.2026
    ведёт реальный погодный ансамбль (app/weather_live.py).
    Архивные книги не торгуют: команды не исполняют, settle пустой.
    """

    def __init__(self, path: Path | None = None, account: str = "1") -> None:
        accounts = live_accounts()
        key = str(account or "1")
        if key not in accounts:
            if path is None:
                raise KeyError(f"live copy account {key!r} is disabled")
            # Архивный счёт (например, justdance): открываем только по явному пути.
            spec = ARCHIVED_LIVE_ACCOUNTS[key]
        else:
            spec = accounts[key]
        self.account_id = spec.id
        self.spec = spec
        self.archived = self.account_id in ARCHIVED_LIVE_ACCOUNTS
        self.max_pos_share = spec.max_pos_share
        self.max_event_share = spec.max_event_share
        self.max_event_positions = spec.max_event_positions
        if path is not None:
            self.path = path
        elif spec.id == "1":
            self.path = db_path()
        else:
            self.path = db_path(spec.db_name)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = _lock_for(self.path)
        key_path = str(self.path.resolve())
        with _INIT_LOCK:
            need_init = key_path not in _INITIALIZED
        if need_init:
            self._init()
            with _INIT_LOCK:
                _INITIALIZED.add(key_path)

    def _connect(self, readonly: bool = False) -> sqlite3.Connection:
        if readonly and self.path.exists():
            conn = sqlite3.connect(f"file:{self.path}?mode=ro", uri=True, timeout=10)
        else:
            conn = sqlite3.connect(self.path, timeout=30)
        conn.row_factory = sqlite3.Row
        conn.execute("pragma busy_timeout=10000")
        return conn

    def _init(self) -> None:
        with self._lock, self._connect() as conn:
            conn.execute("pragma journal_mode=wal")
            conn.execute("pragma synchronous=normal")
            conn.executescript(
                """
                create table if not exists config (
                  id integer primary key check (id = 1),
                  enabled integer not null default 1,
                  budget real not null default 10.0,
                  leader_wallet text not null,
                  leader_name text not null,
                  leader_slot text not null default '',
                  started_at text not null,
                  wallet_balance real,
                  wallet_allowance real,
                  wallet_checked_at text,
                  last_error text not null default ''
                );
                create table if not exists positions (
                  token_id text primary key,
                  condition_id text not null default '',
                  title text not null default '',
                  outcome text not null default '',
                  event_slug text not null default '',
                  shares real not null,
                  price real not null,
                  stake real not null,
                  fee real not null default 0,
                  opened_at text not null,
                  status text not null,
                  closed_at text,
                  close_price real,
                  pnl real,
                  close_reason text not null default '',
                  mark real,
                  order_id text not null default '',
                  leader_wallet text not null default '',
                  leader_name text not null default ''
                );
                create table if not exists orders (
                  id integer primary key autoincrement,
                  dedupe_key text not null unique,
                  created_at text not null,
                  traded_at text,
                  side text not null default '',
                  token_id text not null default '',
                  condition_id text not null default '',
                  title text not null default '',
                  outcome text not null default '',
                  leader_price real,
                  ask_price real,
                  fill_price real,
                  stake real,
                  shares real,
                  order_id text not null default '',
                  decision text not null,
                  reason text not null default '',
                  leader_wallet text not null default '',
                  leader_name text not null default ''
                );
                create table if not exists follows (
                  token_id text not null,
                  leader_wallet text not null default '',
                  leader_usdc real not null,
                  copied_usdc real not null,
                  leader_shares real not null default 0,
                  primary key (token_id, leader_wallet)
                );
                create table if not exists equity_snapshots (
                  id integer primary key autoincrement,
                  observed_at text not null,
                  cash real not null,
                  equity real not null,
                  wallet_balance real
                );
                create index if not exists live_orders_created_idx on orders(created_at desc);
                """
            )
            # Миграция старых баз: колонки лидера и составной ключ follows (по лидеру и токену).
            for table in ("positions", "orders"):
                cols = {r[1] for r in conn.execute(f"pragma table_info({table})")}
                if "leader_wallet" not in cols:
                    conn.execute(f"alter table {table} add column leader_wallet text not null default ''")
                if "leader_name" not in cols:
                    conn.execute(f"alter table {table} add column leader_name text not null default ''")
            fcols = conn.execute("pragma table_info(follows)").fetchall()
            fpk = [r[1] for r in sorted(fcols, key=lambda r: r[5]) if int(r[5] or 0) > 0]
            if "leader_wallet" not in fpk:
                conn.execute(
                    """create table if not exists follows_v2 (
                         token_id text not null,
                         leader_wallet text not null default '',
                         leader_usdc real not null,
                         copied_usdc real not null,
                         leader_shares real not null default 0,
                         primary key (token_id, leader_wallet)
                       )"""
                )
                connected = conn.execute(
                    "select leader_wallet from config where id = 1"
                ).fetchone()
                old_wallet = str(connected["leader_wallet"] if connected else self.spec.leader_wallet).strip().lower()
                conn.execute(
                    """insert or ignore into follows_v2 (token_id, leader_wallet, leader_usdc, copied_usdc, leader_shares)
                       select token_id, ?, leader_usdc, copied_usdc, leader_shares from follows""",
                    (old_wallet,),
                )
                conn.execute("drop table follows")
                conn.execute("alter table follows_v2 rename to follows")
            now = _now()
            conn.execute(
                """insert or ignore into config (
                     id, enabled, budget, leader_wallet, leader_name, leader_slot, started_at
                   ) values (1, 1, ?, ?, ?, ?, ?)""",
                (
                    account_budget(self.account_id),
                    self.spec.leader_wallet,
                    self.spec.leader_name,
                    self.spec.leader_slot,
                    now,
                ),
            )
            # Смена лидера в существующей книге: config получает актуального лидера,
            # `budget` и `started_at` (база PnL/ROI) сохраняются, закрытые сделки не переписываются.
            if not self.archived:
                cfg_row = conn.execute(
                    "select leader_wallet, leader_name, leader_slot from config where id = 1"
                ).fetchone()
                if cfg_row is not None and (
                    str(cfg_row["leader_wallet"] or "").strip().lower()
                    != str(self.spec.leader_wallet or "").strip().lower()
                    or str(cfg_row["leader_name"] or "") != self.spec.leader_name
                    or str(cfg_row["leader_slot"] or "") != self.spec.leader_slot
                ):
                    conn.execute(
                        "update config set leader_wallet = ?, leader_name = ?, leader_slot = ? where id = 1",
                        (
                            self.spec.leader_wallet,
                            self.spec.leader_name,
                            self.spec.leader_slot,
                        ),
                    )
            if self.archived:
                # Архивный кошелёк занят другой стратегией: книга не торгует даже если enabled=1 остался в базе.
                conn.execute("update config set enabled = 0 where id = 1")
            if conn.execute("select count(*) from equity_snapshots").fetchone()[0] == 0:
                cfg = conn.execute("select budget, started_at from config where id = 1").fetchone()
                b = float(cfg["budget"])
                conn.execute(
                    "insert into equity_snapshots (observed_at, cash, equity, wallet_balance) values (?, ?, ?, null)",
                    (cfg["started_at"], b, b),
                )

    def _prefix(self) -> str:
        """Первый счёт пишет как раньше. Второй помечает сообщения, чтобы их не спутать."""
        if self.account_id == "1":
            return ""
        return f"[{self.spec.label}] "

    def _cfg(self, conn: sqlite3.Connection) -> dict:
        row = conn.execute("select * from config where id = 1").fetchone()
        return dict(row)

    def _leaders(self) -> list[dict]:
        """Белый список лидеров счёта: основной + дополнительные."""
        out = [{
            "wallet": str(self.spec.leader_wallet or "").strip().lower(),
            "name": self.spec.leader_name,
            "slot": self.spec.leader_slot,
        }]
        for wallet, name, slot in self.spec.leaders:
            out.append({"wallet": str(wallet or "").strip().lower(), "name": name, "slot": slot})
        return out

    def _leader_for_wallet(self, wallet: str) -> dict | None:
        target = str(wallet or "").strip().lower()
        for item in self._leaders():
            if item["wallet"] == target:
                return item
        return None

    def _primary_leader_name(self) -> str:
        for item in self._leaders():
            if item["wallet"] == str(self.spec.leader_wallet or "").strip().lower():
                return item["name"]
        return self.spec.leader_name

    def _account(self, conn: sqlite3.Connection, budget: float) -> tuple[float, float, float, float]:
        """Возвращает (cash, equity, open_cost, open_val) внутри выделенного бюджета."""
        cl = conn.execute(
            "select coalesce(sum(pnl), 0) as p from positions where status = 'closed'"
        ).fetchone()
        closed_pnl = float(cl["p"] or 0.0)
        open_cost = 0.0
        open_val = 0.0
        for r in conn.execute("select shares, price, mark, stake, coalesce(fee, 0) as fee from positions where status = 'open'"):
            open_cost += float(r["stake"]) + float(r["fee"])
            mk = float(r["mark"]) if r["mark"] is not None else float(r["price"])
            open_val += float(r["shares"]) * mk
        cash = max(0.0, budget + closed_pnl - open_cost)
        equity = max(0.0, cash + open_val)
        return cash, equity, open_cost, open_val

    def _sizing_capital(
        self, conn: sqlite3.Connection, cfg: dict, budget: float
    ) -> tuple[float, float]:
        """(cash, equity) для расчёта размера входа и лимитов позиции/события.

        Для Счёта 1 (ComTruise) задействует весь реальный баланс кошелька (`wallet_balance`):
        при росте счёта (прибыль или пополнение) в работу сразу идут все средства и работает
        сложный процент; `budget` остаётся базой отсчёта PnL/ROI. Если баланс кошелька ещё не
        известен, используется книжный `(cash, equity)` от `budget`.
        """
        cash, equity, _open_cost, open_val = self._account(conn, budget)
        if self.account_id == "1":
            wb = cfg.get("wallet_balance")
            if wb is not None and math.isfinite(float(wb)):
                live_cash = max(0.0, float(wb))
                live_equity = max(0.0, live_cash + open_val)
                return live_cash, live_equity
        return cash, equity

    def _record_snapshot(self, conn: sqlite3.Connection) -> None:
        cfg = self._cfg(conn)
        cash, equity, _, _ = self._account(conn, float(cfg["budget"]))
        conn.execute(
            "insert into equity_snapshots (observed_at, cash, equity, wallet_balance) values (?, ?, ?, ?)",
            (_now(), round(cash, 4), round(equity, 4), cfg.get("wallet_balance")),
        )

    def set_enabled(self, enabled: bool) -> dict:
        if self.archived:
            with self._lock, self._connect() as conn:
                conn.execute("update config set enabled = 0 where id = 1")
            return self.summary()
        with self._lock, self._connect() as conn:
            conn.execute("update config set enabled = ? where id = 1", (1 if enabled else 0,))
        _ping(toggle_text(enabled, prefix=self._prefix()))
        return self.summary()

    def refresh_wallet(self, exchange: Any | None = None) -> dict:
        """Обновляет реальный баланс USDC и allowance кошелька Polymarket (ордер не ставит)."""
        if self.archived:
            return {
                "ok": True,
                "balance": None,
                "allowance": None,
                "archived": True,
                "message": "архивный счёт: кошелёк не читается",
            }
        ex = exchange or get_exchange(self.spec.env_suffix)
        info = ex.balance_now()
        now = _now()
        with self._lock, self._connect() as conn:
            if info.get("ok"):
                conn.execute(
                    "update config set wallet_balance = ?, wallet_allowance = ?, wallet_checked_at = ?, last_error = '' where id = 1",
                    (float(info["balance"]), float(info.get("allowance") or 0.0), now),
                )
            else:
                conn.execute(
                    "update config set wallet_checked_at = ?, last_error = ? where id = 1",
                    (now, str(info.get("message") or "wallet check failed")[:300]),
                )
        return info

    def apply(
        self,
        commands: list[dict],
        quotes: dict[str, dict] | None = None,
        exchange: Any | None = None,
    ) -> list[dict]:
        """Обрабатывает команды от worker: исполняет живые BUY только для разрешённых лидеров."""
        results: list[dict] = []
        if self.archived:
            return results
        allowed = {item["wallet"] for item in self._leaders()}
        matching = [c for c in commands if str(c.get("wallet") or "").strip().lower() in allowed]
        if not matching:
            return results

        if quotes is None:
            tokens = [str(c.get("tokenId") or c.get("token_id") or "").strip() for c in matching]
            quotes = fetch_clob_quotes([t for t in tokens if t])

        ex = exchange
        for cmd in matching:
            res = self._handle_one(cmd, quotes=quotes, exchange=ex)
            results.append(res)
        return results

    def _handle_one(self, command: dict, quotes: dict[str, dict], exchange: Any | None = None) -> dict:
        key = str(command.get("dedupeKey") or command.get("dedupe_key") or "").strip()
        if not key:
            return {"decision": "no_key", "duplicate": False}

        side = str(command.get("side") or "").upper()
        leader = self._leader_for_wallet(str(command.get("wallet") or command.get("leader_wallet") or ""))
        if leader is None:
            leader = {"wallet": str(command.get("wallet") or "").strip().lower(), "name": "", "slot": ""}
        token = str(command.get("tokenId") or command.get("token_id") or "").strip()
        condition = str(command.get("conditionId") or command.get("condition_id") or "").strip()
        title = str(command.get("title") or "").strip()
        outcome = str(command.get("outcome") or "").strip()
        event_slug = str(command.get("eventSlug") or command.get("event_slug") or "").strip()
        traded_at = command.get("tradedAt") or command.get("traded_at") or _now()
        try:
            leader_price = float(command.get("price")) if command.get("price") is not None else None
        except (TypeError, ValueError):
            leader_price = None
        try:
            portfolio = float(command.get("portfolioUsdc") or command.get("portfolio_usdc") or 0)
        except (TypeError, ValueError):
            portfolio = 0.0
        try:
            his = float(command.get("usdcSize") or command.get("usdc_size") or 0)
        except (TypeError, ValueError):
            his = 0.0
        try:
            his_shares = float(command.get("size") or 0)
        except (TypeError, ValueError):
            his_shares = 0.0
        if his <= 0 and his_shares > 0 and leader_price and _is_valid_price(leader_price):
            his = his_shares * leader_price

        # Фаза 1: проверка фильтров и резерв строки в SQLite под блокировкой
        plan: dict | None = None
        with self._lock, self._connect() as conn:
            if conn.execute("select 1 from orders where dedupe_key = ?", (key,)).fetchone():
                return {"dedupeKey": key, "decision": "duplicate", "duplicate": True}

            cfg = self._cfg(conn)
            budget = float(cfg["budget"])
            q = quotes.get(token) if token else None
            ask_px = q.get("ask") if q else None

            def _log_skip(decision: str, reason: str) -> dict:
                conn.execute(
                    """insert into orders (
                         dedupe_key, created_at, traded_at, side, token_id, condition_id, title, outcome,
                         leader_price, ask_price, decision, reason, leader_wallet, leader_name
                       ) values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                    (
                        key, _now(), str(traded_at), side, token, condition, title, outcome, leader_price, ask_px,
                        decision, reason, leader["wallet"], leader["name"],
                    ),
                )
                return {"dedupeKey": key, "decision": decision, "reason": reason, "duplicate": False}

            if self.archived:
                return _log_skip("paused", "архивный счёт: кошелёк занят другой стратегией")
            if not int(cfg["enabled"]):
                return _log_skip("paused", "реальная торговля на паузе")
            if command.get("isCombo") or command.get("is_combo"):
                return _log_skip("combo", "комбо пропущено")
            if _is_hft_market(title, event_slug):
                return _log_skip("hft_skip", "5m/15m HFT пропущено")
            if not token:
                return _log_skip("no_token", "нет token_id")
            if side == "SELL":
                return _log_skip("sell_hold", "продажа пропущена (держим до резолва на малом бюджете)")
            if side != "BUY":
                return _log_skip("bad_side", f"неизвестная сторона {side}")
            age = _signal_age_sec(traded_at)
            if age is not None and age > MAX_SIGNAL_AGE_SEC:
                return _log_skip("stale_skip", f"сигнал устарел: {age:.0f} с > {MAX_SIGNAL_AGE_SEC} с")
            if not _is_valid_price(leader_price):
                return _log_skip("bad_price", "цена лидера вне (0, 1)")
            if ask_px is None or not _is_valid_price(ask_px):
                return _log_skip("no_quote", "нет живого ask в стакане CLOB")
            if ask_px < BUY_MIN_PX or ask_px > BUY_MAX_PX:
                return _log_skip("edge_price", f"цена ask {ask_px:.3f} вне 0.03–0.90")
            if ask_px - leader_price > MAX_SLIPPAGE + 1e-9:
                return _log_skip("slippage_skip", f"слиппедж +{(ask_px - leader_price)*100:.1f}¢ > 3¢")
            if portfolio <= 0 or his <= 0:
                return _log_skip("no_size", "нет размера сделки лидера")

            cash, equity = self._sizing_capital(conn, cfg, budget)
            if cash + 1e-9 < MIN_STAKE:
                return _log_skip("no_cash", f"свободный остаток счёта {cash:.2f} $ < {MIN_STAKE:.2f} $")

            open_row = conn.execute(
                "select status, shares, stake, coalesce(fee, 0) as fee from positions where token_id = ? and lower(leader_wallet) = ?",
                (token, leader["wallet"]),
            ).fetchone()
            is_open = open_row is not None and open_row["status"] == "open"
            already_stake = float(open_row["stake"]) if is_open else 0.0

            max_pos = _cents(max(MIN_STAKE, equity * self.max_pos_share))
            room_pos = max(0.0, max_pos - already_stake)
            if room_pos + 1e-9 < MIN_STAKE:
                return _log_skip("pos_cap", f"лимит на позицию ({max_pos:.2f} $)")

            room_event = room_pos
            if event_slug:
                ev_rows = conn.execute(
                    """select stake, shares, price, mark
                       from positions where status = 'open' and event_slug = ? and token_id <> ?""",
                    (event_slug, token),
                ).fetchall()
                ev_cnt = 0
                ev_stake = 0.0
                for er in ev_rows:
                    mk = er["mark"]
                    if mk is not None and (float(mk) <= DECIDED_LOW or float(mk) >= DECIDED_HIGH):
                        continue
                    ev_cnt += 1
                    cur_px = float(mk) if mk is not None else float(er["price"])
                    ev_stake += min(float(er["stake"]), float(er["shares"]) * cur_px)
                if not is_open and ev_cnt >= self.max_event_positions:
                    return _log_skip("event_cap", f"уже {ev_cnt} активных позиций в этом событии")
                max_event = _cents(max(MIN_STAKE, equity * self.max_event_share))
                room_event = max(0.0, max_event - (ev_stake + already_stake))
                if room_event + 1e-9 < MIN_STAKE:
                    return _log_skip("event_cap", f"лимит на событие ({max_event:.2f} $)")

            frow = conn.execute(
                "select leader_usdc, copied_usdc, leader_shares from follows where token_id = ? and leader_wallet = ?",
                (token, leader["wallet"]),
            ).fetchone()
            leader_usdc = (float(frow["leader_usdc"]) if frow else 0.0) + his
            copied = float(frow["copied_usdc"]) if frow else 0.0
            leader_shares = (float(frow["leader_shares"]) if frow else 0.0) + his_shares
            pending = max(0.0, leader_usdc - copied)
            desired = pending / portfolio * equity if portfolio > 0 else 0.0
            if desired < ACCUM_FLOOR:
                conn.execute(
                    """insert into follows (token_id, leader_wallet, leader_usdc, copied_usdc, leader_shares)
                       values (?, ?, ?, ?, ?)
                       on conflict(token_id, leader_wallet) do update set
                         leader_usdc = excluded.leader_usdc,
                         copied_usdc = excluded.copied_usdc,
                         leader_shares = excluded.leader_shares""",
                    (token, leader["wallet"], leader_usdc, copied, leader_shares),
                )
                return _log_skip("accum", f"накопленная доля {desired:.2f} $ < {ACCUM_FLOOR:.2f} $")

            cap_room = min(cash, room_pos, room_event)
            stake = _cents(min(max(desired, MIN_STAKE), cap_room))
            if stake + 1e-9 < MIN_STAKE:
                return _log_skip("no_cash", f"недостаточно свободного лимита ({cap_room:.2f} $)")

            # Резервируем dedupe_key ДО сетевого вызова на биржу!
            conn.execute(
                """insert into orders (
                     dedupe_key, created_at, traded_at, side, token_id, condition_id, title, outcome,
                     leader_price, ask_price, stake, decision, reason, leader_wallet, leader_name
                   ) values (?, ?, ?, 'BUY', ?, ?, ?, ?, ?, ?, ?, 'sending', 'отправка ордера на Polymarket CLOB', ?, ?)""",
                (
                    key, _now(), str(traded_at), token, condition, title, outcome, leader_price, ask_px, stake,
                    leader["wallet"], leader["name"],
                ),
            )
            plan = {
                "token": token,
                "condition": condition,
                "title": title,
                "outcome": outcome,
                "event_slug": event_slug,
                "ask_px": ask_px,
                "stake": stake,
                "leader_usdc": leader_usdc,
                "copied": copied,
                "leader_shares": leader_shares,
                "leader_wallet": leader["wallet"],
                "leader_name": leader["name"],
                "portfolio": portfolio,
                "equity": equity,
            }

        # Фаза 2: реальный вызов Polymarket CLOB (вне блокировки SQLite)
        ex = exchange or get_exchange(self.spec.env_suffix)
        order_id = ""
        fill_price = None
        filled_usd = 0.0
        filled_shares = 0.0
        decision = "rejected"
        reason = ""
        wallet_bal = None
        wallet_allow = None

        try:
            prev = ex.preview(plan["token"], plan["ask_px"], ORDER_SLIPPAGE, plan["stake"])
            wallet_bal = prev.get("balance")
            wallet_allow = prev.get("allowance")
            if prev.get("skip"):
                decision = "skipped"
                reason = str(prev["skip"])
            else:
                res = ex.post(prev)
                order_id = str(res.get("order_id") or "")
                filled_usd = float(res.get("filled_usd") or 0.0)
                filled_shares = float(res.get("shares") or 0.0)
                fill_price = float(res["fill_price"]) if res.get("fill_price") is not None else None
                # На спортивных/киберспортивных рынках Polymarket матчинг идёт с задержкой 3-5с (status='delayed').
                # Если order_id есть, но post() вернул 0 — перепроверяем реальный филл в get_trades().
                if filled_usd <= 0 and order_id:
                    found = self._confirm_order_fill(ex, order_id, attempts=3, pause_s=2.5)
                    if found:
                        filled_shares, fill_price, filled_usd = found
                if filled_usd > 0 and (fill_price is None or fill_price <= 0):
                    fill_price = plan["ask_px"]
                if filled_usd > 0 and filled_shares <= 0 and fill_price:
                    filled_shares = filled_usd / fill_price
                if filled_usd > 0:
                    decision = "filled"
                    reason = f"исполнено {filled_usd:.2f} $ @ {fill_price:.3f}"
                else:
                    decision = str(res.get("status") or "rejected")
                    reason = str(res.get("reason") or "ордер не исполнен")
        except Exception as exc:
            decision = "error"
            reason = str(exc)[:280]
            log.warning("live_copy order error for %s: %s", plan["token"][:12], reason)

        # Фаза 3: фиксация результата в SQLite
        with self._lock, self._connect() as conn:
            if wallet_bal is not None:
                # preview возвращает баланс ДО исполнения FAK; если ордер прошёл, вычитаем потраченное
                # и комиссию тейкера, чтобы следующая команда в том же батче видела актуальный остаток.
                spent = 0.0
                if decision == "filled" and filled_usd > 0:
                    spent = filled_usd
                    if fill_price is not None and fill_price > 0:
                        spent += calc_taker_fee(
                            filled_usd,
                            fill_price,
                            estimate_taker_fee_rate(plan["event_slug"], plan["title"]),
                        )
                post_wallet_bal = max(0.0, float(wallet_bal) - spent)
                conn.execute(
                    "update config set wallet_balance = ?, wallet_allowance = ?, wallet_checked_at = ?, last_error = ? where id = 1",
                    (post_wallet_bal, float(wallet_allow or 0.0), _now(), "" if decision == "filled" else reason[:280]),
                )
            elif decision == "error":
                conn.execute("update config set last_error = ? where id = 1", (reason[:280],))

            conn.execute(
                """update orders
                   set fill_price = ?, stake = ?, shares = ?, order_id = ?, decision = ?, reason = ?
                   where dedupe_key = ?""",
                (
                    fill_price,
                    round(filled_usd, 4) if filled_usd > 0 else plan["stake"],
                    round(filled_shares, 6) if filled_shares > 0 else None,
                    order_id,
                    decision,
                    reason,
                    key,
                ),
            )

            if decision == "filled" and filled_usd > 0 and filled_shares > 0 and fill_price:
                fee_rate = estimate_taker_fee_rate(plan["event_slug"], plan["title"])
                est_fee = calc_taker_fee(filled_usd, fill_price, fee_rate)
                covered = min(plan["leader_usdc"] - plan["copied"], filled_usd / max(plan["equity"], 1e-6) * plan["portfolio"])
                conn.execute(
                    """insert into follows (token_id, leader_wallet, leader_usdc, copied_usdc, leader_shares)
                       values (?, ?, ?, ?, ?)
                       on conflict(token_id, leader_wallet) do update set
                         leader_usdc = excluded.leader_usdc,
                         copied_usdc = excluded.copied_usdc,
                         leader_shares = excluded.leader_shares""",
                    (plan["token"], plan["leader_wallet"], plan["leader_usdc"], plan["copied"] + covered, plan["leader_shares"]),
                )
                existing = conn.execute(
                    "select * from positions where token_id = ? and lower(leader_wallet) = ?",
                    (plan["token"], plan["leader_wallet"]),
                ).fetchone()
                if existing is None or existing["status"] != "open":
                    conn.execute(
                        """insert or replace into positions (
                             token_id, condition_id, title, outcome, event_slug,
                             shares, price, stake, fee, opened_at, status,
                             closed_at, close_price, pnl, close_reason, mark, order_id,
                             leader_wallet, leader_name
                           ) values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'open', null, null, null, '', ?, ?, ?, ?)""",
                        (
                            plan["token"], plan["condition"], plan["title"], plan["outcome"], plan["event_slug"],
                            filled_shares, fill_price, filled_usd, est_fee, _now(), fill_price, order_id,
                            plan["leader_wallet"], plan["leader_name"],
                        ),
                    )
                else:
                    tot_sh = float(existing["shares"]) + filled_shares
                    tot_st = float(existing["stake"]) + filled_usd
                    tot_fee = float(existing["fee"] or 0.0) + est_fee
                    conn.execute(
                        """update positions
                           set shares = ?, stake = ?, fee = ?, price = ?, mark = ?, order_id = ?,
                               leader_name = ?
                           where token_id = ? and leader_wallet = ? and status = 'open'""",
                        (
                            tot_sh, tot_st, tot_fee, tot_st / tot_sh, fill_price, order_id or existing["order_id"],
                            plan["leader_name"], plan["token"], plan["leader_wallet"],
                        ),
                    )
                self._record_snapshot(conn)

        if decision == "filled" and filled_usd > 0:
            _ping(fill_text(
                title=plan["title"],
                outcome=plan["outcome"],
                side="BUY",
                stake=filled_usd,
                price=fill_price if fill_price else plan["ask_px"],
                leader=leader_price,
                prefix=self._prefix(),
            ))
        elif decision in _FAIL_DECISIONS:
            _ping(fail_text(
                title=plan["title"], outcome=plan["outcome"], reason=reason, prefix=self._prefix(),
            ))

        return {
            "dedupeKey": key,
            "decision": decision,
            "reason": reason,
            "orderId": order_id,
            "fillPrice": fill_price,
            "stake": round(filled_usd, 4) if filled_usd > 0 else None,
            "shares": round(filled_shares, 4) if filled_shares > 0 else None,
            "duplicate": False,
        }

    def _confirm_order_fill(
        self,
        ex: Any,
        order_id: str,
        attempts: int = 1,
        pause_s: float = 0.0,
    ) -> tuple[float, float, float] | None:
        """Ищет реальный исполненный трейд по taker_order_id через CLOB get_trades()."""
        if not order_id or not hasattr(ex, "_ensure"):
            return None
        oid = order_id.strip().lower()
        for i in range(max(1, attempts)):
            if pause_s > 0 and i > 0:
                time.sleep(pause_s)
            elif pause_s > 0 and i == 0:
                time.sleep(min(pause_s, 3.0))
            try:
                cl = ex._ensure()
                trades = cl.get_trades() if hasattr(cl, "get_trades") else []
            except Exception:
                continue
            if not isinstance(trades, list):
                continue
            tot_sh = 0.0
            tot_usd = 0.0
            for t in trades[:100]:
                if not isinstance(t, dict):
                    continue
                if str(t.get("taker_order_id") or "").strip().lower() != oid:
                    continue
                st = str(t.get("status") or "").upper()
                if st in ("FAILED", "CANCELLED"):
                    continue
                try:
                    sh = float(t.get("size") or 0.0)
                    px = float(t.get("price") or 0.0)
                except (TypeError, ValueError):
                    continue
                if sh > 0 and 0 < px < 1:
                    tot_sh += sh
                    tot_usd += sh * px
            if tot_sh > 0 and tot_usd > 0:
                return tot_sh, tot_usd / tot_sh, tot_usd
        return None

    def reconcile_orders(self, exchange: Any | None = None) -> int:
        """Сверяет недавние ордера с order_id против get_trades(), чтобы подтянуть delayed-филлы."""
        if self.archived:
            return 0
        with self._lock, self._connect(readonly=True) as conn:
            suspect = [
                dict(r)
                for r in conn.execute(
                    """select * from orders
                       where order_id <> '' and decision in ('rejected', 'unconfirmed', 'sending')
                       order by id desc limit 10"""
                ).fetchall()
            ]
        if not suspect:
            return 0
        ex = exchange or get_exchange(self.spec.env_suffix)
        recovered = 0
        for row in suspect:
            found = self._confirm_order_fill(ex, row["order_id"], attempts=1, pause_s=0.0)
            if not found:
                continue
            sh, px, usd = found
            with self._lock, self._connect() as conn:
                conn.execute(
                    """update orders
                       set fill_price = ?, stake = ?, shares = ?, decision = 'filled',
                           reason = ?
                       where id = ?""",
                    (px, round(usd, 4), round(sh, 6), f"подтверждено по CLOB trades: {usd:.2f} $ @ {px:.3f}", row["id"]),
                )
                existing = conn.execute(
                    "select * from positions where token_id = ? and lower(leader_wallet) = ?",
                    (row["token_id"], str(row.get("leader_wallet") or "").strip().lower()),
                ).fetchone()
                if existing is None or existing["status"] != "open":
                    est_fee = calc_taker_fee(usd, px, estimate_taker_fee_rate("", str(row.get("title") or "")))
                    conn.execute(
                        """insert or replace into positions (
                             token_id, condition_id, title, outcome, event_slug,
                             shares, price, stake, fee, opened_at, status,
                             closed_at, close_price, pnl, close_reason, mark, order_id,
                             leader_wallet, leader_name
                           ) values (?, ?, ?, ?, '', ?, ?, ?, ?, ?, 'open', null, null, null, '', ?, ?, ?, ?)""",
                        (
                            row["token_id"], row["condition_id"], row["title"], row["outcome"],
                            sh, px, usd, est_fee, row["created_at"] or _now(), px, row["order_id"],
                            row.get("leader_wallet") or "", row.get("leader_name") or "",
                        ),
                    )
                self._record_snapshot(conn)
            _ping(fill_text(
                title=str(row.get("title") or ""),
                outcome=str(row.get("outcome") or ""),
                side=str(row.get("side") or "BUY"),
                stake=usd,
                price=px,
                leader=row.get("leader_price"),
                delayed=True,
                prefix=self._prefix(),
            ))
            recovered += 1
        return recovered

    def settle(self) -> int:
        """Сверяет delayed-ордера, обновляет mark-to-market и закрывает решённые рынки."""
        if self.archived:
            return 0
        try:
            self.reconcile_orders()
        except Exception:
            log.info("live_copy reconcile_orders skipped")
        with self._lock, self._connect(readonly=True) as conn:
            opened = [dict(r) for r in conn.execute("select * from positions where status = 'open'").fetchall()]
        if not opened:
            return 0

        quotes = fetch_clob_quotes([r["token_id"] for r in opened])
        resolutions: dict[str, dict | None] = {}
        for r in opened:
            cid = r.get("condition_id") or ""
            if cid and cid not in resolutions:
                resolutions[cid] = fetch_market_resolution(cid)

        settled = 0
        notices: list[str] = []
        with self._lock, self._connect() as conn:
            for r in opened:
                tok = r["token_id"]
                cid = r.get("condition_id") or ""
                res = resolutions.get(cid)
                if res and tok in res:
                    payout_px = float(res[tok])
                    proceeds = float(r["shares"]) * payout_px
                    pnl = proceeds - float(r["stake"]) - float(r.get("fee") or 0.0)
                    reason = "resolved_win" if payout_px >= 0.5 else "resolved_loss"
                    conn.execute(
                        """update positions
                           set status = 'closed', closed_at = ?, close_price = ?, pnl = ?, close_reason = ?, mark = ?
                           where token_id = ? and status = 'open'""",
                        (_now(), payout_px, pnl, reason, payout_px, tok),
                    )
                    conn.execute("delete from follows where token_id = ?", (tok,))
                    notices.append(settle_text(
                        title=str(r.get("title") or ""),
                        outcome=str(r.get("outcome") or ""),
                        pnl=pnl,
                        stake=float(r["stake"]),
                        proceeds=proceeds,
                        won=payout_px >= 0.5,
                        prefix=self._prefix(),
                    ))
                    settled += 1
                    continue
                q = quotes.get(tok)
                if q:
                    mk = q.get("bid") if q.get("bid") is not None else q.get("ask")
                    if mk is not None and _is_valid_price(mk):
                        conn.execute(
                            "update positions set mark = ? where token_id = ? and status = 'open'",
                            (float(mk), tok),
                        )
            self._record_snapshot(conn)
        for text in notices:
            _ping(text)
        return settled

    def summary(self) -> dict:
        with self._connect(readonly=True) as conn:
            cfg = self._cfg(conn)
            budget = float(cfg["budget"])
            started = cfg["started_at"]
            opened = [dict(r) for r in conn.execute("select * from positions where status = 'open' order by opened_at desc").fetchall()]
            closed_all = [dict(r) for r in conn.execute("select * from positions where status = 'closed' order by closed_at desc").fetchall()]
            recent = [dict(r) for r in conn.execute("select * from orders order by id desc limit 50").fetchall()]
            counts = {
                r["decision"]: int(r["n"])
                for r in conn.execute("select decision, count(*) as n from orders group by decision")
            }
            snaps = conn.execute("select observed_at, equity from equity_snapshots order by id asc").fetchall()
        # Старые строки до мультилидера писались без лидера — это сделки wangyou1288
        # (прежний лидер Счёта 1). Для остальных книг — текущий основной лидер.
        legacy_wallet = (
            LEGACY_LEADER_WALLET if self.account_id == "1" else str(self.spec.leader_wallet or "").strip().lower()
        )
        legacy_name = LEGACY_LEADER_NAME if self.account_id == "1" else self._primary_leader_name()
        for rows in (opened, closed_all, recent):
            for item in rows:
                if not item.get("leader_name"):
                    item["leader_name"] = legacy_name
                if not item.get("leader_wallet"):
                    item["leader_wallet"] = legacy_wallet

        open_cost = 0.0
        open_val = 0.0
        open_pnl = 0.0
        for item in opened:
            mk = float(item["mark"]) if item["mark"] is not None else float(item["price"])
            val = float(item["shares"]) * mk
            fee = float(item.get("fee") or 0.0)
            unr = val - float(item["stake"]) - fee
            item["value"] = round(val, 4)
            item["pnl"] = round(unr, 4)
            open_cost += float(item["stake"]) + fee
            open_val += val
            open_pnl += unr

        closed_pnl = sum(float(r.get("pnl") or 0.0) for r in closed_all)
        wins = sum(1 for r in closed_all if float(r.get("pnl") or 0.0) > 0)
        losses = len(closed_all) - wins
        cash = max(0.0, budget + closed_pnl - open_cost)
        equity = max(0.0, cash + open_val)
        wb = cfg.get("wallet_balance")
        if self.account_id == "1" and wb is not None and math.isfinite(float(wb)):
            avail_cash = max(0.0, float(wb))
            sizing_equity = max(0.0, avail_cash + open_val)
        else:
            avail_cash = cash
            sizing_equity = equity

        curve = [{"observed_at": r["observed_at"], "equity": round(float(r["equity"]), 2)} for r in snaps]
        if not curve:
            curve = [{"observed_at": started, "equity": round(budget, 2)}]
        curve.append({"observed_at": _now(), "equity": round(equity, 2)})

        return {
            "account": self.account_id,
            "label": self.spec.label,
            "accounts": account_choices(),
            "enabled": bool(int(cfg["enabled"])),
            "budget": round(budget, 2),
            "start": round(budget, 2),
            "cash": round(cash, 2),
            "availCash": round(avail_cash, 2),
            "equity": round(equity, 2),
            "sizingEquity": round(sizing_equity, 2),
            "fullWalletBalance": self.account_id == "1",
            "openStake": round(open_cost, 2),
            "openPnl": round(open_pnl, 2),
            "closedPnl": round(closed_pnl, 2),
            "totalPnl": round(equity - budget, 2),
            "wins": wins,
            "losses": losses,
            "walletBalance": cfg.get("wallet_balance"),
            "walletAllowance": cfg.get("wallet_allowance"),
            "walletCheckedAt": cfg.get("wallet_checked_at"),
            "lastError": cfg.get("last_error") or "",
            "leader": {
                "wallet": cfg["leader_wallet"],
                "userName": cfg["leader_name"],
                "slot": cfg["leader_slot"],
                "leaders": [
                    {"wallet": item["wallet"], "userName": item["name"], "slot": item["slot"]}
                    for item in self._leaders()
                ],
            },
            "archived": self.archived,
            "leaders": [
                {"wallet": item["wallet"], "userName": item["name"], "slot": item["slot"]}
                for item in self._leaders()
            ],
            "limits": {
                "minStake": MIN_STAKE,
                "maxPosShare": self.max_pos_share,
                "maxEventShare": self.max_event_share,
                "maxEventPositions": self.max_event_positions,
                "maxSlippage": MAX_SLIPPAGE,
                "buyMinPx": BUY_MIN_PX,
                "buyMaxPx": BUY_MAX_PX,
            },
            "perf": compute_perf(budget, equity - budget, started),
            "counts": counts,
            "open": opened,
            "closed": closed_all[:30],
            "orders": recent,
            "curve": curve,
        }


ARCHIVED_LIVE_ACCOUNTS = {
    "2": LiveAccount(
        id="2",
        db_name="live_copy_2.sqlite",
        leader_wallet="0xcc500cbcc8b7cf5bd21975ebbea34f21b5644c82",
        leader_name="justdance",
        leader_slot="paper-16",
        # Несуществующий суффикс: архивная книга не должна унаследовать ключи Счёта 1.
        env_suffix="_archived",
        label="Счёт 3 · justdance (архив)",
        max_pos_share=MAX_POS_SHARE,
        max_event_share=MAX_EVENT_SHARE,
        max_event_positions=MAX_EVENT_POSITIONS,
    ),
    "3": LiveAccount(
        id="3",
        db_name="live_copy_3.sqlite",
        leader_wallet=THIRD_LEADER_WALLET,
        leader_name=THIRD_LEADER_NAME,
        leader_slot=THIRD_LEADER_SLOT,
        # Кошелёк _2 с 23.12.2026 ведёт реальный Deribit IV (barrier_live); архив ключей не трогает.
        env_suffix="_archived",
        label="Счёт 2 · fountaim (архив)",
        max_pos_share=MAX_POS_SHARE,
        max_event_share=MAX_EVENT_SHARE,
        max_event_positions=MAX_EVENT_POSITIONS,
    ),
}


def book_for(account: str | None = None) -> LiveCopyBook:
    """Книга счёта. Архивный счёт (2/3) открывается только для чтения сводки и не торгует."""
    key = str(account or "1").strip() or "1"
    if key in live_accounts():
        return LiveCopyBook(account=key)
    if key in ARCHIVED_LIVE_ACCOUNTS:
        spec = ARCHIVED_LIVE_ACCOUNTS[key]
        return LiveCopyBook(path=db_path(spec.db_name), account=key)
    return LiveCopyBook(account="1")


def all_live_books() -> list[LiveCopyBook]:
    return [LiveCopyBook(account=key) for key in live_accounts()]


def pause_archived_books() -> None:
    """Гасит архивные книги 2/3 на старте сервера, даже если `_init` уже прошёл в этом процессе."""
    for key in ARCHIVED_LIVE_ACCOUNTS:
        book = book_for(key)
        with book._lock, book._connect() as conn:
            conn.execute("update config set enabled = 0 where id = 1")


def _self_check() -> None:
    global _ping
    sent: list[str] = []
    previous = _ping
    _ping = sent.append

    class MockExchange:
        def __init__(self, balance: float = 67.0) -> None:
            self.posts = 0
            self.balance = float(balance)

        def balance_now(self) -> dict:
            return {"ok": True, "balance": self.balance, "allowance": 1_000_000.0, "message": "ok"}

        def preview(self, token: str, ask: float, slippage: float, stake: float) -> dict:
            return {"token": token, "stake": stake, "limit": ask + slippage, "balance": self.balance, "allowance": 1_000_000.0, "skip": None}

        def post(self, preview: dict) -> dict:
            self.posts += 1
            px = preview["limit"] - 0.01
            st = preview["stake"]
            self.balance = max(0.0, round(self.balance - st, 4))
            return {"status": "filled", "order_id": f"ord-{self.posts}", "filled_usd": st, "shares": st / px, "fill_price": px}

    class SkipExchange(MockExchange):
        def preview(self, token: str, ask: float, slippage: float, stake: float) -> dict:
            row = super().preview(token, ask, slippage, stake)
            row["skip"] = "no spending allowance"
            return row

    try:
        _check_book(MockExchange, SkipExchange, sent)
    finally:
        _ping = previous


def _check_book(mock_cls, skip_cls, sent: list[str]) -> None:
    import tempfile

    folder = Path(tempfile.mkdtemp())
    book = LiveCopyBook(folder / "live.sqlite")
    ex = mock_cls()
    book.refresh_wallet(exchange=ex)
    s0 = book.summary()
    assert s0["enabled"] is True and s0["budget"] == 67.0 and s0["walletBalance"] == 67.0
    assert s0["fullWalletBalance"] is True and s0["sizingEquity"] == 67.0 and s0["availCash"] == 67.0

    cmd = {
        "dedupeKey": "tx-1",
        "wallet": DEFAULT_LEADER_WALLET,
        "tokenId": "tok-live-1",
        "conditionId": "cond-1",
        "side": "BUY",
        "price": 0.68,
        "title": "Will X happen?",
        "outcome": "Yes",
        "eventSlug": "ev-1",
        "portfolioUsdc": 33500.0,
        "usdcSize": 1500.0,
        "size": 2205.88,
    }
    # 1. Чужой лидер игнорируется и в чат не пишется
    assert book.apply([{**cmd, "dedupeKey": "tx-other", "wallet": "0x0000"}], quotes={"tok-live-1": {"ask": 0.69}}, exchange=ex) == []
    assert sent == []
    # 2. Живая покупка ComTruise
    r1 = book.apply([cmd], quotes={"tok-live-1": {"ask": 0.69}}, exchange=ex)[0]
    assert r1["decision"] == "filled" and r1["orderId"] == "ord-1" and ex.posts == 1
    assert len(sent) == 1
    assert sent[0].startswith("Живая копия: купил BUY")
    assert "Yes · Will X happen?" in sent[0]
    assert "3.00 $ @ 0.690" in sent[0]
    assert "лидер 0.680" in sent[0]
    # 3. Повтор того же dedupeKey НЕ отправляет второй ордер и не дублирует сообщение
    r_dup = book.apply([cmd], quotes={"tok-live-1": {"ask": 0.69}}, exchange=ex)[0]
    assert r_dup["duplicate"] is True and ex.posts == 1 and len(sent) == 1
    # 4. Срыв после резерва (биржа не взяла ордер) пишется в чат
    skip_ex = skip_cls()
    r_skip = book.apply(
        [{**cmd, "dedupeKey": "tx-skip", "tokenId": "tok-live-skip", "price": 0.40}],
        quotes={"tok-live-skip": {"ask": 0.41}},
        exchange=skip_ex,
    )[0]
    assert r_skip["decision"] == "skipped" and skip_ex.posts == 0
    assert len(sent) == 2
    assert sent[1].startswith("Живая копия: ордер не исполнен")
    assert "Yes · Will X happen?" in sent[1]
    assert "причина: no spending allowance" in sent[1]
    # 5. Пауза блокирует новые ордера. Сам пропуск фильтра в чат не идёт.
    book.set_enabled(False)
    assert sent[-1] == "Живая копия: на паузе"
    paused_at = len(sent)
    r_pause = book.apply([{**cmd, "dedupeKey": "tx-2", "tokenId": "tok-live-2"}], quotes={"tok-live-2": {"ask": 0.50}}, exchange=ex)[0]
    assert r_pause["decision"] == "paused" and ex.posts == 1 and len(sent) == paused_at
    s1 = book.summary()
    assert len(s1["open"]) == 1 and s1["cash"] < 67.0 and s1["perf"]["roiPct"] is not None

    book.reconcile_orders = lambda exchange=None: 0
    saved_quotes = fetch_clob_quotes
    saved_res = fetch_market_resolution
    globals()["fetch_clob_quotes"] = lambda tokens: {}
    globals()["fetch_market_resolution"] = lambda cid: {"tok-live-1": 1.0} if cid == "cond-1" else None
    before_settle = len(sent)
    try:
        closed_n = book.settle()
    finally:
        globals()["fetch_clob_quotes"] = saved_quotes
        globals()["fetch_market_resolution"] = saved_res
    assert closed_n == 1 and len(sent) == before_settle + 1
    assert sent[-1].startswith("Живая копия: выигрыш")
    assert "Yes · Will X happen?" in sent[-1]
    assert "ставка " in sent[-1] and "выплата " in sent[-1]

    # 6. Пропорциональность 5×-ставки и игнорирование уже решённой карты (mark <= 0.03) в event_cap
    book.set_enabled(True)
    # Возвращаем выигрыш на баланс кошелька (как после Auto-Redeem).
    ex.balance = 68.35
    book.refresh_wallet(exchange=ex)
    r_m3 = book.apply(
        [{
            **cmd,
            "dedupeKey": "cs2-map3",
            "tokenId": "tok-map3",
            "conditionId": "cond-map3",
            "title": "CS2: NAVI vs FURIA - Map 3",
            "outcome": "FURIA",
            "eventSlug": "cs2-navi-furia",
            "price": 0.63,
            "portfolioUsdc": 36000.0,
            "usdcSize": 2050.0,
            "size": 3254.0,
        }],
        quotes={"tok-map3": {"ask": 0.63}},
        exchange=ex,
    )[0]
    assert r_m3["decision"] == "filled"
    # Карта 3 проиграна (mark упал до 0.01), но on-chain ещё не закрыта (status='open').
    with book._lock, book._connect() as conn:
        conn.execute("update positions set mark = 0.01 where token_id = 'tok-map3'")
    r_m4 = book.apply(
        [{
            **cmd,
            "dedupeKey": "cs2-map4",
            "tokenId": "tok-map4",
            "conditionId": "cond-map4",
            "title": "CS2: NAVI vs FURIA - Map 4",
            "outcome": "FURIA",
            "eventSlug": "cs2-navi-furia",
            "price": 0.56,
            "portfolioUsdc": 36000.0,
            "usdcSize": 9950.0,
            "size": 17768.0,
        }],
        quotes={"tok-map4": {"ask": 0.56}},
        exchange=ex,
    )[0]
    assert r_m4["decision"] == "filled"
    # Ставка на Map 4 (5× лидера) должна быть не меньше 4× от Map 3 и не упираться в старый event_cap!
    assert r_m4["stake"] >= r_m3["stake"] * 4.0, f"m3={r_m3['stake']}, m4={r_m4['stake']}"

    # 7. Рост баланса кошелька выше стартового budget (сложный процент):
    # при кошельке 200 $ (и budget=67) ставка считается от 200 $ + открытые позиции (~9.00 $ при доле 1500/33500),
    # а не режется стартовым budget=67 (~3.00 $).
    folder_grow = Path(tempfile.mkdtemp())
    book_grow = LiveCopyBook(folder_grow / "live_grow.sqlite", account="1")
    ex_grow = mock_cls(balance=200.0)
    book_grow.refresh_wallet(exchange=ex_grow)
    sg = book_grow.summary()
    assert sg["budget"] == 67.0 and sg["sizingEquity"] == 200.0 and sg["availCash"] == 200.0
    r_grow = book_grow.apply(
        [{**cmd, "dedupeKey": "grow-1", "tokenId": "tok-grow-1"}],
        quotes={"tok-grow-1": {"ask": 0.69}},
        exchange=ex_grow,
    )[0]
    # 1500 / 33500 * 200 = 8.95 $ (против 3.00 $ при budget=67)
    assert r_grow["decision"] == "filled" and 8.90 <= float(r_grow["stake"]) <= 9.00, r_grow
    # И при большой ставке лидера (30% его портфеля) потолок на позицию 35% считается от 200 $ (70 $), а не от 67 $ (23.45 $).
    r_grow_big = book_grow.apply(
        [{**cmd, "dedupeKey": "grow-2", "tokenId": "tok-grow-2", "eventSlug": "ev-grow-2", "usdcSize": 10050.0, "size": 14779.0}],
        quotes={"tok-grow-2": {"ask": 0.69}},
        exchange=ex_grow,
    )[0]
    assert r_grow_big["decision"] == "filled" and float(r_grow_big["stake"]) >= 55.0, r_grow_big

    late = fill_text(title="Will X happen?", outcome="Yes", side="BUY", stake=1.05, price=0.42, leader=0.40, delayed=True)
    assert late.startswith("Живая копия: отложенный ордер исполнился")
    assert "1.05 $ @ 0.420" in late and "лидер 0.400" in late
    assert late.endswith("подтверждено по трейдам CLOB")
    win = settle_text(title="Will X happen?", outcome="Yes", pnl=0.42, stake=1.05, proceeds=1.47, won=True)
    assert win.startswith("Живая копия: выигрыш +0.42 $")
    assert "ставка 1.05 $ · выплата 1.47 $" in win
    loss = settle_text(title="Will X happen?", outcome="No", pnl=-0.80, stake=1.05, proceeds=0.0, won=False)
    assert loss.startswith("Живая копия: проигрыш -0.80 $")

    sentinel = "supersecretkeyvalue"
    sentinel2 = "secondwalletsecretvalue"
    saved_secret = os.environ.get("POLYMARKET_API_SECRET")
    saved_key2 = os.environ.get("POLYMARKET_PRIVATE_KEY_2")
    os.environ["POLYMARKET_API_SECRET"] = sentinel
    os.environ["POLYMARKET_PRIVATE_KEY_2"] = sentinel2
    try:
        hidden = fail_text(title="T", outcome="No", reason=f"err {sentinel} {sentinel2}")
    finally:
        if saved_secret is None:
            os.environ.pop("POLYMARKET_API_SECRET", None)
        else:
            os.environ["POLYMARKET_API_SECRET"] = saved_secret
        if saved_key2 is None:
            os.environ.pop("POLYMARKET_PRIVATE_KEY_2", None)
        else:
            os.environ["POLYMARKET_PRIVATE_KEY_2"] = saved_key2
    assert sentinel not in hidden and sentinel2 not in hidden and "***" in hidden

    # Счёт 2 (justdance, ключи _3) отключён с 20.12.2026: кошелёк _3 занял
    # реальный погодный ансамбль. Живой книги account="2" по умолчанию больше нет,
    # архив justdance открывается только по явному пути и не торгует автоматически.
    try:
        LiveCopyBook(account="2")
        raise AssertionError("account 2 must be disabled")
    except KeyError:
        pass
    assert set(live_accounts()) == {"1"}
    assert set(ARCHIVED_LIVE_ACCOUNTS) == {"2", "3"}
    folder2 = Path(tempfile.mkdtemp())
    saved_budget = os.environ.get("LIVE_COPY_2_BUDGET")
    os.environ["LIVE_COPY_2_BUDGET"] = "40"
    saved_budget3 = os.environ.get("LIVE_COPY_3_BUDGET")
    os.environ.pop("LIVE_COPY_3_BUDGET", None)
    try:
        book2 = LiveCopyBook(folder2 / "live_copy_2.sqlite", account="2")
        s2 = book2.summary()
        assert s2["account"] == "2" and s2["label"].startswith("Счёт 3 · justdance (архив)")
        assert s2["archived"] is True and s2["enabled"] is False
        assert book2.path.resolve() != book.path.resolve()
        ex2 = mock_cls()
        archived = book2.apply(
            [{**cmd, "dedupeKey": "wx-1", "wallet": book2.spec.leader_wallet}],
            quotes={"tok-live-1": {"ask": 0.69}},
            exchange=ex2,
        )
        assert archived == [] and ex2.posts == 0
        assert all(row["token_id"] != "tok-live-1" for row in book.summary()["open"])
    finally:
        if saved_budget is None:
            os.environ.pop("LIVE_COPY_2_BUDGET", None)
        else:
            os.environ["LIVE_COPY_2_BUDGET"] = saved_budget
        if saved_budget3 is None:
            os.environ.pop("LIVE_COPY_3_BUDGET", None)
        else:
            os.environ["LIVE_COPY_3_BUDGET"] = saved_budget3

    # Счёт 3 (ключи _2) — архив fountaim: fountaim теперь копируется на Счёте 1.
    folder3 = Path(tempfile.mkdtemp())
    os.environ.pop("LIVE_COPY_3_BUDGET", None)
    try:
        book3 = LiveCopyBook(folder3 / "live_copy_3.sqlite", account="3")
        s3 = book3.summary()
        assert s3["account"] == "3" and s3["budget"] == 42.0
        assert s3["archived"] is True and s3["enabled"] is False
        assert s3["label"] == "Счёт 2 · fountaim (архив)"
        assert s3["leader"]["wallet"].lower() == THIRD_LEADER_WALLET
        assert s3["leader"]["userName"] == THIRD_LEADER_NAME
        assert s3["limits"]["maxPosShare"] == 0.35
        try:
            LiveCopyBook(account="3")
            raise AssertionError("account 3 must be archived without explicit path")
        except KeyError:
            pass
        ex3 = mock_cls()
        before3 = len(sent)
        archived3 = book3.apply(
            [{**cmd, "dedupeKey": "fnt-1", "wallet": THIRD_LEADER_WALLET}],
            quotes={"tok-live-1": {"ask": 0.69}},
            exchange=ex3,
        )
        assert archived3 == [] and ex3.posts == 0 and len(sent) == before3
        archived_wallet = book3.refresh_wallet()
        assert archived_wallet.get("archived") is True and archived_wallet.get("balance") is None
        with book3._connect() as conn:
            conn.execute("update config set enabled = 1 where id = 1")
        saved_data = os.environ.get("POLY_DATA_DIR")
        os.environ["POLY_DATA_DIR"] = str(folder3)
        try:
            pause_archived_books()
        finally:
            if saved_data is None:
                os.environ.pop("POLY_DATA_DIR", None)
            else:
                os.environ["POLY_DATA_DIR"] = saved_data
        assert book3.summary()["enabled"] is False
    finally:
        if saved_budget3 is not None:
            os.environ["LIVE_COPY_3_BUDGET"] = saved_budget3

    # Счёт 1 копирует только ComTruise; прежние лидеры (wangyou1288, fountaim) не торгуются.
    folder_dual = Path(tempfile.mkdtemp())
    book_dual = LiveCopyBook(folder_dual / "live_copy.sqlite", account="1")
    ex_dual = mock_cls(balance=67.0)
    book_dual.refresh_wallet(exchange=ex_dual)
    assert [item["wallet"] for item in book_dual._leaders()] == [DEFAULT_LEADER_WALLET]
    assert book_dual.spec.leader_name == "ComTruise" and book_dual.spec.leader_slot == "paper-23"
    assert book_dual.apply(
        [{**cmd, "dedupeKey": "old-w", "wallet": LEGACY_LEADER_WALLET, "tokenId": "tok-old"}],
        quotes={"tok-old": {"ask": 0.69}},
        exchange=ex_dual,
    ) == []
    assert book_dual.apply(
        [{**cmd, "dedupeKey": "old-f", "wallet": THIRD_LEADER_WALLET, "tokenId": "tok-old-f"}],
        quotes={"tok-old-f": {"ask": 0.69}},
        exchange=ex_dual,
    ) == []
    assert ex_dual.posts == 0
    r_main = book_dual.apply(
        [{**cmd, "dedupeKey": "main-1", "tokenId": "tok-main", "conditionId": "cond-main",
          "usdcSize": 1500.0, "portfolioUsdc": 33500.0}],
        quotes={"tok-main": {"ask": 0.69}},
        exchange=ex_dual,
    )[0]
    assert r_main["decision"] == "filled", r_main
    dual_summary = book_dual.summary()
    assert [item["userName"] for item in dual_summary["leaders"]] == ["ComTruise"]
    assert dual_summary["label"] == "Счёт 1 · ComTruise"
    row_main = next(row for row in dual_summary["open"] if row["token_id"] == "tok-main")
    assert row_main["leader_name"] == "ComTruise" and row_main["leader_wallet"] == DEFAULT_LEADER_WALLET
    with book_dual._connect(readonly=True) as conn:
        follows_keys = {(r["token_id"], r["leader_wallet"]) for r in conn.execute("select * from follows")}
        cfg_row = dict(conn.execute("select leader_wallet, leader_name, leader_slot from config where id = 1").fetchone())
    assert ("tok-main", DEFAULT_LEADER_WALLET) in follows_keys
    assert cfg_row == {
        "leader_wallet": DEFAULT_LEADER_WALLET,
        "leader_name": "ComTruise",
        "leader_slot": "paper-23",
    }, cfg_row

    # Смена лидера в существующей книге: config обновляется, а budget/started_at и закрытые
    # сделки сохраняются; старые строки без лидера читаются как wangyou1288.
    folder_switch = Path(tempfile.mkdtemp())
    old_path = folder_switch / "live_copy.sqlite"
    old_book = LiveCopyBook(old_path, account="1")
    with old_book._lock, old_book._connect() as conn:
        conn.execute(
            """update config set leader_wallet = ?, leader_name = ?, leader_slot = ?,
                   budget = 64.58, started_at = '2026-12-12T19:38:45+00:00' where id = 1""",
            (LEGACY_LEADER_WALLET, LEGACY_LEADER_NAME, "paper-4"),
        )
        conn.execute(
            """insert into positions (
                 token_id, condition_id, title, outcome, event_slug, shares, price, stake, fee,
                 opened_at, status, closed_at, close_price, pnl, close_reason, mark, order_id,
                 leader_wallet, leader_name
               ) values ('tok-legacy', 'cond-legacy', 'Legacy market', 'Yes', '', 10.0, 0.5, 5.0, 0.1,
                         '2026-12-13T00:00:00+00:00', 'closed', '2026-12-14T00:00:00+00:00', 1.0, 4.9,
                         'resolved_win', 1.0, 'ord-legacy', '', '')"""
        )
    _INITIALIZED.discard(str(old_path.resolve()))
    switched = LiveCopyBook(old_path, account="1")
    sw = switched.summary()
    assert sw["budget"] == 64.58
    assert sw["leader"]["wallet"] == DEFAULT_LEADER_WALLET and sw["leader"]["userName"] == "ComTruise"
    legacy_row = next(row for row in sw["closed"] if row["token_id"] == "tok-legacy")
    assert legacy_row["leader_name"] == LEGACY_LEADER_NAME and legacy_row["leader_wallet"] == LEGACY_LEADER_WALLET
    assert sw["closedPnl"] == 4.9 and sw["budget"] == 64.58

    # Тот же батч на малом остатке: одна команда видит уже уменьшенный balance.
    folder_batch = Path(tempfile.mkdtemp())
    book_batch = LiveCopyBook(folder_batch / "live_copy.sqlite", account="1")
    ex_batch = mock_cls(balance=2.00)
    book_batch.refresh_wallet(exchange=ex_batch)
    batch = book_batch.apply(
        [
            {**cmd, "dedupeKey": "batch-1", "tokenId": "tok-batch-1", "conditionId": "cond-batch-1",
             "eventSlug": "ev-batch-1", "usdcSize": 15000.0, "portfolioUsdc": 33500.0},
            {**cmd, "dedupeKey": "batch-2", "tokenId": "tok-batch-2", "conditionId": "cond-batch-2",
             "eventSlug": "ev-batch-2", "usdcSize": 20000.0, "portfolioUsdc": 33500.0, "price": 0.49},
        ],
        quotes={"tok-batch-1": {"ask": 0.50}, "tok-batch-2": {"ask": 0.50}},
        exchange=ex_batch,
    )
    assert batch[0]["decision"] == "filled", batch
    assert batch[1]["decision"] == "no_cash", batch
    assert ex_batch.posts == 1

    from app import telegram_bot as tg
    saved_creds = tg.credentials
    tg.credentials = lambda: ("", set())
    try:
        assert tg.notify_text("не должно уйти в сеть") is False
    finally:
        tg.credentials = saved_creds
    print("live_copy ok")


if __name__ == "__main__":
    _self_check()
