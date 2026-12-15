"""Разовый пересчёт прошлых ставок /pinnacle, /weather, /barrier и live_copy с комиссией taker.

Правила (как в движках): maker-входы бесплатны, taker-входы (trigger taker*) платят
notional * rate * (1 - p), стоп-продажи (model_stop) платят taker fee продажи в bid.
Резолв комиссии не имеет. Заполняет fee, уменьшает pnl закрытых ставок, cash счёта и
историю equity_snapshots. Копитрейд (/copy) уже считал комиссию и не трогается.

Запуск из /app контейнера (по умолчанию dry-run):  python scripts/recalc_fees_other.py [--apply]
"""

from __future__ import annotations

import os
import sqlite3
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.poly_fees import (  # noqa: E402
    FEE_RATE_CRYPTO,
    FEE_RATE_SPORTS,
    FEE_RATE_WEATHER,
    calc_taker_fee,
    estimate_taker_fee_rate,
    taker_sell_net_proceeds,
)

DATA_DIR = os.environ.get("DATA_DIR", "/app/data")
# имя базы -> (ставка, все ли входы тейкерские)
BOOKS = {
    "pinnacle_clv": (FEE_RATE_SPORTS, True),
    "weather": (FEE_RATE_WEATHER, False),
    "barrier": (FEE_RATE_CRYPTO, False),
}


def make_backup(name: str) -> None:
    backup = os.path.join(DATA_DIR, f"{name}.pre_fee_backup.sqlite")
    if os.path.exists(backup) and os.path.getsize(backup) > 0:
        return
    src = sqlite3.connect(os.path.join(DATA_DIR, f"{name}.sqlite"), timeout=60)
    dst = sqlite3.connect(backup)
    src.backup(dst)
    dst.close()
    src.close()


def recalc_book(name: str, rate: float, all_taker: bool, apply: bool) -> None:
    if apply:
        make_backup(name)
    conn = sqlite3.connect(os.path.join(DATA_DIR, f"{name}.sqlite"), timeout=60)
    conn.row_factory = sqlite3.Row
    conn.execute("begin immediate")
    if conn.execute("select 1 from sqlite_master where name = 'fee_recalc'").fetchone():
        print(f"{name}: уже пересчитано, пропуск")
        conn.rollback()
        return
    events, upd, pnl_old, pnl_new = [], [], 0.0, 0.0
    for b in conn.execute("select rowid as rid, * from paper_bets where coalesce(fee, 0) = 0").fetchall():
        entry_fee = 0.0
        if all_taker or str(b["trigger"] or "").startswith("taker"):
            entry_fee = calc_taker_fee(float(b["stake"]), float(b["entry_px"]), rate)
        sell_fee = 0.0
        if b["status"] == "closed" and "close_reason" in b.keys() and b["close_reason"] == "model_stop":
            _, sell_fee = taker_sell_net_proceeds(float(b["shares"]), float(b["close_px"]), rate)
        fee = entry_fee + sell_fee
        if fee <= 0:
            continue
        new_pnl = None if b["pnl"] is None else float(b["pnl"]) - fee
        if new_pnl is not None:
            pnl_old += float(b["pnl"])
            pnl_new += new_pnl
        upd.append((b["rid"], fee, new_pnl))
        if entry_fee > 0:
            events.append((b["opened_at"], entry_fee))
        if sell_fee > 0:
            events.append((b["closed_at"], sell_fee))
    total = sum(u[1] for u in upd)
    cash = float(conn.execute("select cash from paper_account where id = 1").fetchone()[0])
    print(f"== {name} ({'APPLY' if apply else 'dry-run'}): ставок с комиссией {len(upd)}, fees ${total:.3f}, "
          f"pnl закрытых {pnl_old:.2f} -> {pnl_new:.2f}, cash {cash:.2f} -> {cash - total:.2f}")
    if not apply:
        conn.rollback()
        return
    for rid, fee, new_pnl in upd:
        conn.execute("update paper_bets set fee = ? where rowid = ?", (fee, rid))
        if new_pnl is not None:
            conn.execute("update paper_bets set pnl = ? where rowid = ?", (new_pnl, rid))
    conn.execute("update paper_account set cash = cash - ? where id = 1", (total,))
    fix_equity(conn, events)
    conn.execute("create table fee_recalc (applied_at text, total_fee real)")
    conn.execute("insert into fee_recalc values (datetime('now'), ?)", (total,))
    conn.commit()
    print(f"{name}: записано")


def fix_equity(conn: sqlite3.Connection, events: list) -> None:
    """Вычитает накопленные комиссии из истории cash/equity (events: (время, сумма))."""
    if not conn.execute("select 1 from sqlite_master where name = 'equity_snapshots'").fetchone():
        return
    events.sort(key=lambda e: str(e[0]))
    cum, i = 0.0, 0
    for row in conn.execute("select id, observed_at from equity_snapshots order by id").fetchall():
        while i < len(events) and str(events[i][0]) <= str(row["observed_at"]):
            cum += events[i][1]
            i += 1
        if cum > 0:
            conn.execute(
                "update equity_snapshots set cash = cash - ?, equity = equity - ? where id = ?",
                (cum, cum, row["id"]),
            )


def recalc_live(apply: bool) -> None:
    """live_copy: правим только записи с fee = 0 (оценка по ставке рынка), только fee и pnl."""
    if apply:
        make_backup("live_copy")
    conn = sqlite3.connect(os.path.join(DATA_DIR, "live_copy.sqlite"), timeout=60)
    conn.row_factory = sqlite3.Row
    conn.execute("begin immediate")
    if conn.execute("select 1 from sqlite_master where name = 'fee_recalc'").fetchone():
        print("live_copy: уже пересчитано, пропуск")
        conn.rollback()
        return
    total = 0.0
    for p in conn.execute("select rowid as rid, * from positions where coalesce(fee, 0) = 0").fetchall():
        rate = estimate_taker_fee_rate(p["event_slug"] or "", p["title"] or "")
        fee = calc_taker_fee(float(p["stake"]), float(p["price"]), rate)
        if fee <= 0:
            continue
        total += fee
        new_pnl = None if p["pnl"] is None else float(p["pnl"]) - fee
        print(f"live_copy: {p['title'][:45]} fee {fee:.4f}, pnl {p['pnl']} -> {new_pnl}")
        if apply:
            conn.execute("update positions set fee = ?, pnl = ? where rowid = ?", (fee, new_pnl, p["rid"]))
    if apply:
        conn.execute("create table fee_recalc (applied_at text, total_fee real)")
        conn.execute("insert into fee_recalc values (datetime('now'), ?)", (total,))
        conn.commit()
    else:
        conn.rollback()


if __name__ == "__main__":
    do = "--apply" in sys.argv
    for book, (r, at) in BOOKS.items():
        recalc_book(book, r, at, do)
    recalc_live(do)

