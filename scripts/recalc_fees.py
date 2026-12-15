"""Разовый пересчёт прошлых сделок /pfair и /momoney с комиссией Polymarket taker.

До внедрения комиссии все позиции писались с fee = 0. Скрипт:
  * тейкерская часть входа = позиция минус исполненные мейкерские лимитки (paper_orders);
  * fee = notional * rate * (1 - p) по тейкерской части (rate из app.poly_fees);
  * для стоп-продаж добавляет комиссию продажи в bid;
  * уменьшает pnl закрытых позиций, cash счёта и историю equity на уплаченные комиссии.
Резолв и on-chain MERGE комиссии не имеют.

Запуск из /app контейнера (по умолчанию dry-run):
  python scripts/recalc_fees.py pfair
  python scripts/recalc_fees.py momoney --apply
Повторный запуск блокируется таблицей fee_recalc. Перед записью делается бэкап.
"""

from __future__ import annotations

import os
import sqlite3
import sys
from collections import defaultdict

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.poly_fees import calc_taker_fee, fee_rate_for_frame, taker_sell_net_proceeds  # noqa: E402

DATA_DIR = os.environ.get("DATA_DIR", "/app/data")


def compute(conn: sqlite3.Connection):
    # Позиции, уже записанные движком с комиссией (fee > 0), не трогаем.
    positions = [
        dict(r) for r in conn.execute("select rowid as rid, * from positions where coalesce(fee, 0) = 0")
    ]
    maker = defaultdict(lambda: [0.0, 0.0])  # (frame, start_ts, side) -> [shares, stake]
    for o in conn.execute(
        "select frame, start_ts, side, shares, fill_px from paper_orders where status = 'filled' and fill_px is not null"
    ):
        k = (o["frame"], int(o["start_ts"]), o["side"])
        maker[k][0] += float(o["shares"])
        maker[k][1] += float(o["shares"]) * float(o["fill_px"])

    groups = defaultdict(list)
    for p in positions:
        groups[(p["frame"], int(p["start_ts"]), p["side"])].append(p)

    events = []  # (ts, amount) для истории equity
    stats = defaultdict(lambda: [0.0, 0.0, 0.0])  # frame -> [fees, pnl до, pnl после]
    for key, rows in groups.items():
        frame = key[0]
        rate = fee_rate_for_frame(frame)
        tot_shares = sum(float(r["shares"]) for r in rows)
        tot_stake = sum(float(r["stake"]) for r in rows)
        m_shares, m_stake = maker.get(key, [0.0, 0.0])
        m_shares, m_stake = min(m_shares, tot_shares), min(m_stake, tot_stake)
        t_shares, t_stake = tot_shares - m_shares, tot_stake - m_stake
        entry_fee_total = 0.0
        if t_stake > 0.01 and t_shares > 1e-6:
            entry_fee_total = calc_taker_fee(t_stake, t_stake / t_shares, rate)
        for r in rows:
            share = float(r["stake"]) / tot_stake if tot_stake > 0 else 0.0
            entry_fee = entry_fee_total * share
            sell_fee = 0.0
            reason = str(r["close_reason"] or "")
            if r["status"] == "closed" and reason.startswith("стоп-продажа") and r["close_price"] is not None:
                _, sell_fee = taker_sell_net_proceeds(float(r["shares"]), float(r["close_price"]), rate)
            r["new_fee"] = entry_fee + sell_fee
            stats[frame][0] += r["new_fee"]
            if entry_fee > 0:
                events.append((r["opened_at"], entry_fee))
            if sell_fee > 0 and r["closed_at"]:
                events.append((r["closed_at"], sell_fee))
            if r["status"] == "closed" and r["pnl"] is not None:
                r["new_pnl"] = float(r["pnl"]) - r["new_fee"]
                stats[frame][1] += float(r["pnl"])
                stats[frame][2] += r["new_pnl"]
    return positions, events, stats



def make_backup(name: str) -> str:
    """Бэкап отдельным соединением ДО записывающей транзакции (иначе backup() блокируется)."""
    src = sqlite3.connect(os.path.join(DATA_DIR, f"{name}.sqlite"), timeout=60)
    backup = os.path.join(DATA_DIR, f"{name}.pre_fee_backup.sqlite")
    if os.path.exists(backup):
        if os.path.getsize(backup) > 0:
            src.close()
            return backup  # исходный бэкап уже есть, не затираем
        os.remove(backup)
    dst = sqlite3.connect(backup)
    src.backup(dst)
    dst.close()
    src.close()
    return backup


def recalc(name: str, apply: bool) -> None:
    backup = make_backup(name) if apply else None
    conn = sqlite3.connect(os.path.join(DATA_DIR, f"{name}.sqlite"), timeout=60)
    conn.row_factory = sqlite3.Row
    conn.execute("begin immediate")
    if conn.execute("select 1 from sqlite_master where name = 'fee_recalc'").fetchone():
        print(f"{name}: уже пересчитано (fee_recalc), пропуск")
        conn.rollback()
        return
    positions, events, stats = compute(conn)
    total_fee = sum(v[0] for v in stats.values())
    cash_old = float(conn.execute("select cash from account where id = 1").fetchone()["cash"])
    print(f"== {name} ({'APPLY' if apply else 'dry-run'})")
    print(f"{'frame':8} {'fees$':>8} {'pnl до':>9} {'pnl после':>10}")
    for fr in sorted(stats):
        print(f"{fr:8} {stats[fr][0]:8.2f} {stats[fr][1]:9.2f} {stats[fr][2]:10.2f}")
    print(f"{'ИТОГО':8} {total_fee:8.2f} {sum(v[1] for v in stats.values()):9.2f} {sum(v[2] for v in stats.values()):10.2f}")
    print(f"cash: {cash_old:.2f} -> {cash_old - total_fee:.2f}")
    if not apply:
        conn.rollback()
        return

    for p in positions:
        if p["new_fee"] > 0:
            conn.execute("update positions set fee = ? where rowid = ?", (p["new_fee"], p["rid"]))
        if "new_pnl" in p:
            conn.execute("update positions set pnl = ? where rowid = ?", (p["new_pnl"], p["rid"]))
    conn.execute("update account set cash = cash - ? where id = 1", (total_fee,))

    events.sort()
    cum, i = 0.0, 0
    for row in conn.execute("select id, observed_at from equity order by id").fetchall():
        while i < len(events) and events[i][0] <= row["observed_at"]:
            cum += events[i][1]
            i += 1
        if cum > 0:
            conn.execute("update equity set equity = equity - ? where id = ?", (cum, row["id"]))
    conn.execute("create table fee_recalc (applied_at text, total_fee real)")
    conn.execute("insert into fee_recalc values (datetime('now'), ?)", (total_fee,))
    conn.commit()
    print(f"{name}: записано, бэкап {backup}")


if __name__ == "__main__":
    names = [a for a in sys.argv[1:] if not a.startswith("--")]
    for db in names or ["pfair", "momoney"]:
        recalc(db, "--apply" in sys.argv)
