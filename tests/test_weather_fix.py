import sqlite3, tempfile, time
from pathlib import Path
from app import weather_live as wl

class _Ex:
    def __init__(self, ok=True):
        self.ok = ok
    def balance_now(self):
        return {"ok": self.ok, "balance": 23.38, "allowance": 1e6, "message": "ok" if self.ok else "Баланс не прочитан: PolyApiException[status_code=400, ...]"}

def test_weather_refresh_wallet_clears_stale_balance_error(tmp_path: Path) -> None:
    book = wl.WeatherLiveBook(path=tmp_path / "w.sqlite")
    book._executor = _Ex(ok=False)
    book.sync_healthy = True
    out = book.refresh_wallet()
    assert out["ok"] is False
    with book._connect(readonly=True) as conn:
        assert str(book._cfg(conn)["last_error"]).startswith("Баланс не прочитан")
    book._executor = _Ex(ok=True)
    out2 = book.refresh_wallet()
    assert out2["ok"] is True
    with book._connect(readonly=True) as conn:
        assert not str(book._cfg(conn)["last_error"]).startswith("Баланс не прочитан")
