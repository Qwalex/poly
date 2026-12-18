"""Проверка ключей Polymarket без отправки ордера.

Читает .env в корне polyhistory. Печатает только хвост адреса, тип подписи,
баланс и разрешение на списание. Приватный ключ и API-секреты не выводит.

Какой ключ куда (счета 2 и 3 — те же имена с суффиксом _2 / _3):
  POLYMARKET_PRIVATE_KEY_3   приватный ключ подписанта, 64 hex, можно с 0x
  POLYMARKET_FUNDER_3        адрес, на котором на сайте лежат деньги, 0x и 40 hex
  POLYMARKET_SIGNATURE_TYPE_3  0 свой ключ, 1 Magic/email, 2 Gnosis Safe, 3 deposit wallet
                             если не задан, счёт берёт тип первого

Запуск из корня polyhistory:

  python scripts/probe_polymarket_keys.py
  python scripts/probe_polymarket_keys.py --account 3
  python scripts/probe_polymarket_keys.py --account 3 --types 0,1,2,3
"""

from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

KINDS = {0: "свой ключ", 1: "Magic/email", 2: "Gnosis Safe", 3: "deposit wallet"}


def load_env(path: Path) -> None:
    if not path.is_file():
        raise SystemExit(f"нет файла {path}")
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        name, value = line.split("=", 1)
        os.environ[name.strip()] = value.strip().strip('"').strip("'")


def signer_address(private_key: str) -> str | None:
    try:
        from eth_account import Account
    except ImportError:
        return None
    try:
        return Account.from_key(private_key).address
    except Exception:
        return None


def tail(value: str) -> str:
    value = value.strip()
    return value[-4:] if len(value) >= 4 else "—"


def probe_one(suffix: str, signature: int | None) -> dict:
    from app.trading import Exchange

    sig_name = f"POLYMARKET_SIGNATURE_TYPE{suffix}"
    saved = os.environ.get(sig_name)
    if signature is None:
        os.environ.pop(sig_name, None)
    else:
        os.environ[sig_name] = str(signature)
    try:
        result = Exchange(env_suffix=suffix).probe()
    finally:
        if saved is None:
            os.environ.pop(sig_name, None)
        else:
            os.environ[sig_name] = saved
    return result


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--env", default=str(ROOT / ".env"))
    parser.add_argument("--account", default="2", choices=("1", "2", "3"))
    parser.add_argument(
        "--types",
        default="0,1,2,3",
        help="какие типы подписи пробовать, через запятую; пусто — только то, что уже в .env",
    )
    args = parser.parse_args()
    load_env(Path(args.env))

    suffix = "" if args.account == "1" else f"_{args.account}"
    key_name = f"POLYMARKET_PRIVATE_KEY{suffix}"
    funder_name = f"POLYMARKET_FUNDER{suffix}"
    sig_name = f"POLYMARKET_SIGNATURE_TYPE{suffix}"
    private_key = (os.environ.get(key_name) or "").strip()
    funder = (os.environ.get(funder_name) or "").strip()
    current = (os.environ.get(sig_name) or "").strip()
    fallback = (os.environ.get("POLYMARKET_SIGNATURE_TYPE") or "").strip()

    print(f"счёт {args.account}")
    print(f"  {key_name}: {'задан' if private_key else 'нет'}, длина {len(private_key)}")
    signer = signer_address(private_key) if private_key else None
    if signer:
        print(f"  адрес из приватного ключа: …{tail(signer)}")
    print(f"  {funder_name}: {'…' + tail(funder) if funder else 'нет'}")
    if suffix and not current:
        print(f"  {sig_name} не задан, запасной тип первого счёта: {fallback or '0'}")
    else:
        print(f"  тип подписи в .env: {current or 'не задан'}")

    if not private_key or not funder:
        raise SystemExit("в .env нет пары ключ + адрес для этого счёта")

    raw_types = [item.strip() for item in args.types.split(",") if item.strip()]
    types = [int(item) for item in raw_types] if raw_types else [None]
    print()
    best: tuple[int, float] | None = None
    for signature in types:
        label = "как в .env" if signature is None else f"{signature} {KINDS.get(signature, '')}".strip()
        result = probe_one(suffix, signature)
        balance = result.get("balance")
        allowance = result.get("allowance")
        mark = "ok" if result.get("ok") else "ошибка"
        print(
            f"  тип {label}: {mark}, баланс {balance if balance is not None else '—'} $, "
            f"allowance {allowance if allowance is not None else '—'}"
        )
        message = str(result.get("message") or "").replace("\n", " ")
        if message:
            print(f"    {message}")
        if result.get("ok") and isinstance(balance, (int, float)) and (best is None or balance > best[1]):
            best = (signature if signature is not None else -1, float(balance))

    print()
    if best and best[1] > 0 and best[0] >= 0:
        print(
            f"Деньги видит тип {best[0]} ({KINDS.get(best[0], '')}). "
            f"В .env поставьте {sig_name}={best[0]}"
        )
    elif best and best[1] > 0:
        print("Баланс виден с типом, который уже записан в .env.")
    else:
        print(
            "Ни один тип подписи не показал баланс больше нуля. "
            f"{funder_name} должен быть адресом со страницы Polymarket, где лежит баланс, "
            f"а {key_name} — ключом, которым этот адрес управляется."
        )


if __name__ == "__main__":
    main()
