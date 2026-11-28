"""Один поток записи на файл базы.

Живой тик только кладёт короткую запись в очередь. Страница читает своим соединением:
при WAL чтение не ждёт эту очередь. Обслуживание пишет сюда же, а не в соединение сборщика.
"""

from __future__ import annotations

import asyncio
import logging
import queue
import sqlite3
import threading
from pathlib import Path

from app import db

log = logging.getLogger("writer")

_guard = threading.Lock()
_writers: dict[str, "FileWriter"] = {}
_tls = threading.local()


def read_connection(path: str | Path) -> sqlite3.Connection:
    """Соединение только для чтения, своё на поток. Писатель файла его не занимает."""
    key = _key(path)
    conns = getattr(_tls, "conns", None)
    if conns is None:
        conns = {}
        _tls.conns = conns
    conn = conns.get(key)
    if conn is None:
        conn = db.connect(Path(key), init=False, shared=False)
        conns[key] = conn
    return conn


def _key(path: str | Path) -> str:
    return str(Path(path).resolve())


class FileWriter:
    def __init__(self, path: str) -> None:
        self.path = path
        self._queue: queue.Queue = queue.Queue()
        self._thread = threading.Thread(target=self._run, name="db-writer", daemon=True)
        self._thread.start()

    def submit(self, fn) -> None:
        """Поставить запись и не ждать. Ошибка остаётся в журнале потока."""
        self._queue.put((fn, {}, None))

    def call(self, fn, timeout: float = 180):
        """Дождаться записи. Вызывать не из самого потока писателя."""
        done = threading.Event()
        box: dict = {}
        self._queue.put((fn, box, done))
        if not done.wait(timeout):
            raise TimeoutError(f"запись {self.path} не завершилась за {timeout:.0f} с")
        if "e" in box:
            raise box["e"]
        return box.get("v")

    def _run(self) -> None:
        conn = db.connect(Path(self.path), init=False, shared=False)
        while True:
            fn, box, done = self._queue.get()
            try:
                box["v"] = fn(conn)
            except Exception as exc:
                box["e"] = exc
                if done is None:
                    log.exception("запись %s", self.path)
            finally:
                if done is not None:
                    done.set()


def writer_for(path: str | Path) -> FileWriter:
    key = _key(path)
    with _guard:
        found = _writers.get(key)
        if found is None:
            found = FileWriter(key)
            _writers[key] = found
        return found


async def run_write(commit, conn: sqlite3.Connection, fn):
    """Запись обслуживания: в писателя файла, а не в соединение, которым пользуется сборщик.

    commit is None — разовый скрипт истории, он пишет в своё соединение.
    """
    if commit is None:
        return fn(conn)
    result = commit(fn)
    if asyncio.iscoroutine(result):
        return await result
    return result
