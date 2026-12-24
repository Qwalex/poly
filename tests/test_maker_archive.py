from pathlib import Path
from unittest.mock import patch

from fastapi.testclient import TestClient

from app import momoney_live, pfair_live


def test_archive_routes_never_access_exchange_or_initialize_database(tmp_path):
    is_file = Path.is_file
    with patch.object(Path, "is_file", lambda p: p.name != ".env" and is_file(p)):
        from app.main import app

    # Без контекстного менеджера: lifespan с коллекторами не запускается.
    client = TestClient(app)
    for module, name in ((pfair_live, "pfair"), (momoney_live, "momoney")):
        path = tmp_path / f"{name}_live.sqlite"
        with patch.object(module, "db_path", return_value=path), patch.object(module, "get_executor") as executor:
            url = f"/api/{name}-live"
            for action in ("toggle", "refresh", "cancel-all"):
                assert client.post(f"{url}/{action}", json={"enabled": True}).status_code == 409
            assert client.get(url).json()["mode"] == "archive"
            assert not path.exists()
            executor.assert_not_called()
            html = client.get(f"/{name}-live").text
            assert "Архив · только чтение" in html
            assert "btn-toggle" not in html and "btn-cancel-all" not in html
