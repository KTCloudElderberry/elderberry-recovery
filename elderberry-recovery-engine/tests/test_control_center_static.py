from pathlib import Path

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from app.api.control_center import register_control_center


@pytest.fixture
def dist_dir(tmp_path):
    dist = tmp_path / "dist"
    dist.mkdir()

    assets = dist / "assets"
    assets.mkdir()

    (dist / "index.html").write_text(
        '<html><div id="root"></div></html>',
        encoding="utf-8",
    )

    (dist / "favicon.svg").write_text(
        "<svg></svg>",
        encoding="utf-8",
    )

    (dist / "icons.svg").write_text(
        "<svg></svg>",
        encoding="utf-8",
    )

    (assets / "test.js").write_text(
        "console.log('test');",
        encoding="utf-8",
    )

    (assets / "test.css").write_text(
        "body { margin: 0; }",
        encoding="utf-8",
    )

    return dist


@pytest.fixture
def client(dist_dir):
    app = FastAPI()

    @app.get("/health")
    def health():
        return {"status": "healthy"}

    @app.get("/api/v1/test-probe")
    def probe():
        return {"probe": "preserved"}

    assert register_control_center(app, dist_dir)

    with TestClient(app) as test_client:
        yield test_client


def test_index_content_and_headers(client, dist_dir):
    response = client.get("/")

    assert response.status_code == 200
    assert response.content == (
        dist_dir / "index.html"
    ).read_bytes()
    assert "text/html" in response.headers["content-type"]
    assert response.headers["cache-control"] == "no-store"
    assert response.headers["x-content-type-options"] == "nosniff"


@pytest.mark.parametrize(
    "url, filename",
    [
        ("/assets/test.js", "assets/test.js"),
        ("/assets/test.css", "assets/test.css"),
        ("/favicon.svg", "favicon.svg"),
        ("/icons.svg", "icons.svg"),
    ],
)
def test_static_files(client, dist_dir, url, filename):
    response = client.get(url)

    assert response.status_code == 200
    assert response.content == (
        dist_dir / filename
    ).read_bytes()


def test_health_route_preserved(client):
    response = client.get("/health")

    assert response.status_code == 200
    assert response.json() == {"status": "healthy"}


def test_api_route_preserved(client):
    response = client.get("/api/v1/test-probe")

    assert response.status_code == 200
    assert response.json() == {"probe": "preserved"}


def test_swagger_preserved(client):
    assert client.get("/docs").status_code == 200


def test_openapi_preserved(client):
    response = client.get("/openapi.json")

    assert response.status_code == 200

    paths = response.json()["paths"]

    assert "/health" in paths
    assert "/api/v1/test-probe" in paths
    assert "/" not in paths
    assert "/favicon.svg" not in paths
    assert "/icons.svg" not in paths


@pytest.mark.parametrize(
    "url",
    [
        "/api/v1/nonexistent",
        "/assets/nonexistent.js",
        "/.env",
        "/recovery.db",
        "/app/main.py",
        "/assets/%2e%2e/index.html",
    ],
)
def test_restricted_paths(client, url):
    assert client.get(url).status_code == 404


@pytest.mark.parametrize(
    "method",
    ["POST", "PUT", "PATCH", "DELETE", "OPTIONS"],
)
def test_static_root_rejects_mutations(client, method):
    assert client.request(method, "/").status_code == 405


def test_missing_dist(tmp_path):
    app = FastAPI()

    assert register_control_center(
        app, tmp_path / "missing"
    ) is False

    with TestClient(app) as client:
        assert client.get("/").status_code == 404


def test_incomplete_dist(tmp_path):
    dist = tmp_path / "dist"
    dist.mkdir()

    assert register_control_center(
        FastAPI(), dist
    ) is False


def test_missing_assets_directory(dist_dir):
    assets = dist_dir / "assets"

    for path in assets.iterdir():
        path.unlink()

    assets.rmdir()

    assert register_control_center(
        FastAPI(), dist_dir
    ) is False


def test_external_asset_symlink_blocked(
    client, dist_dir, tmp_path
):
    outside = tmp_path / "outside.txt"
    outside.write_text("Synthetic outside file")

    (dist_dir / "assets" / "outside.txt").symlink_to(
        outside
    )

    response = client.get("/assets/outside.txt")

    assert response.status_code == 404


def test_index_symlink_rejected(dist_dir, tmp_path):
    outside = tmp_path / "outside.html"
    outside.write_text("Synthetic outside file")

    index = dist_dir / "index.html"
    index.unlink()
    index.symlink_to(outside)

    assert register_control_center(
        FastAPI(), dist_dir
    ) is False


def test_dist_symlink_rejected(dist_dir, tmp_path):
    linked_dist = tmp_path / "linked-dist"
    linked_dist.symlink_to(
        dist_dir, target_is_directory=True
    )

    assert register_control_center(
        FastAPI(), linked_dist
    ) is False


def test_missing_favicon(client, dist_dir):
    (dist_dir / "favicon.svg").unlink()

    assert client.get("/favicon.svg").status_code == 404


def test_missing_icons(client, dist_dir):
    (dist_dir / "icons.svg").unlink()

    assert client.get("/icons.svg").status_code == 404
