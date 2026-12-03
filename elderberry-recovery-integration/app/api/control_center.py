from pathlib import Path

from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles


DEFAULT_DIST_DIR = (
    Path(__file__).resolve().parents[2]
    / "control-center"
    / "frontend"
    / "dist"
)


def register_control_center(
    app: FastAPI,
    dist_dir: Path = DEFAULT_DIST_DIR,
) -> bool:
    """Register built frontend files without changing API routes."""

    dist_dir = Path(dist_dir)

    if not dist_dir.is_dir() or dist_dir.is_symlink():
        return False

    dist_dir = dist_dir.resolve()

    index_path = dist_dir / "index.html"
    assets_dir = dist_dir / "assets"

    if not index_path.is_file() or index_path.is_symlink():
        return False

    if not assets_dir.is_dir() or assets_dir.is_symlink():
        return False

    def serve_file(filename: str, media_type: str):
        path = dist_dir / filename

        if not path.is_file() or path.is_symlink():
            raise HTTPException(
                status_code=404,
                detail="Control Center file not found",
            )

        return FileResponse(
            path,
            media_type=media_type,
            headers={
                "Cache-Control": "no-store",
                "X-Content-Type-Options": "nosniff",
            },
        )

    @app.get("/", include_in_schema=False)
    def control_center_index():
        return serve_file("index.html", "text/html")

    @app.get("/favicon.svg", include_in_schema=False)
    def control_center_favicon():
        return serve_file("favicon.svg", "image/svg+xml")

    @app.get("/icons.svg", include_in_schema=False)
    def control_center_icons():
        return serve_file("icons.svg", "image/svg+xml")

    app.mount(
        "/assets",
        StaticFiles(
            directory=str(assets_dir),
            follow_symlink=False,
        ),
        name="control-center-assets",
    )

    return True
