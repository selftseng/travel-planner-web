from __future__ import annotations

from collections import defaultdict
import os
from pathlib import Path
import threading
import time
from typing import Any, Callable

from flask import Blueprint, jsonify, make_response, render_template, request, send_from_directory
from pydantic import ValidationError

from studio_gemini_v11 import generate_studio_narrative
from studio_scheduler_v11 import generate_studio_plan
from studio_schemas_v11 import StudioPlanRequest

BASE_DIR = Path(__file__).resolve().parent

STUDIO_CSP = (
    "default-src 'self'; "
    "script-src 'self' 'unsafe-inline' https://cdn.jsdelivr.net https://maps.googleapis.com https://maps.gstatic.com; "
    "style-src 'self' 'unsafe-inline' https://cdn.jsdelivr.net https://fonts.googleapis.com; "
    "img-src 'self' data: https://*.basemaps.cartocdn.com https://tile.openstreetmap.org https://maps.googleapis.com https://maps.gstatic.com https://*.ggpht.com; "
    "connect-src 'self' https://maps.googleapis.com; "
    "frame-ancestors 'self'; "
    "base-uri 'self'; "
    "form-action 'self'"
)


class _SimpleRateLimiter:
    """輕量級滑動視窗限流器，防止 /api/studio/narrative 遭短時間連續洗請求耗盡 Gemini 額度。"""

    def __init__(self, max_requests: int = 12, window_sec: int = 60) -> None:
        self._max = max_requests
        self._window = window_sec
        self._buckets: dict[str, list[float]] = defaultdict(list)
        self._lock = threading.Lock()

    def allow(self, key: str) -> bool:
        now = time.monotonic()
        cutoff = now - self._window
        with self._lock:
            if len(self._buckets) > 500:
                stale = [k for k, v in self._buckets.items() if not v or v[-1] <= cutoff]
                for k in stale:
                    self._buckets.pop(k, None)
            events = [t for t in self._buckets[key] if t > cutoff]
            if len(events) >= self._max:
                self._buckets[key] = events
                return False
            events.append(now)
            self._buckets[key] = events
            return True


_narrative_limiter = _SimpleRateLimiter(max_requests=12, window_sec=60)


def create_studio_blueprint(
    genai_client: Any | None = None,
    model_name: str | None = None,
    csrf_provider: Callable[[], str] | None = None,
    auth_decorator: Callable[[Callable[..., Any]], Callable[..., Any]] | None = None,
    show_travel_planner_link: bool = True,
    route_path: str = "/route-studio",
    place_fn: Callable[..., Any] | None = None,
    transit_fn: Callable[..., Any] | None = None,
    blog_fn: Callable[..., Any] | None = None,
) -> Blueprint:
    """建立可獨立掛載的 Route Studio Blueprint，直接共用 Travel Planner 既有的 Gemini Client 與登入保護。"""
    bp = Blueprint("studio_bp", __name__)
    normalized_path = "/" + (route_path or "/route-studio").strip().strip("/")
    if normalized_path in {"/", "/health", "/ask"} or normalized_path.startswith(("/api/", "/auth/")):
        normalized_path = "/route-studio"

    @bp.get(normalized_path)
    def route_studio_page():
        csrf_token = csrf_provider() if callable(csrf_provider) else ""
        resp = make_response(
            render_template(
                "route-studio.html",
                csrf_token=csrf_token,
                show_travel_planner_link=show_travel_planner_link,
                google_maps_browser_key=os.environ.get("GOOGLE_MAPS_BROWSER_KEY", "").strip(),
            )
        )
        resp.headers["Cache-Control"] = "no-store, no-cache, must-revalidate, max-age=0"
        resp.headers["Pragma"] = "no-cache"
        resp.headers["X-Content-Type-Options"] = "nosniff"
        resp.headers["X-Frame-Options"] = "SAMEORIGIN"
        resp.headers["Referrer-Policy"] = "strict-origin-when-cross-origin"
        resp.headers["Content-Security-Policy"] = STUDIO_CSP
        return resp

    @bp.get("/studioReducer.js")
    @bp.get(f"{normalized_path}/studioReducer.js")
    def studio_reducer_js():
        return send_from_directory(str(BASE_DIR), "studioReducer.js", mimetype="text/javascript")

    @bp.post("/api/studio/plan")
    def post_studio_plan():
        payload = request.get_json(silent=True)
        if not isinstance(payload, dict):
            raw = request.get_data(cache=True)
            msg = "Request body is empty." if not raw else "Invalid JSON object."
            return (
                jsonify(
                    {
                        "error": "INVALID_JSON_BODY",
                        "schema_version": "1.1",
                        "errors": [{"field": "__root__", "loc": [], "type": "json_invalid", "message": msg}],
                    }
                ),
                400,
            )
        try:
            req_model = StudioPlanRequest.model_validate(payload)
        except ValidationError as exc:
            errs = [
                {
                    "field": ".".join(str(x) for x in item.get("loc", [])) or "__root__",
                    "loc": list(item.get("loc", [])),
                    "type": item.get("type", "value_error"),
                    "message": item.get("msg", "Invalid value"),
                }
                for item in exc.errors()
            ]
            return (
                jsonify(
                    {
                        "error": "SCHEMA_VALIDATION_ERROR",
                        "schema_version": "1.1",
                        "error_count": len(errs),
                        "errors": errs,
                    }
                ),
                400,
            )
        return jsonify(generate_studio_plan(req_model).model_dump()), 200

    def _narrative_view():
        client_ip = (request.remote_addr or "unknown").strip()
        if not _narrative_limiter.allow(client_ip):
            return jsonify({"error": "RATE_LIMITED", "message": "請求過於頻繁，請稍候再試。"}), 429
        payload = request.get_json(silent=True)
        if not isinstance(payload, dict):
            return jsonify({"error": "INVALID_JSON_BODY", "message": "Invalid JSON object."}), 400
        return jsonify(
            generate_studio_narrative(
                payload,
                genai_client=genai_client,
                model_name=model_name,
                place_fn=place_fn,
                transit_fn=transit_fn,
                blog_fn=blog_fn,
            )
        ), 200

    if callable(auth_decorator):
        _narrative_view = auth_decorator(_narrative_view)

    bp.add_url_rule("/api/studio/narrative", "post_studio_narrative", _narrative_view, methods=["POST"])
    return bp


studio_bp = create_studio_blueprint(show_travel_planner_link=False)
