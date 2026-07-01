from __future__ import annotations

import json
from datetime import date

from flask import Flask, Response, jsonify, render_template, request

from dwh.api.service import WarehouseService
from dwh.config import settings
from dwh.database import get_db, init_schema, ping

BASE = "/api/v1"


def create_app(db=None) -> Flask:
    app = Flask(__name__)
    service = WarehouseService(db)

    def _page():
        offset = max(0, request.args.get("offset", default=0, type=int))
        limit = request.args.get("limit", default=settings.api_default_limit, type=int)
        limit = max(1, min(limit, settings.api_max_limit))
        return offset, limit

    @app.get("/health")
    def health():
        try:
            ping()
            return jsonify(status="ok", database="connected")
        except Exception as exc:
            return jsonify(status="error", detail=str(exc)), 503

    # [Q1]
    @app.get(f"{BASE}/assets")
    def list_assets():
        offset, limit = _page()
        return jsonify(service.list_asset_ids(offset, limit))

    # [Q2]
    @app.get(f"{BASE}/assets/<path:asset_id>")
    def asset_detail(asset_id):
        detail = service.asset_detail(asset_id)
        if not detail:
            return jsonify(error="asset not found"), 404
        return jsonify(detail)

    # [Q3]
    @app.get(f"{BASE}/data-sources")
    def list_sources():
        offset, limit = _page()
        return jsonify(service.list_data_source_ids(offset, limit))

    # [Q4]
    @app.get(f"{BASE}/data-sources/<path:data_source_id>")
    def source_detail(data_source_id):
        detail = service.data_source_detail(data_source_id)
        if not detail:
            return jsonify(error="data source not found"), 404
        return jsonify(detail)

    # [Q5]
    @app.get(f"{BASE}/data")
    def time_series():
        asset_id = request.args.get("assetId")
        data_source_id = request.args.get("dataSourceId")
        if not asset_id or not data_source_id:
            return jsonify(error="assetId and dataSourceId are required"), 400
        try:
            start = _parse_date(request.args.get("startBusinessDate"), date.min)
            end = _parse_date(request.args.get("endBusinessDate"), date.max)
        except ValueError:
            return jsonify(error="dates must be YYYY-MM-DD"), 400
        include = request.args.get("includeAttributes", "false").lower() == "true"

        if request.args.get("stream", "false").lower() == "true":
            return _ndjson(service.stream_time_series(asset_id, data_source_id, start, end))
        return jsonify(service.time_series(asset_id, data_source_id, start, end, include))

    # analytics results (lab 7)
    @app.get(f"{BASE}/analytics/totals")
    def analytics_totals():
        return jsonify(service.totals())

    @app.get(f"{BASE}/analytics/regression")
    def analytics_regression():
        limit = request.args.get("limit", default=500, type=int)
        return jsonify(service.regression_results(limit))

    @app.post(f"{BASE}/assistant")
    def assistant():
        # llm assistant grounded via the same tools the mcp server exposes
        question = (request.get_json(silent=True) or {}).get("question", "").strip()
        if not question:
            return jsonify(error="question is required"), 400
        try:
            from dwh.llm.assistant import Assistant
            answer = Assistant().ask(question)
            return jsonify(answer=answer)
        except Exception as exc:
            return jsonify(error=str(exc)), 502

    # html pages (each consumes the json endpoints above)
    @app.get("/")
    def home():
        return render_template("home.html", page="home")

    @app.get("/assets")
    def assets_page():
        return render_template("assets.html", page="assets")

    @app.get("/data-sources")
    def sources_page():
        return render_template("sources.html", page="sources")

    @app.get("/data")
    def data_page():
        return render_template("data.html", page="data")

    @app.get("/analytics")
    def analytics_page():
        return render_template("analytics.html", page="analytics")

    @app.get("/chat")
    def chat():
        return render_template("chat.html", page="chat")

    if db is None:
        try:
            init_schema(get_db())
        except Exception:
            pass  # keep the app importable even without a live db
    return app


def _parse_date(value: str | None, default: date) -> date:
    if not value:
        return default
    return date.fromisoformat(value)


def _ndjson(rows):
    def gen():
        for row in rows:
            yield json.dumps(row) + "\n"
    return Response(gen(), mimetype="application/x-ndjson")
