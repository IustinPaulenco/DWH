"""Lab 1 UC4 tests: warehouse tools + assistant tool-call loop (offline)."""

from __future__ import annotations

from datetime import date, datetime, timezone

import pytest

from dwh.api.service import WarehouseService
from dwh.dal.asset_repo import AssetRepository
from dwh.dal.data_source_repo import DataSourceRepository
from dwh.dal.time_series_repo import TimeSeriesRepository
from dwh.domain.asset import Asset
from dwh.domain.data_source import DataSource
from dwh.domain.time_series import TimeSeriesRecord
from dwh.llm import tools
from dwh.llm.assistant import Assistant, _tool_schema


@pytest.fixture
def wired(db):
    AssetRepository(db).save(Asset("CG/BTC", symbol="BTC", asset_class="crypto"))
    AssetRepository(db).save(Asset("CG/ETH", symbol="ETH", asset_class="crypto"))
    DataSourceRepository(db).save(DataSource("CG", name="CoinGecko", attribute_names=["price"]))
    ts = TimeSeriesRepository(db)
    for d, price in [(1, 100.0), (2, 110.0), (3, 90.0), (4, 120.0)]:
        ts.save(TimeSeriesRecord("CG/BTC", "CG", date(2024, 1, d), {"price": price}))
    tools.set_service(WarehouseService(db))
    yield
    tools.set_service(None)


def test_list_assets_tool(wired):
    assert tools.list_assets() == ["CG/BTC", "CG/ETH"]


def test_get_asset_tool(wired):
    asset = tools.get_asset("CG/BTC")
    assert asset["symbol"] == "BTC"
    assert tools.get_asset("NOPE")["error"]


def test_list_and_get_data_source(wired):
    assert tools.list_data_sources() == ["CG"]
    assert tools.get_data_source("CG")["name"] == "CoinGecko"


def test_summarize_trends(wired):
    s = tools.summarize_trends("CG/BTC", "CG", "2024-01-01", "2024-01-05")
    assert s["points"] == 4
    assert s["first"] == 100.0
    assert s["last"] == 120.0
    assert s["min"] == 90.0
    assert s["max"] == 120.0
    assert s["changePercent"] == 20.0
    assert s["direction"] == "up"


def test_compare_assets(wired):
    c = tools.compare_assets("CG/BTC", "CG/ETH", "CG", "2024-01-01", "2024-01-05")
    assert c["a"]["last"] == 120.0
    assert "error" in c["b"]  # eth has no data


def test_tool_schema_generation():
    schema = _tool_schema(tools.summarize_trends)
    fn = schema["function"]
    assert fn["name"] == "summarize_trends"
    assert set(fn["parameters"]["required"]) == {"asset_id", "data_source_id", "start_date", "end_date"}
    assert fn["parameters"]["properties"]["asset_id"]["type"] == "string"


def test_assistant_tool_call_loop(wired, monkeypatch):
    # fake the streamed ollama chat: first turn asks for a tool, second
    # streams the answer across two chunks.
    calls = {"n": 0}

    def fake_chat_stream(self, messages):
        calls["n"] += 1
        if calls["n"] == 1:
            yield {"message": {"role": "assistant", "tool_calls": [
                {"function": {"name": "list_assets", "arguments": {}}}
            ]}}
            return
        # the tool result must have been appended before the 2nd call
        assert any(m.get("role") == "tool" for m in messages)
        yield {"message": {"role": "assistant", "content": "You have CG/BTC "}}
        yield {"message": {"role": "assistant", "content": "and CG/ETH."}}

    monkeypatch.setattr(Assistant, "_chat_stream", fake_chat_stream)

    events = []
    answer = Assistant(model="test").ask("what assets exist?", on_event=events.append)
    assert "CG/BTC" in answer
    assert calls["n"] == 2
    # streamed tokens and tool feedback were surfaced via on_event
    assert "".join(e["text"] for e in events if e["type"] == "token") == answer
    assert any(e["type"] == "tool_call" and e["name"] == "list_assets" for e in events)
