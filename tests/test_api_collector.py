"""采集方式1（世界银行 API）核心逻辑单元测试：退避重试、游标原子写、字段规范化。

全部用例不访问外网：requests.get 与 time.sleep 均被 monkeypatch。
"""
from datetime import datetime, timedelta, timezone
from email.utils import format_datetime

import pytest
import requests

import config as cfg
from collector import api_collector as ac


def make_response(status: int = 200, headers: dict | None = None) -> requests.Response:
    resp = requests.Response()
    resp.status_code = status
    resp.url = "https://api.worldbank.org/v2/country/all/indicator/SE.PRM.ENRR"
    if headers:
        resp.headers.update(headers)
    return resp


def test_query_fingerprint_is_stable_16_hex_and_sensitive():
    fp = ac.query_fingerprint(2023, 2024)
    assert len(fp) == 16
    int(fp, 16)  # 必须可解析为十六进制
    assert fp == ac.query_fingerprint(2023, 2024)
    assert fp != ac.query_fingerprint(2010, 2024)


def test_retry_after_seconds_numeric_http_date_and_invalid():
    assert ac.retry_after_seconds(make_response(429, {"Retry-After": "3"})) == 3.0
    assert ac.retry_after_seconds(make_response(429, {"Retry-After": "0"})) == 0.0
    assert ac.retry_after_seconds(make_response(429, {"Retry-After": "-5"})) == 0.0
    assert ac.retry_after_seconds(make_response(429, {"Retry-After": "soon"})) is None
    assert ac.retry_after_seconds(make_response(429)) is None

    future = datetime.now(timezone.utc) + timedelta(seconds=30)
    value = ac.retry_after_seconds(
        make_response(429, {"Retry-After": format_datetime(future, usegmt=True)})
    )
    assert value is not None and 0 < value <= 31


def test_backoff_retries_429_then_succeeds(monkeypatch):
    responses = [make_response(429, {"Retry-After": "0"}), make_response(200)]
    calls: list[str] = []

    def fake_get(url, params=None, headers=None, timeout=None):
        calls.append(url)
        return responses[len(calls) - 1]

    sleeps: list[float] = []
    monkeypatch.setattr(ac.requests, "get", fake_get)
    monkeypatch.setattr(ac.time, "sleep", lambda s: sleeps.append(s))

    resp = ac.request_with_backoff("https://example.test", {"format": "json"})
    assert resp.status_code == 200
    assert len(calls) == 2
    # Retry-After: 0 必须被尊重（立即重试），不能因 0 为假值回落到随机退避
    assert sleeps == [0.0]


def test_backoff_exponential_with_jitter_on_timeout(monkeypatch):
    calls = []

    def fake_get(*args, **kwargs):
        calls.append(1)
        raise requests.Timeout("read timeout")

    sleeps: list[float] = []
    monkeypatch.setattr(ac.requests, "get", fake_get)
    monkeypatch.setattr(ac.time, "sleep", lambda s: sleeps.append(s))

    with pytest.raises(RuntimeError, match="重试耗尽"):
        ac.request_with_backoff("https://example.test", {})
    assert len(calls) == 5
    ceilings = [min(ac.BACKOFF_CAP, ac.BACKOFF_BASE * 2 ** i) for i in range(5)]
    assert len(sleeps) == 5
    for wait, ceiling in zip(sleeps, ceilings):
        assert ceiling / 2 <= wait <= ceiling


def test_backoff_gives_up_after_max_attempts_on_503(monkeypatch):
    calls = []

    def fake_get(*args, **kwargs):
        calls.append(1)
        return make_response(503)

    monkeypatch.setattr(ac.requests, "get", fake_get)
    monkeypatch.setattr(ac.time, "sleep", lambda s: None)

    with pytest.raises(RuntimeError, match="重试耗尽"):
        ac.request_with_backoff("https://example.test", {})
    assert len(calls) == 5  # 与 request_with_backoff 的 max attempts 一致


def test_backoff_does_not_retry_client_error(monkeypatch):
    calls = []
    sleeps: list[float] = []

    def fake_get(*args, **kwargs):
        calls.append(1)
        return make_response(404)

    monkeypatch.setattr(ac.requests, "get", fake_get)
    monkeypatch.setattr(ac.time, "sleep", lambda s: sleeps.append(s))

    with pytest.raises(requests.HTTPError):
        ac.request_with_backoff("https://example.test", {})
    assert len(calls) == 1
    assert sleeps == []


def test_cursor_roundtrip_and_atomic_write(tmp_path, monkeypatch):
    checkpoint = tmp_path / "api_checkpoint.json"
    monkeypatch.setattr(cfg, "CHECKPOINT_FILE", checkpoint)

    fresh = ac.load_cursor()
    assert fresh["confirmed_rows"] == 0
    assert fresh["last_year"] == cfg.START_YEAR - 1

    fresh.update({"confirmed_rows": 1975, "last_year": 2024, "last_indicator": "SE.ADT.1524.LT.ZS"})
    ac.save_cursor(fresh)

    assert checkpoint.exists()
    assert not list(tmp_path.glob("*.tmp"))  # 原子替换后不应残留临时文件
    loaded = ac.load_cursor()
    assert loaded["confirmed_rows"] == 1975
    assert loaded["last_year"] == 2024
    assert loaded["updated_at"] is not None


def test_normalize_maps_fields_and_rejects_dirty_records():
    meta = {"indicator": {"value": "School enrollment, primary (% gross)"}}
    good = {
        "countryiso3code": "CHN",
        "country": {"value": "China"},
        "value": "95.123456",
    }
    rec = ac.normalize(meta, good, "SE.PRM.ENRR", 2024, "API_TEST")
    assert rec is not None
    assert rec["event_id"] == "CHN_SE.PRM.ENRR_2024"
    assert rec["country_code"] == "CHN" and rec["country_name"] == "China"
    assert rec["indicator_name"] == cfg.INDICATORS["SE.PRM.ENRR"]
    assert rec["value"] == 95.1235
    assert rec["unit"] == "percent"
    assert rec["source"] == "worldbank_api"

    # 空值 / 非数值 / 缺国家代码或名称一律隔离（返回 None）
    assert ac.normalize(meta, {**good, "value": None}, "SE.PRM.ENRR", 2024, "B") is None
    assert ac.normalize(meta, {**good, "value": "n/a"}, "SE.PRM.ENRR", 2024, "B") is None
    assert ac.normalize(meta, {**good, "countryiso3code": ""}, "SE.PRM.ENRR", 2024, "B") is None
    assert ac.normalize(meta, {**good, "country": None}, "SE.PRM.ENRR", 2024, "B") is None
