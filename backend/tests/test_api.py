"""API integration tests (FastAPI TestClient on seeded SQLite)."""
from datetime import datetime


def test_health_and_ready(client):
    assert client.get("/health").json()["status"] == "ok"
    r = client.get("/ready")
    assert r.status_code == 200 and r.json()["observations"] > 1000


def test_current_traffic_uses_latest_observation_and_labels_source(client):
    r = client.get("/api/v1/traffic/current").json()
    obs = r["data"]["observation"]
    assert obs["ts"] == "2017-10-15T23:00:00" and obs["source"] == "historical"
    assert r["meta"]["source"] == "historical" and "historiques" in r["meta"]["notice"]
    assert r["data"]["level"]["level"] == 0 and "pas une mesure de congestion" in r["data"]["level"]["definition"]
    # usual profile is computed on the training period only (before 2017-10-01)
    assert r["data"]["usual_volume"] is not None


def test_history_pagination_and_range(client):
    r = client.get("/api/v1/traffic/history", params={"start": "2017-09-02", "end": "2017-09-02", "limit": 10})
    body = r.json()
    assert r.status_code == 200 and body["meta"]["total"] == 24 and len(body["data"]) == 10
    assert body["data"][0]["ts"] == "2017-09-02T00:00:00"
    r = client.get("/api/v1/traffic/history", params={"limit": 999999})
    assert r.status_code == 422 and r.json()["error"]["code"] in ("invalid_request", "validation_error")


def test_invalid_date_range_is_rejected(client):
    r = client.get("/api/v1/traffic/statistics", params={"start": "2018-01-02", "end": "2018-01-01"})
    assert r.status_code == 422 and r.json()["error"]["code"] == "invalid_request"
    r = client.get("/api/v1/traffic/statistics", params={"start": "not-a-date"})
    assert r.status_code == 422 and r.json()["error"]["code"] == "validation_error"


def test_statistics(client):
    d = client.get("/api/v1/traffic/statistics").json()["data"]
    assert d["overall"]["n"] == 24 * 45 - 1
    assert d["weekday"]["mean"] > d["weekend"]["mean"]
    assert d["peak_hour_weekday"] in (7, 8, 16, 17)
    assert d["holiday"]["n"] == 24 and d["sources"] == {"historical": 24 * 45 - 1}


def test_analytics_endpoints(client):
    h = client.get("/api/v1/analytics/hourly").json()["data"]
    assert {r["day_type"] for r in h["hourly_profile"]} == {"weekday", "weekend", "holiday"}
    w = client.get("/api/v1/analytics/weather").json()["data"]
    assert {r["weather_main"] for r in w["by_condition"]} <= {"Rain", "Clouds"}
    assert w["by_temperature"][0]["temp_from_c"] == 15
    p = client.get("/api/v1/analytics/traffic-patterns", params={"start": "2017-09-01", "end": "2017-09-30"}).json()
    assert len(p["data"]["daily"]) == 30 and len(p["data"]["heatmap_dow_hour"]) == 7 * 24
    assert sum(b["hours"] for b in p["data"]["distribution"]) == 30 * 24 - 1


def test_stored_predictions_and_models(client):
    r = client.get("/api/v1/predictions", params={"model_name": "forecast_h1", "source": "test_backtest"}).json()
    assert r["meta"]["total"] == 48 and r["data"][0]["actual_volume"] is not None
    assert client.get("/api/v1/predictions", params={"model_name": "x;drop"}).status_code == 422
    models = {m["name"]: m for m in client.get("/api/v1/predictions/models").json()["data"]}
    assert models["forecast_h1"]["servable"] and models["forecast_h6"]["servable"]
    assert not models["pred_B"]["servable"]           # scenario model: not served online


def test_online_prediction(client, app_ctx):
    r = client.post("/api/v1/predictions/predict", json={"horizon_h": 6, "origin_ts": "2017-10-10T02:00:00"})
    assert r.status_code == 200, r.text
    d = r.json()["data"]
    assert d["target_ts"] == "2017-10-10T08:00:00" and d["model_version"] == "2026-12-25T12:00:00+00:00"
    assert d["pi_high"] - d["predicted_volume"] == 500.0            # per-hour half-width for 08:00
    assert d["interval_coverage_target"] == 0.9
    n_hist, target, hol, h = app_ctx[1].calls[-1]
    assert h == 6 and target == datetime(2017, 10, 10, 8) and n_hist == 172
    # stored for traceability, with the actual value since the target is in the database
    stored = client.get("/api/v1/predictions", params={"source": "online"}).json()["data"]
    assert stored and stored[-1]["actual_volume"] is not None


def test_online_prediction_validation(client):
    r = client.post("/api/v1/predictions/predict", json={"horizon_h": 3})
    assert r.status_code == 422 and r.json()["error"]["details"]["available_horizons"] == [1, 6]
    assert client.post("/api/v1/predictions/predict", json={"horizon_h": 48}).status_code == 422
    r = client.post("/api/v1/predictions/predict", json={"horizon_h": 1, "origin_ts": "2030-01-01T00:00:00"})
    assert r.status_code == 422 and "origin" in r.json()["error"]["message"]


def test_online_prediction_unavailable_without_spark(client, app_ctx):
    fake = app_ctx[1]
    fake.state = "unavailable"
    try:
        r = client.post("/api/v1/predictions/predict", json={"horizon_h": 1})
        assert r.status_code == 503 and r.json()["error"]["code"] == "service_unavailable"
        assert client.get("/api/v1/predictions").status_code == 200   # stored predictions still served
    finally:
        fake.state = "ready"


def test_congestion_and_anomalies(client):
    c = client.get("/api/v1/congestion/current").json()
    assert "pas une congestion routière vérifiée" in c["meta"]["notice"]
    h = client.get("/api/v1/congestion/history").json()["data"]
    assert h["distribution"]["observed"] and h["distribution"]["by_hour"]
    assert h["classifier_test_metrics"]["f1_macro"] == 0.88
    a = client.get("/api/v1/anomalies", params={"type": "drop"}).json()
    assert a["meta"]["total"] == 1 and a["data"][0]["z_score"] == -11.0
    assert client.get("/api/v1/anomalies", params={"type": "other"}).status_code == 422
    s = client.get("/api/v1/anomalies/statistics").json()["data"]
    assert s["total"] == 2 and s["z_threshold"] == 2.5 and s["limitations"]


def test_monitoring(client):
    models = client.get("/api/v1/monitoring/models").json()["data"]
    assert {m["name"] for m in models} == {"forecast_h1", "forecast_h6", "pred_B"}
    assert models[0]["metrics"]["intervals"]["couverture_observee"] == 0.9
    drift = client.get("/api/v1/monitoring/drift").json()["data"]
    assert drift["status"] == "not_computed"
    sysd = client.get("/api/v1/monitoring/system").json()["data"]
    comps = {c["name"]: c for c in sysd["components"]}
    assert comps["database"]["status"] == "ok" and comps["streaming"]["status"] == "not_configured"
    assert comps["kafka"]["status"] == "not_configured"


def test_unknown_route_uses_error_envelope(client):
    r = client.get("/api/v1/nope")
    assert r.status_code == 404 and r.json()["error"]["code"] == "http_error"
    assert r.headers.get("x-request-id")


def test_live_websocket_reports_no_live_source(client):
    with client.websocket_connect("/api/v1/live") as ws:
        msg = ws.receive_json()
        assert msg["type"] == "status" and msg["live"] is False and "no_live_source" in msg["detail"]


def test_processing_errors_only_flag_unresolved_failures(client, app_ctx):
    """A failed load followed by a successful one is history, not a current problem."""
    import time

    from sqlalchemy import delete

    from app.database.models import SystemEvent
    from app.etl.load_outputs import record_event

    engine = app_ctx[0]

    def errors_component():
        comps = client.get("/api/v1/monitoring/system").json()["data"]["components"]
        return next((c for c in comps if c["name"] == "processing_errors"), None)

    try:
        record_event(engine, "load_failed", "ERROR", {"error": "boom"})
        assert errors_component()["status"] == "degraded"
        time.sleep(0.01)
        record_event(engine, "load_completed", "INFO", {"observations": 1})
        assert errors_component() is None
        events = client.get("/api/v1/monitoring/system").json()["data"]["last_events"]
        assert [e["event"] for e in events[:2]] == ["load_completed", "load_failed"]   # still listed
    finally:
        with engine.begin() as c:
            c.execute(delete(SystemEvent))
