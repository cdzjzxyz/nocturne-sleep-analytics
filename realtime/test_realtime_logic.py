"""Offline unit tests for Nocturne real-time telemetry mapping, alert rules, and tumbling window logic."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from core import (
    aggregate_tumbling_window,
    classify_sleep_alert,
    map_timezone_to_region,
    process_realtime_dw_stream,
    row_to_event,
    validate_and_clean_dwd,
)
from clickhouse_sink import MicroBatchClickHouseBuffer
from flink_sleep_job import build_realtime_dw_sql


def _sample_row(**overrides):
    base = {
        "user_id": "user_00001",
        "date_recorded": "2025-10-01",
        "timezone": "Asia/Shanghai",
        "device_model": "AlphaWatch X1",
        "sleep_score": "62",
        "heart_rate_mean_bpm": "60.5",
        "spo2_mean_pct": "96.8",
        "spo2_min_pct": "95.2",
        "apnea_risk_score": "12",
        "stress_score": "30",
        "snore_events": "1",
        "insomnia_flag": "0",
    }
    base.update(overrides)
    return base


def test_region_mapping():
    assert map_timezone_to_region("Asia/Shanghai") == "亚洲"
    assert map_timezone_to_region("Europe/London") == "欧洲"
    assert map_timezone_to_region("America/New_York") == "北美洲"
    assert map_timezone_to_region("Australia/Sydney") == "大洋洲"
    assert map_timezone_to_region("UTC") == "其他"


def test_normal_event_triggers_no_alert():
    ev = row_to_event(_sample_row(), event_time_iso="2025-10-01 10:01:00")
    assert ev["region"] == "亚洲"
    assert classify_sleep_alert(ev) is None


def test_warning_and_critical_thresholds():
    # Single trigger -> WARNING
    ev_warn = row_to_event(_sample_row(sleep_score="46"), event_time_iso="2025-10-01 10:01:00")
    alert_warn = classify_sleep_alert(ev_warn)
    assert alert_warn is not None
    assert alert_warn["risk_level"] == "WARNING"
    assert "低睡眠得分" in alert_warn["alert_reason"]

    # Severe hypoxia OR multi-trigger -> CRITICAL
    ev_crit = row_to_event(
        _sample_row(sleep_score="44", spo2_min_pct="91.5", apnea_risk_score="35"),
        event_time_iso="2025-10-01 10:02:00",
    )
    alert_crit = classify_sleep_alert(ev_crit)
    assert alert_crit is not None
    assert alert_crit["risk_level"] == "CRITICAL"
    assert "低血氧" in alert_crit["alert_reason"]
    assert "高呼吸暂停" in alert_crit["alert_reason"]


def test_five_minute_tumbling_window():
    events = [
        row_to_event(_sample_row(user_id="u1", sleep_score="60", spo2_min_pct="96.0", stress_score="20"), "2025-10-01 10:01:10"),
        row_to_event(_sample_row(user_id="u2", sleep_score="45", spo2_min_pct="91.0", stress_score="60"), "2025-10-01 10:03:50"),
        row_to_event(_sample_row(user_id="u3", sleep_score="70", spo2_min_pct="97.0", stress_score="15"), "2025-10-01 10:06:00"),
    ]
    windows = aggregate_tumbling_window(events, window_minutes=5)
    assert len(windows) == 2

    w1 = windows[0]
    assert w1["window_start"] == "2025-10-01 10:00:00"
    assert w1["window_end"] == "2025-10-01 10:05:00"
    assert w1["event_count"] == 2
    assert w1["high_risk_count"] == 1
    assert w1["avg_sleep_score"] == 52.5

    w2 = windows[1]
    assert w2["window_start"] == "2025-10-01 10:05:00"
    assert w2["event_count"] == 1
    assert w2["high_risk_count"] == 0


def test_dwd_validation_routes_dirty_events_to_dlq():
    ok_ev = row_to_event(_sample_row(), "2025-10-01 10:01:00")
    cleaned, err = validate_and_clean_dwd(ok_ev)
    assert err is None and cleaned is not None and cleaned["is_high_risk"] == 0

    bad_spo2 = dict(ok_ev, spo2_min_pct=45.0)
    cleaned2, err2 = validate_and_clean_dwd(bad_spo2)
    assert cleaned2 is None and err2 is not None and "spo2_out_of_bounds" in err2

    bad_score = dict(ok_ev, sleep_score=150)
    cleaned3, err3 = validate_and_clean_dwd(bad_score)
    assert cleaned3 is None and err3 is not None and "sleep_score_out_of_bounds" in err3


def test_watermark_dedup_and_late_event_side_output():
    e1 = row_to_event(_sample_row(user_id="u1", sleep_score="60"), "2025-10-01 10:01:00")
    e1_dup = dict(e1)  # exact retry duplicate -> must be dropped
    e2_advance = row_to_event(_sample_row(user_id="u2", sleep_score="45", spo2_min_pct="91.0"), "2025-10-01 10:06:00")
    e3_late = row_to_event(_sample_row(user_id="u3", sleep_score="70"), "2025-10-01 10:02:00")  # window 10:00-10:05 already closed!
    e4_dirty = dict(row_to_event(_sample_row(user_id="u4"), "2025-10-01 10:06:10"), heart_rate_mean_bpm=10.0)

    res = process_realtime_dw_stream([e1, e1_dup, e2_advance, e3_late, e4_dirty], window_minutes=5, max_out_of_order_sec=5)
    assert res["total_in"] == 5
    assert res["duplicate_dropped"] == 1
    assert res["dlq_dirty_count"] == 1
    assert res["dlq_late_count"] == 1
    assert res["dwd_valid_count"] == 2
    assert res["alert_count"] == 1
    assert res["dws_window_count"] == 2


def test_flink_realtime_dw_sql_contains_layers_and_tuning():
    bundle = build_realtime_dw_sql("kafka:29092")
    all_sql = "\n".join(bundle["ddls"] + bundle["dmls"])
    for token in [
        "ods_sleep_events",
        "dim_user_profile",
        "FOR SYSTEM_TIME AS OF ods.proc_time",
        "'lookup.cache' = 'PARTIAL'",
        "'lookup.partial-cache.max-rows' = '10000'",
        "'sink.delivery-guarantee' = 'exactly-once'",
        "dwd_sleep_detail",
        "dwd_sleep_dlq",
        "dws_sleep_region_5m",
        "sleep_alerts",
        "sleep_cep_alerts",
        "MATCH_RECOGNIZE",
        "PATTERN (HIGH{2,}) WITHIN INTERVAL '10' MINUTE",
        "WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND",
        "TUMBLE(TABLE v_dwd_valid_sleep, DESCRIPTOR(event_time), INTERVAL '5' MINUTES)",
        "COUNT(DISTINCT user_id) AS unique_users",
    ]:
        assert token in all_sql, f"Missing expected Flink RT-DW SQL token: {token}"


def test_clickhouse_realtime_dw_ddl_best_practices():
    ddl_path = Path(__file__).resolve().parent / "sql" / "clickhouse_realtime_dw.sql"
    ddl = ddl_path.read_text(encoding="utf-8")
    for token in [
        "sleep_rt.rt_dwd_sleep_detail",
        "sleep_rt.rt_dws_sleep_region_5m",
        "sleep_rt.rt_ads_region_realtime_kpi",
        "sleep_rt.mv_rt_dwd_to_ads",
        "sleep_rt.rt_dwd_sleep_dlq",
        "sleep_rt.rt_dwd_sleep_cep_alerts",
        "ReplacingMergeTree(ingested_at)",
        "AggregatingMergeTree()",
        "TTL event_time + INTERVAL 90 DAY",
    ]:
        assert token in ddl, f"Missing ClickHouse RT-DW DDL token: {token}"


def test_cep_escalation_alert_suppression_and_lookup_cache():
    from core import AlertSuppressor, CepAlertTracker, UserDimensionLookupCache, process_realtime_dw_stream

    # Lookup Join LRU cache
    cache = UserDimensionLookupCache(
        {"user_001": {"age": "65", "gender": "male", "bmi": "30.2"}}, max_size=16
    )
    info1 = cache.lookup("user_001")
    info2 = cache.lookup("user_001_s2")
    assert info1["baseline_risk_tier"] == "高敏基线人群"
    assert info2["age"] == 65
    assert cache.hits == 1 and cache.misses == 1
    assert cache.hit_rate_pct == 50.0

    # CEP 10-min sustained anomaly escalation & 15-min cooldown suppression
    cep = CepAlertTracker(window_sec=600, min_hits=2)
    assert cep.record_and_check("user_001", 1000) == (False, 1)
    assert cep.record_and_check("user_001", 1300) == (True, 2)
    assert cep.record_and_check("user_001", 2500) == (False, 1)

    sup = AlertSuppressor(cooldown_sec=900)
    assert sup.allow("user_001", "CRITICAL_CEP", 1000) is True
    assert sup.allow("user_001", "CRITICAL_CEP", 1200) is False
    assert sup.allow("user_001", "CRITICAL_CEP", 2000) is True
    assert sup.suppressed_count == 1

    # End-to-end stream: 3 high-risk events for user_001 within 6 minutes -> 2nd & 3rd escalate to CRITICAL_CEP, 3rd suppressed
    evs = [
        {"user_id": "user_001", "date_recorded": "2026-06-01", "region": "亚洲", "device_model": "WatchX", "sleep_score": 40, "heart_rate_mean_bpm": 68, "spo2_mean_pct": 94, "spo2_min_pct": 89, "apnea_risk_score": 45, "stress_score": 70, "snore_events": 4, "insomnia_flag": 1, "event_time": f"2026-06-01 22:0{i}:00", "event_id": f"e{i}"}
        for i in range(3)
    ]
    res = process_realtime_dw_stream(evs, user_dim_records={"user_001": {"age": "65", "gender": "male", "bmi": "30.2"}})
    assert res["raw_alert_candidates"] == 3
    assert res["cep_critical_count"] == 2
    assert res["alerts_suppressed"] == 1
    assert res["alert_count"] == 2  # 1 WARNING + 1 CRITICAL_CEP (2nd CRITICAL_CEP suppressed)
    assert res["lookup_cache_hit_rate_pct"] > 0


def test_clickhouse_sink_batching_avoids_too_many_parts():
    buf = MicroBatchClickHouseBuffer(batch_size=3, flush_interval_sec=5.0)
    assert buf.add("sleep_rt.rt_dwd_sleep_detail", {"id": 1}, now=0.0) is None
    assert buf.add("sleep_rt.rt_dwd_sleep_detail", {"id": 2}, now=1.0) is None
    flushed = buf.add("sleep_rt.rt_dwd_sleep_detail", {"id": 3}, now=2.0)
    assert flushed is not None
    tbl, payload, count = flushed
    assert tbl == "sleep_rt.rt_dwd_sleep_detail"
    assert count == 3
    assert len(payload.decode("utf-8").strip().splitlines()) == 3

