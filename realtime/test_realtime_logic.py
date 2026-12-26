"""Offline unit tests for Nocturne real-time telemetry mapping, alert rules, and tumbling window logic."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from core import aggregate_tumbling_window, classify_sleep_alert, map_timezone_to_region, row_to_event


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
