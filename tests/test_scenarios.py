"""The scripted morning produces the loads each scenario needs, and the SQL matches the code."""

import re

from energy_guardian import config
from energy_guardian.households import HOUSEHOLDS, minutes, render_seed_sql
from energy_guardian.setup_tables import SEED_FILE, sql_files
from energy_guardian.simulator import morning

BY_ID = {house.meter_id: house for house in HOUSEHOLDS}


def readings_by_meter(seed: int = 42) -> dict[str, dict[int, dict]]:
    out: dict[str, dict[int, dict]] = {meter_id: {} for meter_id in BY_ID}
    for minute, readings in morning("05:30", "10:00", seed):
        for reading in readings:
            out[reading["meter_id"]][minute] = reading
    return out


def ratio(reading: dict) -> float:
    return reading["power_w"] / (reading["voltage_v"] * reading["current_a"])


def test_one_reading_per_meter_per_minute():
    data = readings_by_meter()
    assert all(len(rows) == 271 for rows in data.values())


def test_same_seed_same_readings():
    assert list(morning("05:30", "06:00", 1)) == list(morning("05:30", "06:00", 1))
    assert list(morning("05:30", "06:00", 1)) != list(morning("05:30", "06:00", 2))


def test_m001_geyser_in_usual_hours_stays_under_sanctioned_load():
    rows = readings_by_meter()["M001"]
    assert rows[minutes("06:20")]["power_w"] > 2000
    assert rows[minutes("06:50")]["power_w"] < 500
    assert max(r["power_w"] for r in rows.values()) < BY_ID["M001"].sanctioned_load_w


def test_m002_geyser_still_on_long_after_usual_hours():
    rows = readings_by_meter()["M002"]
    assert all(rows[minutes(at)]["power_w"] > 1500 for at in ("07:00", "08:00", "09:00", "09:29"))
    assert rows[minutes("09:35")]["power_w"] < 500


def test_m003_goes_over_sanctioned_load():
    rows = readings_by_meter()["M003"]
    peak = rows[minutes("07:15")]["power_w"]
    assert 4500 < peak < 5100
    assert peak > BY_ID["M003"].sanctioned_load_w


def test_m004_reports_a_third_of_its_load_from_seven():
    rows = readings_by_meter()["M004"]
    assert all(0.9 < ratio(r) < 1.0 for minute, r in rows.items() if minute < minutes("07:00"))
    assert all(0.25 < ratio(r) < 0.33 for minute, r in rows.items() if minute >= minutes("07:00"))


def test_honest_meters_report_what_they_draw():
    data = readings_by_meter()
    for meter_id in ("M001", "M002", "M003", "M005"):
        assert all(0.9 < ratio(r) < 1.0 for r in data[meter_id].values())


def test_m005_stays_quiet():
    assert max(r["power_w"] for r in readings_by_meter()["M005"].values()) < 500


def test_energy_only_goes_up():
    for rows in readings_by_meter().values():
        values = [rows[minute]["energy_kwh"] for minute in sorted(rows)]
        assert values == sorted(values)


def _columns(filename: str) -> list[str]:
    text = (config.SQL_DIR / filename).read_text(encoding="utf-8")
    return re.findall(r"^  `(\w+)` ", text, flags=re.MULTILINE)


def test_readings_have_exactly_the_table_columns():
    _, readings = next(morning("05:30", "05:30", 42))
    assert [*readings[0], "event_time"] == _columns("01-source-meter-readings.sql")


def test_seed_file_matches_the_profiles():
    assert (config.SQL_DIR / SEED_FILE).read_text(encoding="utf-8") == render_seed_sql()
    assert render_seed_sql().count("\n  ('M00") == len(HOUSEHOLDS)
    assert len(_columns("02-source-household-profile.sql")) == 6


def test_sql_files_run_in_dependency_order():
    names = [name for name, _ in sql_files()]
    assert names == sorted(names) and names[-1] == SEED_FILE
    assert all(not sql.endswith(";") for _, sql in sql_files())
