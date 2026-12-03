"""The pipeline SQL stays consistent with the tables it reads and with itself."""

import re

from energy_guardian import config
from energy_guardian.pipeline import DROPS, PIPELINE_DIR, pipeline_files
from energy_guardian.households import HOUSEHOLDS, minutes
from energy_guardian.simulator import DEFAULT_START, WINDOW_SEC


def sql(prefix: str) -> str:
    (path,) = PIPELINE_DIR.glob(f"{prefix}-*.sql")
    return path.read_text(encoding="utf-8")


def table_columns(filename: str) -> set[str]:
    return set(re.findall(r"^  `(\w+)` ", (config.SQL_DIR / filename).read_text(encoding="utf-8"), flags=re.MULTILINE))


def selected(text: str) -> set[str]:
    """Output column names of the final SELECT of a CREATE TABLE AS."""
    final = text[text.rindex("\nSELECT") : text.rindex("\nFROM")]
    names = set()
    for part in re.split(r",\n", final.replace("\nSELECT", "")):
        part = part.strip()
        names.add(re.split(r"\bAS\s+", part)[-1].strip("` \n") if " AS " in part else part.split(".")[-1].strip("` \n"))
    return names


def test_five_statements_in_order_each_one_statement():
    names = [name for name, _ in pipeline_files()]
    assert [n.split("pipeline-")[1][:2] for n in names] == ["01", "02", "03", "04", "05"]
    assert all(re.fullmatch(r"[a-z0-9-]+", name) for name in names)
    assert all(not statement.endswith(";") for _, statement in pipeline_files())
    assert all(len(re.findall(r"^CREATE ", statement, flags=re.MULTILINE)) == 1 for _, statement in pipeline_files())


def test_features_read_only_columns_the_readings_have():
    used = set(re.findall(r"\b(household_clock|power_w|voltage_v|current_a|event_time|meter_id)\b", sql("01")))
    assert used <= table_columns("01-source-meter-readings.sql")


def test_signals_read_only_columns_features_and_profiles_have():
    text = sql("02")
    assert set(re.findall(r"\bf\.(\w+)", text)) <= selected(sql("01"))
    assert set(re.findall(r"\bp\.(\w+)", text)) <= table_columns("02-source-household-profile.sql")


def test_actions_read_only_columns_signals_have():
    assert set(re.findall(r"\bs\.(\w+)", sql("05"))) <= selected(sql("02"))


def test_agent_and_model_names_line_up():
    assert "CREATE MODEL IF NOT EXISTS `energy_llm`" in sql("03")
    assert "USING MODEL `energy_llm`" in sql("04")
    assert "CREATE AGENT IF NOT EXISTS `energy_guardian`" in sql("04")
    assert "'energy_guardian'," in sql("05")


def test_agent_prompt_has_no_unescaped_quote():
    text = sql("04")
    prompt = text[text.index("USING PROMPT '") + len("USING PROMPT '") : text.rindex("'\nWITH")]
    assert "'" not in prompt
    for decision in ("IGNORE", "NOTIFY_HOUSEHOLD", "FLAG_UTILITY"):
        assert decision in prompt and decision in {h.expected_decision for h in HOUSEHOLDS}


def test_every_object_the_pipeline_creates_is_dropped():
    created = set(re.findall(r"CREATE (?:TABLE|MODEL IF NOT EXISTS|AGENT IF NOT EXISTS) `(\w+)`", "".join(s for _, s in pipeline_files())))
    assert created == {drop.split("`")[1] for drop in DROPS}


def test_the_morning_starts_early_enough_to_train_the_detector():
    training_windows = int(re.search(r"'minTrainingSize' VALUE (\d+)", sql("01")).group(1))
    first_switch_on = min(minutes(run.start) for h in HOUSEHOLDS for run in h.runs_today if run.start != "00:00")
    quiet_windows = (first_switch_on - minutes(DEFAULT_START)) // WINDOW_SEC  # one minute at the house per second
    assert quiet_windows > training_windows
