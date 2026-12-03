"""The five simulated houses: their profile, and what each one does this morning.

Single source of truth for both sides of the demo: `sql/03-seed-household-profile.sql` is rendered
from the profiles here (`render_seed_sql`, kept identical by tests/test_scenarios.py), and the
simulator plays `runs_today`. The scenario lives in the gap between the two: what a house usually
does (the profile) against what it does today (the readings).
"""

from __future__ import annotations

from dataclasses import dataclass, field


def minutes(clock: str) -> int:
    """'06:45' -> 405 minutes after midnight."""
    hours, mins = clock.split(":")
    return int(hours) * 60 + int(mins)


def clock(minute: int) -> str:
    """405 -> '06:45'."""
    return f"{(minute // 60) % 24:02d}:{minute % 60:02d}"


@dataclass(frozen=True)
class Appliance:
    name: str
    watts: int
    usual_start: str  # HH:mm, what the profile says
    usual_end: str

    def describe(self) -> str:
        return f"{self.name} {self.watts}W usually {self.usual_start}-{self.usual_end}"


@dataclass(frozen=True)
class Run:
    """One appliance switched on today, from `start` up to (not including) `end`."""

    appliance: str
    start: str
    end: str


@dataclass(frozen=True)
class Household:
    meter_id: str
    household_name: str
    city: str
    sanctioned_load_w: int
    tariff_plan: str
    appliances: tuple[Appliance, ...]
    runs_today: tuple[Run, ...]
    scenario: str
    expected_decision: str
    # A tampered or faulty meter: from this time on it reports only this share of the real load.
    under_reports_from: str | None = None
    under_report_share: float = 1.0
    _watts: dict[str, int] = field(init=False, repr=False, compare=False, default_factory=dict)

    def __post_init__(self) -> None:
        self._watts.update({a.name: a.watts for a in self.appliances})
        for run in self.runs_today:
            if run.appliance not in self._watts:
                raise ValueError(f"{self.meter_id}: {run.appliance} runs today but is not in the profile")

    @property
    def known_appliances(self) -> str:
        return "; ".join(a.describe() for a in self.appliances)

    def appliance_load_w(self, minute: int) -> int:
        """Rated watts of every appliance switched on at this minute of the day."""
        return sum(
            self._watts[run.appliance] for run in self.runs_today if minutes(run.start) <= minute < minutes(run.end)
        )

    def reported_share(self, minute: int) -> float:
        """Share of the real load the meter reports at this minute (1.0 for an honest meter)."""
        if self.under_reports_from is not None and minute >= minutes(self.under_reports_from):
            return self.under_report_share
        return 1.0


GEYSER = "geyser"

HOUSEHOLDS: tuple[Household, ...] = (
    Household(
        meter_id="M001",
        household_name="Sharma residence",
        city="Rohtak",
        sanctioned_load_w=5000,
        tariff_plan="Domestic",
        appliances=(
            Appliance(GEYSER, 2000, "06:00", "06:45"),
            Appliance("microwave", 1200, "07:15", "08:00"),
        ),
        runs_today=(Run(GEYSER, "06:00", "06:40"), Run("microwave", "07:30", "07:40")),
        scenario="Geyser 06:00-06:40 and a short microwave run, both in their usual hours",
        expected_decision="IGNORE",
    ),
    Household(
        meter_id="M002",
        household_name="Verma residence",
        city="Rohtak",
        sanctioned_load_w=5000,
        tariff_plan="Domestic",
        appliances=(Appliance(GEYSER, 2000, "06:00", "06:45"),),
        runs_today=(Run(GEYSER, "06:00", "09:30"),),
        scenario="Geyser left on 06:00-09:30 (usual: 06:00-06:45)",
        expected_decision="NOTIFY_HOUSEHOLD",
    ),
    Household(
        meter_id="M003",
        household_name="Gupta residence",
        city="Gurugram",
        sanctioned_load_w=3000,
        tariff_plan="Domestic",
        appliances=(
            Appliance("air conditioner", 1500, "22:00", "07:00"),
            Appliance(GEYSER, 2000, "06:45", "07:30"),
            Appliance("iron", 1000, "07:00", "07:30"),
        ),
        runs_today=(
            Run("air conditioner", "00:00", "08:00"),
            Run(GEYSER, "06:45", "07:30"),
            Run("iron", "07:00", "07:30"),
        ),
        scenario="AC on overnight until 08:00; with geyser and iron it reaches about 4.8 kW on a 3 kW sanctioned load",
        expected_decision="NOTIFY_HOUSEHOLD",
    ),
    Household(
        meter_id="M004",
        household_name="Malik residence",
        city="Rohtak",
        sanctioned_load_w=5000,
        tariff_plan="Domestic",
        appliances=(
            Appliance(GEYSER, 2000, "06:30", "07:30"),
            Appliance("water pump", 750, "08:00", "08:30"),
        ),
        runs_today=(Run(GEYSER, "06:30", "07:30"), Run("water pump", "08:00", "08:20")),
        scenario="From 07:00 the meter reports 30% of the real load (power / (voltage x current) about 0.29)",
        expected_decision="FLAG_UTILITY",
        under_reports_from="07:00",
        under_report_share=0.3,
    ),
    Household(
        meter_id="M005",
        household_name="Khan residence",
        city="Rohtak",
        sanctioned_load_w=3000,
        tariff_plan="Domestic",
        appliances=(Appliance(GEYSER, 2000, "06:30", "07:00"),),
        runs_today=(),
        scenario="Quiet control house: fridge and lights only",
        expected_decision="no signals",
    ),
)


def _sql_str(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def render_seed_sql() -> str:
    """The bounded INSERT that seeds `household_profile`. Safe to run again: the table is upsert."""
    rows = ",\n".join(
        f"  ({_sql_str(h.meter_id)}, {_sql_str(h.household_name)}, {_sql_str(h.city)}, "
        f"{h.sanctioned_load_w}, {_sql_str(h.tariff_plan)}, {_sql_str(h.known_appliances)})"
        for h in HOUSEHOLDS
    )
    return (
        "-- The five house profiles. Rendered from energy_guardian/households.py: edit the profiles there,\n"
        "-- then run `uv run setup-tables --write-seed`. Running this again is harmless (upsert by meter_id).\n"
        "INSERT INTO `household_profile` VALUES\n" + rows + ";\n"
    )
