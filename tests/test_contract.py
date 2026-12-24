"""Tests for EVENT_CONTRACT: the events that strategies and metrics share.

A strategy is counted by the metrics when it emits these events with their
fields. Any other event stays in the Log but the metrics ignore it.
"""

import re
from pathlib import Path

import simfleet
from simfleet.metrics.lib.mobilitystatistics import EVENT_CONTRACT, MobilityStatisticsClass
from simfleet.utils.events import StatisticsStore

STRATEGIES = Path(simfleet.__file__).parent / "common" / "lib"


class Customer:
    """Stands for the customer class written in each event."""


def emitted_event_types():
    """Every event_type written in a SimFleet strategy."""
    names = set()
    for path in STRATEGIES.glob("*/strategies/*.py"):
        names.update(re.findall(r'event_type="([a-z_]+)"', path.read_text()))
    return names


def total_services(*events):
    """Number of services the metrics find in these (event_type, details) pairs of one customer."""
    store = StatisticsStore("c1@localhost", Customer)
    for second, (event_type, details) in enumerate(events):
        store.emit(event_type, details, timestamp="2026-12-24T10:00:%02d" % second)
    results = MobilityStatisticsClass(simulation_id="test").calculate(store.generate_partial_log())
    return results["taxi"]["summary"]["total_services"]


REQUEST = {"modality": "taxi", "service_id": "s1", "user_id": "c1@localhost", "origin": [0, 0], "destination": [1, 1]}


def test_strategies_emit_the_contract_events():
    """SimFleet's strategies emit every contract event, and nothing else."""
    assert emitted_event_types() == set(EVENT_CONTRACT)


def test_every_contract_field_is_needed():
    """An event without one of its contract fields is not counted."""
    assert total_services(("service_requested", REQUEST)) == 1
    for field in EVENT_CONTRACT["service_requested"]:
        incomplete = {key: value for key, value in REQUEST.items() if key != field}
        assert total_services(("service_requested", incomplete)) == 0, field


def test_other_events_do_not_change_the_metrics():
    """Events outside the contract are ignored by the metrics."""
    assert total_services(("service_requested", REQUEST), ("battery_swapped", {"modality": "taxi"})) == 1
