"""Tests for the mobility metrics computed from the events of a simulation.

``MobilityStatisticsClass`` reads the events of ``EVENT_CONTRACT`` and
writes one ``simfleet_metrics_<modality>.json`` file per modality.
"""

from simfleet.metrics.lib.mobilitystatistics import MobilityStatisticsClass
from simfleet.utils.events import Log, StatisticsStore


class Customer:
    """Stands for the customer class written in each event."""


class Vehicle:
    """Stands for the vehicle class written in each event."""


def trip(modality, *steps):
    """Build the Log of one service: each step is (agent, event_type, second, extra details)."""
    stores = {"customer": StatisticsStore("c1@localhost", Customer),
              "vehicle": StatisticsStore("v1@localhost", Vehicle)}
    service = {"service_id": "s1", "modality": modality, "user_id": "c1@localhost", "transport_id": "v1@localhost"}
    for agent, event_type, second, extra in steps:
        stores[agent].emit(event_type, dict(service, **extra), timestamp="2026-12-24T10:00:%02d" % second)
    log = Log()
    for store in stores.values():
        log.add_events(store.generate_partial_log())
    return log


def completed_taxi_trip(modality="taxi"):
    return trip(
        modality,
        ("customer", "service_requested", 0, {"transport_id": None, "origin": [0, 0], "destination": [1, 1]}),
        ("vehicle", "service_assigned", 2, {}),
        ("vehicle", "movement_completed", 5, {"phase": "approach", "distance_m": 300.0}),
        ("vehicle", "service_started", 6, {}),
        ("vehicle", "movement_completed", 9, {"phase": "service", "distance_m": 900.0}),
        ("customer", "service_completed", 10, {}),
        ("vehicle", "movement_completed", 15, {"phase": "auxiliary", "distance_m": 200.0}),
    )


def test_completed_service():
    """A requested, started and completed service counts as completed, with its times."""
    results = MobilityStatisticsClass(simulation_id="test").calculate(completed_taxi_trip())

    summary = results["taxi"]["summary"]
    assert summary["total_services"] == 1
    assert summary["completed_services"] == 1
    assert summary["average_waiting_time_s"] == 6.0      # requested at 0 s, started at 6 s
    assert summary["average_service_time_s"] == 4.0      # started at 6 s, completed at 10 s


def test_distances_by_phase():
    """Movements are added up by phase: to the customer, with the customer and afterwards."""
    results = MobilityStatisticsClass(simulation_id="test").calculate(completed_taxi_trip())

    summary = results["taxi"]["summary"]
    assert summary["approach_distance_m"] == 300.0
    assert summary["service_distance_m"] == 900.0
    assert summary["auxiliary_distance_m"] == 200.0
    assert summary["total_distance_m"] == 1400.0
    [vehicle] = results["taxi"]["transports"]
    assert vehicle["transport_id"] == "v1@localhost"
    assert vehicle["completed_services"] == 1


def test_failed_service():
    """A service that ends with service_failed counts as failed, with its reason."""
    log = trip(
        "taxi",
        ("customer", "service_requested", 0, {"transport_id": None, "origin": [0, 0], "destination": [1, 1]}),
        ("customer", "service_failed", 30, {"transport_id": None, "failure_reason": "no_transport_available"}),
    )
    results = MobilityStatisticsClass(simulation_id="test").calculate(log)

    assert results["taxi"]["summary"]["failed_services"] == 1
    assert results["taxi"]["user_services"][0]["failure_reason"] == "no_transport_available"


def test_new_modality():
    """A modality that SimFleet does not know is computed too, with its own result."""
    results = MobilityStatisticsClass(simulation_id="test").calculate(completed_taxi_trip("scooter"))

    assert results["scooter"]["summary"]["completed_services"] == 1
    assert results["taxi"]["summary"]["total_services"] == 0


def test_run_writes_one_file_per_modality(tmp_path, capsys):
    """run() writes the six SimFleet files, plus one for each new modality found."""
    MobilityStatisticsClass(simulation_id="test", output_dir=str(tmp_path)).run(completed_taxi_trip("scooter"))

    assert sorted(path.name for path in tmp_path.iterdir()) == [
        "simfleet_metrics_delivery.json",
        "simfleet_metrics_electrictaxi.json",
        "simfleet_metrics_publictransport.json",
        "simfleet_metrics_scooter.json",
        "simfleet_metrics_sharing.json",
        "simfleet_metrics_stationsharing.json",
        "simfleet_metrics_taxi.json",
    ]
    assert "scooter: services=1 completed=1" in capsys.readouterr().out
