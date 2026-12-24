"""Tests for the events that agents store during a simulation.

Every agent has an ``events_store``. A strategy writes an event with
``self.agent.events_store.emit(...)``; at the end of the simulation the
simulator joins the events of every agent in one ``Log``, which the
statistics classes read.
"""

from simfleet.utils.events import Log, StatisticsStore


class Customer:
    """Stands for the agent class written in each event."""


class Taxi:
    """Stands for the agent class written in each event."""


def test_emit_stores_an_event():
    """An emitted event keeps its agent, type, class, time and details."""
    store = StatisticsStore("c1@localhost", Customer)
    store.emit("service_requested", {"modality": "taxi", "service_id": "s1"}, timestamp="2026-12-24T10:00:00")

    [event] = store.all()
    assert event.name == "c1@localhost"
    assert event.event_type == "service_requested"
    assert event.class_type == "Customer"
    assert event.timestamp.isoformat() == "2026-12-24T10:00:00"
    assert event.details == {"modality": "taxi", "service_id": "s1"}


def test_log_joins_the_events_of_several_agents():
    """As the simulator does, one Log gathers the events of every agent."""
    customer = StatisticsStore("c1@localhost", Customer)
    taxi = StatisticsStore("taxi1@localhost", Taxi)
    customer.emit("service_requested", {"modality": "taxi"})
    taxi.emit("service_assigned", {"modality": "taxi"})
    taxi.emit("service_started", {"modality": "taxi"})

    log = Log()
    log.add_events(customer.generate_partial_log())
    log.add_events(taxi.generate_partial_log())

    assert len(log.events) == 3
    assert len(log.filter_by_name("taxi1@localhost").events) == 2
    assert len(log.filter_by_class_type("Customer").events) == 1
    assert [e.name for e in log.filter_by_event_type("service_started").events] == ["taxi1@localhost"]


def test_log_to_dataframe():
    """A Log becomes a table with the chosen event and details fields."""
    store = StatisticsStore("taxi1@localhost", Taxi)
    store.emit("movement_completed", {"modality": "taxi", "phase": "service", "distance_m": 900.0})
    store.emit("movement_completed", {"modality": "taxi", "phase": "auxiliary", "distance_m": 200.0})

    table = store.generate_partial_log().to_dataframe(["name", "event_type"], ["phase", "distance_m"])

    assert list(table.columns) == ["name", "event_type", "phase", "distance_m"]
    assert table["distance_m"].sum() == 1100.0


def test_a_strategy_can_store_its_own_events():
    """Events outside EVENT_CONTRACT are kept in the Log for your own statistics."""
    store = StatisticsStore("scooter1@localhost", Taxi)
    store.emit("battery_swapped", {"modality": "scooter", "battery": 0.15})

    [event] = store.generate_partial_log().filter_by_event_type("battery_swapped").events
    assert event.details["battery"] == 0.15
