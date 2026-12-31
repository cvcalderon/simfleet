"""
Tests of the simulation states, the agent creation errors, the data for the web
interface and the results folder. They do not need an XMPP server.
"""
import asyncio
import json
from datetime import datetime

import pytest

import simfleet.config.settings as settings
from simfleet.simulator import (
    SimulatorAgent,
    SimulationError,
    describe_error,
    LOADING,
    READY,
    RUNNING,
    STOPPING,
    FAILED,
    MAX_TIME_REACHED,
    STOPPED_BY_USER,
    STOPPED_BEFORE_RUN,
)
from simfleet.utils import helpers
from simfleet.utils import status
from simfleet.utils.reflection import load_class


def fake_bbox(location, zoom):
    return [39.47, -0.376], (39.46, -0.39, 39.48, -0.36)


@pytest.fixture
def simulator(monkeypatch, tmp_path):
    monkeypatch.setattr(settings, "get_bbox_from_location", fake_bbox)
    scenario = tmp_path / "scenario.json"
    scenario.write_text(json.dumps({
        "simulation_name": "test",
        "max_time": 100,
        "transports": [{"name": "taxi_1"}, {"name": "taxi_2"}],
        "customers": [{"name": "customer_1"}],
        "stops": [{"id": "stop_1", "name": "Main square"}],
    }))
    config = settings.SimfleetConfig(str(scenario))
    agent = SimulatorAgent(config, "simulator_test@localhost", "secret", results_dir=tmp_path)
    agent.add_behaviour = lambda behaviour, template=None: None
    return agent


class FakeAgent:
    def __init__(self, name, status_, position=None, icon=None):
        self.name = name
        self.status = status_
        self.icon = icon
        self.is_launched = True
        self.knowledge = {"current_pos": position}

    def get(self, key):
        return self.knowledge.get(key)


def test_every_agent_status_has_a_phase_except_the_location_message():
    names = [n for n in dir(status) if n.isupper() and not n.endswith("_PHASE") and n != "PHASES"]
    assert len(names) == 37
    without_phase = [n for n in names if getattr(status, n) not in status.PHASES]
    assert without_phase == ["CUSTOMER_LOCATION"]


def test_unknown_status_is_other():
    assert status.get_phase("SOMETHING_NEW") == "other"
    assert status.get_phase(None) == "other"
    assert status.get_phase(status.CUSTOMER_IN_DEST) == "done"
    assert status.get_phase(status.TRANSPORT_MOVING_TO_CUSTOMER) == "moving"


def test_load_class_names_the_class_that_is_not_found():
    with pytest.raises(ImportError, match='class "simfleet.utils.status.Nothing" not found'):
        load_class("simfleet.utils.status.Nothing")
    with pytest.raises(ImportError, match='class "nomodule.Nothing" not found'):
        load_class("nomodule.Nothing")


def test_describe_error():
    assert describe_error(KeyError("class")) == 'missing field "class"'
    assert describe_error(ValueError("bad")) == "ValueError: bad"
    assert describe_error(ImportError('class "x.Y" not found')) == 'class "x.Y" not found'


def test_simulation_starts_loading(simulator):
    assert simulator.simulation_state == LOADING
    assert not simulator.is_simulation_finished()


def test_run_is_only_accepted_in_ready(simulator):
    assert simulator.run() is False
    simulator.set_state(READY)
    assert simulator.run() is True
    assert simulator.run() is False
    simulator.set_state(RUNNING)
    assert simulator.run() is False


def test_stop_is_only_accepted_in_ready_and_running(simulator):
    assert simulator.request_stop() is False
    simulator.set_state(STOPPING)
    assert simulator.request_stop() is False
    simulator.set_state(READY)
    assert simulator.request_stop() is True
    assert simulator.is_simulation_finished()


def test_finish_reasons(simulator):
    simulator.set_state(READY)
    assert simulator.finish_reason() == MAX_TIME_REACHED
    simulator.request_stop()
    assert simulator.finish_reason() == STOPPED_BEFORE_RUN
    simulator.run_at = datetime.now()
    assert simulator.finish_reason() == STOPPED_BY_USER


def test_failed_simulation_is_finished(simulator):
    simulator.fail('transport "taxi_1": missing field "class"')
    assert simulator.simulation_state == FAILED
    assert simulator.simulation_message == 'transport "taxi_1": missing field "class"'
    assert simulator.is_simulation_finished()
    assert simulator.run() is False
    assert simulator.request_stop() is False


def test_repeated_agent_names_are_an_error(simulator):
    simulator.check_agent_names()
    simulator.config["customers"].append({"name": "taxi_2"})
    with pytest.raises(SimulationError, match='two agents have the same name "taxi_2"'):
        simulator.check_agent_names()
    simulator.config["customers"][-1]["name"] = "customer 2"
    with pytest.raises(SimulationError, match='the name "customer 2" is not valid'):
        simulator.check_agent_names()


def test_agents_need_a_fleet_of_the_scenario(simulator):
    taxi = {"name": "taxi_1", "fleet_type": "taxi", "registration": {"fleet": "fleet_1"}}
    simulator.config["transports"][:] = [taxi]
    with pytest.raises(SimulationError, match='the fleet "fleet_1" is not in the scenario'):
        simulator.check_fleets()
    simulator.config["fleets"].append({"name": "fleet_1", "fleet_type": "taxi"})
    simulator.check_fleets()
    simulator.config["customers"][0]["fleet_type"] = "delivery"
    with pytest.raises(SimulationError, match='no fleet of the scenario has the fleet_type "delivery"'):
        simulator.check_fleets()


def test_agent_creation_error_names_the_agent(simulator):
    async def create_batch(agents):
        if agents[0]["name"] == "taxi_2":
            raise KeyError("class")
        return []

    with pytest.raises(SimulationError, match='transport "taxi_2": missing field "class"'):
        asyncio.run(
            simulator.create_agents("transport", simulator.config["transports"], create_batch)
        )


def test_compact_agent(simulator):
    agent = FakeAgent("taxi_1", status.TRANSPORT_MOVING_TO_CUSTOMER, [39.4701234567, -0.3761234567], "data:image/png;base64,AAA")
    data = simulator.to_compact_json("transport", agent)
    assert data == {
        "id": "taxi_1",
        "category": "transport",
        "status": "TRANSPORT_MOVING_TO_CUSTOMER",
        "phase": "moving",
        "position": [39.470123, -0.376123],
        "icon": "custom:0",
    }
    assert len(json.dumps(data, separators=(",", ":"))) < 160
    assert simulator.icon_catalog == {"custom:0": "data:image/png;base64,AAA"}


def test_icons_of_the_catalog_keep_their_fleet_name(simulator):
    taxi_icon = simulator._icons["taxi"][0]
    assert simulator.get_icon_key(taxi_icon) == "taxi:0"
    assert simulator.get_icon_key(None) is None

    # Every model has the default icon of its category in the catalog
    models = "simfleet.common.lib"
    for class_name in (
        "simfleet.common.agents.fleetmanager.FleetManagerAgent",
        models + ".transports.models.taxi.TaxiAgent",
        models + ".transports.models.electrictaxi.ElectricTaxiAgent",
        models + ".transports.models.sharing.SharingAgent",
        models + ".transports.models.stationsharing.StationSharingAgent",
        models + ".transports.models.publictransport.PublicTransportAgent",
        models + ".vehicles.models.vehicle.VehicleAgent",
        models + ".customers.models.taxicustomer.TaxiCustomerAgent",
        models + ".stations.models.chargingstation.ChargingStationAgent",
        models + ".stations.models.sharingstation.SharingStationAgent",
        models + ".stations.models.publictransportstop.PublicTransportStopAgent",
    ):
        assert load_class(class_name).default_icon in simulator._icons, class_name

    # Without "icon" in the scenario, the agent gets an icon of its model
    taxi = load_class(models + ".transports.models.taxi.TaxiAgent")("taxi_1@localhost", "secret")
    simulator.set_icon(taxi, None)
    assert simulator.get_icon_key(taxi.icon).startswith("taxi:")


def test_route_signature_changes_with_the_route(simulator):
    route = [[39.47, -0.37], [39.48, -0.36]]
    assert simulator.route_signature(None) == ""
    assert simulator.route_signature(route) == simulator.route_signature(list(route))
    assert simulator.route_signature(route) != simulator.route_signature([[39.47, -0.37], [39.49, -0.36]])


def test_run_summary_and_config(simulator, tmp_path):
    simulator.fail("an error")
    simulator.save_config()
    simulator.save_results()
    summary = json.loads((tmp_path / "run.json").read_text())
    assert summary["state"] == FAILED
    assert summary["message"] == "an error"
    assert summary["agents"] == {"manager": 0, "station": 0, "stop": 0, "transport": 0, "vehicle": 0, "customer": 0}
    assert summary["versions"]["simfleet"]
    config = json.loads((tmp_path / "config.json").read_text())
    assert config["simulation_password"] == "******"
    assert not (tmp_path / "events.json").exists()


def test_run_dir_names(tmp_path, monkeypatch):
    class FixedDatetime:
        @staticmethod
        def now():
            return datetime(2026, 12, 27, 17, 15, 30)

    monkeypatch.setattr(helpers, "datetime", FixedDatetime)
    first = helpers.create_run_dir(tmp_path / "runs", "T4 taxi/200")
    second = helpers.create_run_dir(tmp_path / "runs", "T4 taxi/200")
    third = helpers.create_run_dir(tmp_path / "runs", None)
    assert first.name == "T4_taxi_200_20261227_171530"
    assert second.name == "T4_taxi_200_20261227_171530_2"
    assert third.name == "simulation_20261227_171530"
    assert first.is_dir() and second.is_dir()
