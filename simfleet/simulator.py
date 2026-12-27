import asyncio
import io
import json
import math
import sys
import threading
import time
import zlib
from datetime import datetime
from pathlib import Path
from typing import List

import faker
from aiohttp import web as aioweb
from loguru import logger
from spade.agent import Agent
from spade.behaviour import TimeoutBehaviour, OneShotBehaviour, CyclicBehaviour
from spade.template import Template
from spade.message import Message

from simfleet.common.agents.factory.create import CustomerFactory
from simfleet.common.agents.factory.create import DirectoryFactory
from simfleet.common.agents.factory.create import FleetManagerFactory
from simfleet.common.agents.factory.create import StationFactory
from simfleet.common.agents.factory.create import TransportFactory
from simfleet.common.agents.factory.create import VehicleFactory
from simfleet.common.agents.factory.create import TransportStopFactory
from simfleet.utils.routing import request_path as async_request_path

from simfleet.config.settings import set_default_strategies, set_default_metrics

from simfleet.utils.events import Log
from simfleet.utils.status import get_phase
from simfleet.utils.helpers import write_json, get_versions

from simfleet.communications.protocol import (
    REQUEST_PERFORMATIVE,
    INFORM_PERFORMATIVE,
    COORDINATION_PROTOCOL,
)

faker_factory = faker.Factory.create()

# States of the simulation
LOADING = "LOADING"
READY = "READY"
RUNNING = "RUNNING"
STOPPING = "STOPPING"
FINISHED = "FINISHED"
FAILED = "FAILED"

# Reasons of a finished simulation
MAX_TIME_REACHED = "max_time reached"
STOPPED_BY_USER = "stopped by user"
STOPPED_BEFORE_RUN = "stopped before run"

# Maximum number of routes sent in one request of the web interface
MAX_ROUTES = 300


class SimulationError(Exception):
    """
    An error that stops the simulation (for example, an agent that cannot be created).
    Its message is shown to the user without a traceback.
    """


def describe_error(error):
    """
    Returns a short description of an error, for the messages shown to the user.

    Args:
        error (Exception): the error.

    Returns:
        str: the description.
    """
    if isinstance(error, KeyError):
        return 'missing field "{}"'.format(error.args[0] if error.args else "")
    if isinstance(error, (SimulationError, ImportError)):
        return str(error)
    return "{}: {}".format(type(error).__name__, error)


class SimulatorAgent(Agent):
    """
    The Simulator. It manages all the simulation processes.
    Tasks done by the simulator at initialization:
    #. Create the XMPP server
    #. Run the SPADE backend
    #. Run the directory agent.
    #. Create agents defined in scenario (if any).

    After these tasks are done in the Simulator constructor, the simulation is started when the ``run`` method is called.
    """

    def __init__(self, config, agentjid, password, results_dir=None):
        self.config = config

        super().__init__(jid=agentjid, password=password, port=config.xmpp_port)

        # State of the simulation: LOADING, READY, RUNNING, STOPPING, FINISHED or FAILED
        self.simulation_state = None
        self.simulation_reason = None
        self.simulation_message = None
        self.run_requested = False
        self.started_at = datetime.now()
        self.run_at = None
        self.finished_at = None
        # Folder where the results of the run are written (None: no results are written)
        self.results_dir = Path(results_dir) if results_dir else None
        self.xmpp_mode = "external"
        # Icons sent to the web interface: data URI -> key, and key -> data URI
        self.icon_names = {}
        self.icon_keys = {}
        self.icon_catalog = {}

        self.pretty_name = (
            "({})".format(self.config.simulation_name)
            if self.config.simulation_name
            else ""
        )
        self.verbose = self.config.verbose
        self.simulatorjid = agentjid

        self.host = config.host

        self.directory_agent = None

        self.df_avg = None
        self.customer_df = None
        self.transport_df = None
        self.manager_df = None
        self.station_df = None

        self.simulation_mutex = threading.Lock()
        self.simulation_running = False
        self.simulation_time = None
        self.simulation_init_time = None
        self.kill_simulator = threading.Event()
        self.kill_simulator.clear()
        self.lock = threading.RLock()

        self.stopped = False

        self.events_log = None
        self.default_strategies = {}
        self.delayed_launch_agents = {}

        logger.info("Starting SimFleet {}".format(self.pretty_name))

        self.default_strategies = set_default_strategies(
            config.directory_strategy,
            config.fleetmanager_strategy,
            config.transport_strategy,
            config.customer_strategy,
            config.station_strategy,
            config.vehicle_strategy,
        )

        self.metrics_class = {}

        self.metrics_class = set_default_metrics(config.mobility_metrics)

        self.route_host = config.route_host

        self.clear_agents()

        self.base_path = Path(__file__).resolve().parent

        self._icons = None
        icons_path = self.base_path / "templates" / "data" / "img_transports.json"
        self.load_icons(icons_path)

        logger.info(
            "Creating {} managers, {} transports, {} customers, {} stations, {} stops, and {} vehicles.".format(
                config.num_managers,
                config.num_transport,
                config.num_customers,
                config.num_stations,
                config.num_stops,
                config.num_vehicles,
            )
        )

        self.template_path = self.base_path / "templates"

        self.set_state(LOADING)

    def set_state(self, state, reason=None, message=None):
        """
        Changes the state of the simulation and writes it in the log.

        Args:
            state (str): LOADING, READY, RUNNING, STOPPING, FINISHED or FAILED.
            reason (str): why the simulation finished (max_time reached, stopped by user or stopped before run).
            message (str): the error of a FAILED simulation.
        """
        self.simulation_state = state
        self.simulation_reason = reason
        self.simulation_message = message
        if state == FAILED:
            logger.error("Simulation state: FAILED ({})".format(message))
        elif reason:
            logger.info("Simulation state: {} ({})".format(state, reason))
        else:
            logger.info("Simulation state: {}".format(state))

    def fail(self, message):
        """
        Marks the simulation as FAILED. The simulation stops and the program ends with exit code 1.

        Args:
            message (str): the error.
        """
        if self.simulation_state != FAILED:
            self.set_state(FAILED, message=message)

    def finish_reason(self):
        """
        Returns why the simulation is finishing: stopped before run, stopped by user or max_time reached.
        """
        if self.stopped:
            return STOPPED_BY_USER if self.run_at else STOPPED_BEFORE_RUN
        return MAX_TIME_REACHED

    async def setup(self):
        logger.info("Simulator agent running")
        self.web.add_get("/app", self.index_controller, "index.html")
        self.web.add_get("/init", self.init_controller, None)
        self.web.add_get("/entities", self.entities_controller, None)
        self.web.add_get("/run", self.run_controller, None)
        self.web.add_get("/stop", self.stop_agents_controller, None)

        self.web.add_get(
            "/download/json/", self.download_events_json_controller, None, raw=True
        )

        self.web.app.router.add_get("/api/simulation", self.api_simulation_controller)
        self.web.app.router.add_get("/api/agents", self.api_agents_controller)
        self.web.app.router.add_get("/api/agents/{agent_id}", self.api_agent_controller)
        self.web.app.router.add_post("/api/routes", self.api_routes_controller)

        self.web.app.router.add_static("/assets", str(self.template_path / "assets"))

        self.web.start(
            hostname=self.config.http_ip,
            port=self.config.http_port,
            templates_path=str(self.template_path),
        )
        logger.info(
            "Web interface running at http://{}:{}/app".format(
                self.config.http_ip, self.config.http_port
            )
        )

        try:
            await self.create_directory_agent(
                name=self.config.directory_name, password=self.config.directory_password
            )
            await self.load_scenario()
        except SimulationError as e:
            self.fail(str(e))
        except Exception as e:
            logger.exception("Error loading the scenario")
            self.fail("error loading the scenario: {}".format(describe_error(e)))
        else:
            self.set_state(READY)

        # Comunication template
        template = Template()
        template.set_metadata("protocol", COORDINATION_PROTOCOL)
        template.set_metadata("performative", REQUEST_PERFORMATIVE)

        self.add_behaviour(CoordinationBehaviour(), template)

    async def load_scenario(self):
        """
        Load the information from the preloaded scenario through the SimfleetConfig class
        """
        logger.info("Loading scenario...")
        self.check_agent_names()

        # Fleet managers are started before the other agents, which register with them.
        managers = await self.create_agents(
            "fleet manager", self.config["fleets"], self.async_create_agents_batch_fleetmanager
        )
        await asyncio.gather(*managers)

        all_agents = []
        try:
            for category, agents, create_batch in (
                ("station", self.config["stations"], self.async_create_agents_batch_station),
                ("stop", self.config["stops"], self.async_create_agents_batch_stop),
                ("transport", self.config["transports"], self.async_create_agents_batch_transport),
                ("vehicle", self.config["vehicles"], self.async_create_agents_batch_vehicle),
                ("customer", self.config["customers"], self.async_create_agents_batch_customer),
            ):
                all_agents += await self.create_agents(category, agents, create_batch)
        except SimulationError:
            for coro in all_agents:
                coro.close()
            raise

        await self.gather_batch(all_agents)

    def check_agent_names(self):
        """
        Checks that no two agents of the scenario have the same name (their XMPP accounts would be the same).

        Raises:
            SimulationError: if a name is repeated.
        """
        names = set()
        for key in ("fleets", "stations", "stops", "transports", "vehicles", "customers"):
            for agent in self.config[key]:
                name = agent.get("id") if key == "stops" else agent.get("name")
                if name is None:
                    continue
                if name in names:
                    raise SimulationError('two agents have the same name "{}"'.format(name))
                names.add(name)

    async def create_agents(self, category, agents, create_batch):
        """
        Creates the agents of a category one by one, so an error names the agent that caused it.

        Args:
            category (str): category of the agents, for the error message.
            agents (list): the agents defined in the scenario.
            create_batch: the method that creates a batch of agents of this category.

        Returns:
            list: the coroutines that start the agents.

        Raises:
            SimulationError: if an agent cannot be created.
        """
        coros = []
        for agent in agents:
            try:
                coros += await create_batch([agent])
            except Exception as e:
                for coro in coros:
                    coro.close()
                raise SimulationError(
                    '{} "{}": {}'.format(category, agent.get("name"), describe_error(e))
                ) from e
        return coros

    async def async_create_agents_batch_fleetmanager(self, agents: list) -> List:
        coros = []
        for manager in agents:
            name = manager["name"]
            password = (
                manager["password"]
                if "password" in manager
                else faker_factory.password()
            )
            class_ = manager["class"]
            fleet_type = manager["fleet_type"]
            strategy = manager.get("strategy")
            icon = manager.get("icon")
            optional = manager.get(
                "optional"
            )
            agent = self.create_fleetmanager_agent(
                name, password, class_, fleet_type=fleet_type, strategy=strategy, optional=optional
            )

            self.set_icon(agent, icon, default=fleet_type)
            coros.append(self.async_start_agent(agent))
        return coros

    async def gather_batch(self, all_coroutines):
        agents_batch = 40
        number = max(len(all_coroutines), 0)
        iterations = [agents_batch] * (number // agents_batch)
        if number % agents_batch:
            iterations.append(number % agents_batch)
        current_index = 0
        for iteration in iterations:
            logger.info(
                "Agent Batch Creation. Iteration current_index = {}".format(
                    current_index
                )
            )
            current_coros = all_coroutines[current_index : current_index + iteration]
            current_index += iteration
            await asyncio.sleep(0.1)
            try:
                await asyncio.gather(*current_coros)
            except Exception:
                # The agents of the next batches are not started.
                for coro in all_coroutines[current_index:]:
                    coro.close()
                raise
        logger.success("All agents gathered")

    async def async_create_agents_batch_transport(self, agents: list) -> List:
        coros = []
        for transport in agents:
            name = transport["name"]
            logger.debug("transport creation batch = {}".format(name))
            password = (
                transport["password"]
                if "password" in transport
                else faker_factory.password()
            )

            class_ = transport["class"]
            fleet_type = transport["fleet_type"]
            service = transport.get("service")
            strategy = transport.get("strategy")
            position = transport.get("position")
            autonomy = transport.get("autonomy")
            current_autonomy = transport.get("current_autonomy")
            speed = transport.get("speed")
            route_profile = transport.get("route_profile")
            optional = transport.get("optional")
            registration = transport.get("registration")
            capacity = transport.get("capacity")
            icon = transport.get("icon")
            delay = transport["delay"] if "delay" in transport else None

            delayed = False
            if delay is not None:
                delayed = True

            agent = self.create_transport_agent(
                name,
                password,
                class_,
                fleet_type,
                strategy=strategy,
                position=position,
                service=service,
                autonomy=autonomy,
                current_autonomy=current_autonomy,
                speed=speed,
                optional=optional,
                delayed=delayed,
                capacity=capacity,
                registration=registration,
                route_profile=route_profile,
            )
            self.set_icon(agent, icon, default="transport")

            if delay is not None:
                if delay not in self.delayed_launch_agents:
                    self.delayed_launch_agents[delay] = []
                self.delayed_launch_agents[delay].append(agent)
            else:
                coros.append(self.async_start_agent(agent))
        return coros

    async def async_create_agents_batch_customer(self, agents: list) -> List:
        coros = []
        for customer in agents:
            name = customer["name"]
            logger.debug("customer creation batch = {}".format(name))
            password = (
                customer["password"]
                if "password" in customer
                else faker_factory.password()
            )

            class_ = customer["class"]
            fleet_type = customer.get("fleet_type")
            position = customer.get("position")
            speed = customer.get("speed")
            route_profile = customer.get("route_profile")
            target = customer.get("destination")
            destinations = customer.get("destinations")
            strategy = customer.get("strategy")
            # New parameter to determine the maximum walking distance a customer finds reasonable
            # to walk to get their car
            max_walking_dist = customer.get("max_walking_dist") if "max_walking_dist" in customer else None
            optional = customer.get("optional")
            icon = customer.get("icon")
            delay = customer["delay"] if "delay" in customer else None

            delayed = False
            if delay is not None:
                delayed = True

            agent = self.create_customer_agent(
                name,
                password,
                class_,
                fleet_type,
                position=position,
                target=target,
                strategy=strategy,
                delayed=delayed,
                speed=speed,
                max_walking_dist=max_walking_dist,
                optional=optional,
                route_profile = route_profile,
                destinations=destinations,
            )

            self.set_icon(agent, icon, default="customer")

            if delay is not None:
                if delay not in self.delayed_launch_agents:
                    self.delayed_launch_agents[delay] = []
                self.delayed_launch_agents[delay].append(agent)
            else:
                coros.append(self.async_start_agent(agent))
        return coros

    async def async_create_agents_batch_station(self, agents: list) -> List:
        coros = []
        for station in agents:
            logger.debug("station creation batch = {}".format(station["name"]))
            password = (
                station["password"]
                if "password" in station
                else faker_factory.password()
            )
            class_ = station["class"]
            strategy = station.get("strategy")
            position = station.get("position")
            services = station.get("services")
            icon = station.get("icon")
            registration = station.get("registration")

            agent = self.create_station_agent(
                name=station["name"],
                password=password,
                position=position,
                class_=class_,
                services=services,
                strategy=strategy,
                registration=registration,
            )
            self.set_icon(agent, icon, default="electric_station")

            coros.append(self.async_start_agent(agent))
        return coros

    async def async_create_agents_batch_stop(self, agents: list) -> List:
        coros = []
        for stop in agents:
            logger.debug("stop creation batch = {}".format(stop["name"]))
            password = (
                stop["password"] if "password" in stop else faker_factory.password()
            )
            strategy = stop.get("strategy")
            icon = stop.get("icon")
            position = stop.get("position")
            class_ = stop["class"]
            lines = stop.get(
                "lines",
                []
            )
            optional = stop.get(
                "optional"
            )
            fleet_type = stop.get(
                "fleet_type"
            )
            registration = stop.get(
                "registration"
            )

            agent = self.create_bus_stop_agent(
                id=stop["id"],
                name=stop["name"],
                password=password,
                position=position,
                class_=class_,
                lines=lines,
                strategy=strategy,
                optional=optional,
                fleet_type=fleet_type,
                registration=registration,
            )

            self.set_icon(agent, icon, default="solar_station")

            coros.append(self.async_start_agent(agent))
        return coros

    async def async_create_agents_batch_vehicle(self, agents: list) -> List:
        coros = []
        for transport in agents:
            name = transport["name"]
            logger.debug("vehicle creation batch = {}".format(name))
            password = (
                transport["password"]
                if "password" in transport
                else faker_factory.password()
            )

            position = transport.get("position")
            fleet_type = transport.get("fleet_type")
            speed = transport.get("speed")
            route_profile = transport.get("route_profile")
            target = transport.get("destination")
            strategy = transport.get("strategy")
            registration = transport.get("registration")
            icon = transport.get("icon")
            delay = transport["delay"] if "delay" in transport else None

            delayed = False
            if delay is not None:
                delayed = True

            agent = self.create_vehicle_agent(
                name,
                password,
                position=position,
                speed=speed,
                fleet_type=fleet_type,
                strategy=strategy,
                delayed=delayed,
                target=target,
                registration=registration,
                route_profile=route_profile,
            )
            self.set_icon(agent, icon, default="drone")

            if delay is not None:
                if delay not in self.delayed_launch_agents:
                    self.delayed_launch_agents[delay] = []
                self.delayed_launch_agents[delay].append(agent)
            else:
                coros.append(self.async_start_agent(agent))
        return coros

    def load_icons(self, filename):
        with filename.open() as f:
            logger.info("Reading icons {}".format(filename))
            self._icons = json.load(f)
        # Names of the icons for the web interface: "<fleet type>:<position>", e.g. "taxi:3"
        for fleet_type, icons in self._icons.items():
            for position, icon in enumerate(icons):
                self.icon_names.setdefault(icon, "{}:{}".format(fleet_type, position))

    def get_icon_key(self, icon):
        """
        Returns the key of an icon for the web interface, which receives each icon only once.

        Args:
            icon (str): the icon, as a data URI.

        Returns:
            str: the key of the icon ("taxi:3", or "custom:1" for an icon given in the scenario), or None.
        """
        if not icon:
            return None
        key = self.icon_keys.get(icon)
        if key is None:
            key = self.icon_names.get(icon) or "custom:{}".format(len(self.icon_keys))
            self.icon_keys[icon] = key
            self.icon_catalog[key] = icon
        return key

    def assigning_fleet_icon(self, fleet_type, default=None):
        if fleet_type not in self._icons:
            fleet_type = default if default in self._icons else "default"
        icon = self._icons[fleet_type].pop(0)
        self._icons[fleet_type].append(icon)
        logger.debug("Got icon for fleet type {}".format(fleet_type))
        return icon

    def set_icon(self, agent, icon, default=None):
        if icon:
            if icon.startswith("data:image"):
                agent.set_icon(icon)
            else:
                agent.set_icon(self.assigning_fleet_icon(icon, default))
        else:
            agent.set_icon(self.assigning_fleet_icon(default))

    def set_directory(self, agent):
        self.directory_agent = agent

    def get_directory(self):
        return self.directory_agent

    def is_simulation_finished(self):
        """
        Checks if the simulation is finished.
        A simulation is finished when it has been stopped (Stop button), when it has
        failed or when the maximum simulation time has been reached.

        Returns:
            bool: whether the simulation is finished or not.
        """
        if self.stopped or self.simulation_state == FAILED:
            return True
        if self.config.max_time is None:
            return False
        return self.time_is_out()

    def time_is_out(self):
        """
        Checks if the max simulation time has been reached.

        Returns:
            bool: whether the max simulation time has been reached or not.
        """
        return self.get_simulation_time() > self.config.max_time

    def run(self):
        """
        Starts the simulation. It is only accepted in the READY state.

        Returns:
            bool: whether the simulation is starting or not.
        """
        if self.simulation_state != READY or self.run_requested:
            state = "already starting" if self.simulation_state == READY else self.simulation_state
            logger.warning("Run ignored: the simulation is {}".format(state))
            return False
        self.run_requested = True

        class RunBehaviour(OneShotBehaviour):
            async def run(self):
                #  self.clear_stopped_agents()
                if not self.agent.simulation_running:
                    self.agent.kill_simulator.clear()
                    with self.agent.simulation_mutex:
                        all_agents = (
                            list(self.agent.manager_agents.values())
                            + list(self.agent.station_agents.values())
                            + list(self.agent.bus_stop_agents.values())
                            + list(self.agent.transport_agents.values())
                            + list(self.agent.vehicle_agents.values())
                            + list(self.agent.customer_agents.values())
                        )

                        # Versión 1
                        #while not all([agent.is_ready() for agent in all_agents]):
                        #    logger.debug("Waiting for all agents to be ready")
                        #    await asyncio.sleep(0.5)

                        while not all(agent.is_ready() for agent in all_agents):
                            if self.agent.stopped:
                                logger.info("Run cancelled: the simulation was stopped")
                                return
                            not_ready_agents = [agent.name for agent in all_agents if not agent.is_ready()]
                            logger.debug(
                                "Waiting for agents to be ready: {}".format(
                                    not_ready_agents
                                )
                            )
                            await asyncio.sleep(0.5)

                        # Fleet Managers.
                        for manager in (self.agent.manager_agents.values()):
                            manager.run_strategy()
                            logger.debug(
                                "Running strategy {} to manager {}".format(
                                    manager.strategy,
                                    manager.name
                                )
                            )

                        # Stations.
                        for station in (self.agent.station_agents.values()):
                            station.run_strategy()
                            logger.debug(
                                "Running strategy {} to station {}".format(
                                    station.strategy,
                                    station.name
                                )
                            )

                        # Transport Stops.
                        for stop in (self.agent.bus_stop_agents.values()):
                            stop.run_strategy()
                            logger.debug(
                                "Running strategy {} to stop {}".format(
                                    stop.strategy,
                                    stop.name
                                )
                            )

                        # Transports.
                        for transport in (self.agent.transport_agents.values()):
                            transport.run_strategy()
                            logger.debug(
                                "Running strategy {} to transport {}".format(
                                    transport.strategy,
                                    transport.name
                                )
                            )

                        # Vehicles.
                        for vehicle in (self.agent.vehicle_agents.values()):
                            vehicle.run_strategy()
                            logger.debug(
                                "Running strategy {} to vehicle {}".format(
                                    vehicle.strategy,
                                    vehicle.name
                                )
                            )

                        # Customers.
                        for customer in (self.agent.customer_agents.values()):
                            customer.run_strategy()
                            logger.debug(
                                "Running strategy {} to customer {}".format(
                                    customer.strategy,
                                    customer.name
                                )
                            )

                    self.agent.simulation_running = True
                    self.agent.simulation_init_time = time.time()
                    self.agent.run_at = datetime.now()
                    self.agent.set_state(RUNNING)

                    for delay in self.agent.delayed_launch_agents:
                        agents = self.agent.delayed_launch_agents[delay]
                        start_time = datetime.fromtimestamp(
                            self.agent.simulation_init_time + delay
                        )
                        self.agent.add_behaviour(
                            DelayedLaunchBehaviour(agents, start_at=start_time)
                        )

                    logger.success("Simulation started.")

        self.add_behaviour(RunBehaviour())
        return True

    def request_stop(self):
        """
        Asks the simulation to stop. It is only accepted in the READY and RUNNING states.

        Returns:
            bool: whether the simulation is stopping or not.
        """
        if self.simulation_state not in (READY, RUNNING):
            logger.warning("Stop ignored: the simulation is {}".format(self.simulation_state))
            return False
        self.stopped = True
        return True

    async def stop(self):
        """
        Finishes the simulation and prints simulation stats.
        Tasks done when a simulation is stopped:
        #. Stop participant agents.
        #. Print stats.
        #. Write the results.
        #. Stop fleetmanager agent.
        """
        if self.simulation_state == LOADING:
            # SPADE stops the simulator when it cannot start (e.g. no XMPP server): only clean up.
            # The caller marks the simulation as FAILED with the cause.
            await super().stop()
            return

        reason = None
        if self.simulation_state != FAILED:
            reason = self.finish_reason()
            self.set_state(STOPPING, reason)

        self.simulation_time = self.get_simulation_time()
        if self.directory_agent:
            await self.directory_agent.stop()

        logger.info("Stopping simulation...")

        logger.info(
            "Terminating... ({0:.1f} seconds elapsed)".format(self.simulation_time)
        )

        coroutines = await self.stop_agents()

        await asyncio.gather(*coroutines)

        if self.simulation_state != FAILED:
            try:
                await self.generate_metrics()
            except Exception as e:
                logger.exception("Error generating the metrics")
                self.fail("error generating the metrics: {}".format(describe_error(e)))

        self.finished_at = datetime.now()
        if self.simulation_state != FAILED:
            self.set_state(FINISHED, reason)
        self.save_results()

        await super().stop()

    async def generate_metrics(self):

        self.generate_all_events()

        statistics = self.metrics_class["mobility_metrics"]

        # Create a instance
        statistics = statistics()
        if self.results_dir and hasattr(statistics, "output_dir"):
            statistics.output_dir = self.results_dir

        the_log = self.events_log

        statistics.run(events_log=the_log)

    def save_results(self):
        """
        Writes the results of the run in its folder: run.json and, if the simulation did not fail, events.json.
        The metrics are written by ``generate_metrics``, and config.json and simulation.log when the run starts.
        """
        if not self.results_dir:
            return
        try:
            if self.simulation_state != FAILED:
                events = self.events_log.all_events() if self.events_log else []
                write_json(self.results_dir / "events.json", events)
            write_json(self.results_dir / "run.json", self.get_run_summary())
            logger.info("Results saved in {}".format(self.results_dir))
        except OSError as e:
            logger.error("The results could not be saved in {}: {}".format(self.results_dir, e))

    def get_run_summary(self):
        """
        Returns the summary of the run written in run.json.

        Returns:
            dict: state, reason, times, number of agents by category, versions and XMPP mode.
        """
        def iso(moment):
            return moment.isoformat(timespec="seconds") if moment else None

        return {
            "simulation_name": self.config.simulation_name,
            "state": self.simulation_state,
            "reason": self.simulation_reason,
            "message": self.simulation_message,
            "started_at": iso(self.started_at),
            "run_at": iso(self.run_at),
            "finished_at": iso(self.finished_at),
            "simulated_time": round(self.simulation_time or 0.0, 2),
            "max_time": self.config.max_time,
            "agents": {
                category: len(agents) for category, agents in self.agent_categories()
            },
            "xmpp": self.xmpp_mode,
            "host": self.config.host,
            "xmpp_port": self.config.xmpp_port,
            "route_host": self.route_host,
            "command": " ".join(sys.argv),
            "versions": get_versions(),
        }

    def save_config(self):
        """
        Writes in config.json the configuration used, with the values applied and the passwords hidden.
        """
        if self.results_dir:
            write_json(
                self.results_dir / "config.json", json.loads(str(self.config))
            )

    def generate_all_events(self):

        self.events_log = Log()

        if len(self.customer_agents) > 0:

            for customer in self.customer_agents.values():

                event_storen = customer.events_store

                partial_log = event_storen.generate_partial_log()

                self.events_log.add_events(partial_log)

        if len(self.transport_agents) > 0:

            for transport in self.transport_agents.values():

                event_storen = transport.events_store

                partial_log = event_storen.generate_partial_log()

                self.events_log.add_events(partial_log)

        if len(self.station_agents) > 0:

            for station in self.station_agents.values():

                event_storen = station.events_store

                partial_log = event_storen.generate_partial_log()

                self.events_log.add_events(partial_log)

        if len(self.manager_agents) > 0:

            for manager in self.manager_agents.values():

                event_storen = manager.events_store

                partial_log = event_storen.generate_partial_log()

                self.events_log.add_events(partial_log)

        self.events_log.adjust_timestamps(
            simulator_timestamp=str(self.simulation_init_time)
        )

        self.events_log.sort_by_timestamp(reverse=False)

    async def write_file(self, filename):
        """
        Writes the dataframes collected by ``collect_stats`` in JSON or Excel format.

        Args:
            filename (str): name of the output file to be written.
            fileformat (str): format of the output file. Choices: json or excel
        """

        self.generate_all_events()
        log_events = self.events_log.all_events()

        with open(filename, "w") as f:
            f.seek(0)
            json.dump(log_events, f, indent=4)

    # ////////////////////////////////////////////////////////////

    @property
    def manager_agents(self):
        """
        Gets the dict of registered FleetManager

        Returns:
            dict: a dict of ``FleetManagerAgents`` with the name in the key
        """
        return self.get("manager_agents")

    @property
    def transport_agents(self):
        """
        Gets the dict of registered transports

        Returns:
            dict: a dict of ``TransportAgent`` with the name in the key
        """
        return self.get("transport_agents")

    @property
    def customer_agents(self):
        """
        Gets the dict of registered customers

        Returns:
            dict: a dict of ``CustomerAgent`` with the name in the key
        """
        return self.get("customer_agents")

    @property
    def station_agents(self):
        """
        Gets the dict of registered stations

        Returns:
            dict: a dict of ``StationAgent`` with the name in the key
        """
        return self.get("station_agents")

    # New vehicle
    @property
    def vehicle_agents(self):
        """
        Gets the dict of registered stations

        Returns:
            dict: a dict of ``StationAgent`` with the name in the key
        """
        return self.get("vehicle_agents")

    # Bus line
    @property
    def bus_stop_agents(self):
        return self.get("bus_stop_agents")

    async def index_controller(self, request):
        """
        Web controller that returns the index page of the simulator.

        Returns:
            dict: the name of the template, the data to be pre-processed in the template
        """
        return {"port": self.config.http_port, "ip": self.config.http_ip}

    async def init_controller(self, request):
        return {"coords": self.config.coords[0], "zoom": self.config.zoom}

    async def entities_controller(self, request):
        """
        Web controller that returns a dict with the entities of the simulator and their statuses.

        Example of the entities returned data::

            {
                "customers": [
                    {
                        "status": 24,
                        "transport": "transport2@127.0.0.1",
                        "dest": [ 39.463356, -0.376463 ],
                        "waiting": 3.25,
                        "position": [ 39.460568, -0.352529 ],
                        "id": "michaelstewart"
                    }
                ],
                "transports": [
                    {
                        "status": 11,
                        "customer": "michaelstewart@127.0.0.1",
                        "assignments": 1,
                        "path": [
                                 [ 39.478328, -0.406712 ],
                                 [ 39.478317, -0.406814 ],
                                 [ 39.460568, -0.352529 ]
                                ],
                        "dest": [ 39.460568, -0.352529 ],
                        "position": [ 39.468131, -0.39685 ],
                        "speed": 327.58,
                        "id": "transport2",
                        "distance": "6754.60"
                    }
                ],
                "stats": {
                    "totaltime": "-1.00",
                    "waiting": "3.25",
                    "finished": False,
                    "is_running": True
                },
                "tree": {
                    "name": "Agents",
                    "children": [
                        {
                            "count": "1",
                            "name": "Transports",
                            "children": [ { "status": 11, "name": " transport2", "icon": "fa-transport" } ]
                        },
                        {
                            "count": "1",
                            "name": "Customers",
                            "children": [ { "status": 24, "name": " michaelstewart", "icon": "fa-lib" } ]
                        }
                    ]
                },
                "authenticated": False,
                "stations": [
                    {
                        "status": 24,
                        "position": [ 39.460568, -0.352529 ],
                        "id": "michaelstewart"
                    }
                ],
            }

        Returns:
            dict:  no template is returned since this is an AJAX controller, a dict with the list of transports, the list of customers, the tree view to be showed in the sidebar and the stats of the simulation.
        """
        result = {
            "transports": [
                transport.to_json()
                for transport in self.transport_agents.values()
                if transport.is_launched
            ],
            "customers": [
                customer.to_json()
                for customer in self.customer_agents.values()
                if customer.is_launched
            ],
            "vehicles": [
                vehicle.to_json()
                for vehicle in self.vehicle_agents.values()
                if vehicle.is_launched
            ],
            "tree": self.generate_tree(),
            "stats": self.get_stats(),
            "stations": [station.to_json() for station in self.station_agents.values()]
            + [stop.to_json() for stop in self.bus_stop_agents.values()],
            # Bus line
            # "stops": [stop.to_json() for stop in self.bus_stop_agents.values()],
        }
        return result

    def generate_tree(self):
        """
        Generates the tree view in JSON format to be showed in the sidebar.

        Returns:
            dict: a dict with all the agents in the simulator, with their name, status and icon.
        """
        tree = {
            "name": "Agents",
            "children": [
                {
                    "name": "Transports",
                    "count": "{}".format(len(self.transport_agents)),
                    "children": [
                        {
                            "name": " {}".format(i.name.split("@")[0]),
                            # "status": i.status,
                            "icon": "fa-taxi",
                        }
                        for i in self.transport_agents.values()
                    ],
                },
                {
                    "name": "Customers",
                    "count": "{}".format(len(self.customer_agents)),
                    "children": [
                        {
                            "name": " {}".format(i.name.split("@")[0]),
                            # "status": i.status,
                            "icon": "fa-lib",
                        }
                        for i in self.customer_agents.values()
                    ],
                },
                {
                    "name": "Vehicles",
                    "count": "{}".format(len(self.vehicle_agents)),
                    "children": [
                        {
                            "name": " {}".format(i.name.split("@")[0]),
                            # "status": i.status,
                            "icon": "fa-vehicle",
                        }
                        for i in self.vehicle_agents.values()
                    ],
                },
                {
                    "name": "Stations",
                    "count": "{}".format(len(self.station_agents)),
                    "children": [
                        {
                            "name": " {}".format(i.name.split("@")[0]),
                            # "status": i.status,
                            "icon": "fa-station",
                        }
                        for i in self.station_agents.values()
                    ],
                },
            ],
        }
        return tree

    def get_stats(self):
        """
        Generates the stats of the simulation in JSON format.

        Examples::

            {
                "totaltime": "12.25",
                "waiting": "3.25",
                "finished": False,
                "is_running": True
            }

        Returns:
            dict: a dict with the total time, waiting time, is_running and finished values

        """

        totaltime = self.get_simulation_time()

        return {
            "totaltime": "{0:.2f}".format(totaltime if totaltime is not None else 0.0),
            "finished": self.is_simulation_finished(),
            "is_running": self.simulation_running,
            "state": self.simulation_state,
        }

    async def run_controller(self, request):
        """
        Web controller that starts the simulator. It is only accepted in the READY state.

        Returns:
            dict: no template is returned since this is an AJAX controller, the status of the request and the state
        """
        if self.run():
            return {"status": "ok", "state": self.simulation_state}
        return {"status": "rejected", "state": self.simulation_state}

    async def stop_agents_controller(self, request):
        """
        Web controller that stops the simulation. It is only accepted in the READY and RUNNING states.

        Returns:
            dict: no template is returned since this is an AJAX controller, the status of the request and the state
        """
        if self.request_stop():
            return {"status": "done", "state": self.simulation_state}
        return {"status": "rejected", "state": self.simulation_state}

    def agent_categories(self):
        """
        Returns the agents of the simulation by category.

        Returns:
            tuple: pairs (category, dict of agents): manager, station, stop, transport, vehicle and customer.
        """
        return (
            ("manager", self.manager_agents),
            ("station", self.station_agents),
            ("stop", self.bus_stop_agents),
            ("transport", self.transport_agents),
            ("vehicle", self.vehicle_agents),
            ("customer", self.customer_agents),
        )

    def find_agent(self, agent_id):
        """
        Finds an agent by its name.

        Returns:
            tuple: (category, agent), or (None, None) if it does not exist.
        """
        for category, agents in self.agent_categories():
            if agent_id in agents:
                return category, agents[agent_id]
        return None, None

    def get_agent_icon(self, agent):
        """Returns the key of the icon of an agent (fleet managers keep it as ``fleet_icon``)."""
        icon = getattr(agent, "icon", None) or getattr(agent, "fleet_icon", None)
        return self.get_icon_key(icon)

    def to_compact_json(self, category, agent):
        """
        Returns the data of an agent that the web interface needs to draw it (about 110 bytes).

        Example::

            {"id": "taxi_003", "category": "transport", "status": "TRANSPORT_MOVING_TO_CUSTOMER",
             "phase": "moving", "position": [39.4702, -0.3768], "icon": "taxi:3"}
        """
        position = agent.get("current_pos")
        if position:
            position = [round(float(coord), 6) for coord in position]
        return {
            "id": agent.name,
            "category": category,
            "status": agent.status,
            "phase": get_phase(agent.status),
            "position": position or None,
            "icon": self.get_agent_icon(agent),
        }

    def get_state_json(self):
        """
        Returns the state of the simulation for the web interface.
        """
        return {
            "state": self.simulation_state,
            "reason": self.simulation_reason,
            "message": self.simulation_message,
            "starting": self.run_requested and self.simulation_state == READY,
            "time": round(self.get_simulation_time() or 0.0, 1),
            "max_time": self.config.max_time,
        }

    @staticmethod
    def json_response(data, status=200):
        """
        Returns a JSON response compressed with gzip when the browser accepts it.
        """
        response = aioweb.json_response(
            data, status=status, dumps=lambda d: json.dumps(d, separators=(",", ":"), default=str)
        )
        response.enable_compression()
        return response

    async def api_simulation_controller(self, request):
        """
        Web controller with the data that the web interface needs once: name, map centre and zoom,
        and the icons used by the agents.
        """
        for _, agents in self.agent_categories():
            for agent in list(agents.values()):
                self.get_agent_icon(agent)
        data = {
            "name": self.config.simulation_name,
            "center": self.config.coords[0],
            "zoom": self.config.zoom,
            "max_time": self.config.max_time,
            "icons": self.icon_catalog,
            "icons_count": len(self.icon_catalog),
        }
        data.update(self.get_state_json())
        return self.json_response(data)

    async def api_agents_controller(self, request):
        """
        Web controller with the state of the simulation and the compact list of agents.
        Transports, vehicles and customers with a delayed start are listed once they are launched.
        ``icons_count`` grows when an agent uses an icon that was not sent before: the web interface
        then asks ``/api/simulation`` again.
        """
        agents = [
            self.to_compact_json(category, agent)
            for category, category_agents in self.agent_categories()
            for agent in list(category_agents.values())
            if agent.is_launched
        ]
        data = self.get_state_json()
        data["icons_count"] = len(self.icon_catalog)
        data["agents"] = agents
        return self.json_response(data)

    async def api_agent_controller(self, request):
        """
        Web controller with the details of one agent: its data (``to_json``), class, strategy and fleet type.
        """
        agent_id = request.match_info["agent_id"]
        category, agent = self.find_agent(agent_id)
        if agent is None:
            return self.json_response({"error": 'agent "{}" not found'.format(agent_id)}, status=404)
        try:
            data = agent.to_json()
        except Exception as e:
            logger.warning("Agent[{}]: to_json failed: {}".format(agent_id, e))
            data = {"status": agent.status}
        strategy = getattr(agent, "strategy", None)
        data.update({
            "id": agent.name,
            "label": getattr(agent, "agent_id", None),
            "category": category,
            "phase": get_phase(agent.status),
            "class": type(agent).__name__,
            "strategy": getattr(strategy, "__name__", None),
            "fleet_type": getattr(agent, "fleet_type", None),
            "icon": self.get_agent_icon(agent),
        })
        return self.json_response(data)

    @staticmethod
    def route_signature(path):
        """Returns a short text that changes when the route of an agent changes."""
        if not path:
            return ""
        text = "{}:{}:{}".format(len(path), path[0], path[-1])
        return format(zlib.crc32(text.encode()), "x")

    async def api_routes_controller(self, request):
        """
        Web controller with the routes of the agents shown on the map (at most 300).
        It receives ``{"ids": [...], "known": {id: signature}}`` and only returns the routes
        that changed: ``{"routes": {id: {"signature": ..., "path": [[lat, lon], ...] or null}}}``.
        """
        try:
            body = await request.json()
            ids = list(body.get("ids", []))[:MAX_ROUTES]
            known = body.get("known", {})
        except (ValueError, AttributeError, TypeError):
            return self.json_response({"error": "invalid request"}, status=400)
        routes = {}
        for agent_id in ids:
            _, agent = self.find_agent(agent_id)
            path = agent.get("path") if agent is not None else None
            signature = self.route_signature(path)
            if known.get(agent_id) == signature:
                continue
            routes[agent_id] = {
                "signature": signature,
                "path": [[round(lat, 5), round(lon, 5)] for lat, lon in path] if path else None,
            }
        return self.json_response({"routes": routes})

    async def download_events_json_controller(self, request):
        """
        Web controller that returns a JSON file with the simulation events.

        Returns:
            Response: a Response of type "attachment" with the file content.
        """
        headers = {"Content-Disposition": "Attachment; filename=events_simulation.json"}

        output = io.StringIO()

        self.generate_all_events()

        log_events = self.events_log.all_events()

        json.dump(log_events, output, indent=4)

        return aioweb.Response(body=output.getvalue(), headers=headers)

    def clear_agents(self):
        """
        Resets the set of transports and customers. Resets the simulation clock.
        """
        self.set("manager_agents", {})
        self.set("transport_agents", {})
        self.set("customer_agents", {})
        self.set("station_agents", {})
        self.set("vehicle_agents", {})
        self.set("bus_stop_agents", {})
        self.simulation_time = None
        self.simulation_init_time = None

    def clear_stopped_agents(self):
        """
        Removes from the transport and customer sets every agent that is stopped.
        """
        agents = self.get("manager_agents")
        self.set(
            "manager_agents",
            {jid: agent for jid, agent in agents.items() if not agent.stopped},
        )
        agents = self.get("transport_agents")
        self.set(
            "transport_agents",
            {jid: agent for jid, agent in agents.items() if not agent.stopped},
        )
        agents = self.get("customer_agents")
        self.set(
            "customer_agents",
            {jid: agent for jid, agent in agents.items() if not agent.stopped},
        )
        agents = self.get("station_agents")
        self.set(
            "station_agents",
            {jid: agent for jid, agent in agents.items() if not agent.stopped},
        )
        # Bus line
        agents = self.get("bus_stop_agents")
        self.set(
            "bus_stop_agents",
            {jid: agent for jid, agent in agents.items() if not agent.stopped},
        )
        self.simulation_time = None
        self.simulation_init_time = None

    # New and compact
    async def stop_agents(self):
        self.kill_simulator.set()
        self.simulation_running = False

        categories = {
            "manager": self.manager_agents,
            "transport": self.transport_agents,
            "customer": self.customer_agents,
            "station": self.station_agents,
            "vehicle": self.vehicle_agents,
            "bus_stop": self.bus_stop_agents,
        }

        async def stop_agent(agent):
            try:
                return await agent.stop()
            except Exception as e:
                logger.error(f"Error stopping agent {agent.name}: {e}")
                return None

        coroutines = [
            stop_agent(agent)
            for agents in categories.values()
            for agent in agents.values()
        ]

        return coroutines

    async def async_start_agent(self, agent):
        """
        Starts an agent.

        Raises:
            SimulationError: if the agent cannot start (for example, it cannot connect to the XMPP server).
        """
        try:
            await agent.start()
        except Exception as e:
            raise SimulationError(
                'agent "{}" could not start: {}'.format(agent.name, describe_error(e))
            ) from e

    async def create_directory_agent(self, name, password):
        agent = DirectoryFactory.create_agent(
            domain=self.jid.domain,
            name=name,
            password=password,
            default_strategy=self.default_strategies["directory"],
        )
        agent.xmpp_port = self.config.xmpp_port
        self.set_directory(agent)
        agent.run_strategy()
        await agent.start()

    def create_fleetmanager_agent(
        self, name, password, class_, fleet_type, strategy=None, icon=None, optional=None
    ):
        agent = FleetManagerFactory.create_agent(
            domain=self.jid.domain,
            name=name,
            password=password,
            class_=class_,
            default_strategy=self.default_strategies["fleetmanager"],
            strategy=strategy,
            jid_directory=self.get_directory().jid,
            fleet_type=fleet_type,
            optional=optional
        )
        agent.xmpp_port = self.config.xmpp_port
        if self.simulation_running:
            agent.run_strategy()

        self.add_manager(agent)

        agent.is_launched = True

        return agent

    def create_transport_agent(
        self,
        name,
        password,
        class_,
        fleet_type,
        position,
        service,
        strategy=None,
        autonomy=None,
        current_autonomy=None,
        speed=None,
        optional=None,
        delayed=False,
        capacity=None,
        registration=None,
        route_profile=None,
    ):

        agent = TransportFactory.create_agent(
            domain=self.jid.domain,
            jid_directory=self.get_directory().jid,
            route_host=self.route_host,
            bbox=self.config.coords[1],
            name=name,
            password=password,
            class_=class_,
            fleet_type=fleet_type,
            strategy=strategy,
            default_strategy=self.default_strategies["transport"],
            position=position,
            services=service,
            autonomy=autonomy,
            current_autonomy=current_autonomy,
            speed=speed,
            optional=optional,
            capacity=capacity,
            registration=registration,
            route_profile=route_profile,
        )
        agent.xmpp_port = self.config.xmpp_port

        if self.simulation_running:
            agent.run_strategy()

        self.add_transport(agent)

        if not delayed:
            # Non-delayed agents participate immediately in readiness checks.
            agent.is_launched = True

        return agent

    def create_customer_agent(
        self,
        name,
        password,
        class_,
        fleet_type,
        position=None,
        strategy=None,
        target=None,
        delayed=False,
        speed=None,
        max_walking_dist=None,
        optional=None,
        route_profile=None,
        destinations=None,
    ):
        agent = CustomerFactory.create_agent(
            domain=self.jid.domain,
            name=name,
            password=password,
            class_=class_,
            default_strategy=self.default_strategies["customer"],
            strategy=strategy,
            jid_directory=self.get_directory().jid,
            fleet_type=fleet_type,
            route_host=self.route_host,
            bbox=self.config.coords[1],
            position=position,
            speed=speed,
            target=target,
            max_walking_dist=max_walking_dist,
            optional=optional,
            route_profile = route_profile,
            destinations=destinations,
        )
        agent.xmpp_port = self.config.xmpp_port

        if self.simulation_running:
            agent.run_strategy()

        self.add_customer(agent)

        if not delayed:
            # Non-delayed agents participate immediately in readiness checks.
            agent.is_launched = True

        return agent

    def create_station_agent(
        self, name, password, position, class_, services, strategy=None, registration=None
    ):

        agent = StationFactory.create_agent(
            domain=self.jid.domain,
            name=name,
            password=password,
            default_strategy=self.default_strategies["station"],
            class_=class_,
            simulatorjid=self.simulatorjid,
            strategy=strategy,
            jid_directory=self.get_directory().jid,
            route_host=self.route_host,
            bbox=self.config.coords[1],
            position=position,
            services=services,
            registration=registration,
        )
        agent.xmpp_port = self.config.xmpp_port
        if self.simulation_running:
            agent.run_strategy()

        self.add_station(agent)

        # Stations are launched during bootstrap and participate in readiness checks.
        agent.is_launched = True

        return agent

    def create_vehicle_agent(
        self,
        name,
        password,
        position,
        fleet_type=None,
        strategy=None,
        speed=None,
        delayed=False,
        target=None,
        registration=None,
        route_profile=None,
    ):

        agent = VehicleFactory.create_agent(
            domain=self.jid.domain,
            name=name,
            password=password,
            default_strategy=self.default_strategies["vehicle"],
            strategy=strategy,
            jid_directory=self.get_directory().jid,
            bbox=self.config.coords[1],
            fleet_type=fleet_type,
            route_host=self.route_host,
            position=position,
            speed=speed,
            target=target,
            registration=registration,
            route_profile=route_profile,
        )
        agent.xmpp_port = self.config.xmpp_port

        if self.simulation_running:
            agent.run_strategy()

        self.add_vehicle(agent)

        if not delayed:
            agent.is_launched = True

        return agent

    # bus line
    def create_bus_stop_agent(
        self,
        id,
        name,
        password,
        class_,
        position,
        lines,
        strategy=None,
        services=None,
        optional=None,
        fleet_type=None,
        registration=None,
    ):
        """
        Create a transport stop agent from the configured stop class.

        The legacy method name is retained because current PublicTransport
        stop creation still uses this path.
        """
        name = (id, name)
        agent = TransportStopFactory.create_agent(
            domain=self.jid.domain,
            name=name,
            password=password,
            class_=class_,
            simulatorjid=self.simulatorjid,
            strategy=strategy,
            jid_directory=self.get_directory().jid,
            route_host=self.route_host,
            bbox=self.config.coords[1],
            position=position,
            services=services,
            lines=lines,
            optional=optional,
            fleet_type=fleet_type,
            registration=registration,
        )
        agent.xmpp_port = self.config.xmpp_port

        if self.simulation_running:
            agent.run_strategy()

        self.add_bus_stop(agent)

        agent.is_launched = True

        return agent

    def add_manager(self, agent):
        """
        Adds a new ``FleetManagerAgent`` to the store.

        Args:
            agent (``FleetManagerAgent``): the instance of the FleetManagerAgent to be added
        """
        with self.simulation_mutex:
            self.get("manager_agents")[agent.name] = agent

    def add_transport(self, agent):
        """
        Adds a new ``TransportAgent`` to the store.

        Args:
            agent (``TransportAgent``): the instance of the TransportAgent to be added
        """
        with self.simulation_mutex:
            self.get("transport_agents")[agent.name] = agent

    def add_customer(self, agent):
        """
        Adds a new :class:`CustomerAgent` to the store.

        Args:
            agent (``CustomerAgent``): the instance of the CustomerAgent to be added
        """
        with self.simulation_mutex:
            self.get("customer_agents")[agent.name] = agent

    def add_station(self, agent):
        """
        Adds a new :class:`StationAgent` to the store.

        Args:
            agent (``StationAgent``): the instance of the StationAgent to be added
        """
        with self.simulation_mutex:
            self.get("station_agents")[agent.name] = agent

    def add_vehicle(self, agent):
        """
        Adds a new :class:`VehicleAgent` to the store.

        Args:
            agent (``VehicleAgent``): the instance of the VehicleAgent to be added
        """
        with self.simulation_mutex:
            self.get("vehicle_agents")[agent.name] = agent

    # Bus line
    def add_bus_stop(self, agent):
        """
        Add a transport stop agent to the simulator stop store.

        The legacy method/store name is retained because current
        PublicTransport stop creation still uses it.
        """
        with self.simulation_mutex:
            self.get("bus_stop_agents")[agent.name] = agent


    def get_simulation_time(self):
        """
        Returns the elapsed simulation time to the current time.
        If the simulation is not started it returns 0.

        Returns:
            float: the whole simulation time.
        """
        if not self.simulation_init_time:
            self.simulation_init_time = 0
            return 0
        if self.simulation_running:
            return time.time() - self.simulation_init_time
        return self.simulation_time

    def request_path(self, origin, destination, route_profile="driving",):
        """
        Requests a path to the route server.

        Args:
            origin (list): the origin coordinates (lon, lat)
            destination (list): the target coordinates (lon, lat)

        Returns:
            list, float, float: the path as a list of points, the distance of the path, the estimated duration of the path
        """
        return async_request_path(self, origin, destination, self.route_host, route_profile)


class DelayedLaunchBehaviour(TimeoutBehaviour):
    def __init__(self, agents, *args, **kwargs):
        self.agents = agents
        super().__init__(*args, **kwargs)

    async def run(self):
        for agent in self.agents:
            agent.is_launched = True

        # Launch all agents concurrently
        await asyncio.gather(*(agent.start() for agent in self.agents))
        logger.debug(f"[{datetime.now()}] 🚀 Launched {len(self.agents)} agents concurrently.")


class CoordinationBehaviour(CyclicBehaviour):
    def __init__(self):
        super().__init__()

    async def on_start(self):
        logger.debug("Agent[{}]: Strategy ({}) started in SimulatorAgent".format(self.agent.name, type(self).__name__))

    async def process_requests(self):
        """ Processes queue requests (queue of CyclicBehaviour) in concurrency. """
        while True:
            msg = await self.receive(timeout=math.inf)
            if msg is None:
                return
            await self.handle_request(msg)

    async def handle_request(self, msg):
        """ Processes a single request and sends the response. """

        performative = msg.get_metadata("performative")
        agent_id = msg.sender
        user_agent_id = json.loads(msg.body)["user_agent_id"].split('@')[0]
        host = json.loads(msg.body)["user_agent_id"].split('@')[1]
        object_type = json.loads(msg.body)["object_type"]

        if performative == REQUEST_PERFORMATIVE:

            logger.info(
                "Agent[{}]: The agent received message from agent [{}]".format(
                    self.agent.name, agent_id
                )
            )

            if object_type == "transport":

                for transport in self.agent.transport_agents.values():
                    if transport.get_id() == user_agent_id:
                        agent_position = transport.get_position()
                        send_agent_id = user_agent_id + "@" + host

                        content = {"agent_position": agent_position, "user_agent_id": send_agent_id}
                        await self.inform_agent_position(agent_id, content)

            if object_type == "customer":

                for customer in self.agent.customer_agents.values():

                    if customer.get_id() == user_agent_id:
                        agent_position = customer.get_position()
                        send_agent_id = user_agent_id + "@" + host

                        content = {"agent_position": agent_position, "user_agent_id": send_agent_id}
                        await self.inform_agent_position(agent_id, content)

                        logger.debug(
                            "Agent[{}]: The agent send msg to [{}]".format(
                                self.agent.name, agent_id
                            )
                        )


    async def inform_agent_position(self, agent_id, content):
        reply = Message()
        reply.to = str(agent_id)
        reply.set_metadata("protocol", COORDINATION_PROTOCOL)
        reply.set_metadata("performative", INFORM_PERFORMATIVE)
        reply.body = json.dumps(content)
        await self.send(reply)


    async def run(self):

        logger.warning(
            "Agent[{}]: Directory has a mailbox size of ({})".format(
            self.agent.name, self.mailbox_size()
            )
        )

        await self.process_requests()
