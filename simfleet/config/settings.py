"""
Scenario configuration loading and default class resolution for SimFleet.

SimfleetConfig combines JSON scenario values with simulator defaults and
exposes the resulting configuration through mapping-style and attribute-style
access.

This module also resolves configured default strategy and metrics import paths
into Python classes before agents are created.
"""

import json
from loguru import logger

from simfleet.utils.reflection import load_class
from simfleet.utils.helpers import get_bbox_from_location

# Lists of agents of a scenario
AGENT_LISTS = ("fleets", "transports", "customers", "stations", "vehicles", "stops")
# Centre of the map when the scenario has no "coords", and the default zoom of each case
DEFAULT_LOCATION = "Valencia, ES"
DEFAULT_ZOOM = 11.75
DEFAULT_COORDS_ZOOM = 12


def hide_passwords(item, key=None):
    """
    Recursively mask values whose dictionary key contains ``"password"``.

    Dictionaries and lists are copied recursively. Matching values are
    replaced by a string of asterisks with the length of their text.

    Args:
        item: Configuration value to sanitize.
        key (str | None): Dictionary key associated with the current value.

    Returns:
        Any: Sanitized copy or scalar value.
    """
    if isinstance(item, dict):
        return {newk: hide_passwords(newv, newk) for newk, newv in item.items()}
    if isinstance(item, list):
        return [hide_passwords(i) for i in item]
    if isinstance(key, str) and "password" in key:
        return "*" * len(str(item))
    return item


class SimfleetConfig(object):
    """
    Load and normalize one SimFleet scenario configuration.

    Configuration is initialized with the supported agent collections, then
    optionally updated from a JSON scenario file. The command-line values
    (name, maximum time and verbosity) take precedence over the file.

    The object also establishes defaults for simulation control, geospatial
    bounds, routing, XMPP/HTTP endpoints, strategy class paths (those of the
    taxi example), and the mobility metrics processor.

    Configuration values may be accessed through dictionary syntax or, when
    present in the internal configuration mapping, through attributes.
    """

    def __init__(self, filename=None, name=None, max_time=None, verbose=None):
        """
        Initialize and normalize scenario configuration.

        Args:
            filename (str | None): Optional JSON scenario file.
            name (str | None): Simulation name from the command line.
            max_time: Maximum simulation duration from the command line.
            verbose: Verbosity from the command line.

        Notes:
            ``name``, ``max_time`` and ``verbose`` replace the values of the
            scenario file when they are given (not None).
        """

        self.__config = {key: [] for key in AGENT_LISTS}

        if filename:
            self.load_config(filename)

        for key in AGENT_LISTS:  # a list written as null in the scenario
            if self.__config[key] is None:
                self.__config[key] = []

        for key, value in (("simulation_name", name), ("max_time", max_time), ("verbose", verbose)):
            if value is not None:
                self.__config[key] = value
            else:
                self.__config.setdefault(key, None)
        self.__config["simulation_password"] = self.__config.get("simulation_password", "secret")

        # Map: "coords" (a place or [lat, lon]) and "zoom" stay as the scenario gives them;
        # "center" and "bbox" are computed from them
        if self.__config.get("coords"):
            location = self.__config["coords"]
            self.__config["zoom"] = self.__config.get("zoom", DEFAULT_COORDS_ZOOM)
        else:
            location = DEFAULT_LOCATION
            self.__config["zoom"] = self.__config.get("zoom", DEFAULT_ZOOM)
        self.__config["center"], self.__config["bbox"] = get_bbox_from_location(
            location, self.__config["zoom"]
        )
        logger.debug(
            "Map of {} (zoom {}): centre {}, bounding box {}",
            location, self.__config["zoom"], self.__config["center"], self.__config["bbox"],
        )

        # Default strategies: those of the taxi example
        self.__config["transport_strategy"] = self.__config.get(
            "transport_strategy", "simfleet.common.lib.transports.strategies.taxi.FSMTaxiBehaviour"
        )
        self.__config["customer_strategy"] = self.__config.get(
            "customer_strategy", "simfleet.common.lib.customers.strategies.taxicustomer.AcceptFirstTaxiRequestBehaviour"
        )
        self.__config["fleetmanager_strategy"] = self.__config.get(
            "fleetmanager_strategy", "simfleet.common.lib.fleet.strategies.taxifleetmanager.TaxiFleetManagerStrategy"
        )
        self.__config["directory_strategy"] = self.__config.get(
            "directory_strategy", "simfleet.common.agents.directory.DirectoryStrategyBehaviour"
        )
        self.__config["station_strategy"] = self.__config.get(
            "station_strategy", "simfleet.common.lib.stations.models.chargingstation.ChargingService"
        )
        self.__config["stop_strategy"] = self.__config.get(
            "stop_strategy", "simfleet.common.lib.stations.models.publictransportstop.PublicTransportStopStrategyBehaviour"
        )
        self.__config["vehicle_strategy"] = self.__config.get(
            "vehicle_strategy", "simfleet.common.lib.vehicles.strategies.vehicle.FSMOneShotVehicleBehaviour"
        )
        self.__config["mobility_metrics"] = self.__config.get(
            "mobility_metrics", "simfleet.metrics.lib.mobilitystatistics.MobilityStatisticsClass"
        )

        self.__config["route_host"] = self.__config.get(
            "route_host", "http://router.project-osrm.org/"
        )
        self.__config["directory_name"] = self.__config.get(
            "directory_name", "directory"
        )
        # "directory_password" as documented; "directory_passwd" in older scenarios
        self.__config["directory_password"] = self.__config.get(
            "directory_password", self.__config.get("directory_passwd", "directory_passwd")
        )

        self.__config["host"] = self.__config.get("host", "127.0.0.1")
        self.__config["xmpp_port"] = self.__config.get("xmpp_port", 5222)
        self.__config["http_port"] = self.__config.get("http_port", 9000)
        self.__config["http_ip"] = self.__config.get("http_ip", "127.0.0.1")

        logger.debug("Config loaded: {}", self)

    def load_config(self, filename):
        """
        Merge a JSON scenario file into the current configuration.

        Existing keys are overwritten by values from the file.

        Args:
            filename (str): Path to the scenario JSON file (UTF-8).

        Raises:
            ValueError: If the file is not a JSON object.
        """
        logger.info("Reading config {}".format(filename))
        with open(filename, "r", encoding="utf-8") as f:
            data = json.load(f)
        if not isinstance(data, dict):
            raise ValueError("the scenario must be a JSON object ({{...}}), not {}".format(type(data).__name__))
        self.__config.update(data)

    @property
    def num_managers(self):
        """
        Return the number of configured fleet managers.

        Returns:
            int: Number of entries in ``fleets``.
        """
        return len(self.__config["fleets"])

    @property
    def num_transport(self):
        """
        Return the number of configured transport agents.

        Returns:
            int: Number of entries in ``transports``.
        """
        return len(self.__config["transports"])

    @property
    def num_customers(self):
        """
        Return the number of configured customer agents.

        Returns:
            int: Number of entries in ``customers``.
        """
        return len(self.__config["customers"])

    @property
    def num_stations(self):
        """
        Return the number of configured service stations.

        Returns:
            int: Number of entries in ``stations``.
        """
        return len(self.__config["stations"])

    @property
    def num_vehicles(self):
        """
        Return the number of configured generic vehicles.

        Returns:
            int: Number of entries in ``vehicles``.
        """
        return len(self.__config["vehicles"])

    @property
    def num_stops(self):
        """
        Return the number of configured transport-stop agents.

        Returns:
            int: Number of entries in ``stops``.
        """
        return len(self.__config["stops"])

    def __getitem__(self, item):
        """
        Return one configuration value using mapping syntax.

        Args:
            item (str): Configuration key.

        Returns:
            Any: Stored configuration value.

        Raises:
            KeyError: If the key does not exist.
        """
        return self.__config[item]

    def __getattr__(self, item):
        """
        Resolve unknown attributes from the internal configuration mapping.

        Args:
            item (str): Requested attribute name.

        Returns:
            Any: Configuration value when the key exists.

        Raises:
            AttributeError: If the key does not exist.
        """
        config = self.__dict__.get("_SimfleetConfig__config", {})
        if item in config:
            return config[item]
        raise AttributeError(item)

    def __setattr__(self, key, value):
        """
        Update an existing configuration key through attribute assignment.

        Attributes that do not correspond to an existing configuration key are
        stored normally on the SimfleetConfig instance.

        Args:
            key (str): Attribute or configuration key.
            value: Value to assign.
        """
        if key in self.__dict__.get("_SimfleetConfig__config", {}):
            self.__config[key] = value
        else:
            super().__setattr__(key, value)

    def __str__(self):
        """
        Serialize configuration as indented JSON after password masking.

        Returns:
            str: Human-readable sanitized configuration representation.
        """
        d = hide_passwords(self.__config)
        return json.dumps(d, indent=4)


def set_default_metrics(mobility_metrics):
    """
    Resolve the configured mobility metrics processor class.

    Args:
        mobility_metrics (str): Fully qualified metrics class path.

    Returns:
        dict: Mapping containing the resolved class under
        ``"mobility_metrics"``.
    """
    class_dict = {}

    class_dict['mobility_metrics'] = load_class(mobility_metrics)

    return class_dict


def set_default_strategies(
        directory_strategy,
        fleetmanager_strategy,
        transport_strategy,
        customer_strategy,
        station_strategy,
        vehicle_strategy,
        stop_strategy,
):
    """
    Resolve configured default strategy import paths into Python classes.

    The resulting classes are used by agent factories whenever a concrete
    scenario entry does not provide its own strategy override.

    Args:
        directory_strategy (str): Directory strategy class path.
        fleetmanager_strategy (str): FleetManager strategy class path.
        transport_strategy (str): Transport strategy class path.
        customer_strategy (str): Customer strategy class path.
        station_strategy (str): Station service/strategy class path.
        vehicle_strategy (str): Generic vehicle strategy class path.
        stop_strategy (str): Public transport stop strategy class path.

    Returns:
        dict: Resolved default strategy classes indexed by agent family.
    """

    class_dict = {}

    class_dict['directory'] = load_class(directory_strategy)
    class_dict['fleetmanager'] = load_class(fleetmanager_strategy)
    class_dict['transport'] = load_class(transport_strategy)
    class_dict['customer'] = load_class(customer_strategy)
    class_dict['station'] = load_class(station_strategy)
    class_dict['vehicle'] = load_class(vehicle_strategy)
    class_dict['stop'] = load_class(stop_strategy)

    logger.debug(
        "Loaded default strategy classes: {}, {}, {}, {}, {}, {} and {}".format(
            class_dict['directory'],
            class_dict['fleetmanager'],
            class_dict['transport'],
            class_dict['customer'],
            class_dict['station'],
            class_dict['vehicle'],
            class_dict['stop'],
        )
    )

    return class_dict
