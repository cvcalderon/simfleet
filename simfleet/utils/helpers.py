"""
General geospatial and numeric helpers used across SimFleet.

The module provides scenario geocoding, random routable-position generation,
geographic distance comparisons, speed conversion, movement-related
exceptions, the results folder of a simulation run, and the embedded XMPP server
(SPADE's server in a process of its own).

Coordinates used by SimFleet helpers follow ``[latitude, longitude]`` order
unless an external service explicitly requires another representation.
"""

import asyncio
import json
import multiprocessing
import os
import platform
import random
import re
import signal
import socket
import threading
import time
from datetime import datetime
from importlib.metadata import version, PackageNotFoundError
from multiprocessing.connection import wait
from pathlib import Path

import requests
import spade
from loguru import logger

from geopy.distance import geodesic as vincenty
from geopy.geocoders import Nominatim

def get_bbox_from_location(location, zoom):
    """
    Return the centre of a location and an approximate bounding box around it.

    A location given as ``[lat, lon]`` is used as it is; a textual location is
    resolved with Nominatim (this needs internet). The zoom value is then
    converted into a simple angular bounding box around that point.

    Args:
        location (str | list): Place description (e.g. "Valencia, ES") or ``[lat, lon]``.
        zoom (float): Zoom-like value controlling bounding-box dimensions.

    Returns:
        tuple: ``(central_point, bbox)`` where ``central_point`` is
        ``[lat, lon]`` and ``bbox`` is
        ``(min_lat, min_lon, max_lat, max_lon)``.

    Raises:
        Exception: If Nominatim cannot resolve the requested location.
    """
    if isinstance(location, (list, tuple)) and len(location) == 2:
        lat, lon = float(location[0]), float(location[1])
    else:
        geolocator = Nominatim(user_agent="zoom_bbox_simfleet")
        found = geolocator.geocode(location, addressdetails=True, timeout=10)
        if found is None:
            raise Exception('Could not find coordinates for the location "{}"'.format(location))
        lat, lon = found.latitude, found.longitude

    bbox_width = 360 / (2 ** zoom)
    bbox_height = bbox_width / 2

    min_lon = lon - bbox_width / 2
    max_lon = lon + bbox_width / 2
    min_lat = lat - bbox_height / 2
    max_lat = lat + bbox_height / 2

    bbox = (min_lat, min_lon, max_lat, max_lon)
    central_point = [lat, lon]

    return (central_point, bbox)


def random_position():
    """
    Return a random predefined position from the bundled taxi-stations data.

    One feature is selected from ``templates/data/taxi_stations.json`` and
    its GeoJSON coordinate order is converted to SimFleet ``[lat, lon]``
    order.

    Returns:
        list: Random ``[lat, lon]`` coordinate rounded to six decimal places.
    """
    base_dir_utils = os.path.dirname(__file__)
    base_dir = os.path.dirname(base_dir_utils)

    path = (
        base_dir
        + os.sep
        + "templates"
        + os.sep
        + "data"
        + os.sep
        + "taxi_stations.json"
    )
    with open(path) as f:
        stations = json.load(f)["features"]
        pos = random.choice(stations)
        coords = [pos["geometry"]["coordinates"][1], pos["geometry"]["coordinates"][0]]
        lat = float("{0:.6f}".format(coords[0]))
        lng = float("{0:.6f}".format(coords[1]))
        return [lat, lng]


def new_random_position(
    bbox,
    route_host,
    route_profile="driving",
):
    """
    Generate a random routable position inside a simulation bounding box.

    A random coordinate is sampled from a central subregion of the supplied
    bounding box. The OSRM ``nearest`` endpoint then snaps that coordinate to
    the nearest routable point for the configured route profile.

    Args:
        bbox (tuple): ``(min_lat, min_lon, max_lat, max_lon)``.
        route_host (str): Base URL of an OSRM-compatible routing server.
        route_profile (str): Routing profile used by the nearest lookup.

    Returns:
        list: Snapped route-network coordinate in ``[lat, lon]`` order.

    Raises:
        Exception: If the OSRM nearest request does not return HTTP 200.
    """

    min_lat, min_lon, max_lat, max_lon = bbox

    # Bias random sampling toward the central area of the bounding box.
    zoom = random.uniform(1, 3)     # Rango 1 (Sin zoom) - 5 (Zoom en el centro del bbox)
    zoom_factor = 1 / zoom
    random_lon = random.uniform(min_lon + (max_lon - min_lon) * (1 - zoom_factor) / 2, max_lon - (max_lon - min_lon) * (1 - zoom_factor) / 2)
    random_lat = random.uniform(min_lat + (max_lat - min_lat) * (1 - zoom_factor) / 2, max_lat - (max_lat - min_lat) * (1 - zoom_factor) / 2)

    route_base = route_host.rstrip("/")

    osrm_url = (
        f"{route_base}/nearest/v1/"
        f"{route_profile}/"
        f"{random_lon},{random_lat}"
    )

    # Realizar la solicitud a la API de OSRM
    response = requests.get(osrm_url)

    # Comprobar si la solicitud fue exitosa
    if response.status_code == 200:
        result = response.json()
        nearest_coordinates = result['waypoints'][0]['location']
        return [nearest_coordinates[1], nearest_coordinates[0]]
    else:
        raise Exception("OSRM request error")
        return None


def are_close(coord1, coord2, tolerance=10):
    """
    Return whether two coordinates are closer than a distance tolerance.

    Geographic distance is calculated with geopy's geodesic implementation.

    Args:
        coord1: First coordinate in ``[lat, lon]`` order.
        coord2: Second coordinate in ``[lat, lon]`` order.
        tolerance (float): Maximum exclusive distance in metres.

    Returns:
        bool: True when distance is strictly less than ``tolerance``.
    """
    return vincenty(coord1, coord2).meters < tolerance


def distance_in_meters(coord1, coord2):
    """
    Calculate geodesic distance between two SimFleet coordinates.

    Args:
        coord1: First ``[lat, lon]`` coordinate.
        coord2: Second ``[lat, lon]`` coordinate.

    Returns:
        float: Geodesic distance in metres.
    """
    return vincenty(coord1, coord2).meters


def kmh_to_ms(speed_in_kmh):
    """
    Convert kilometres per hour to metres per second.

    Args:
        speed_in_kmh (float): Speed in kilometres per hour.

    Returns:
        float: Equivalent speed in metres per second.
    """
    meters_per_second = speed_in_kmh * 1000 / 3600
    return meters_per_second


class PathRequestException(Exception):
    """
    This exception is raised when a path could not be computed.
    """

    pass


class AlreadyInDestination(Exception):
    """
    Raised when route-based movement is requested to the current position.
    """

    pass


def safe_name(simulation_name):
    """
    Returns the name of the simulation without spaces or symbols, for its folder and its XMPP account.

    Args:
        simulation_name (str): name of the simulation (may be None).
    """
    return re.sub(r"[^A-Za-z0-9_.-]+", "_", simulation_name or "").strip("_.") or "simulation"


def create_run_dir(results_dir, simulation_name):
    """
    Creates the folder of a new simulation run, ``<results_dir>/<name>_<date>/``.
    If the folder already exists, a suffix (_2, _3, ...) is added.

    Args:
        results_dir (str): base folder of the results.
        simulation_name (str): name of the simulation (may be None).

    Returns:
        Path: the folder created.
    """
    path = Path(results_dir) / "{}_{}".format(safe_name(simulation_name), datetime.now().strftime("%Y%m%d_%H%M%S"))
    path.parent.mkdir(parents=True, exist_ok=True)
    candidate = path
    number = 2
    while True:
        try:
            candidate.mkdir()
            return candidate
        except FileExistsError:
            candidate = Path("{}_{}".format(path, number))
            number += 1


def write_json(path, data):
    """
    Writes data in a JSON file (UTF-8, indented).

    Args:
        path (Path): file to write.
        data: JSON-serializable data. Values that are not serializable are written as text.
    """
    with open(path, "w", encoding="utf-8") as f:
        json.dump(data, f, indent=4, default=str)


def get_versions():
    """
    Returns the versions of SimFleet, SPADE and Python, and the platform.

    Returns:
        dict: the versions (None if a version cannot be read).
    """
    versions = {}
    for package in ("simfleet", "spade"):
        try:
            versions[package] = version(package)
        except PackageNotFoundError:
            versions[package] = None
    if versions["simfleet"] is None:  # not installed (e.g. run from a source folder)
        import simfleet

        versions["simfleet"] = getattr(simfleet, "__version__", None)
    versions["python"] = platform.python_version()
    versions["platform"] = platform.platform()
    return versions


# Seconds the embedded XMPP server has to start (the first time it creates its certificates)
XMPP_START_TIMEOUT = 60
# The server process starts from scratch on every system (Windows and macOS do so anyway)
PROCESSES = multiprocessing.get_context("spawn")


def find_free_port(host):
    """
    Returns a free TCP port of a host. The embedded XMPP server needs a server-to-server
    port that SimFleet does not use; a free one avoids a clash with another server
    (e.g. Prosody listens on 5269).
    """
    with socket.socket(socket.AF_INET6 if ":" in host else socket.AF_INET) as s:
        s.bind((host, 0))
        return s.getsockname()[1]


def run_xmpp_server(options, ready, stop, log_path):
    """
    Process of the embedded XMPP server: SPADE's server, until SimFleet sets ``stop`` or ends.

    Args:
        options (dict): ``xmpp_server_options`` of ``spade.run`` (host, client_port, server_port).
        ready (multiprocessing.Event): set when the server accepts connections.
        stop (multiprocessing.Event): set by SimFleet to stop the server.
        log_path (str): file for the messages of the server.
    """
    signal.signal(signal.SIGINT, signal.SIG_IGN)  # Ctrl+C is for SimFleet, which then sets stop
    # if SimFleet ends without setting stop (killed, terminal closed), the server stops too
    parent = multiprocessing.parent_process()
    threading.Thread(target=lambda: (wait([parent.sentinel]), stop.set()), daemon=True).start()

    async def serve():
        logger.add(log_path, level="INFO", encoding="utf-8")  # SPADE silences its server
        ready.set()
        await asyncio.to_thread(stop.wait)

    spade.run(serve(), embedded_xmpp_server=True, xmpp_server_options=options)


def start_xmpp_server(host, port, log_path):
    """
    Starts SPADE's XMPP server in a process of its own, so that it does not share the
    event loop (and the CPU) with the agents.

    Args:
        host (str): XMPP domain of the scenario (local).
        port (int): XMPP port of the scenario.
        log_path (Path): file for the messages of the server.

    Returns:
        tuple: the process and the event that stops it (for ``stop_xmpp_server``).

    Raises:
        RuntimeError: if the port is in use or the server does not start.
    """
    try:
        socket.create_connection((host, port), timeout=1).close()
    except OSError:
        pass  # nothing listens there: the port is free
    else:
        raise RuntimeError("the port {} is already in use".format(port))
    options = {"host": host, "client_port": port, "server_port": find_free_port(host)}
    ready, stop = PROCESSES.Event(), PROCESSES.Event()
    process = PROCESSES.Process(
        target=run_xmpp_server, args=(options, ready, stop, str(log_path)), name="xmpp-server"
    )
    process.start()
    deadline = time.monotonic() + XMPP_START_TIMEOUT
    while not ready.wait(0.2):
        if not process.is_alive() or time.monotonic() > deadline:
            stop_xmpp_server((process, stop))
            raise RuntimeError("it did not start in {} s".format(XMPP_START_TIMEOUT))
    return process, stop


def stop_xmpp_server(server):
    """Stops the embedded XMPP server started by ``start_xmpp_server``."""
    process, stop = server
    stop.set()
    process.join(10)
    if process.is_alive():
        process.terminate()
        process.join(5)
