import asyncio
import json
import socket
import time
import uuid

import aiohttp
from aiohttp.resolver import ThreadedResolver
from aiohttp import ClientTimeout
from loguru import logger
from spade.behaviour import OneShotBehaviour
from spade.message import Message
from spade.template import Template

from simfleet.utils.helpers import distance_in_meters, kmh_to_ms

def normalize_osrm_profile(profile: str):
    """
    Normaliza nombres de perfil para el proxy OSRM.

    Acepta aliases comunes para no romper compatibilidad:
    - car -> driving
    - bicycle -> bike
    - walk / walking -> foot
    """
    profile = (profile or "driving").strip().lower()

    aliases = {
        "car": "driving",
        "driving": "driving",
        "bike": "bike",
        "bicycle": "bike",
        "foot": "foot",
        "walk": "foot",
        "walking": "foot",
    }

    return aliases.get(profile, "driving")

class RequestRouteBehaviour(OneShotBehaviour):
    """
    A one-shot behaviour that is executed to request for a new route to the route agent.
    """

    def __init__(self, msg: Message, origin: list, destination: list, route_host: str, route_profile: str = "driving"):
        """
        Behaviour to request a route to a route agent
        Args:
            msg (Message): the message to be sent
            origin (list): origin of the route
            destination (list): destination of the route
            route_host (str): name of the route host server
        """
        self.origin = origin
        self.destination = destination
        self._msg = msg
        self.route_host = route_host
        self.route_profile = normalize_osrm_profile(route_profile)
        self.result = {"path": None, "distance": None, "duration": None}
        super().__init__()

    async def run(self):
        try:
            response_time = time.time()
            path, distance, duration = await request_route_to_server(
                self.origin, self.destination, self.route_host, self.route_profile
            )
            response_time = time.time() - response_time
            if path is None:
                logger.error(
                    "There was an unknown error requesting the route. Response time={}".format(
                        response_time
                    )
                )
                self.exit_code = {"type": "error"}
                self.kill()
                return
            logger.debug("Got route in response time={}".format(response_time))
            reply_content = {
                "path": path,
                "distance": distance,
                "duration": duration,
                "type": "success",
            }
            self.kill(json.loads(json.dumps(reply_content)))

        except Exception as e:
            response_time = time.time() - response_time
            logger.error(
                "Exception requesting route, response time={}, error: {} ".format(
                    response_time, e
                )
            )


async def request_path(agent, origin, destination, route_host, route_profile="driving"):
    """
    Sends a message to the RouteAgent to request a path

    Args:
        agent: the agent who is requesting the path
        origin (list): a list with the origin coordinates [longitude, latitude]
        destination (list): a list with the target coordinates [longitude, latitude]
        route_host (str): name of the route host server

    Returns:
        list, float, float: a list of points (longitude and latitude) representing the path,
                            the distance of the path in meters, a estimation of the duration of the path

    Examples:
        >>> path, distance, duration = request_path(agent, origin=[0,0], destination=[1,1])
        >>> print(path)
        [[0,0], [0,1], [1,1]]
        >>> print(distance)
        2.0
        >>> print(duration)
        3.24
    """
    if origin[0] == destination[0] and origin[1] == destination[1]:
        return [[origin[1], origin[0]]], 0, 0

    msg = Message()
    msg.thread = str(uuid.uuid4()).replace("-", "")
    template = Template()
    template.thread = msg.thread
    behav = RequestRouteBehaviour(msg, origin, destination, route_host, route_profile=route_profile)
    agent.add_behaviour(behav, template)

    while not behav.is_killed():
        await asyncio.sleep(0.01)

    if (
        behav.exit_code is {}
        or "type" in behav.exit_code
        and behav.exit_code["type"] == "error"
    ):
        return None, None, None
    else:
        return (
            behav.exit_code["path"],
            behav.exit_code["distance"],
            behav.exit_code["duration"],
        )


def unused_port(hostname):
    """Return a port that is unused on the current host."""
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.bind((hostname, 0))
    port = s.getsockname()[1]
    s.close()
    return port


def chunk_path(path, speed_in_kmh):
    """
    Splits the path into smaller chunks taking into account the speed.

    Args:
        path (list): the original path. A list of points (lon, lat)
        speed_in_kmh (float): the speed in km per hour at which the path is being traveled.

    Returns:
        list: a new path equivalent (to the first one), that has at least the same number of points.
    """
    meters_per_second = kmh_to_ms(speed_in_kmh)
    length = len(path)
    chunked_lat_lngs = []

    for i in range(1, length):
        _cur = path[i - 1]
        _next = path[i]
        if _cur == _next:
            continue
        distance = distance_in_meters(_cur, _next)
        factor = meters_per_second / distance if distance else 0
        diff_lat = factor * (_next[0] - _cur[0])
        diff_lng = factor * (_next[1] - _cur[1])

        if distance > meters_per_second:
            while distance > meters_per_second:
                _cur = [_cur[0] + diff_lat, _cur[1] + diff_lng]
                distance = distance_in_meters(_cur, _next)
                chunked_lat_lngs.append(_cur)
        else:
            chunked_lat_lngs.append(_cur)

    chunked_lat_lngs.append(path[length - 1])

    return chunked_lat_lngs


def avg(array):
    """
    Makes the average of an array without Nones.
    Args:
        array (list): a list of floats and Nones

    Returns:
        float: the average of the list without the Nones.
    """
    array_wo_nones = list(filter(None, array))
    return (
        (sum(array_wo_nones, 0.0) / len(array_wo_nones))
        if len(array_wo_nones) > 0
        else 0.0
    )


async def request_route_to_server(origin, destination, route_host="https://router.project-osrm.org/", route_profile="driving"):
    try:
        route_host = (route_host or "").strip()
        if not route_host.endswith("/"):
            route_host += "/"

        route_profile = normalize_osrm_profile(route_profile)

        url = (
                route_host
                + "route/v1/{profile}/{lon1},{lat1};{lon2},{lat2}?geometries=geojson&overview=full"
        )

        # OJO: en tu URL estás usando lon,lat. En tus logs se ve correcto.
        lon1, lat1 = origin[1], origin[0]
        lon2, lat2 = destination[1], destination[0]
        url = url.format(profile=route_profile, lon1=lon1, lat1=lat1, lon2=lon2, lat2=lat2)

        timeout = ClientTimeout(total=15)
        connector = aiohttp.TCPConnector(resolver=ThreadedResolver())  # <-- FIX DNS en Windows

        async with aiohttp.ClientSession(timeout=timeout, connector=connector) as session:
            async with session.get(url) as response:
                text = await response.text()
                if response.status != 200:
                    logger.error(
                        f"OSRM profile={route_profile} status={response.status} body={text[:300]}"
                    )
                    return None, None, None
                result = json.loads(text)

        path = result["routes"][0]["geometry"]["coordinates"]
        path = [[p[1], p[0]] for p in path]  # [[lat, lon],...]
        duration = result["routes"][0]["duration"]
        distance = result["routes"][0]["distance"]

        if path[-1] != destination:
            path.append(destination)

        return path, distance, duration

    except Exception:
        logger.exception("Exception in request_route_to_server")
        return None, None, None
