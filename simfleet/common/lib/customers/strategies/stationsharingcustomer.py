from simfleet.common.mixins.customer.multimodal import ModalResult
from simfleet.common.lib.customers.strategyprofiles import StrategyProfile
from simfleet.common.lib.customers.models.pedestrian import PedestrianAgent
from simfleet.common.mixins.customer.sharing import SharingMixin
from simfleet.communications.protocol import QUERY_PROTOCOL

import asyncio
import json
from uuid import uuid4

from loguru import logger
from spade.message import Message

from simfleet.common.lib.customers.models.sharingcustomer import SharingCustomerStrategyBehaviour

from simfleet.communications.protocol import (
    ACCEPT_PERFORMATIVE,
    INFORM_PERFORMATIVE,
    PROPOSE_PERFORMATIVE,
    REFUSE_PERFORMATIVE,
    REQUEST_PERFORMATIVE,
    REQUEST_PROTOCOL,
)

from simfleet.utils.abstractstrategies import (
    FSMSimfleetBehaviour
)

from simfleet.utils.helpers import (
    AlreadyInDestination,
    PathRequestException,
    distance_in_meters,
)

from simfleet.utils.status import (
    CUSTOMER_WAITING,
    CUSTOMER_MOVING_TO_TRANSPORT,
    CUSTOMER_IN_STATION,
    CUSTOMER_IN_TRANSPORT,
    CUSTOMER_MOVING_TO_DEST,
    CUSTOMER_IN_DEST,
)


class StationSharingCustomerWaitingState(
    SharingCustomerStrategyBehaviour
):
    """
    Choose an origin and a destination station and walk to the origin station.

    On the first run the customer creates the service in
    ``self.agent.get("service")`` and emits ``service_requested``.

    FleetManagers return the stations within the customer's maximum walking
    distance of its origin and of its destination, with their bikes and docks.
    In this example policy the customer picks the station nearest to its origin
    and the one nearest to its destination, without looking at their bikes or
    docks (``select_station_pair`` can be replaced by another policy).

    Without FleetManagers, or without an answer from them, the customer keeps the
    same service and asks again. An answer without origin or destination
    stations fails the trip (``no_station_available``).

    With a pair of stations, the customer walks to the origin station. If it is
    already there, a zero-distance ``movement_completed`` with
    ``phase="approach"`` is emitted and a vehicle is requested at once.

    If walking fails, the failure is stored and the customer goes to
    ``CUSTOMER_IN_DEST``.
    """

    METRICS_MODALITY = "station_sharing"
    # Seconds to wait for the answers of the FleetManagers before asking again
    CANDIDATES_TIMEOUT = 60

    async def on_start(self):
        """Set the waiting status before discovering feasible stations."""
        await super().on_start()
        self.agent.status = CUSTOMER_WAITING
        logger.debug(
            "{} in Station Sharing Customer Waiting State".format(self.agent.jid)
        )

    async def run(self):
        """
        Create the service if needed and choose a pair of stations.

        The first run emits ``service_requested`` before asking the FleetManagers.

        Without FleetManagers, the customer waits and tries again with the same
        service.

        The customer waits up to ``CANDIDATES_TIMEOUT`` seconds for the answers of
        the FleetManagers, as with the Directory: if none answers, it waits 5 seconds
        and asks again (it is not a failure). Station candidates from all answers are
        merged by station JID. If there is no origin or no destination station, the
        trip fails (``no_station_available``) and is handled in ``CUSTOMER_IN_DEST``.

        With a valid pair, the customer starts walking to the origin station.
        AlreadyInDestination emits ``movement_completed`` with ``phase="approach"``,
        ``movement_mode="walking"`` and distance 0.0, and requests a vehicle.

        Route errors are stored as trip failures and handled in
        ``CUSTOMER_IN_DEST``.
        """
        if self.agent.get("service") is None:
            service = {
                "service_id": str(uuid4()),
                "modality": self.METRICS_MODALITY,
                "user_id": self.agent.bare_jid(self.agent.jid),
                "transport_id": None,
            }
            self.agent.set("service", service)
            # Event: service_requested
            self.agent.events_store.emit(
                event_type="service_requested",
                details=dict(service, origin=self.agent.get_position(), destination=self.agent.customer_dest),
            )
            self.agent.clear_sharing_failure()

        if not self.agent.get_fleetmanagers():
            fleetmanager_list = await self.agent.get_list_agent_position(
                self.agent.fleet_type,
                self.agent.get_fleetmanagers(),
            )
            self.agent.set_fleetmanagers(fleetmanager_list)
            if not fleetmanager_list:
                await self.agent.sleep(5)
            self.set_next_state(CUSTOMER_WAITING)
            return

        await self.request_station_candidates()
        origin_stations = {}
        destination_stations = {}
        fleetmanagers = self.agent.get_fleetmanagers()
        responses = 0
        deadline = asyncio.get_running_loop().time() + self.CANDIDATES_TIMEOUT

        while responses < len(fleetmanagers):
            remaining = deadline - asyncio.get_running_loop().time()
            if remaining <= 0:
                break
            msg = await self.receive(timeout=remaining)
            if not msg:
                break
            if msg.get_metadata("protocol") != REQUEST_PROTOCOL:
                continue
            if msg.get_metadata("performative") != INFORM_PERFORMATIVE:
                continue
            try:
                content = json.loads(msg.body)
            except (json.JSONDecodeError, TypeError):
                continue
            if content.get("request_type") != "station_sharing_candidates":
                continue
            if content.get("service_id") != self.agent.get("service")["service_id"]:
                logger.warning(
                    "Agent[{}]: Ignoring stale station-sharing candidate response from [{}].".format(
                        self.agent.name,
                        msg.sender,
                    )
                )
                continue

            responses += 1
            for station in content.get("origin_stations", []):
                station_jid = station.get("jid")
                if station_jid is not None:
                    origin_stations[str(station_jid)] = station
            for station in content.get("destination_stations", []):
                station_jid = station.get("jid")
                if station_jid is not None:
                    destination_stations[str(station_jid)] = station

        if responses == 0:
            logger.warning(
                "Agent[{}]: No answer from the FleetManagers in {} s; asking again.".format(
                    self.agent.name,
                    self.CANDIDATES_TIMEOUT,
                )
            )
            await self.agent.sleep(5)
            self.set_next_state(CUSTOMER_WAITING)
            return

        self.agent.set_sharing_origin_station_candidates(list(origin_stations.values()))
        self.agent.set_sharing_destination_station_candidates(list(destination_stations.values()))

        origin_station, destination_station = self.select_station_pair()
        if origin_station is None or destination_station is None:
            logger.warning(
                "Agent[{}]: No origin or destination station within the walking distance.".format(
                    self.agent.name
                )
            )
            self.set_generic_trip_failure("no_station_available")
            self.set_next_state(CUSTOMER_IN_DEST)
            return

        self.agent.set_sharing_origin_station(origin_station)
        self.agent.set_sharing_destination_station(destination_station)
        station_position = origin_station.get("position")
        logger.info(
            "Agent[{}]: Selected origin station [{}] and destination station [{}].".format(
                self.agent.name,
                origin_station.get("jid"),
                destination_station.get("jid"),
            )
        )

        try:
            await self.agent.move_to(station_position)

        except AlreadyInDestination:
            # Event: movement_completed
            self.agent.events_store.emit(
                event_type="movement_completed",
                details=dict(self.agent.get("service"), phase="approach", distance_m=0.0, movement_mode="walking"),
            )
            await self.request_bike()
            self.agent.status = CUSTOMER_IN_STATION
            self.set_next_state(CUSTOMER_IN_STATION)
            return

        except PathRequestException:
            logger.error(
                "Agent[{}]: Could not calculate walking path to origin station [{}].".format(
                    self.agent.name,
                    origin_station.get("jid"),
                )
            )
            self.set_generic_trip_failure("approach_route_failed")
            self.set_next_state(CUSTOMER_IN_DEST)
            return

        except Exception as exc:
            logger.error(
                "Agent[{}]: Unexpected station-sharing approach error: {}".format(
                    self.agent.name,
                    exc,
                )
            )
            self.set_generic_trip_failure("approach_unexpected_error")
            self.set_next_state(CUSTOMER_IN_DEST)
            return

        self.agent.status = CUSTOMER_MOVING_TO_TRANSPORT
        self.set_next_state(CUSTOMER_MOVING_TO_TRANSPORT)

    async def request_station_candidates(self):
        """
        Ask all StationSharing FleetManagers for origin and destination stations.

        The query carries the service identifiers, the customer position, the final
        destination and the optional maximum walking distance.

        FleetManagers return origin and destination candidates separately.

        Raises:
            ValueError: If no StationSharing service is open.
        """
        fleetmanagers = (
            self.agent.get_fleetmanagers()
        )

        if not fleetmanagers:
            return

        content = {
            "request_type": "station_sharing_candidates",
            "origin": self.agent.get_position(),
            "dest": self.agent.customer_dest,
        }
        content.update(self.agent.get("service"))

        if self.agent.max_walking_dist is not None:
            content["max_walking_distance"] = (
                self.agent.max_walking_dist
            )

        for fleetmanager_id in fleetmanagers.keys():

            msg = Message()

            msg.to = str(
                fleetmanager_id
            )

            msg.set_metadata(
                "protocol",
                REQUEST_PROTOCOL
            )

            msg.set_metadata(
                "performative",
                REQUEST_PERFORMATIVE
            )

            msg.body = json.dumps(
                content
            )

            await self.send(
                msg
            )

        logger.debug(
            "Agent[{}]: Requested station-sharing "
            "candidates.".format(
                self.agent.name
            )
        )

    def select_station_pair(self):
        """
        Select the origin and destination stations: the nearest ones.

        The origin station is the one nearest to the customer's current position
        and the destination station the one nearest to the customer's final
        destination. Their bikes and docks are not considered: if the origin
        station has no bike or the destination station no dock when the customer
        gets there, the trip fails. This is a simple example policy; another one
        (a heuristic, an LLM...) may replace this method without changing the FSM.

        Returns:
            tuple: ``(origin_station, destination_station)`` or ``(None, None)``
            when there is no origin or no destination station with a position.
        """
        origin_candidates = [
            station
            for station in self.agent.get_sharing_origin_station_candidates() or []
            if station.get("position") is not None
        ]
        destination_candidates = [
            station
            for station in self.agent.get_sharing_destination_station_candidates() or []
            if station.get("position") is not None
        ]
        if not origin_candidates or not destination_candidates:
            return None, None

        origin_position = self.agent.get_position()
        destination_position = self.agent.customer_dest
        origin_station = min(
            origin_candidates,
            key=lambda station: distance_in_meters(origin_position, station["position"]),
        )
        destination_station = min(
            destination_candidates,
            key=lambda station: distance_in_meters(destination_position, station["position"]),
        )
        return origin_station, destination_station


class StationSharingCustomerMovingToStationState(
    SharingCustomerStrategyBehaviour
):
    """
    Walk from the customer's origin to the chosen origin station.

    The customer movement infrastructure moves the customer. While walking, the
    FSM stays in ``CUSTOMER_MOVING_TO_TRANSPORT``.

    On arrival, ``movement_completed`` with ``phase="approach"`` and
    ``movement_mode="walking"`` is emitted, a vehicle is requested from the origin
    station and the customer enters ``CUSTOMER_IN_STATION``.
    """

    METRICS_MODALITY = "station_sharing"

    async def on_start(self):
        """Set the status for walking to the origin station."""
        await super().on_start()
        self.agent.status = CUSTOMER_MOVING_TO_TRANSPORT
        logger.debug("{} moving to sharing station".format(self.agent.jid))

    async def run(self):
        """
        Check arrival at the origin station.

        While walking, the FSM stays in ``CUSTOMER_MOVING_TO_TRANSPORT`` after a
        one-second wait.

        On arrival, ``movement_completed`` is emitted with the route distance, a
        vehicle is requested and the customer enters ``CUSTOMER_IN_STATION``.
        """
        if not self.agent.is_in_destination():
            self.set_next_state(CUSTOMER_MOVING_TO_TRANSPORT)
            await self.agent.sleep(1)
            return

        # Event: movement_completed
        self.agent.events_store.emit(
            event_type="movement_completed",
            details=dict(
                self.agent.get("service"),
                phase="approach",
                distance_m=float(self.agent.last_route_distance),
                movement_mode="walking",
            ),
        )

        await self.request_bike()
        self.agent.status = CUSTOMER_IN_STATION
        self.set_next_state(CUSTOMER_IN_STATION)


class StationSharingCustomerInStationState(
    SharingCustomerStrategyBehaviour
):
    """
    Wait at the origin station until the station supplies a vehicle.

    ACCEPT_PERFORMATIVE only means that the request was accepted or queued. It
    emits no event.

    REFUSE_PERFORMATIVE is a ``pick`` failure: the station has no vehicle.

    INFORM_PERFORMATIVE carries the ``transport_id``. The customer then stores
    the vehicle, emits ``service_assigned`` and sends the vehicle the trip
    request.

    A sent request goes to ``CUSTOMER_IN_TRANSPORT``. Other answers are stored as
    ``pick`` failures and handled in ``CUSTOMER_IN_DEST``.
    """

    METRICS_MODALITY = "station_sharing"

    async def on_start(self):
        """Set the status while waiting for vehicle supply at the origin station."""
        await super().on_start()
        self.agent.status = CUSTOMER_IN_STATION
        logger.debug("{} waiting for a bike in sharing station".format(self.agent.jid))

    async def run(self):
        """
        Handle the origin station's answers.

        Without an origin station the trip fails.

        Timeouts, other protocols and other senders keep the customer in
        ``CUSTOMER_IN_STATION``.

        Station ACCEPT only confirms that the request was accepted or queued.

        Station REFUSE stores a ``pick`` failure with ``no_bikes_available``.

        A valid INFORM must carry ``transport_id``. The vehicle is stored, its id is
        added to the service, ``service_assigned`` is emitted and the vehicle is asked
        to start the trip.

        A sent trip request clears the station candidates and enters
        ``CUSTOMER_IN_TRANSPORT``. If it cannot be sent, the failure is handled in
        ``CUSTOMER_IN_DEST``.
        """
        station_id = self.agent.get_sharing_origin_station_id()
        if station_id is None:
            self.set_generic_trip_failure("origin_station_missing")
            self.set_next_state(CUSTOMER_IN_DEST)
            return

        msg = await self.receive(timeout=60)
        if not msg:
            self.set_next_state(CUSTOMER_IN_STATION)
            return
        if msg.get_metadata("protocol") != REQUEST_PROTOCOL:
            self.set_next_state(CUSTOMER_IN_STATION)
            return
        if not self.agent.is_same_jid(msg.sender, station_id):
            self.set_next_state(CUSTOMER_IN_STATION)
            return

        performative = msg.get_metadata("performative")
        if performative == ACCEPT_PERFORMATIVE:
            # Queue admission is not the assignment.  The actual
            # vehicle identifier arrives in the following INFORM.
            self.set_next_state(CUSTOMER_IN_STATION)
            return

        if performative == REFUSE_PERFORMATIVE:
            logger.warning(
                "Agent[{}]: Origin station [{}] could not supply a vehicle.".format(
                    self.agent.name,
                    station_id,
                )
            )
            self.set_station_trip_failure(
                "pick",
                self.agent.get_sharing_origin_station(),
                "no_bikes_available",
            )
            self.set_next_state(CUSTOMER_IN_DEST)
            return

        if performative != INFORM_PERFORMATIVE:
            self.set_next_state(CUSTOMER_IN_STATION)
            return

        try:
            content = json.loads(msg.body)
        except (json.JSONDecodeError, TypeError):
            self.set_station_trip_failure(
                "pick",
                self.agent.get_sharing_origin_station(),
                "invalid_pick_response",
            )
            self.set_next_state(CUSTOMER_IN_DEST)
            return

        transport_id = content.get("transport_id")
        if transport_id is None:
            self.set_station_trip_failure(
                "pick",
                self.agent.get_sharing_origin_station(),
                "missing_transport_id",
            )
            self.set_next_state(CUSTOMER_IN_DEST)
            return

        service = self.agent.get("service")
        service["transport_id"] = self.agent.bare_jid(transport_id)
        # Event: service_assigned
        self.agent.events_store.emit(
            event_type="service_assigned",
            details=dict(service),
        )

        self.agent.set_sharing_transport({"jid": transport_id})
        started = await self.start_transport_trip(transport_id)
        if not started:
            self.set_generic_trip_failure("transport_trip_not_started")
            self.set_next_state(CUSTOMER_IN_DEST)
            return

        self.agent.clear_sharing_station_candidates()
        self.agent.status = CUSTOMER_IN_TRANSPORT
        self.set_next_state(CUSTOMER_IN_TRANSPORT)

    async def start_transport_trip(
        self,
        transport_id
    ):
        """
        Ask the assigned StationSharing vehicle to start the trip.

        The message carries the customer id, the origin and destination station
        positions, the destination station JID and the service identifiers.

        It uses REQUEST_PROTOCOL / PROPOSE_PERFORMATIVE.

        Args:
            transport_id: Vehicle JID supplied by the origin station.

        Returns:
            bool: True when the request was sent, or False when a chosen station is
            missing.
        """
        destination_station = (
            self.agent.get_sharing_destination_station()
        )

        origin_station = (
            self.agent.get_sharing_origin_station()
        )

        if (
            origin_station is None
            or destination_station is None
        ):
            return False

        content = {
            "customer_id": str(self.agent.jid),
            "origin": origin_station.get(
                "position"
            ),
            "dest": destination_station.get(
                "position"
            ),
            "destination_station": (
                destination_station.get("jid")
            ),
        }
        content.update(self.agent.get("service"), transport_id=self.agent.bare_jid(transport_id))

        msg = Message()

        msg.to = str(
            transport_id
        )

        msg.set_metadata(
            "protocol",
            REQUEST_PROTOCOL
        )

        msg.set_metadata(
            "performative",
            PROPOSE_PERFORMATIVE
        )

        msg.body = json.dumps(
            content
        )

        self.agent.begin_travel(transport_id, content["service_id"])
        await self.send(
            msg
        )

        logger.info(
            "Agent[{}]: Started trip with transport [{}] "
            "to station [{}].".format(
                self.agent.name,
                transport_id,
                destination_station.get("jid")
            )
        )

        return True


class StationSharingCustomerInTransportState(
    SharingCustomerStrategyBehaviour
):
    """
    Follow the assigned vehicle until it registers at the destination station.

    Only messages from the assigned vehicle with the current ``service_id`` are
    handled.

    ``CUSTOMER_IN_TRANSPORT`` only confirms the trip: the vehicle emits
    ``service_started``.

    REFUSE_PERFORMATIVE stores a ``drop`` failure at the destination station or
    another trip failure.

    ``CUSTOMER_IN_DEST`` means that the vehicle is registered at the destination
    station. The customer's trip is not over yet: it walks from the destination
    station to its final destination.
    """

    METRICS_MODALITY = "station_sharing"

    async def on_start(self):
        """Set the status for the active station-to-station vehicle trip."""
        await super().on_start()
        self.agent.status = CUSTOMER_IN_TRANSPORT
        logger.debug("{} in station-sharing transport".format(self.agent.jid))

    async def run(self):
        """
        Handle the assigned vehicle's messages.

        Without an assigned vehicle the trip fails.

        Timeouts, other protocols, other senders and messages with another
        ``service_id`` keep the customer in ``CUSTOMER_IN_TRANSPORT``.

        A REFUSE stores a ``drop`` failure or another trip failure and goes to
        ``CUSTOMER_IN_DEST``.

        INFORM with ``CUSTOMER_IN_TRANSPORT`` keeps the customer waiting.

        INFORM with ``CUSTOMER_IN_DEST`` moves the customer to the vehicle's
        position, clears the vehicle and starts the final walk. If the customer is
        already at its destination, ``movement_completed`` with ``phase="service"``,
        ``movement_mode="walking"`` and distance 0.0 is emitted.
        """
        transport_id = self.agent.get_sharing_transport_id()
        if transport_id is None:
            self.set_generic_trip_failure("transport_missing")
            self.set_next_state(CUSTOMER_IN_DEST)
            return

        msg = await self.receive(timeout=60)
        if not msg:
            self.set_next_state(CUSTOMER_IN_TRANSPORT)
            return
        if msg.get_metadata("protocol") != REQUEST_PROTOCOL:
            self.set_next_state(CUSTOMER_IN_TRANSPORT)
            return
        if not self.agent.is_same_jid(msg.sender, transport_id):
            self.set_next_state(CUSTOMER_IN_TRANSPORT)
            return

        try:
            content = json.loads(msg.body)
        except (json.JSONDecodeError, TypeError):
            content = {}

        if content.get("service_id") != self.agent.get("service")["service_id"]:
            logger.warning(
                "Agent[{}]: Ignoring stale station-sharing transport message from [{}].".format(
                    self.agent.name,
                    msg.sender,
                )
            )
            self.set_next_state(CUSTOMER_IN_TRANSPORT)
            return

        performative = msg.get_metadata("performative")
        if performative == REFUSE_PERFORMATIVE:
            self.agent.end_travel()
            reason = content.get("failure_reason") or content.get("reason")
            operation = content.get("failure_operation")
            if reason == "no_slots_available" or operation == "drop":
                station_id = (
                    content.get("station_id")
                    or content.get("station")
                    or self.agent.get_sharing_destination_station_id()
                )
                station = self.agent.get_sharing_destination_station() or {"jid": station_id}
                self.set_station_trip_failure(
                    "drop",
                    station,
                    "no_slots_available",
                )
            else:
                self.set_generic_trip_failure(reason or "transport_failure")

            self.agent.clear_sharing_transport()
            self.set_next_state(CUSTOMER_IN_DEST)
            return

        if performative != INFORM_PERFORMATIVE:
            self.set_next_state(CUSTOMER_IN_TRANSPORT)
            return

        status = content.get("status")
        if status == CUSTOMER_IN_TRANSPORT:
            # The transport emits service_started.
            self.set_next_state(CUSTOMER_IN_TRANSPORT)
            return

        if status != CUSTOMER_IN_DEST:
            self.set_next_state(CUSTOMER_IN_TRANSPORT)
            return

        await self.agent.finish_travel(content["location"])

        self.agent.clear_sharing_transport()
        logger.info(
            "Agent[{}]: Vehicle successfully registered in destination station [{}].".format(
                self.agent.name,
                self.agent.get_sharing_destination_station_id(),
            )
        )

        try:
            await self.agent.move_to(self.agent.customer_dest)

        except AlreadyInDestination:
            # Event: movement_completed
            self.agent.events_store.emit(
                event_type="movement_completed",
                details=dict(self.agent.get("service"), phase="service", distance_m=0.0, movement_mode="walking"),
            )
            self.set_next_state(CUSTOMER_IN_DEST)
            return

        except PathRequestException:
            self.set_generic_trip_failure("final_walk_route_failed")
            self.set_next_state(CUSTOMER_IN_DEST)
            return

        except Exception as exc:
            logger.error(
                "Agent[{}]: Unexpected final station-sharing walk error: {}".format(
                    self.agent.name,
                    exc,
                )
            )
            self.set_generic_trip_failure("final_walk_unexpected_error")
            self.set_next_state(CUSTOMER_IN_DEST)
            return

        self.agent.status = CUSTOMER_MOVING_TO_DEST
        self.set_next_state(CUSTOMER_MOVING_TO_DEST)


class StationSharingCustomerMovingToDestinationState(
    SharingCustomerStrategyBehaviour
):
    """
    Walk from the destination station to the customer's final destination.

    While walking, the FSM stays in ``CUSTOMER_MOVING_TO_DEST``.

    On arrival, ``movement_completed`` with ``phase="service"`` and
    ``movement_mode="walking"`` is emitted and the customer enters
    ``CUSTOMER_IN_DEST``.
    """

    METRICS_MODALITY = "station_sharing"

    async def on_start(self):
        """Set the status for walking from the destination station to the final destination."""
        await super().on_start()
        self.agent.status = CUSTOMER_MOVING_TO_DEST
        logger.debug("{} walking to final destination".format(self.agent.jid))

    async def run(self):
        """
        Check arrival at the final destination.

        While walking, the FSM stays in ``CUSTOMER_MOVING_TO_DEST`` after a
        one-second wait.

        On arrival, ``movement_completed`` is emitted with the route distance and the
        customer enters ``CUSTOMER_IN_DEST``.
        """
        if not self.agent.is_in_destination():
            self.set_next_state(CUSTOMER_MOVING_TO_DEST)
            await self.agent.sleep(1)
            return

        # Event: movement_completed
        self.agent.events_store.emit(
            event_type="movement_completed",
            details=dict(
                self.agent.get("service"),
                phase="service",
                distance_m=float(self.agent.last_route_distance),
                movement_mode="walking",
            ),
        )
        self.set_next_state(CUSTOMER_IN_DEST)


class StationSharingCustomerInDestState(
    SharingCustomerStrategyBehaviour
):
    """
    Terminal state of the StationSharing customer FSM.

    The vehicle and the station candidates are cleared on entry.

    If a failure was stored:

    - a ``pick`` or ``drop`` failure emits ``service_failed`` with
      ``failure_reason="station_operation_failed"``, ``failure_operation`` and
      ``station_id``;
    - any other failure emits ``service_failed`` with its reason.

    Otherwise ``service_completed`` is emitted: the customer walked to the origin
    station, rode the vehicle and walked to its final destination.

    The service is then cleared.

    Failed monomodal customers stop their agent in ``run()``. Successful trips
    return normally so the FSM can finish and notify multimodal orchestration.
    """

    METRICS_MODALITY = "station_sharing"

    async def on_start(self):
        """
        Clear the trip state and emit the final service event.
        """
        await super().on_start()
        self.agent.end_travel()
        self.agent.status = CUSTOMER_IN_DEST
        self.agent.clear_sharing_transport()
        self.agent.clear_sharing_station_candidates()

        result = ModalResult.FAILED
        service = self.agent.get("service")
        if service is not None:
            failure = self.agent.get_sharing_failure()
            if failure is not None:
                operation = failure["operation"]
                if operation in ("pick", "drop"):
                    station_id = failure["station_id"]
                    if station_id is None:
                        station_id = (
                            self.agent.get_sharing_origin_station_id()
                            if operation == "pick"
                            else self.agent.get_sharing_destination_station_id()
                        )
                    extra = {
                        "failure_operation": operation,
                        "station_id": self.agent.bare_jid(station_id),
                    }
                    # Event: service_failed
                    self.agent.events_store.emit(
                        event_type="service_failed",
                        details=dict(service, failure_reason="station_operation_failed", **extra),
                    )
                else:
                    # Event: service_failed
                    self.agent.events_store.emit(
                        event_type="service_failed",
                        details=dict(service, failure_reason=failure["reason"] or "station_sharing_failed"),
                    )

                logger.warning(
                    "Agent[{}]: Station-sharing trip failed. Operation: {}. Reason: {}.".format(
                        self.agent.name,
                        operation,
                        failure["reason"],
                    )
                )
            else:
                # Event: service_completed
                self.agent.events_store.emit(
                    event_type="service_completed",
                    details=dict(service),
                )
                result = ModalResult.SUCCESS
                logger.info(
                    "Agent[{}]: Station-sharing trip completed successfully.".format(
                        self.agent.name
                    )
                )

            self.agent.set("service", None)

        self.agent.report_modal_result(result)

    async def run(self):
        """
        Finish the terminal StationSharing state.

        Failed monomodal trips stop the customer agent; multimodal failures
        terminate only the active strategy. Successful trips return normally.
        """
        if self.agent.get_sharing_failure() is not None:
            await self.agent.fail_modal_strategy()
        return


class FSMStationSharingCustomerStrategyBehaviour(
    FSMSimfleetBehaviour
):
    """
    Finite-state customer strategy for station-based shared mobility.

    The FSM contains six states:

    ``CUSTOMER_WAITING``
        Create the service, choose an origin and a destination station and walk
        to the origin station.

    ``CUSTOMER_MOVING_TO_TRANSPORT``
        Walk to the origin station.

    ``CUSTOMER_IN_STATION``
        Obtain a vehicle from the origin station.

    ``CUSTOMER_IN_TRANSPORT``
        Follow the vehicle until it registers at the destination station.

    ``CUSTOMER_MOVING_TO_DEST``
        Walk from the destination station to the final destination.

    ``CUSTOMER_IN_DEST``
        Emit ``service_completed`` or ``service_failed``.

    The customer emits ``service_requested``, ``service_assigned``,
    ``service_completed``, ``service_failed`` and both walks. The vehicle emits
    ``service_started`` and the station-to-station ``movement_completed``.
    """

    strategy_profile = StrategyProfile(
        family="station_sharing",
        capabilities=(SharingMixin, PedestrianAgent),
        protocols=(REQUEST_PROTOCOL, QUERY_PROTOCOL),
        reset_method="reset_sharing_context",
    )

    def setup(self):
        """
        Register StationSharing customer states and permitted transitions.
        """
        self.add_state(
            CUSTOMER_WAITING,
            StationSharingCustomerWaitingState(),
            initial=True
        )

        self.add_state(
            CUSTOMER_MOVING_TO_TRANSPORT,
            StationSharingCustomerMovingToStationState()
        )

        self.add_state(
            CUSTOMER_IN_STATION,
            StationSharingCustomerInStationState()
        )

        self.add_state(
            CUSTOMER_IN_TRANSPORT,
            StationSharingCustomerInTransportState()
        )

        self.add_state(
            CUSTOMER_MOVING_TO_DEST,
            StationSharingCustomerMovingToDestinationState()
        )

        self.add_state(
            CUSTOMER_IN_DEST,
            StationSharingCustomerInDestState()
        )

        self.add_transition(
            CUSTOMER_WAITING,
            CUSTOMER_WAITING
        )

        self.add_transition(
            CUSTOMER_WAITING,
            CUSTOMER_MOVING_TO_TRANSPORT
        )

        self.add_transition(
            CUSTOMER_WAITING,
            CUSTOMER_IN_STATION
        )

        self.add_transition(
            CUSTOMER_WAITING,
            CUSTOMER_IN_DEST
        )

        self.add_transition(
            CUSTOMER_MOVING_TO_TRANSPORT,
            CUSTOMER_MOVING_TO_TRANSPORT
        )

        self.add_transition(
            CUSTOMER_MOVING_TO_TRANSPORT,
            CUSTOMER_IN_STATION
        )

        self.add_transition(
            CUSTOMER_IN_STATION,
            CUSTOMER_IN_STATION
        )

        self.add_transition(
            CUSTOMER_IN_STATION,
            CUSTOMER_WAITING
        )

        self.add_transition(
            CUSTOMER_IN_STATION,
            CUSTOMER_IN_TRANSPORT
        )

        self.add_transition(
            CUSTOMER_IN_STATION,
            CUSTOMER_IN_DEST
        )

        self.add_transition(
            CUSTOMER_IN_TRANSPORT,
            CUSTOMER_IN_TRANSPORT
        )

        self.add_transition(
            CUSTOMER_IN_TRANSPORT,
            CUSTOMER_MOVING_TO_DEST
        )

        self.add_transition(
            CUSTOMER_IN_TRANSPORT,
            CUSTOMER_IN_DEST
        )

        self.add_transition(
            CUSTOMER_MOVING_TO_DEST,
            CUSTOMER_MOVING_TO_DEST
        )

        self.add_transition(
            CUSTOMER_MOVING_TO_DEST,
            CUSTOMER_IN_DEST
        )
