from simfleet.common.lib.customers.strategyprofiles import StrategyProfile
from simfleet.common.lib.customers.models.pedestrian import PedestrianAgent
from simfleet.common.mixins.customer.sharing import SharingMixin
from simfleet.communications.protocol import QUERY_PROTOCOL

import json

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


# ==================================================================
# -------------------- Operational helpers -------------------------
# ==================================================================

async def _request_bike(behaviour):
    """
    Request one shared vehicle from the selected origin station.

    The request is sent directly to the origin station through
    REQUEST_PROTOCOL / REQUEST_PERFORMATIVE and carries the open canonical
    service identifiers.

    Station admission or queue acceptance does not itself establish
    ``service_assigned``. Assignment occurs only when the station later reports
    the concrete transport identifier.

    Args:
        behaviour: Concrete sharing state performing this operation.
    """
    station_id = (
        behaviour.agent.get_sharing_origin_station_id()
    )

    if station_id is None:
        return

    content = behaviour._service_message_content(
        {
            "service_name": behaviour.agent.fleet_type,
            "object_type": "customer",
        }
    )

    msg = Message()

    msg.to = str(
        station_id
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

    await behaviour.send(
        msg
    )

    logger.debug(
        "Agent[{}]: Requested a bike from "
        "station [{}].".format(
            behaviour.agent.name,
            station_id
        )
    )


def _set_generic_trip_failure(behaviour, reason):
    """
    Record a non-station-specific failure for terminal StationSharing handling.

    The failure is stored on the customer agent and converted into the
    canonical ``service_failed`` event when CUSTOMER_IN_DEST performs terminal
    processing.

    Args:
        behaviour: Concrete sharing state performing this operation.
        reason (str): Failure reason.

    """
    behaviour.agent.set_sharing_failure(operation=None, reason=reason)


def _set_station_trip_failure(behaviour, operation, station, reason):
    """
    Record a StationSharing pick or drop failure for terminal processing.

    Supported operations are:

    ``pick``
        Failure while obtaining a vehicle from the origin station.

    ``drop``
        Failure while registering the vehicle at the destination station.

    The selected station is retained so the terminal ``service_failed`` event
    can include ``failure_operation`` and ``station_id``.

    Args:
        behaviour: Concrete sharing state performing this operation.
        operation (str): ``"pick"`` or ``"drop"``.
        station: Station descriptor or station JID.
        reason (str): Operational failure reason.

    Returns:
        bool: True when station-specific failure information was stored.

    Raises:
        ValueError: If operation is neither ``pick`` nor ``drop``.

    """
    if operation not in ("pick", "drop"):
        raise ValueError("Station-sharing failure operation must be pick or drop.")
    station_id = station.get("jid") if isinstance(station, dict) else station
    if station_id is None:
        _set_generic_trip_failure(behaviour,
            "{}_station_missing".format(operation)
        )
        return False
    if not isinstance(station, dict):
        station = {"jid": station_id}
    behaviour.agent.set_sharing_failure(
        operation=operation,
        reason=reason,
        station=station,
    )
    return True


class StationSharingCustomerWaitingState(
    SharingCustomerStrategyBehaviour
):
    """
    Discover a feasible StationSharing station pair and start pedestrian
    approach to the origin station.

    Entering this state creates the canonical StationSharing service context
    and emits ``service_requested`` before FleetManager discovery begins.

    FleetManagers provide origin-station and destination-station candidates.
    The customer selects an origin station with vehicle availability near its
    current position and a destination station with dock availability near its
    final destination.

    Temporary absence of FleetManagers or a feasible station pair is not
    terminal. The same ``service_id`` remains open while discovery is retried.

    Once a pair is selected, pedestrian travel to the origin station is
    registered as ``phase="approach"`` with
    ``movement_mode="walking"``.

    If the customer is already at the origin station, a zero-distance approach
    movement is emitted immediately and vehicle acquisition begins.

    Walking-route failures are stored as terminal trip failure and execution
    advances to ``CUSTOMER_IN_DEST`` for canonical failure processing.
    """

    METRICS_MODALITY = "station_sharing"

    async def on_start(self):
        """Set the waiting status before discovering feasible stations."""
        await super().on_start()
        self.agent.status = CUSTOMER_WAITING
        logger.debug(
            "{} in Station Sharing Customer Waiting State".format(self.agent.jid)
        )

    async def run(self):
        """
        Create or reuse the StationSharing service and resolve a feasible station
        pair.

        The canonical ``service_requested`` event is emitted before FleetManager
        discovery.

        When no FleetManager is available, discovery is retried after an
        operational delay without replacing the open service context.

        Station candidate responses are correlated with the active service and
        merged by station JID.

        If no feasible origin/destination pair can currently be selected,
        candidates are cleared and the same service retries from
        ``CUSTOMER_WAITING``.

        A feasible pair starts pedestrian movement to the origin station and
        registers pending ``phase="approach"`` /
        ``movement_mode="walking"`` movement.

        AlreadyInDestination completes a zero-distance approach and requests a
        vehicle immediately.

        Route or unexpected walking errors are recorded as trip failure and
        deferred to terminal processing in ``CUSTOMER_IN_DEST``.
        """
        if self.get_service_context() is None:
            context = self.create_service_context(
                user_id=self.agent.jid,
                origin=self.agent.get_position(),
                destination=self.agent.customer_dest,
                emit_requested=True,
            )
            if context is None:
                logger.error(
                    "Agent[{}]: Could not create station-sharing service context.".format(
                        self.agent.name
                    )
                )
                await self.agent.stop()
                return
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

        if (
            not self.agent.get_sharing_origin_station_candidates()
            or not self.agent.get_sharing_destination_station_candidates()
        ):
            await self.request_station_candidates()
            origin_stations = {}
            destination_stations = {}
            fleetmanagers = self.agent.get_fleetmanagers()
            responses = 0

            while responses < len(fleetmanagers):
                msg = await self.receive(timeout=5)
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
                if not self.message_matches_service(content):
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

            self.agent.set_sharing_origin_station_candidates(list(origin_stations.values()))
            self.agent.set_sharing_destination_station_candidates(list(destination_stations.values()))

        origin_station, destination_station = self.select_station_pair()
        if origin_station is None or destination_station is None:
            logger.info(
                "Agent[{}]: No feasible station pair available.".format(self.agent.name)
            )
            self.agent.clear_sharing_station_candidates()
            await self.agent.sleep(5)
            self.set_next_state(CUSTOMER_WAITING)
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
            distance, _, _ = await self.agent.move_to(station_position)
            if not self.set_pending_movement(
                "approach",
                distance,
                extra_details={"movement_mode": "walking"},
            ):
                raise RuntimeError("Unable to register station-sharing approach movement.")

        except AlreadyInDestination:
            self.set_pending_movement(
                "approach",
                0,
                extra_details={"movement_mode": "walking"},
            )
            self.complete_pending_movement()
            await _request_bike(self)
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
            self.discard_pending_movement()
            _set_generic_trip_failure(self, "approach_route_failed")
            self.set_next_state(CUSTOMER_IN_DEST)
            return

        except Exception as exc:
            logger.error(
                "Agent[{}]: Unexpected station-sharing approach error: {}".format(
                    self.agent.name,
                    exc,
                )
            )
            self.discard_pending_movement()
            _set_generic_trip_failure(self, "approach_unexpected_error")
            self.set_next_state(CUSTOMER_IN_DEST)
            return

        self.agent.status = CUSTOMER_MOVING_TO_TRANSPORT
        self.set_next_state(CUSTOMER_MOVING_TO_TRANSPORT)

    async def request_station_candidates(self):
        """
        Request feasible origin and destination stations from all known
        StationSharing FleetManagers.

        The query carries the open ``service_id``, current customer position,
        final destination, and optional maximum walking distance.

        FleetManagers are expected to return separate origin-station and
        destination-station candidate collections.

        Raises:
            ValueError: If no StationSharing service context is open.
        """
        fleetmanagers = (
            self.agent.get_fleetmanagers()
        )

        if not fleetmanagers:
            return

        context = self.get_service_context()
        if context is None:
            raise ValueError(
                "Cannot request station-sharing candidates without an open service context."
            )

        content = self._service_message_content(
            {
                "request_type": "station_sharing_candidates",
                "origin": self.agent.get_position(),
                "dest": self.agent.customer_dest,
            }
        )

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
        Select the baseline origin and destination StationSharing station pair.

        Origin candidates must expose a position and at least one available
        vehicle. Destination candidates must expose a position and at least one
        available dock.

        The baseline policy selects independently:

        - the feasible origin station nearest to the customer's current position;
        - the feasible destination station nearest to the customer's final
          destination.

        It does not jointly optimize the complete origin-destination pair.

        The method is intentionally isolated so alternative policies may replace
        this baseline without changing the surrounding FSM.

        Returns:
            tuple: ``(origin_station, destination_station)`` or ``(None, None)``
            when no feasible pair exists.
        """

        origin_candidates = (
            self.agent.get_sharing_origin_station_candidates()
        )

        destination_candidates = (
            self.agent.get_sharing_destination_station_candidates()
        )

        if (
            not origin_candidates
            or not destination_candidates
        ):
            return None, None

        origin_position = (
            self.agent.get_position()
        )

        destination_position = (
            self.agent.customer_dest
        )

        origin_candidates = [
            station
            for station in origin_candidates
            if station.get("available_bikes", 0) > 0
            and station.get("position") is not None
        ]

        destination_candidates = [
            station
            for station in destination_candidates
            if station.get("available_docks", 0) > 0
            and station.get("position") is not None
        ]

        if (
            not origin_candidates
            or not destination_candidates
        ):
            return None, None

        origin_station = min(
            origin_candidates,
            key=lambda station: distance_in_meters(
                origin_position,
                station["position"]
            )
        )

        destination_station = min(
            destination_candidates,
            key=lambda station: distance_in_meters(
                destination_position,
                station["position"]
            )
        )

        return (
            origin_station,
            destination_station
        )


class StationSharingCustomerMovingToStationState(
    SharingCustomerStrategyBehaviour
):
    """
    Monitor pedestrian movement from the customer origin to the selected
    StationSharing origin station.

    Physical walking is performed by the customer movement infrastructure.

    While movement remains incomplete, execution stays in
    ``CUSTOMER_MOVING_TO_TRANSPORT``.

    Confirmed arrival emits the pending ``phase="approach"`` walking movement,
    requests one shared vehicle from the origin station, and advances to
    ``CUSTOMER_IN_STATION``.

    Physical arrival without a canonical pending approach movement is recorded
    as terminal ``approach_movement_missing`` failure and deferred to
    ``CUSTOMER_IN_DEST``.
    """

    METRICS_MODALITY = "station_sharing"

    async def on_start(self):
        """Set the status for walking to the origin station."""
        await super().on_start()
        self.agent.status = CUSTOMER_MOVING_TO_TRANSPORT
        logger.debug("{} moving to sharing station".format(self.agent.jid))

    async def run(self):
        """
        Monitor walking approach until the origin station is reached.

        Incomplete physical movement remains in
        ``CUSTOMER_MOVING_TO_TRANSPORT`` after a one-second asynchronous wait.

        Arrival requires the pending canonical approach movement to exist and be
        emitted successfully.

        The customer then requests a shared vehicle and enters
        ``CUSTOMER_IN_STATION``.

        Missing movement correlation is recorded as terminal trip failure.
        """
        if not self.agent.is_in_destination():
            self.set_next_state(CUSTOMER_MOVING_TO_TRANSPORT)
            await self.agent.sleep(1)
            return

        if not self.complete_pending_movement():
            logger.error(
                "Agent[{}]: Arrival at origin station has no pending movement.".format(
                    self.agent.name
                )
            )
            _set_generic_trip_failure(self, "approach_movement_missing")
            self.set_next_state(CUSTOMER_IN_DEST)
            return

        await _request_bike(self)
        self.agent.status = CUSTOMER_IN_STATION
        self.set_next_state(CUSTOMER_IN_STATION)


class StationSharingCustomerInStationState(
    SharingCustomerStrategyBehaviour
):
    """
    Wait at the origin station until a concrete shared vehicle is supplied.

    Station admission and vehicle assignment are separate milestones.

    ACCEPT_PERFORMATIVE means only that the customer's vehicle request has
    been admitted or queued. It does not emit ``service_assigned``.

    REFUSE_PERFORMATIVE represents an origin-station ``pick`` failure because
    no usable vehicle can be supplied.

    INFORM_PERFORMATIVE must provide the concrete ``transport_id``. Only then
    does the customer emit ``service_assigned``, store the selected vehicle,
    and send that vehicle the direct station-to-station trip request.

    Successful assignment advances to ``CUSTOMER_IN_TRANSPORT``.

    Invalid or incomplete vehicle-supply responses are treated as terminal
    pick failures and processed later in ``CUSTOMER_IN_DEST``.
    """

    METRICS_MODALITY = "station_sharing"

    async def on_start(self):
        """Set the status while waiting for vehicle supply at the origin station."""
        await super().on_start()
        self.agent.status = CUSTOMER_IN_STATION
        logger.debug("{} waiting for a bike in sharing station".format(self.agent.jid))

    async def run(self):
        """
        Process origin-station admission, refusal, and concrete vehicle supply.

        Missing origin-station identity is terminal.

        Timeouts, unrelated protocols, and messages from another sender keep the
        customer in ``CUSTOMER_IN_STATION``.

        Station ACCEPT confirms queue/service admission only.

        Station REFUSE records a ``pick`` failure with
        ``no_bikes_available``.

        A valid INFORM must contain ``transport_id``. The concrete vehicle is then
        assigned through ``assign_service()``, stored as the active
        StationSharing transport, and asked to start the station-to-station trip.

        Successful trip setup clears station candidates and enters
        ``CUSTOMER_IN_TRANSPORT``.

        Assignment or trip-start setup failures are deferred to terminal canonical
        processing.
        """
        station_id = self.agent.get_sharing_origin_station_id()
        if station_id is None:
            _set_generic_trip_failure(self, "origin_station_missing")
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
            # Queue admission is not the assignment milestone.  The actual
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
            _set_station_trip_failure(self,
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
            _set_station_trip_failure(self,
                "pick",
                self.agent.get_sharing_origin_station(),
                "invalid_pick_response",
            )
            self.set_next_state(CUSTOMER_IN_DEST)
            return

        transport_id = content.get("transport_id")
        if transport_id is None:
            _set_station_trip_failure(self,
                "pick",
                self.agent.get_sharing_origin_station(),
                "missing_transport_id",
            )
            self.set_next_state(CUSTOMER_IN_DEST)
            return

        if not self.assign_service(transport_id):
            _set_generic_trip_failure(self, "assignment_state_error")
            self.set_next_state(CUSTOMER_IN_DEST)
            return

        self.agent.set_sharing_transport({"jid": transport_id})
        started = await self.start_transport_trip(transport_id)
        if not started:
            _set_generic_trip_failure(self, "transport_trip_not_started")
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
        Request the assigned StationSharing vehicle to begin the station-to-station
        service leg.

        The message supplies the customer identifier, origin-station position,
        destination-station position, destination-station JID, and canonical
        service identifiers.

        The current protocol represents this direct customer-to-vehicle trip
        request as REQUEST_PROTOCOL / PROPOSE_PERFORMATIVE.

        Args:
            transport_id: Vehicle JID supplied by the origin station.

        Returns:
            bool: True when the trip request was sent, or False when either
            selected station is missing.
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

        content = self._service_message_content(
            {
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
            },
            transport_id=transport_id,
        )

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
    Track the assigned StationSharing vehicle until successful destination
    station registration or transport failure.

    Only messages from the concrete assigned vehicle and matching canonical
    service context are accepted.

    ``CUSTOMER_IN_TRANSPORT`` mirrors the transport-owned
    ``service_started`` milestone locally.

    REFUSE_PERFORMATIVE records either a destination-station ``drop`` failure
    or a generic transport failure.

    ``CUSTOMER_IN_DEST`` means that the vehicle has successfully reached and
    registered in the destination station. It does not yet complete the
    customer's door-to-door service.

    After vehicle success, the customer clears the active vehicle and starts
    the final pedestrian leg from the destination station to its final
    destination.

    Zero-distance vehicle services are supported by mirroring service start
    when ``CUSTOMER_IN_DEST`` arrives without a previous
    ``CUSTOMER_IN_TRANSPORT`` notification.
    """

    METRICS_MODALITY = "station_sharing"

    async def on_start(self):
        """Set the status for the active station-to-station vehicle trip."""
        await super().on_start()
        self.agent.status = CUSTOMER_IN_TRANSPORT
        logger.debug("{} in station-sharing transport".format(self.agent.jid))

    async def run(self):
        """
        Process active messages from the assigned StationSharing transport.

        Missing assigned transport is terminal.

        Timeouts, unrelated protocols, wrong senders, malformed or stale service
        messages keep the customer in ``CUSTOMER_IN_TRANSPORT``.

        A transport REFUSE records either a destination-station ``drop`` failure
        or a generic transport failure and advances to terminal processing.

        INFORM with ``CUSTOMER_IN_TRANSPORT`` mirrors ``service_started``.

        INFORM with ``CUSTOMER_IN_DEST`` first guarantees that local service-start
        state exists, supporting zero-distance vehicle trips.

        Successful vehicle completion does not emit ``service_completed``.
        Instead, the assigned vehicle is cleared and pedestrian movement to the
        customer's final destination begins.

        That final walk is registered as ``phase="service"`` with
        ``movement_mode="walking"``.
        """
        transport_id = self.agent.get_sharing_transport_id()
        if transport_id is None:
            _set_generic_trip_failure(self, "transport_missing")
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

        if not (
            self.message_matches_service(content)
            and self._message_sender_matches_transport(content, msg.sender)
        ):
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
            reason = content.get("failure_reason") or content.get("reason")
            operation = content.get("failure_operation")
            if reason == "no_slots_available" or operation == "drop":
                station_id = (
                    content.get("station_id")
                    or content.get("station")
                    or self.agent.get_sharing_destination_station_id()
                )
                station = self.agent.get_sharing_destination_station() or {"jid": station_id}
                _set_station_trip_failure(self,
                    "drop",
                    station,
                    "no_slots_available",
                )
            else:
                _set_generic_trip_failure(self, reason or "transport_failure")

            self.agent.clear_sharing_transport()
            self.set_next_state(CUSTOMER_IN_DEST)
            return

        if performative != INFORM_PERFORMATIVE:
            self.set_next_state(CUSTOMER_IN_TRANSPORT)
            return

        status = content.get("status")
        if status == CUSTOMER_IN_TRANSPORT:
            self.mark_service_started(transport_id)
            self.set_next_state(CUSTOMER_IN_TRANSPORT)
            return

        if status != CUSTOMER_IN_DEST:
            self.set_next_state(CUSTOMER_IN_TRANSPORT)
            return

        # Zero-distance rides can reach destination without an intermediate
        # CUSTOMER_IN_TRANSPORT notification, so mirror the start here too.
        if not self.mark_service_started(transport_id):
            _set_generic_trip_failure(self, "service_start_state_error")
            self.agent.clear_sharing_transport()
            self.set_next_state(CUSTOMER_IN_DEST)
            return

        self.agent.clear_sharing_transport()
        logger.info(
            "Agent[{}]: Vehicle successfully registered in destination station [{}].".format(
                self.agent.name,
                self.agent.get_sharing_destination_station_id(),
            )
        )

        try:
            distance, _, _ = await self.agent.move_to(self.agent.customer_dest)
            if not self.set_pending_movement(
                "service",
                distance,
                extra_details={"movement_mode": "walking"},
            ):
                raise RuntimeError("Unable to register final station-sharing walk.")

        except AlreadyInDestination:
            self.set_pending_movement(
                "service",
                0,
                extra_details={"movement_mode": "walking"},
            )
            self.complete_pending_movement()
            self.set_next_state(CUSTOMER_IN_DEST)
            return

        except PathRequestException:
            self.discard_pending_movement()
            _set_generic_trip_failure(self, "final_walk_route_failed")
            self.set_next_state(CUSTOMER_IN_DEST)
            return

        except Exception as exc:
            logger.error(
                "Agent[{}]: Unexpected final station-sharing walk error: {}".format(
                    self.agent.name,
                    exc,
                )
            )
            self.discard_pending_movement()
            _set_generic_trip_failure(self, "final_walk_unexpected_error")
            self.set_next_state(CUSTOMER_IN_DEST)
            return

        self.agent.status = CUSTOMER_MOVING_TO_DEST
        self.set_next_state(CUSTOMER_MOVING_TO_DEST)


class StationSharingCustomerMovingToDestinationState(
    SharingCustomerStrategyBehaviour
):
    """
    Monitor the final pedestrian segment from the destination station to the
    customer's door-to-door destination.

    The movement belongs to the active StationSharing service and is recorded
    as ``phase="service"`` with ``movement_mode="walking"``.

    While walking remains incomplete, execution stays in
    ``CUSTOMER_MOVING_TO_DEST``.

    Confirmed arrival emits the pending walking ``movement_completed`` event
    and advances to terminal ``CUSTOMER_IN_DEST``.

    Arrival without a corresponding pending movement records
    ``final_walk_movement_missing`` failure before entering terminal
    processing.
    """

    METRICS_MODALITY = "station_sharing"

    async def on_start(self):
        """Set the status for walking from the destination station to the final destination."""
        await super().on_start()
        self.agent.status = CUSTOMER_MOVING_TO_DEST
        logger.debug("{} walking to final destination".format(self.agent.jid))

    async def run(self):
        """
        Monitor the final walking leg until the customer's destination is reached.

        Incomplete movement remains in ``CUSTOMER_MOVING_TO_DEST`` after a
        one-second asynchronous wait.

        Arrival attempts to emit the pending canonical movement.

        Missing movement correlation records ``final_walk_movement_missing``.

        Successful or failed final walking always proceeds to
        ``CUSTOMER_IN_DEST``, where the complete door-to-door service receives its
        canonical terminal event.
        """
        if not self.agent.is_in_destination():
            self.set_next_state(CUSTOMER_MOVING_TO_DEST)
            await self.agent.sleep(1)
            return

        if not self.complete_pending_movement():
            _set_generic_trip_failure(self, "final_walk_movement_missing")
        self.set_next_state(CUSTOMER_IN_DEST)


class StationSharingCustomerInDestState(
    SharingCustomerStrategyBehaviour
):
    """
    Terminal door-to-door state of the StationSharing customer FSM.

    All residual transport and station-candidate state is cleared on entry.

    This state owns the final canonical outcome of the complete service.

    When a Sharing failure context is present:

    - station-specific ``pick`` or ``drop`` failures emit
      ``service_failed`` with
      ``failure_reason="station_operation_failed"``,
      ``failure_operation``, and ``station_id``;
    - generic trip failures emit ``service_failed`` with their stored reason.

    When no failure exists, ``service_completed`` is emitted only after
    approach walking, vehicle use, destination-station registration, and any
    required final pedestrian movement have all completed.

    The canonical service context is cleared after terminal processing.

    Failed monomodal customers stop their agent in ``run()``. Successful terminal
    execution returns normally so the FSM can finish and notify multimodal
    orchestration.
    """

    METRICS_MODALITY = "station_sharing"

    async def on_start(self):
        """Clear selection state and emit the canonical terminal service outcome."""
        await super().on_start()
        self.agent.status = CUSTOMER_IN_DEST
        self.agent.clear_sharing_transport()
        self.agent.clear_sharing_station_candidates()

        context = self.get_service_context()
        if context is not None:
            self.discard_pending_movement()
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
                    self.fail_service(
                        "station_operation_failed",
                        extra_details=extra,
                    )
                else:
                    self.fail_service(
                        failure["reason"] or "station_sharing_failed"
                    )

                logger.warning(
                    "Agent[{}]: Station-sharing trip failed. Operation: {}. Reason: {}.".format(
                        self.agent.name,
                        operation,
                        failure["reason"],
                    )
                )
            else:
                if not self.complete_service():
                    self.fail_service("terminal_state_error")
                logger.info(
                    "Agent[{}]: Station-sharing trip completed successfully.".format(
                        self.agent.name
                    )
                )

            self.clear_service_context()

    async def run(self):
        """
        Finish the terminal StationSharing state.

        Failed trips stop the customer agent after the canonical failure was
        emitted during ``on_start()``.

        Successful trips return normally, allowing the FSM to terminate and its
        ``on_end()`` hook to notify modal orchestration.
        """
        if self.agent.get_sharing_failure() is not None:
            await self.agent.stop()
        return


class FSMStationSharingCustomerStrategyBehaviour(
    FSMSimfleetBehaviour
):
    """
    Finite-state customer strategy for station-based shared mobility.

    The FSM coordinates six phases:

    ``CUSTOMER_WAITING``
        Create the service, discover station candidates, select an origin and
        destination station, and begin walking to the origin station.

    ``CUSTOMER_MOVING_TO_TRANSPORT``
        Monitor the pedestrian approach to the origin station.

    ``CUSTOMER_IN_STATION``
        Request and obtain a concrete shared vehicle from the origin station.

    ``CUSTOMER_IN_TRANSPORT``
        Track the assigned vehicle until successful destination-station
        registration or transport failure.

    ``CUSTOMER_MOVING_TO_DEST``
        Monitor the final pedestrian leg from the destination station to the
        customer's final destination.

    ``CUSTOMER_IN_DEST``
        Emit the canonical door-to-door completion or failure.

    The customer owns public ``service_requested``, ``service_assigned``,
    ``service_completed``, ``service_failed``, and both pedestrian movement
    segments.

    The StationSharing transport owns public ``service_started`` and the
    station-to-station vehicle movement.

    Successful FSM termination invokes ``notify_modal_completion()`` so
    MultiModalCustomerAgent can advance to its next itinerary leg. Monomodal
    customers retain the default no-op completion hook.

    Generic FSM lifecycle instrumentation is inherited from
    FSMSimfleetBehaviour.
    """

    strategy_profile = StrategyProfile(
        family="station_sharing",
        capabilities=(SharingMixin, PedestrianAgent),
        protocols=(REQUEST_PROTOCOL, QUERY_PROTOCOL),
        reset_method="reset_sharing_context",
    )
    async def on_end(self):
        """
        Finalize the StationSharing customer FSM and notify modal orchestration.

        Generic FSM end instrumentation executes first. The customer's modal
        completion hook is then called so a multimodal itinerary may observe
        termination of this StationSharing leg.
        """
        await super().on_end()
        self.agent.notify_modal_completion()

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
