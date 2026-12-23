import json

from loguru import logger

from spade.behaviour import State
from spade.message import Message

from simfleet.utils.abstractstrategies import (
    FSMSimfleetBehaviour,
)

from simfleet.utils.helpers import (
    AlreadyInDestination,
    PathRequestException,
    distance_in_meters,
)

from simfleet.utils.status import (
    TRANSPORT_WAITING,
    TRANSPORT_MOVING_TO_DESTINATION,
    TRANSPORT_IN_DEST,
    TRANSPORT_BOARDING,
)

from simfleet.communications.protocol import (
    REQUEST_PROTOCOL,
    REQUEST_PERFORMATIVE,
    ACCEPT_PERFORMATIVE,
    REFUSE_PERFORMATIVE,
    INFORM_PERFORMATIVE,
)



class PublicTransportStrategyBehaviour(
    State
):
    """
    Base SPADE State shared by the PublicTransport vehicle FSM.

    A PublicTransport vehicle may carry passengers of several independent
    door-to-door services at the same time. It keeps no service of its own:
    ``current_customer`` stores the ``service_id`` and ``boarding_key`` of each
    onboard passenger, and the other identifiers are the passenger and the
    vehicle themselves.

    Each accepted boarding emits one ``service_assigned`` event for the
    passenger's service. A journey with transfers therefore has several
    ``service_assigned`` events with the same ``service_id``, one per vehicle.

    The vehicle also emits one ``movement_completed`` event for every
    stop-to-stop segment, with route metadata, onboard passengers and capacity.
    The segment is emitted once for the vehicle, not once per passenger.

    The class also provides customer boarding, alighting and stop
    notifications. Concrete operational states and transitions belong to
    FSMPublicTransportStrategyBehaviour.
    """

    async def on_start(
        self
    ):

        logger.debug(
            "Strategy {} started in public transport {}".format(
                type(self).__name__,
                self.agent.name
            )
        )

    def get_customers_from_current_stop(
        self
    ):
        """
        Return onboard customers whose requested alighting stop is the current
        stop.

        Returns:
            list: Customer identifiers scheduled to leave the vehicle here.
        """
        result = []

        current_customers = (
            self.agent.get(
                "current_customer"
            )
        )

        for customer_id, data in (
            current_customers.items()
        ):

            if data.get(
                "dest"
            ) == self.agent.current_stop:

                result.append(
                    customer_id
                )

        return result

    async def drop_customers(
        self
    ):
        """
        Alight every onboard customer whose destination is the current stop.

        Each customer receives an INFORM_PERFORMATIVE ``public_transport_arrival``
        message with its ``boarding_key`` and the service identifiers taken from
        ``current_customer``.

        The customer is removed from the vehicle and one unit of capacity is
        restored.

        The vehicle emits no ``service_completed``: the customer is responsible for
        transfers, the final walk and the outcome of the whole journey.
        """
        customers = (
            self.get_customers_from_current_stop()
        )

        for customer_id in customers:
            logger.info(
                "Transport {} dropping customer {} at stop {}".format(
                    self.agent.name,
                    customer_id,
                    self.agent.current_stop
                )
            )

            passenger = self.agent.get("current_customer")[customer_id]

            content = {
                "request_type":
                    "public_transport_arrival",

                "vehicle_id":
                    str(
                        self.agent.jid
                    ),

                "pattern_id":
                    self.agent.pattern_id,

                "stop":
                    self.agent.current_stop,
                "boarding_key": passenger["boarding_key"],
                "service_id": passenger["service_id"],
                "modality": "public_transport",
                "user_id": self.agent.bare_jid(customer_id),
                "transport_id": self.agent.bare_jid(self.agent.jid),
            }

            msg = Message()

            msg.to = str(
                customer_id
            )

            msg.set_metadata(
                "protocol",
                REQUEST_PROTOCOL
            )

            msg.set_metadata(
                "performative",
                INFORM_PERFORMATIVE
            )

            msg.body = json.dumps(
                content
            )

            await self.send(
                msg
            )

            self.agent.remove_customer_in_transport(
                customer_id
            )

            self.agent.current_capacity += 1

    async def inform_stop_arrival(
        self
    ):
        """
        Notify the current PublicTransport stop that this vehicle has arrived.

        The operational notification contains vehicle ID, Pattern, stop, and
        current free capacity.

        It is stop-infrastructure communication and does not belong to one
        passenger ``service_id``.

        Missing stop JID is logged and the notification is skipped.
        """
        stop_jid = (
            self.agent.get_stop_jid(
                self.agent.current_stop
            )
        )

        if stop_jid is None:

            logger.error(
                "Transport {} cannot find JID for stop {}".format(
                    self.agent.name,
                    self.agent.current_stop
                )
            )

            return

        content = {
            "request_type":
                "public_transport_vehicle_arrival",

            "vehicle_id":
                str(
                    self.agent.jid
                ),

            "pattern_id":
                self.agent.pattern_id,

            "stop":
                self.agent.current_stop,

            "free_capacity":
                self.agent.current_capacity,
        }

        msg = Message()

        msg.to = str(
            stop_jid
        )

        msg.set_metadata(
            "protocol",
            REQUEST_PROTOCOL
        )

        msg.set_metadata(
            "performative",
            INFORM_PERFORMATIVE
        )

        msg.body = json.dumps(
            content
        )

        await self.send(
            msg
        )

    async def inform_stop_customer_boarded(
        self,
        customer_id
    ):
        """
        Inform the current stop that one waiting customer boarded this vehicle.

        The notification lets stop infrastructure update its Pattern queue using
        customer identity and ``pattern_id``.

        It is operational stop communication rather than a canonical passenger
        service event.

        Args:
            customer_id: Customer that successfully boarded.
        """
        stop_jid = (
            self.agent.get_stop_jid(
                self.agent.current_stop
            )
        )

        if stop_jid is None:
            return

        msg = Message()

        msg.to = str(
            stop_jid
        )

        msg.set_metadata(
            "protocol",
            REQUEST_PROTOCOL
        )

        msg.set_metadata(
            "performative",
            INFORM_PERFORMATIVE
        )

        msg.body = json.dumps(
            {
                "request_type":
                    "public_transport_customer_boarded",

                "customer_id":
                    str(
                        customer_id
                    ),

                "pattern_id":
                    self.agent.pattern_id,
            }
        )

        await self.send(
            msg
        )

    async def accept_customer(
        self,
        customer_id,
        content
    ):
        """
        Complete one valid PublicTransport boarding acceptance.

        The customer is added to ``current_customer`` with the current stop as
        origin, its requested alighting stop as destination, its ``service_id`` and
        its ``boarding_key``. Free capacity is decreased by one.

        ``service_assigned`` is emitted for this boarding.

        REQUEST_PROTOCOL / ACCEPT_PERFORMATIVE returns the request with the
        ``boarding_key`` to the customer, the stop is informed that this customer
        has boarded, and updated vehicle Presence is published.

        Args:
            customer_id: Boarding customer JID.
            content (dict): Validated boarding-request payload.

        Returns:
            bool: True when boarding acceptance completed successfully.
        """
        destination_stop = (
            content.get(
                "destination_stop"
            )
        )

        service_id = content.get(
            "service_id"
        )

        logger.info(
            "Transport {} accepted customer {} from {} to {}".format(
                self.agent.name,
                customer_id,
                self.agent.current_stop,
                destination_stop
            )
        )

        boarding_key = content.get(
            "boarding_key"
        )

        if boarding_key is None:
            boarding_key = "{}:{}:{}:{}".format(
                content.get("leg_index"),
                self.agent.pattern_id,
                self.agent.current_stop,
                destination_stop,
            )

        self.agent.add_customer_in_transport(
            customer_id,
            origin=self.agent.current_stop,
            dest=destination_stop,
            service_id=service_id,
            boarding_key=boarding_key,
        )
        self.agent.current_capacity -= 1

        # Event: service_assigned
        self.agent.events_store.emit(
            event_type="service_assigned",
            details={
                "modality": "public_transport",
                "service_id": service_id,
                "user_id": self.agent.bare_jid(customer_id),
                "transport_id": self.agent.bare_jid(self.agent.jid),
                "pattern_id": self.agent.pattern_id,
                "route_id": self.agent.route_id,
                "mode": self.agent.mode,
                "origin_stop": self.agent.current_stop,
                "destination_stop": destination_stop,
                "leg_index": content.get("leg_index"),
            },
        )

        reply = Message()

        reply.to = str(
            customer_id
        )

        reply.set_metadata(
            "protocol",
            REQUEST_PROTOCOL
        )

        reply.set_metadata(
            "performative",
            ACCEPT_PERFORMATIVE
        )

        reply.body = json.dumps(
            dict(content, boarding_key=boarding_key)
        )

        await self.send(
            reply
        )

        await self.inform_stop_customer_boarded(
            customer_id
        )

        self.agent.publish_public_transport_presence()

        return True

    async def reject_customer(
        self,
        customer_id,
        content
    ):
        """
        Refuse one PublicTransport boarding request.

        The original request payload, which already carries the customer's service
        identifiers, is returned with REFUSE_PERFORMATIVE. The customer may then wait
        for another compatible vehicle with the same service.

        Args:
            customer_id: Customer JID.
            content (dict | None): Original boarding-request payload.

        Returns:
            bool: True after the refusal message is sent.
        """
        logger.info(
            "Transport {} rejected customer {}".format(
                self.agent.name,
                customer_id
            )
        )

        reply_content = dict(
            content or {}
        )

        reply = Message()

        reply.to = str(
            customer_id
        )

        reply.set_metadata(
            "protocol",
            REQUEST_PROTOCOL
        )

        reply.set_metadata(
            "performative",
            REFUSE_PERFORMATIVE
        )

        reply.body = json.dumps(
            reply_content
        )

        await self.send(
            reply
        )

        return True

    def get_segment_distance(
        self,
        origin_stop,
        destination_stop,
        route_distance=None,
    ):
        """
        Resolve the completed distance for one PublicTransport stop-to-stop segment.

        An explicit routed distance has priority.

        Otherwise the helper falls back to geographic distance between configured
        stop positions.

        Args:
            origin_stop: Segment origin stop identifier.
            destination_stop: Segment destination stop identifier.
            route_distance: Optional routed distance in metres.

        Returns:
            float | None: Segment distance in metres, or None when stop identifiers
            are missing.
        """
        if (
            origin_stop is None
            or destination_stop is None
        ):
            return None

        if route_distance is not None:
            return float(
                route_distance
            )

        origin_position = (
            self.agent.get_stop_position(
                origin_stop
            )
        )

        destination_position = (
            self.agent.get_stop_position(
                destination_stop
            )
        )

        if (
            origin_position is None
            or destination_position is None
        ):
            return 0.0

        return float(
            distance_in_meters(
                origin_position,
                destination_position
            )
        )

class PublicTransportSelectStopState(
    PublicTransportStrategyBehaviour
):
    """
    Select the next operational step of a PublicTransport vehicle.

    This state runs after boarding dwell has finished and determines whether
    the vehicle should move to another stop, process a newly resolved Pattern,
    restart an end-to-end Pattern, or wait for missing operational data.

    When the current Pattern has a next stop, that stop becomes
    ``next_stop``, PublicTransport Presence is updated, and execution advances
    to ``TRANSPORT_MOVING_TO_DESTINATION``.

    Pattern changes are directional. ``prepare_next_pattern()`` clears the old
    Pattern structure and asynchronously resolves the configured next Pattern.
    Once the new Pattern is available, ``pattern_changed`` routes the vehicle
    through ``TRANSPORT_IN_DEST`` so the shared terminal stop is processed
    under the new Pattern before departure.

    An end-to-end Pattern without a configured next Pattern is restarted at
    ``start_stop`` after reaching its terminal stop.

    Missing Pattern data, completed Pattern waiting, and unresolved next-stop
    conditions are currently retryable through ``TRANSPORT_WAITING``.
    """
    async def on_start(
        self
    ):

        await super().on_start()

        self.agent.status = (
            TRANSPORT_WAITING
        )

    async def run(
        self
    ):
        """
        Select the next stop or resolve Pattern-boundary behaviour.

        Missing Pattern information is retryable and remains in
        ``TRANSPORT_WAITING``.

        After a newly configured Pattern has been resolved, ``pattern_changed`` is
        cleared and the vehicle enters ``TRANSPORT_IN_DEST`` so the shared stop is
        processed before movement under the new direction.

        A normal next stop is stored in ``next_stop``, published through Presence,
        and dispatched to ``TRANSPORT_MOVING_TO_DESTINATION``.

        When the current Pattern is finished, a configured ``next_pattern_id`` is
        prepared first.

        If no next Pattern exists for an end-to-end route, the current Pattern is
        restarted at its configured start stop and that stop is processed through
        ``TRANSPORT_IN_DEST``.

        Other unresolved next-stop conditions are logged and retried.
        """
        if self.agent.pattern is None:

            await self.agent.sleep(
                1
            )

            self.set_next_state(
                TRANSPORT_WAITING
            )

            return

        if self.agent.pattern_changed:

            self.agent.pattern_changed = False

            self.set_next_state(
                TRANSPORT_IN_DEST
            )

            return

        next_stop = (
            self.agent.get_next_stop()
        )

        if next_stop is not None:

            self.agent.next_stop = (
                next_stop
            )

            self.agent.publish_public_transport_presence()

            self.set_next_state(
                TRANSPORT_MOVING_TO_DESTINATION
            )

            return

        if self.agent.is_pattern_finished():

            next_pattern_id = (
                self.agent.get_next_pattern_id()
            )

            if next_pattern_id is not None:

                changed = (
                    self.agent.prepare_next_pattern()
                )

                if changed:

                    self.set_next_state(
                        TRANSPORT_WAITING
                    )

                    return

            if (
                self.agent.route_type == "end-to-end"
                and self.agent.start_stop is not None
                and self.agent.current_stop != self.agent.start_stop
            ):

                start_position = (
                    self.agent.get_stop_position(
                        self.agent.start_stop
                    )
                )

                self.agent.current_stop = (
                    self.agent.start_stop
                )

                self.agent.next_stop = None
                self.agent.dest = None

                if start_position is not None:
                    await self.agent.set_position(
                        start_position
                    )

                logger.info(
                    "Transport {} restarted pattern {} at stop {}".format(
                        self.agent.name,
                        self.agent.pattern_id,
                        self.agent.current_stop
                    )
                )

                self.agent.publish_public_transport_presence()

                self.set_next_state(
                    TRANSPORT_IN_DEST
                )

                return

            self.agent.next_stop = None

            self.agent.publish_public_transport_presence()

            logger.info(
                "Transport {} finished pattern {} at stop {}".format(
                    self.agent.name,
                    self.agent.pattern_id,
                    self.agent.current_stop
                )
            )

            await self.agent.sleep(
                1
            )

            self.set_next_state(
                TRANSPORT_WAITING
            )

            return

        logger.error(
            "Transport {} could not determine next stop in pattern {}".format(
                self.agent.name,
                self.agent.pattern_id
            )
        )

        await self.agent.sleep(
            1
        )

        self.set_next_state(
            TRANSPORT_WAITING
        )


class PublicTransportMovingState(
    PublicTransportStrategyBehaviour
):
    """
    Execute and monitor one physical PublicTransport stop-to-stop segment.

    ``next_stop`` identifies the operational destination selected by
    PublicTransportSelectStopState.

    Route and teleport movement modes emit the same vehicle-level
    ``movement_completed`` event on arrival, with Pattern, route, stop,
    onboard-passenger and capacity metadata.

    The event is emitted before ``current_stop`` advances and before passengers
    alight at the destination stop, so it records the occupancy of the segment
    that was actually travelled.

    Teleport movement returns only after the simulated travel time and physical
    position update.

    Successful arrival advances to ``TRANSPORT_IN_DEST``.

    Route-resolution failures are retryable and remain in
    ``TRANSPORT_MOVING_TO_DESTINATION``.
    """
    async def on_start(
        self
    ):

        await super().on_start()

        self.agent.status = (
            TRANSPORT_MOVING_TO_DESTINATION
        )

    async def run(
        self
    ):
        """
        Execute or continue movement toward the selected next stop.

        Missing ``next_stop`` or missing destination-stop coordinates return to
        ``TRANSPORT_WAITING`` for redispatch.

        In teleport mode, the movement completes before returning and
        ``movement_completed`` is emitted with the distance between both stops.

        In route mode, an active destination remains in this state until physical
        arrival. On arrival, ``movement_completed`` is emitted with the last routed
        distance.

        ``AlreadyInDestination`` emits a zero-distance segment.

        ``PathRequestException`` retries the same stop after an operational delay.

        Successful movement updates ``current_stop``, clears ``next_stop`` and
        enters ``TRANSPORT_IN_DEST``.
        """
        next_stop = (
            self.agent.next_stop
        )

        if next_stop is None:

            logger.error(
                "Transport {} has no next stop "
                "while moving".format(
                    self.agent.name
                )
            )

            self.set_next_state(
                TRANSPORT_WAITING
            )

            return

        origin_stop = (
            self.agent.current_stop
        )

        destination = (
            self.agent.get_stop_position(
                next_stop
            )
        )

        if destination is None:

            logger.error(
                "Transport {} cannot resolve "
                "position for stop {}".format(
                    self.agent.name,
                    next_stop
                )
            )

            self.set_next_state(
                TRANSPORT_WAITING
            )

            return

        #
        # TELEPORT
        #

        if (
            self.agent.movement_mode
            == "teleport"
        ):

            try:

                await (
                    self.agent
                    .move_to_public_transport_stop(
                        next_stop
                    )
                )

            except Exception as exc:

                logger.error(
                    "Transport {} could not "
                    "teleport from stop {} to "
                    "stop {}: {}".format(
                        self.agent.name,
                        origin_stop,
                        next_stop,
                        exc
                    )
                )

                self.set_next_state(
                    TRANSPORT_WAITING
                )

                return

            # Teleport movement returns only after the
            # vehicle has physically reached the stop.
            # Event: movement_completed
            self.agent.events_store.emit(
                event_type="movement_completed",
                details={
                    "modality": "public_transport",
                    "transport_id": self.agent.bare_jid(self.agent.jid),
                    "phase": "service",
                    "distance_m": self.get_segment_distance(origin_stop, next_stop),
                    "pattern_id": self.agent.pattern_id,
                    "route_id": self.agent.route_id,
                    "mode": self.agent.mode,
                    "movement_mode": self.agent.movement_mode,
                    "origin_stop": origin_stop,
                    "destination_stop": next_stop,
                    "onboard": self.agent.capacity - self.agent.current_capacity,
                    "capacity": self.agent.capacity,
                },
            )

            self.agent.current_stop = (
                next_stop
            )

            self.agent.next_stop = None

            self.set_next_state(
                TRANSPORT_IN_DEST
            )

            return

        #
        # ROUTE
        #

        if (
            self.agent.dest
            == destination
        ):

            if (
                self.agent.is_in_destination()
            ):

                route_distance = None
                if self.agent.route_count > 0:
                    route_distance = self.agent.last_route_distance
                # Event: movement_completed
                self.agent.events_store.emit(
                    event_type="movement_completed",
                    details={
                        "modality": "public_transport",
                        "transport_id": self.agent.bare_jid(self.agent.jid),
                        "phase": "service",
                        "distance_m": self.get_segment_distance(origin_stop, next_stop, route_distance=route_distance),
                        "pattern_id": self.agent.pattern_id,
                        "route_id": self.agent.route_id,
                        "mode": self.agent.mode,
                        "movement_mode": self.agent.movement_mode,
                        "origin_stop": origin_stop,
                        "destination_stop": next_stop,
                        "onboard": self.agent.capacity - self.agent.current_capacity,
                        "capacity": self.agent.capacity,
                    },
                )

                self.agent.current_stop = (
                    next_stop
                )

                self.agent.next_stop = None

                self.set_next_state(
                    TRANSPORT_IN_DEST
                )

                return

            await self.agent.sleep(
                1
            )

            self.set_next_state(
                TRANSPORT_MOVING_TO_DESTINATION
            )

            return

        try:

            await (
                self.agent
                .move_to_public_transport_stop(
                    next_stop
                )
            )

        except AlreadyInDestination:

            self.agent.dest = (
                destination
            )

            # Event: movement_completed
            self.agent.events_store.emit(
                event_type="movement_completed",
                details={
                    "modality": "public_transport",
                    "transport_id": self.agent.bare_jid(self.agent.jid),
                    "phase": "service",
                    "distance_m": self.get_segment_distance(origin_stop, next_stop, route_distance=0.0),
                    "pattern_id": self.agent.pattern_id,
                    "route_id": self.agent.route_id,
                    "mode": self.agent.mode,
                    "movement_mode": self.agent.movement_mode,
                    "origin_stop": origin_stop,
                    "destination_stop": next_stop,
                    "onboard": self.agent.capacity - self.agent.current_capacity,
                    "capacity": self.agent.capacity,
                },
            )

            self.agent.current_stop = (
                next_stop
            )

            self.agent.next_stop = None

            self.set_next_state(
                TRANSPORT_IN_DEST
            )

            return

        except PathRequestException:

            logger.error(
                "Transport {} could not obtain "
                "route from stop {} to stop {}".format(
                    self.agent.name,
                    origin_stop,
                    next_stop
                )
            )

            await self.agent.sleep(
                1
            )

            self.set_next_state(
                TRANSPORT_MOVING_TO_DESTINATION
            )

            return

        await self.agent.sleep(
            1
        )

        self.set_next_state(
            TRANSPORT_MOVING_TO_DESTINATION
        )


class PublicTransportInStopState(
    PublicTransportStrategyBehaviour
):
    """
    Process normal PublicTransport arrival at the current stop.

    Despite the historical ``TRANSPORT_IN_DEST`` status name, this is a normal,
    recurrent operational stop state rather than a terminal state.

    It is also the initial FSM state so a newly started vehicle processes its
    configured origin stop before the first departure.

    Passengers whose requested destination is the current stop are dropped
    first. Their capacity is released before Presence and stop-arrival
    notification are published.

    This ordering ensures that ``free_capacity`` advertised to the stop already
    reflects alighting passengers.

    After alighting and arrival publication, execution always enters
    ``TRANSPORT_BOARDING`` so waiting customers may request boarding.
    """
    async def on_start(
        self
    ):

        await super().on_start()

        self.agent.status = (
            TRANSPORT_IN_DEST
        )

    async def run(
        self
    ):
        """
        Process arrival, alighting, Presence, and stop notification.

        Passengers destined for the current stop leave before new boarding begins.
        Each alighting restores one unit of vehicle capacity.

        PublicTransport Presence is then published with the updated capacity.

        The current stop receives a ``public_transport_vehicle_arrival``
        notification carrying that same post-alighting free capacity.

        Boarding is opened only after these operations and execution advances to
        ``TRANSPORT_BOARDING``.
        """
        logger.info(
            "Transport {} arrived at stop {} "
            "on pattern {}".format(
                self.agent.name,
                self.agent.current_stop,
                self.agent.pattern_id
            )
        )

        #
        # Passengers leave before new Customers
        # are allowed to board.
        #

        await self.drop_customers()

        #
        # Detect whether this Stop closes one complete
        # execution of the current Pattern.
        #

        pattern_completed = False

        if (
            self.agent.route_type
            == "end-to-end"
        ):

            pattern_completed = (
                self.agent.is_pattern_finished()
            )

        elif (
            self.agent.route_type
            == "circular"
        ):

            pattern_completed = (
                bool(
                    self.agent.stop_list
                )
                and self.agent.current_stop
                == self.agent.start_stop
                and self.agent.rounds > 0
            )

        onboard = (
            self.agent.capacity
            - self.agent.current_capacity
        )

        self.agent.publish_public_transport_presence()

        await self.inform_stop_arrival()

        self.set_next_state(
            TRANSPORT_BOARDING
        )

class PublicTransportBoardingState(
    PublicTransportStrategyBehaviour
):
    """
    Process PublicTransport boarding requests during the current stop dwell.

    The vehicle receives direct REQUEST_PROTOCOL / REQUEST_PERFORMATIVE
    ``public_transport_board`` messages one at a time.

    A boarding request is valid only when:

    - it carries a ``service_id`` and its ``user_id`` is the sender;
    - requested Pattern equals the active directional Pattern;
    - requested origin stop equals the current stop;
    - a destination stop is supplied and reachable under the current Pattern;
    - free capacity remains;
    - the customer is not already onboard.

    Valid requests add the customer to the vehicle, consume one capacity unit,
    emit ``service_assigned``, acknowledge the customer, update stop queue
    state, and publish new Presence.

    Invalid requests are explicitly refused.

    After every processed message the state returns to itself, allowing several
    customers to board during one stop visit.

    Departure occurs after one complete ``stop_time`` receive interval without
    a message, at which point execution returns to ``TRANSPORT_WAITING`` for
    next-stop selection.
    """
    async def on_start(
        self
    ):

        await super().on_start()

        self.agent.status = (
            TRANSPORT_BOARDING
        )

    async def run(
        self
    ):
        """
        Process one boarding message or close the current stop dwell.

        No received message during ``stop_time`` ends boarding and returns the
        vehicle to ``TRANSPORT_WAITING``.

        Messages using another protocol, performative, malformed payload, or
        unrelated request type are ignored by self-transitioning to
        ``TRANSPORT_BOARDING``.

        A boarding request is validated against its ``service_id`` and sender,
        Pattern, current stop, destination reachability, available capacity, and
        existing onboard state.

        Valid requests are accepted through ``accept_customer()``; all other
        requests are explicitly rejected through ``reject_customer()``.

        After either result, execution remains in ``TRANSPORT_BOARDING`` so
        additional customers may be processed during the same stop visit.
        """
        msg = await self.receive(
            timeout=self.agent.stop_time
        )

        if not msg:

            self.set_next_state(
                TRANSPORT_WAITING
            )

            return

        protocol = (
            msg.get_metadata(
                "protocol"
            )
        )

        performative = (
            msg.get_metadata(
                "performative"
            )
        )

        if (
            protocol != REQUEST_PROTOCOL
            or performative
            != REQUEST_PERFORMATIVE
        ):

            self.set_next_state(
                TRANSPORT_BOARDING
            )

            return

        try:

            content = json.loads(
                msg.body
            )

        except Exception:

            self.set_next_state(
                TRANSPORT_BOARDING
            )

            return

        if content.get(
            "request_type"
        ) != (
            "public_transport_board"
        ):

            self.set_next_state(
                TRANSPORT_BOARDING
            )

            return

        customer_id = str(
            msg.sender
        )

        bare_customer_id = self.agent.bare_jid(
            customer_id
        )

        service_id = content.get(
            "service_id"
        )

        identity_valid = (
            service_id is not None
            and self.agent.bare_jid(content.get("user_id")) == bare_customer_id
        )

        destination_stop = (
            content.get(
                "destination_stop"
            )
        )

        already_onboard = (
            customer_id
            in self.agent.get(
                "current_customer"
            )
        )

        valid = (
            identity_valid

            and content.get(
                "pattern_id"
            ) == self.agent.pattern_id

            and content.get(
                "origin_stop"
            ) == self.agent.current_stop

            and destination_stop
            is not None

            and self.agent.current_capacity
            > 0

            and not already_onboard

            and self.agent.can_reach_stop(
                destination_stop
            )
        )

        if valid:

            await self.accept_customer(
                customer_id,
                content
            )

        else:

            await self.reject_customer(
                customer_id,
                content
            )

        self.set_next_state(
            TRANSPORT_BOARDING
        )


class FSMPublicTransportStrategyBehaviour(
    FSMSimfleetBehaviour
):
    """
    Finite-state operational strategy for a persistent PublicTransport vehicle.

    The FSM contains four recurrent states:

    ``TRANSPORT_WAITING``
        Select the next stop and resolve Pattern boundaries.

    ``TRANSPORT_MOVING_TO_DESTINATION``
        Execute and measure one physical stop-to-stop vehicle segment.

    ``TRANSPORT_IN_DEST``
        Process normal stop arrival, alighting, Presence, and stop
        notification. Despite its historical name, this is not a terminal
        state and is also the initial FSM state.

    ``TRANSPORT_BOARDING``
        Process zero or more customer boarding requests until the stop dwell
        closes.

    Normal operation repeats:

        stop processing -> boarding -> next-stop selection ->
        movement -> stop processing.

    Multiple passenger services may coexist on the vehicle, while each physical
    segment is emitted once with onboard and capacity observations.

    The FSM has no normal terminal state. PublicTransport vehicles remain
    persistent resources and continue through stops and directional Patterns
    until stopped externally or by the surrounding simulation lifecycle.

    Generic FSM lifecycle instrumentation is inherited from
    FSMSimfleetBehaviour.
    """
    def setup(
        self
    ):
        """
        Register PublicTransport vehicle states and permitted transitions.
        """
        self.add_state(
            TRANSPORT_WAITING,
            PublicTransportSelectStopState(),
        )

        self.add_state(
            TRANSPORT_MOVING_TO_DESTINATION,
            PublicTransportMovingState(),
        )

        self.add_state(
            TRANSPORT_IN_DEST,
            PublicTransportInStopState(),
            initial=True,
        )

        self.add_state(
            TRANSPORT_BOARDING,
            PublicTransportBoardingState(),
        )

        self.add_transition(
            TRANSPORT_WAITING,
            TRANSPORT_WAITING,
        )

        self.add_transition(
            TRANSPORT_WAITING,
            TRANSPORT_MOVING_TO_DESTINATION,
        )

        self.add_transition(
            TRANSPORT_WAITING,
            TRANSPORT_IN_DEST,
        )

        self.add_transition(
            TRANSPORT_MOVING_TO_DESTINATION,
            TRANSPORT_MOVING_TO_DESTINATION,
        )

        self.add_transition(
            TRANSPORT_MOVING_TO_DESTINATION,
            TRANSPORT_IN_DEST,
        )

        self.add_transition(
            TRANSPORT_IN_DEST,
            TRANSPORT_BOARDING,
        )

        self.add_transition(
            TRANSPORT_BOARDING,
            TRANSPORT_BOARDING,
        )

        self.add_transition(
            TRANSPORT_BOARDING,
            TRANSPORT_WAITING,
        )
