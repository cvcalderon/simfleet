import json

from loguru import logger


from simfleet.utils.abstractstrategies import (
    FSMSimfleetBehaviour,
)

from simfleet.utils.helpers import (
    AlreadyInDestination,
    PathRequestException,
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
)
from simfleet.common.lib.transports.models.publictransport import PublicTransportStrategyBehaviour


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
