import json

from loguru import logger

from simfleet.utils.abstractstrategies import FSMSimfleetBehaviour

from simfleet.utils.status import (
    TRANSPORT_WAITING,
    TRANSPORT_BOOKED,
    TRANSPORT_MOVING_TO_DESTINATION,
    TRANSPORT_IN_DEST,
    CUSTOMER_IN_DEST,
    CUSTOMER_IN_TRANSPORT,
)

from simfleet.communications.protocol import (
    PROPOSE_PERFORMATIVE,
    CANCEL_PERFORMATIVE,
    INFORM_PERFORMATIVE,
    REQUEST_PROTOCOL,
)

from simfleet.utils.helpers import (
    PathRequestException,
    AlreadyInDestination,
)
from simfleet.common.lib.transports.models.sharing import SharingStrategyBehaviour


################################################################
#                                                              #
#               Distributed Transport Strategy                 #
#                                                              #
################################################################
class SharingWaitingState(SharingStrategyBehaviour):
    """
    Idle booking-entry state of a free-floating Sharing transport.

    The vehicle waits for REQUEST_PROTOCOL / PROPOSE_PERFORMATIVE booking
    requests sent directly by Sharing customers.

    A booking stores the service identifiers from the request, the customer as
    assigned, marks the vehicle busy and sends ACCEPT_PERFORMATIVE. The
    customer emits ``service_assigned`` when it receives the acceptance.

    Execution then advances to ``TRANSPORT_BOOKED``. Missing or malformed
    requests leave the vehicle in ``TRANSPORT_WAITING``.
    """

    async def on_start(self):
        await super().on_start()
        self.agent.status = TRANSPORT_WAITING
        logger.debug(
            "Agent[{}]: The sharing transport is waiting.".format(
                self.agent.name
            )
        )

    async def run(self):
        """
        Receive one Sharing booking request.

        Only REQUEST_PROTOCOL / PROPOSE_PERFORMATIVE messages may create a
        reservation. A request with a customer and a destination:

        1. stores the service with ``self.agent.set("service", ...)``, using the
           customer-created ``service_id``;
        2. stores the customer in assigned-customer state;
        3. marks the Sharing vehicle busy;
        4. sends ACCEPT_PERFORMATIVE to the customer;
        5. transitions to ``TRANSPORT_BOOKED``.
        """
        msg = await self.receive(timeout=60)
        if not msg:
            self.set_next_state(TRANSPORT_WAITING)
            return

        if (
            msg.get_metadata("protocol") != REQUEST_PROTOCOL
            or msg.get_metadata("performative") != PROPOSE_PERFORMATIVE
        ):
            self.set_next_state(TRANSPORT_WAITING)
            return

        try:
            content = json.loads(msg.body)
        except (json.JSONDecodeError, TypeError):
            logger.warning(
                "Agent[{}]: Invalid sharing booking request.".format(
                    self.agent.name
                )
            )
            self.set_next_state(TRANSPORT_WAITING)
            return

        customer_id = content.get("customer_id") or content.get("user_id")
        dest = content.get("dest")
        if customer_id is None or dest is None or content.get("service_id") is None or content.get("user_id") is None:
            self.set_next_state(TRANSPORT_WAITING)
            return

        # The customer emits service_assigned when it receives the ACCEPT.
        service = {
            "service_id": content["service_id"],
            "modality": "sharing",
            "user_id": self.agent.bare_jid(content["user_id"]),
            "transport_id": self.agent.bare_jid(self.agent.jid),
        }
        self.agent.set("service", service)
        origin = self.agent.get_position()
        self.agent.add_assigned_customer(
            customer_id=customer_id,
            origin=origin,
            dest=dest,
        )
        self.agent.set_busy()
        await self.accept_customer(customer_id)

        logger.info(
            "Agent[{}]: Sharing transport booked by customer [{}].".format(
                self.agent.name,
                customer_id,
            )
        )
        self.agent.status = TRANSPORT_BOOKED
        self.set_next_state(TRANSPORT_BOOKED)
        return


class SharingBookedState(SharingStrategyBehaviour):
    """
    Hold a reserved Sharing vehicle while waiting for its assigned customer.

    The vehicle remains unavailable after accepting a booking.

    Competing PROPOSE_PERFORMATIVE requests may arrive from customers holding
    stale candidate lists. Those requests are refused with their own service
    identifiers, so each customer recognises its answer.

    Only messages about the current service from its customer are considered.
    A cancellation forgets the service and makes the vehicle available again.

    An INFORM_PERFORMATIVE from the assigned customer means it has reached the
    vehicle: the transport emits ``service_started`` and starts moving toward
    the customer's final destination.

    Successful route setup advances to ``TRANSPORT_MOVING_TO_DESTINATION``.
    Zero-distance service and route failures return directly to
    ``TRANSPORT_WAITING``.
    """

    async def on_start(self):
        await super().on_start()
        self.agent.status = TRANSPORT_BOOKED
        logger.debug(
            "Agent[{}]: The sharing transport is booked.".format(
                self.agent.name
            )
        )

    async def run(self):
        """
        Resolve customer arrival, cancellation, or competing booking requests.

        A competing PROPOSE_PERFORMATIVE is refused with the identifiers copied
        from that request while the active reservation remains unchanged.

        A CANCEL_PERFORMATIVE about the current service clears the assigned
        customer, forgets the service, restores availability and returns to
        ``TRANSPORT_WAITING``.

        An INFORM_PERFORMATIVE from the assigned customer starts vehicle use:

        1. ``service_started`` is emitted;
        2. the customer moves from assigned to onboard state;
        3. movement to the final destination is requested; its
           ``movement_completed`` is emitted on arrival.

        Successful route setup informs the customer with ``CUSTOMER_IN_TRANSPORT``
        and advances to ``TRANSPORT_MOVING_TO_DESTINATION``.

        When origin and destination already coincide, a zero-distance service
        movement is emitted, the customer is informed with ``CUSTOMER_IN_DEST`` and
        the vehicle returns directly to waiting.

        Route and unexpected setup failures notify the customer through a
        cancellation, forget the service and restore vehicle availability.
        """
        msg = await self.receive(timeout=60)
        if not msg:
            self.set_next_state(TRANSPORT_BOOKED)
            return

        try:
            content = json.loads(msg.body)
        except (json.JSONDecodeError, TypeError):
            logger.warning(
                "Agent[{}]: Invalid message received while sharing transport is booked.".format(
                    self.agent.name
                )
            )
            self.set_next_state(TRANSPORT_BOOKED)
            return

        performative = msg.get_metadata("performative")
        protocol = msg.get_metadata("protocol")
        if protocol != REQUEST_PROTOCOL:
            self.set_next_state(TRANSPORT_BOOKED)
            return

        customer_id = content.get("customer_id") or content.get("user_id")
        assigned_customers = self.agent.get("assigned_customer") or {}

        # A second customer may hold an outdated candidate list.  Refuse that
        # request with its own identifiers; the active service is not touched.
        if performative == PROPOSE_PERFORMATIVE:
            if customer_id is not None:
                await self.refuse_customer(customer_id, request_content=content)
            self.set_next_state(TRANSPORT_BOOKED)
            return

        service = self.agent.get("service")
        if not (
            content.get("service_id") == service["service_id"]
            and self.agent.bare_jid(msg.sender) == service["user_id"]
            and customer_id is not None
            and str(customer_id) in assigned_customers
        ):
            logger.warning(
                "Agent[{}]: Ignoring stale sharing booking update from [{}].".format(
                    self.agent.name,
                    msg.sender,
                )
            )
            self.set_next_state(TRANSPORT_BOOKED)
            return

        if performative == CANCEL_PERFORMATIVE:
            reason = content.get("failure_reason") or "customer_cancelled_before_start"
            self.agent.remove_assigned_customer()
            self.agent.set("service", None)
            self.agent.status = TRANSPORT_WAITING
            self.agent.set_available()
            self.set_next_state(TRANSPORT_WAITING)
            return

        if performative != INFORM_PERFORMATIVE:
            self.set_next_state(TRANSPORT_BOOKED)
            return

        customer_data = assigned_customers[str(customer_id)]
        origin = customer_data.get("origin")
        dest = customer_data.get("destination")
        if dest is None:
            reason = "missing_service_destination"
            await self.cancel_customer(
                customer_id,
                {"terminal_status": "failed", "failure_reason": reason},
            )
            self.agent.remove_assigned_customer()
            self.agent.set("service", None)
            self.agent.status = TRANSPORT_WAITING
            self.agent.set_available()
            self.set_next_state(TRANSPORT_WAITING)
            return

        # The user has physically reached the reserved vehicle.  This is the
        # real start of vehicle use, independent of whether the service leg has
        # positive or zero distance.
        # Event: service_started
        self.agent.events_store.emit(
            event_type="service_started",
            details=dict(self.agent.get("service")),
        )

        self.agent.add_customer_in_transport(
            customer_id=customer_id,
            origin=origin,
            dest=dest,
            service_id=self.agent.get("service")["service_id"],
        )
        self.agent.remove_assigned_customer()

        try:
            await self.agent.move_to(dest)

        except AlreadyInDestination:
            # Event: movement_completed
            self.agent.events_store.emit(
                event_type="movement_completed",
                details=dict(self.agent.get("service"), phase="service", distance_m=0.0),
            )
            await self.inform_customer(
                customer_id=customer_id,
                status=CUSTOMER_IN_DEST,
            )
            self.agent.remove_customer_in_transport(customer_id)
            self.agent.increment_completed_assignments()
            self.agent.set("service", None)
            self.agent.status = TRANSPORT_WAITING
            self.agent.set_available()
            self.set_next_state(TRANSPORT_WAITING)
            return

        except PathRequestException:
            reason = "service_route_failed"
            await self.cancel_customer(
                customer_id,
                {"terminal_status": "failed", "failure_reason": reason},
            )
            self.agent.remove_customer_in_transport(customer_id)
            self.agent.set("service", None)
            self.agent.status = TRANSPORT_WAITING
            self.agent.set_available()
            self.set_next_state(TRANSPORT_WAITING)
            return

        except Exception as e:
            logger.error(
                "Unexpected error in sharing transport [{}]: {}".format(
                    self.agent.name,
                    e,
                )
            )
            reason = "service_unexpected_error"
            await self.cancel_customer(
                customer_id,
                {"terminal_status": "failed", "failure_reason": reason},
            )
            self.agent.remove_customer_in_transport(customer_id)
            self.agent.set("service", None)
            self.agent.status = TRANSPORT_WAITING
            self.agent.set_available()
            self.set_next_state(TRANSPORT_WAITING)
            return

        await self.inform_customer(
            customer_id=customer_id,
            status=CUSTOMER_IN_TRANSPORT,
        )
        self.agent.status = TRANSPORT_MOVING_TO_DESTINATION
        self.set_next_state(TRANSPORT_MOVING_TO_DESTINATION)
        return


class SharingMovingToDestinationState(SharingStrategyBehaviour):
    """
    Monitor active free-floating Sharing movement to the customer destination.

    MovableMixin performs physical vehicle movement while this state tracks
    completion and handles messages relevant to the active service.

    Competing booking proposals are refused without affecting the onboard
    customer. A cancellation about the current service removes the onboard
    customer, forgets the service and restores vehicle availability.

    Physical arrival emits the service ``movement_completed`` with the route
    distance. The customer is then informed with ``CUSTOMER_IN_DEST`` and the
    vehicle returns directly to ``TRANSPORT_WAITING``.
    """

    async def on_start(self):
        await super().on_start()
        self.agent.status = TRANSPORT_MOVING_TO_DESTINATION
        logger.debug(
            "Agent[{}]: The sharing transport is moving to the customer destination.".format(
                self.agent.name
            )
        )

    async def run(self):
        """
        Monitor Sharing service movement until destination, cancellation, or
        recovery.

        A missing onboard customer or service triggers defensive recovery to
        ``TRANSPORT_WAITING``.

        While physical movement remains incomplete, competing booking proposals
        are refused and a cancellation from the active customer ends the service.

        Physical arrival emits the service ``movement_completed`` before the
        customer receives ``CUSTOMER_IN_DEST``. The transport then removes onboard
        state, increments completed assignments, forgets the service, restores
        availability and returns to waiting.
        """
        customers = self.agent.get("current_customer") or {}
        service = self.agent.get("service")
        if not customers or service is None:
            logger.warning(
                "Agent[{}]: Sharing transport is moving without an active service.".format(
                    self.agent.name
                )
            )
            if service is not None:
                customer_id = service.get("user_id")
                reason = "missing_active_customer"
                if customer_id is not None:
                    await self.cancel_customer(
                        customer_id,
                        {"terminal_status": "failed", "failure_reason": reason},
                    )
                self.agent.set("service", None)
            self.agent.status = TRANSPORT_WAITING
            self.agent.set_available()
            self.set_next_state(TRANSPORT_WAITING)
            return

        customer_id = next(iter(customers.keys()))

        if not self.agent.is_in_destination():
            msg = await self.receive(timeout=1)
            if msg:
                try:
                    content = json.loads(msg.body)
                except (json.JSONDecodeError, TypeError):
                    content = {}
                performative = msg.get_metadata("performative")
                protocol = msg.get_metadata("protocol")

                if (
                    protocol == REQUEST_PROTOCOL
                    and performative == PROPOSE_PERFORMATIVE
                ):
                    new_customer_id = content.get("customer_id") or content.get("user_id")
                    if new_customer_id is not None:
                        await self.refuse_customer(
                            new_customer_id,
                            request_content=content,
                        )

                elif (
                    protocol == REQUEST_PROTOCOL
                    and performative == CANCEL_PERFORMATIVE
                    and content.get("service_id") == service["service_id"]
                    and self.agent.bare_jid(msg.sender) == service["user_id"]
                ):
                    reason = content.get("failure_reason") or "customer_cancelled_service"
                    self.agent.remove_customer_in_transport(customer_id)
                    self.agent.set("service", None)
                    self.agent.status = TRANSPORT_WAITING
                    self.agent.set_available()
                    self.set_next_state(TRANSPORT_WAITING)
                    return

            self.set_next_state(TRANSPORT_MOVING_TO_DESTINATION)
            return

        # Event: movement_completed
        self.agent.events_store.emit(
            event_type="movement_completed",
            details=dict(self.agent.get("service"), phase="service", distance_m=float(self.agent.last_route_distance)),
        )

        logger.info(
            "Agent[{}]: The sharing transport reached the destination with customer [{}].".format(
                self.agent.name,
                customer_id,
            )
        )
        await self.inform_customer(
            customer_id=customer_id,
            status=CUSTOMER_IN_DEST,
        )
        self.agent.remove_customer_in_transport(customer_id)
        self.agent.increment_completed_assignments()
        self.agent.set("service", None)
        self.agent.status = TRANSPORT_WAITING
        self.agent.set_available()
        self.set_next_state(TRANSPORT_WAITING)
        return


class FSMSharingStrategyBehaviour(FSMSimfleetBehaviour):
    """
    Finite-state operational strategy for a free-floating Sharing transport.

    The FSM contains three states:

    ``TRANSPORT_WAITING``
        Accept one valid direct customer booking.

    ``TRANSPORT_BOOKED``
        Reserve the vehicle for that customer, reject competing bookings, and
        wait for the customer to reach the vehicle.

    ``TRANSPORT_MOVING_TO_DESTINATION``
        Execute and monitor the customer-carrying vehicle movement.

    The customer owns public ``service_assigned`` and terminal
    ``service_completed`` / ``service_failed`` events. The transport owns
    public ``service_started`` and vehicle ``movement_completed``.

    Zero-distance service may terminate directly from
    ``TRANSPORT_BOOKED`` to ``TRANSPORT_WAITING`` without entering the moving
    state.

    Service cancellation and failure also recover directly to waiting after
    cleanup.

    Generic FSM lifecycle instrumentation is inherited from
    FSMSimfleetBehaviour.
    """

    def setup(self):
        """
        Register free-floating Sharing transport states and permitted transitions.
        """
        # States
        self.add_state(
            TRANSPORT_WAITING,
            SharingWaitingState(),
            initial=True
        )

        self.add_state(
            TRANSPORT_BOOKED,
            SharingBookedState()
        )

        self.add_state(
            TRANSPORT_MOVING_TO_DESTINATION,
            SharingMovingToDestinationState()
        )

        # Waiting
        self.add_transition(
            TRANSPORT_WAITING,
            TRANSPORT_WAITING
        )

        self.add_transition(
            TRANSPORT_WAITING,
            TRANSPORT_BOOKED
        )

        # Booked
        self.add_transition(
            TRANSPORT_BOOKED,
            TRANSPORT_BOOKED
        )

        self.add_transition(
            TRANSPORT_BOOKED,
            TRANSPORT_WAITING
        )

        self.add_transition(
            TRANSPORT_BOOKED,
            TRANSPORT_MOVING_TO_DESTINATION
        )

        # Moving to destination
        self.add_transition(
            TRANSPORT_MOVING_TO_DESTINATION,
            TRANSPORT_MOVING_TO_DESTINATION
        )

        self.add_transition(
            TRANSPORT_MOVING_TO_DESTINATION,
            TRANSPORT_WAITING
        )


