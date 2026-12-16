from simfleet.metrics.servicemetrics import SingleAssignmentServiceMetricsMixin
import json

from loguru import logger
from spade.message import Message
from spade.behaviour import State

from simfleet.utils.abstractstrategies import FSMSimfleetBehaviour

from simfleet.utils.status import TRANSPORT_WAITING, TRANSPORT_BOOKED, TRANSPORT_MOVING_TO_DESTINATION, \
    TRANSPORT_IN_DEST, TRANSPORT_IN_CUSTOMER_PLACE, CUSTOMER_IN_DEST, CUSTOMER_IN_TRANSPORT

from simfleet.communications.protocol import (
    PROPOSE_PERFORMATIVE,
    CANCEL_PERFORMATIVE,
    INFORM_PERFORMATIVE,
    REQUEST_PROTOCOL,
    ACCEPT_PERFORMATIVE,
    REFUSE_PERFORMATIVE,
)

from simfleet.utils.helpers import (
    PathRequestException,
    AlreadyInDestination,
)


# ==================================================================
# ---------------------- Strategy Behaviour ------------------------
# ==================================================================

class SharingStrategyBehaviour(SingleAssignmentServiceMetricsMixin, State):
    """
    Base SPADE State shared by the free-floating Sharing transport FSM.

    The transport participates in a customer-owned Sharing service lifecycle
    identified by the customer's ``service_id``.

    Its responsibilities include:

    - validating candidate-specific booking requests;
    - maintaining a transport-side mirror of the canonical service context;
    - accepting or refusing reservations;
    - emitting the public ``service_started`` milestone when the customer
      physically reaches the reserved vehicle;
    - emitting vehicle ``movement_completed`` events for the service leg;
    - mirroring customer-owned terminal completion or failure;
    - propagating canonical service identifiers through transport messages.

    Public assignment is owned by the customer after validating the vehicle's
    ACCEPT response. Public completion is likewise owned by the customer after
    receiving the destination notification.

    This class is an FSM State helper. State registration and transitions
    belong to FSMSharingStrategyBehaviour.
    """

    METRICS_MODALITY = "sharing"
    def fail_service(self, failure_reason=None, extra_details=None):
        """
        Mark the Sharing service failed and emit ``service_failed``.

        This public-emission helper remains available to custom strategies. The
        current transport FSM normally mirrors failure locally and propagates a
        cancellation so the customer owns the terminal public event.

        Returns:
            bool: True when failure was newly emitted.
        """
        context = self.get_service_context()
        if context is None or context.get("terminal_status") is not None:
            return False

        context["terminal_status"] = "failed"
        if failure_reason is not None:
            context["failure_reason"] = failure_reason
        details = self._service_event_details(context)
        if failure_reason is not None:
            details["failure_reason"] = failure_reason
        details.update(extra_details or {})
        self.agent.events_store.emit(
            event_type="service_failed",
            details=details,
        )
        return True

    def _request_identity_valid(self, content, sender=None):
        """
        Validate a schema-1.0 free-floating Sharing booking request.

        The request must contain service ID, Sharing modality, user ID, and the
        transport ID of this exact vehicle.

        When an XMPP sender is available, its bare JID must match ``user_id``.
        Optional ``customer_id`` must also represent that same customer.

        Args:
            content: Decoded booking request.
            sender: Optional XMPP sender.

        Returns:
            bool: True when the request targets this vehicle and carries a
            consistent customer identity.
        """
        if not isinstance(content, dict):
            return False
        for key in ("service_id", "modality", "user_id", "transport_id"):
            if content.get(key) is None:
                return False
        if content.get("modality") != self.METRICS_MODALITY:
            return False
        if self.agent.bare_jid(content.get("transport_id")) != self.agent.bare_jid(self.agent.jid):
            return False
        if sender is not None and self.agent.bare_jid(content.get("user_id")) != self.agent.bare_jid(sender):
            return False
        customer_id = content.get("customer_id")
        if customer_id is not None and self.agent.bare_jid(customer_id) != self.agent.bare_jid(content.get("user_id")):
            return False
        return True

    def _message_sender_matches_user(self, content, sender):
        """
        Verify that the message payload user matches the XMPP sender.

        Returns:
            bool: True when both represent the same bare JID.
        """
        if not isinstance(content, dict) or content.get("user_id") is None:
            return False
        return self.agent.bare_jid(content.get("user_id")) == self.agent.bare_jid(sender)

    def _service_message_content(self, content=None):
        """
        Build an outgoing Sharing message carrying active service identifiers.

        Args:
            content (dict | None): Additional payload fields.

        Returns:
            dict: Copied payload with canonical service identifiers.

        Raises:
            ValueError: If no active Sharing service context exists.
        """
        context = self.get_service_context()
        if context is None:
            raise ValueError("Cannot build a sharing service message without an open context.")
        result = dict(content or {})
        result.update(self._service_event_details(context))
        return result

    def _request_reply_content(self, request_content, content=None):
        """
        Build a reply to a booking request that is not the active service.

        Canonical identifiers are copied from the incoming request rather than
        from the transport's currently active service context.

        This prevents refusal of a stale or competing booking from being
        correlated with the customer that already owns the reserved vehicle.

        Args:
            request_content: Incoming booking payload.
            content (dict | None): Additional reply fields.

        Returns:
            dict: Reply payload preserving the request's own identifiers.
        """
        result = dict(content or {})
        if isinstance(request_content, dict):
            for key in ("service_id", "modality", "user_id", "transport_id"):
                if request_content.get(key) is not None:
                    result[key] = request_content[key]
        return result

    async def on_start(self):
        logger.debug(
            "Strategy {} started in transport {}".format(
                type(self).__name__,
                self.agent.name
            )
        )


    async def pick_up_customer(self, customer_id, origin, dest):
        """
        Legacy helper for directly starting Sharing transport with a customer.

        The helper stores the customer as onboard and attempts to start movement
        toward the supplied destination.

        The current free-floating Sharing FSM does not use this helper; booking,
        service start, and movement are implemented explicitly in
        SharingBookedState.

        Args:
            customer_id: Customer JID.
            origin: Customer origin.
            dest: Customer destination.
        """
        self.agent.add_customer_in_transport(
            customer_id=customer_id, origin=origin, dest=dest,
            service_id=self.get_service_context()["service_id"],
        )

        if not self.agent.is_customer_in_transport():
            try:
                # try to pick up the customer and move towards its destination
                self.set("customer_in_transport", customer_id)
                await self.agent.move_to(dest)
            except PathRequestException:
                # if there is no path to customer's destination, cancel it
                await self.cancel_customer()
                self.agent.status = TRANSPORT_WAITING
            else:
                await self.inform_customer(customer_id, TRANSPORT_IN_CUSTOMER_PLACE)
                self.agent.status = TRANSPORT_MOVING_TO_DESTINATION

                logger.info("Transport {} has picked up the customer {}.".format(
                    self.agent.agent_id, customer_id))

    async def accept_customer(self, customer_id):
        """
        Accept one free-floating Sharing booking request.

        REQUEST_PROTOCOL / ACCEPT_PERFORMATIVE is sent to the requesting customer
        with the active service identifiers, this transport's JID, and current
        position.

        The method itself does not emit ``service_assigned``; assignment ownership
        belongs to the customer after it validates this ACCEPT.

        Args:
            customer_id: Customer JID.
        """
        reply = Message()

        reply.to = str(customer_id)
        reply.set_metadata(
            "protocol",
            REQUEST_PROTOCOL
        )
        reply.set_metadata(
            "performative",
            ACCEPT_PERFORMATIVE
        )

        reply.body = json.dumps(
            self._service_message_content(
                {
                    "transport_id": str(self.agent.jid),
                    "position": self.agent.get_position(),
                }
            )
        )

        await self.send(reply)

        logger.info(
            "Transport {} accepted booking from customer {}".format(
                self.agent.name,
                customer_id
            )
        )

    async def refuse_customer(self, customer_id, request_content=None):
        """
        Refuse one Sharing booking request.

        When refusing a request for the currently active service, the active
        service identifiers are used.

        When ``request_content`` is supplied, identifiers are copied from that
        request instead. This allows the vehicle to reject stale or competing
        booking attempts without associating them with its active customer.

        Args:
            customer_id: Customer JID.
            request_content (dict | None): Original request when refusing a
                non-active or competing booking.
        """
        reply = Message()

        reply.to = str(customer_id)
        reply.set_metadata(
            "protocol",
            REQUEST_PROTOCOL
        )
        reply.set_metadata(
            "performative",
            REFUSE_PERFORMATIVE
        )

        if request_content is None:
            payload = self._service_message_content(
                {
                    "transport_id": str(self.agent.jid),
                    "position": self.agent.get_position(),
                }
            )
        else:
            payload = self._request_reply_content(
                request_content,
                {
                    "transport_id": str(self.agent.jid),
                    "position": self.agent.get_position(),
                },
            )
        reply.body = json.dumps(payload)

        await self.send(reply)

        logger.info(
            "Transport {} refused booking from customer {}".format(
                self.agent.name,
                customer_id
            )
        )

    async def inform_customer(
        self,
        customer_id,
        status,
        data=None
    ):
        """
        Inform the active Sharing customer of a transport status change.

        REQUEST_PROTOCOL / INFORM_PERFORMATIVE carries the active service
        identifiers together with ``status``.

        Args:
            customer_id: Customer JID.
            status: Operational Sharing status.
            data (dict | None): Additional payload fields.
        """
        if data is None:
            data = {}

        msg = Message()

        msg.to = str(customer_id)
        msg.set_metadata(
            "protocol",
            REQUEST_PROTOCOL
        )
        msg.set_metadata(
            "performative",
            INFORM_PERFORMATIVE
        )

        data["status"] = status
        if status == CUSTOMER_IN_DEST:
            data["location"] = self.agent.get_position()

        msg.body = json.dumps(
            self._service_message_content(data)
        )

        await self.send(msg)

    async def cancel_customer(
        self,
        customer_id,
        data=None
    ):
        """
        Notify the active Sharing customer that service execution is cancelled.

        REQUEST_PROTOCOL / CANCEL_PERFORMATIVE propagates the active service
        identifiers and any failure information.

        The method does not itself emit ``service_failed``.

        Args:
            customer_id: Customer JID.
            data (dict | None): Failure or cancellation fields.
        """
        if data is None:
            data = {}

        msg = Message()

        msg.to = str(customer_id)
        msg.set_metadata(
            "protocol",
            REQUEST_PROTOCOL
        )
        msg.set_metadata(
            "performative",
            CANCEL_PERFORMATIVE
        )

        msg.body = json.dumps(
            self._service_message_content(data)
        )

        await self.send(msg)

        logger.debug(
            "Agent[{}]: Cancelled booking with customer [{}].".format(
                self.agent.agent_id,
                customer_id
            )
        )
    async def deassign_customer(self):
        """
        Legacy helper for clearing historical Sharing customer-assignment fields.

        The current free-floating Sharing FSM does not use this method; active
        assignment and onboard-customer state are managed through the generic
        TransportAgent customer mappings.

        The helper is retained temporarily for compatibility review.
        """
        # Delete saved values (destination, etc.) belonging to booked customer
        self.agent.set("current_customer", None)
        self.agent.current_customer_orig = None
        self.agent.current_customer_dest = None

    async def run(self):
        """
        Execute the concrete Sharing transport FSM state.

        Raises:
            NotImplementedError: When a concrete state does not implement
                execution.
        """
        raise NotImplementedError


# ==================================================================
# -------------------------End Behaviour----------------------------
# ==================================================================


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

    A request is accepted only when its canonical service identifiers,
    customer identity, XMPP sender, and requested transport all identify this
    exact vehicle.

    A valid booking creates the transport-side mirror of the customer-owned
    service context, marks assignment locally without emitting
    ``service_assigned``, stores the customer as assigned, marks the vehicle
    busy, and sends ACCEPT_PERFORMATIVE.

    Execution then advances to ``TRANSPORT_BOOKED``.

    Missing, malformed, stale, unsupported, or unsafe requests leave the
    vehicle in ``TRANSPORT_WAITING``.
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
        Receive and validate one Sharing booking request.

        Only REQUEST_PROTOCOL / PROPOSE_PERFORMATIVE messages may create a
        reservation.

        A valid request:

        1. establishes the transport-side service context using the
           customer-created ``service_id``;
        2. mirrors assignment through ``mark_service_assigned()``;
        3. stores the customer in assigned-customer state;
        4. marks the Sharing vehicle busy;
        5. sends ACCEPT_PERFORMATIVE to the customer;
        6. transitions to ``TRANSPORT_BOOKED``.

        No public ``service_assigned`` event is emitted by this state; assignment
        ownership belongs to the customer after it validates the ACCEPT response.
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

        if not self._request_identity_valid(content, msg.sender):
            logger.warning(
                "Agent[{}]: Ignoring malformed or stale sharing booking request from [{}].".format(
                    self.agent.name,
                    msg.sender,
                )
            )
            self.set_next_state(TRANSPORT_WAITING)
            return

        customer_id = content.get("customer_id") or content.get("user_id")
        dest = content.get("dest")
        if customer_id is None or dest is None:
            self.set_next_state(TRANSPORT_WAITING)
            return

        context = self.get_or_create_service_context(
            service_id=content.get("service_id"),
            user_id=content.get("user_id"),
            transport_id=self.agent.jid,
            origin=content.get("origin"),
            destination=dest,
            emit_requested=False,
        )
        if context is None:
            self.set_next_state(TRANSPORT_WAITING)
            return

        # Assignment is publicly owned by the customer after it validates the
        # ACCEPT response.  The vehicle mirrors the accepted booking only.
        self.mark_service_assigned(self.agent.jid)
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
    stale candidate lists. Those requests are refused using their own
    canonical identifiers and never replace or contaminate the active service
    context.

    A matching customer cancellation terminates the local service mirror and
    makes the vehicle available again.

    A matching INFORM_PERFORMATIVE from the assigned customer is interpreted
    by the current implementation as physical arrival at the reserved vehicle.
    The transport then emits ``service_started`` and begins movement toward
    the customer's final destination.

    Successful route setup advances to
    ``TRANSPORT_MOVING_TO_DESTINATION``. Zero-distance service and route
    failures return directly to ``TRANSPORT_WAITING`` after their respective
    terminal processing.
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

        A competing valid PROPOSE_PERFORMATIVE is refused using identifiers copied
        from that request while the active reservation remains unchanged.

        A matching CANCEL_PERFORMATIVE fails the local service mirror, clears the
        assigned customer and service context, restores availability, and returns
        to ``TRANSPORT_WAITING``.

        A valid INFORM_PERFORMATIVE from the assigned customer starts vehicle use:

        1. ``service_started`` is emitted;
        2. the customer moves from assigned to onboard state;
        3. movement to the final destination is requested;
        4. the routed distance is registered as pending ``phase="service"``
           movement.

        Successful route setup informs the customer with
        ``CUSTOMER_IN_TRANSPORT`` and advances to
        ``TRANSPORT_MOVING_TO_DESTINATION``.

        When origin and destination already coincide, an explicit zero-distance
        service movement is completed and the transport locally mirrors successful
        completion before returning directly to waiting.

        Route and unexpected setup failures mirror local failure, notify the
        customer through cancellation, clear service state, and restore vehicle
        availability.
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
        # request with its own identifiers; never bind it to the active context.
        if performative == PROPOSE_PERFORMATIVE:
            if customer_id is not None and self._request_identity_valid(content, msg.sender):
                await self.refuse_customer(customer_id, request_content=content)
            self.set_next_state(TRANSPORT_BOOKED)
            return

        context = self.get_service_context()
        if not (
            context is not None
            and self.message_matches_service(content)
            and self._message_sender_matches_user(content, msg.sender)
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
            self.mark_service_failed(reason)
            self.discard_pending_movement()
            self.agent.remove_assigned_customer()
            self.clear_service_context()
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
            self.mark_service_failed(reason)
            await self.cancel_customer(
                customer_id,
                {"terminal_status": "failed", "failure_reason": reason},
            )
            self.agent.remove_assigned_customer()
            self.clear_service_context()
            self.agent.status = TRANSPORT_WAITING
            self.agent.set_available()
            self.set_next_state(TRANSPORT_WAITING)
            return

        # The user has physically reached the reserved vehicle.  This is the
        # real start of vehicle use, independent of whether the service leg has
        # positive or zero distance.
        if not self.start_service(self.agent.jid):
            self.set_next_state(TRANSPORT_BOOKED)
            return

        self.agent.add_customer_in_transport(
            customer_id=customer_id,
            origin=origin,
            dest=dest,
            service_id=self.get_service_context()["service_id"],
        )
        self.agent.remove_assigned_customer()

        try:
            distance, _, _ = await self.agent.move_to(dest)
            if not self.set_pending_movement("service", distance):
                raise RuntimeError("Unable to register sharing service movement.")

        except AlreadyInDestination:
            self.set_pending_movement("service", 0)
            self.complete_pending_movement()
            await self.inform_customer(
                customer_id=customer_id,
                status=CUSTOMER_IN_DEST,
            )
            self.mark_service_completed()
            self.agent.remove_customer_in_transport(customer_id)
            self.agent.increment_completed_assignments()
            self.clear_service_context()
            self.agent.status = TRANSPORT_WAITING
            self.agent.set_available()
            self.set_next_state(TRANSPORT_WAITING)
            return

        except PathRequestException:
            reason = "service_route_failed"
            self.mark_service_failed(reason)
            self.discard_pending_movement()
            await self.cancel_customer(
                customer_id,
                {"terminal_status": "failed", "failure_reason": reason},
            )
            self.agent.remove_customer_in_transport(customer_id)
            self.clear_service_context()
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
            self.mark_service_failed(reason)
            self.discard_pending_movement()
            await self.cancel_customer(
                customer_id,
                {"terminal_status": "failed", "failure_reason": reason},
            )
            self.agent.remove_customer_in_transport(customer_id)
            self.clear_service_context()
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
    customer.

    A matching customer cancellation mirrors local service failure, discards
    the incomplete movement, removes the onboard customer, clears service
    state, and restores vehicle availability.

    Physical arrival emits the pending ``phase="service"``
    ``movement_completed`` event. The customer is then informed with
    ``CUSTOMER_IN_DEST`` and the transport mirrors successful completion
    locally before returning directly to ``TRANSPORT_WAITING``.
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

        Missing onboard-customer or service context state triggers defensive
        recovery to ``TRANSPORT_WAITING``.

        While physical movement remains incomplete, competing valid booking
        proposals are refused and a matching cancellation from the active customer
        terminates the local service mirror.

        Confirmed physical arrival requires an existing pending movement. That
        movement is emitted as ``movement_completed`` before the customer receives
        ``CUSTOMER_IN_DEST``.

        The transport then mirrors customer-owned completion, removes onboard
        state, increments completed assignments, clears the service context,
        restores availability, and returns to waiting.

        Missing canonical movement at physical arrival is treated as
        ``service_movement_missing`` and propagated to the customer as a terminal
        cancellation.
        """
        customers = self.agent.get("current_customer") or {}
        context = self.get_service_context()
        if not customers or context is None:
            logger.warning(
                "Agent[{}]: Sharing transport is moving without an active service.".format(
                    self.agent.name
                )
            )
            if context is not None:
                customer_id = context.get("user_id")
                reason = "missing_active_customer"
                self.mark_service_failed(reason)
                self.discard_pending_movement()
                if customer_id is not None:
                    await self.cancel_customer(
                        customer_id,
                        {"terminal_status": "failed", "failure_reason": reason},
                    )
                self.clear_service_context()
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
                    if (
                        new_customer_id is not None
                        and self._request_identity_valid(content, msg.sender)
                    ):
                        await self.refuse_customer(
                            new_customer_id,
                            request_content=content,
                        )

                elif (
                    protocol == REQUEST_PROTOCOL
                    and performative == CANCEL_PERFORMATIVE
                    and self.message_matches_service(content)
                    and self._message_sender_matches_user(content, msg.sender)
                ):
                    reason = content.get("failure_reason") or "customer_cancelled_service"
                    self.mark_service_failed(reason)
                    self.discard_pending_movement()
                    self.agent.remove_customer_in_transport(customer_id)
                    self.clear_service_context()
                    self.agent.status = TRANSPORT_WAITING
                    self.agent.set_available()
                    self.set_next_state(TRANSPORT_WAITING)
                    return

            self.set_next_state(TRANSPORT_MOVING_TO_DESTINATION)
            return

        if not self.complete_pending_movement():
            reason = "service_movement_missing"
            self.mark_service_failed(reason)
            await self.cancel_customer(
                customer_id,
                {"terminal_status": "failed", "failure_reason": reason},
            )
            self.clear_service_context()
            self.agent.remove_customer_in_transport(customer_id)
            self.agent.status = TRANSPORT_WAITING
            self.agent.set_available()
            self.set_next_state(TRANSPORT_WAITING)
            return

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
        self.mark_service_completed()
        self.agent.remove_customer_in_transport(customer_id)
        self.agent.increment_completed_assignments()
        self.clear_service_context()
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

