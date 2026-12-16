from simfleet.metrics.servicemetrics import SingleAssignmentServiceMetricsMixin
import json

from loguru import logger
from spade.behaviour import State
from spade.message import Message

from simfleet.communications.protocol import (
    ACCEPT_PERFORMATIVE,
    INFORM_PERFORMATIVE,
    PROPOSE_PERFORMATIVE,
    REFUSE_PERFORMATIVE,
    REGISTER_PROTOCOL,
    REQUEST_PERFORMATIVE,
    REQUEST_PROTOCOL,
)

from simfleet.utils.abstractstrategies import FSMSimfleetBehaviour

from simfleet.utils.helpers import (
    AlreadyInDestination,
    PathRequestException,
)

from simfleet.utils.status import (
    CUSTOMER_IN_DEST,
    CUSTOMER_IN_TRANSPORT,
    TRANSPORT_IN_DEST,
    TRANSPORT_MOVING_TO_DESTINATION,
    TRANSPORT_WAITING,
    TRANSPORT_WAITING_FOR_STATION_APPROVAL,
)


# ==================================================================
# ---------------------- Strategy Behaviour ------------------------
# ==================================================================


class StationSharingStrategyBehaviour(SingleAssignmentServiceMetricsMixin, State):
    """
    Base SPADE State shared by the StationSharing transport FSM.

    The transport participates in a customer-owned station-based mobility
    service identified by ``service_id``.

    Its responsibilities include:

    - validating the direct trip request sent by the assigned customer;
    - maintaining a transport-side canonical service context;
    - mirroring customer-owned assignment;
    - emitting the public ``service_started`` milestone;
    - emitting the station-to-station vehicle ``movement_completed`` event;
    - requesting registration in the destination station;
    - handling transport-side completion or failure after station operations;
    - propagating canonical service identifiers to the customer and stations.

    Public ``service_assigned`` and final door-to-door ``service_completed`` /
    ``service_failed`` ownership belongs to the customer strategy.

    A successful vehicle registration at the destination station terminates
    the transport's participation but does not necessarily terminate the
    customer's complete service, because a final pedestrian leg may still
    remain.

    This class is an FSM State helper. State registration and transitions
    belong to FSMStationSharingStrategyBehaviour.
    """

    METRICS_MODALITY = "station_sharing"
    def _request_identity_valid(self, content, sender=None):
        """
        Validate a direct StationSharing trip request for this exact vehicle.

        The request must contain ``service_id``, ``modality``, ``user_id``, and
        ``transport_id``.

        Modality must be ``station_sharing`` and the requested transport must be
        this vehicle.

        When an XMPP sender is available, it must match ``user_id``. Optional
        ``customer_id`` must identify that same customer.

        Args:
            content: Decoded trip request.
            sender: Optional XMPP sender JID.

        Returns:
            bool: True when the request belongs to this vehicle and carries a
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
        Verify that the payload customer identity matches the XMPP sender.

        Returns:
            bool: True when both represent the same bare JID.
        """
        if not isinstance(content, dict) or content.get("user_id") is None:
            return False
        return self.agent.bare_jid(content.get("user_id")) == self.agent.bare_jid(sender)

    def _service_message_content(self, content=None):
        """
        Build an outgoing StationSharing message with active service identifiers.

        Args:
            content (dict | None): Additional message fields.

        Returns:
            dict: Payload extended with canonical service identifiers.

        Raises:
            ValueError: If no active StationSharing service context exists.
        """
        context = self.get_service_context()
        if context is None:
            raise ValueError(
                "Cannot build a station-sharing service message without an open context."
            )
        result = dict(content or {})
        result.update(self._service_event_details(context))
        return result

    async def on_start(self):
        logger.debug(
            "Strategy {} started in station-sharing transport [{}]".format(
                type(self).__name__,
                self.agent.name
            )
        )

    async def inform_customer(
        self,
        customer_id,
        performative,
        content
    ):
        """
        Send a correlated StationSharing service message to the active customer.

        Messages use REQUEST_PROTOCOL and the supplied performative. Canonical
        service identifiers from the active transport context are added to the
        outgoing payload.

        The method is used for both successful status notifications and failure
        notifications.

        Args:
            customer_id: StationSharing customer JID.
            performative: SPADE/FIPA performative to send.
            content (dict | None): Service-status or failure payload.
        """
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
            performative
        )

        content = dict(content or {})
        if content.get("status") == CUSTOMER_IN_DEST:
            content["location"] = self.agent.get_position()
        msg.body = json.dumps(
            self._service_message_content(content)
        )

        await self.send(
            msg
        )

    async def send_station_registration(
        self,
        station_id
    ):
        """
        Request registration of this StationSharing vehicle in a station.

        The request uses REGISTER_PROTOCOL / REQUEST_PERFORMATIVE and carries the
        vehicle name, JID, and fleet type.

        When a canonical service context is active, its service identifiers are
        also propagated so station interaction remains correlated with the current
        vehicle trip.

        The same helper is used for normal registration in the destination station
        and for recovery registration in the origin station after a route failure.

        Station registration is an operational infrastructure handshake and does
        not itself emit a canonical service event.

        Args:
            station_id: Target sharing-station JID.
        """
        content = {
            "name": self.agent.name,
            "jid": str(self.agent.jid),
            "fleet_type": self.agent.fleet_type,
        }
        context = self.get_service_context()
        if context is not None:
            content.update(self._service_event_details(context))

        msg = Message()

        msg.to = str(
            station_id
        )

        msg.set_metadata(
            "protocol",
            REGISTER_PROTOCOL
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
            "Agent[{}]: Requested registration in station [{}].".format(
                self.agent.name,
                station_id
            )
        )

    async def run(self):
        """
        Execute the concrete StationSharing transport FSM state.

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
#                  Station Transport Strategy                  #
#                                                              #
################################################################
class StationSharingWaitingState(
    StationSharingStrategyBehaviour
):
    """
    Wait for a direct station-to-station trip request from the customer
    assigned to this StationSharing vehicle.

    The incoming REQUEST_PROTOCOL / PROPOSE_PERFORMATIVE must identify this
    exact vehicle and carry a valid customer-owned StationSharing service
    context.

    A valid request creates the transport-side service mirror, mirrors the
    already public customer assignment, emits ``service_started``, stores the
    customer as onboard, and temporarily removes the vehicle's station
    registration before route execution.

    Successful route setup registers pending ``phase="service"`` movement and
    advances to ``TRANSPORT_MOVING_TO_DESTINATION``.

    If the vehicle is already at the destination station, an explicit
    zero-distance service movement is completed and station registration is
    requested immediately.

    A route-resolution failure marks the transport-side service failed and
    notifies the customer. When the origin station is known, the vehicle then
    attempts recovery by registering back in that station.

    Unexpected service errors terminate the transport through
    ``TRANSPORT_IN_DEST`` after canonical failure cleanup.
    """
    async def on_start(self):
        await super().on_start()
        self.agent.status = TRANSPORT_WAITING
        logger.debug("{} in Station Sharing Waiting State".format(self.agent.jid))

    async def run(self):
        """
        Validate and start one assigned StationSharing vehicle trip.

        Only a valid customer PROPOSE for this vehicle can start service.

        The state:

        1. establishes the transport-side service context;
        2. mirrors customer-owned assignment;
        3. emits ``service_started``;
        4. stores the customer as onboard;
        5. remembers origin and destination station identities;
        6. marks the vehicle as no longer registered in a station;
        7. requests physical movement to the destination station;
        8. registers that route as pending ``phase="service"`` movement.

        Successful setup enters ``TRANSPORT_MOVING_TO_DESTINATION``.

        AlreadyInDestination completes a zero-distance service movement and
        requests destination-station registration directly.

        PathRequestException marks the service failed and informs the customer.
        When an origin station is available, the vehicle attempts to restore its
        station registration there before becoming usable again.

        Other unexpected failures clear active service state and terminate this
        transport through ``TRANSPORT_IN_DEST``.
        """
        msg = await self.receive(timeout=60)
        if not msg:
            self.set_next_state(TRANSPORT_WAITING)
            return
        if msg.get_metadata("protocol") != REQUEST_PROTOCOL:
            self.set_next_state(TRANSPORT_WAITING)
            return
        if msg.get_metadata("performative") != PROPOSE_PERFORMATIVE:
            self.set_next_state(TRANSPORT_WAITING)
            return

        try:
            content = json.loads(msg.body)
        except (json.JSONDecodeError, TypeError):
            self.set_next_state(TRANSPORT_WAITING)
            return

        if not self._request_identity_valid(content, msg.sender):
            logger.warning(
                "Agent[{}]: Ignoring malformed station-sharing trip request from [{}].".format(
                    self.agent.name,
                    msg.sender,
                )
            )
            self.set_next_state(TRANSPORT_WAITING)
            return

        customer_id = content.get("customer_id") or content.get("user_id")
        origin = content.get("origin")
        dest = content.get("dest")
        destination_station = content.get("destination_station")
        if customer_id is None or dest is None or destination_station is None:
            self.set_next_state(TRANSPORT_WAITING)
            return

        context = self.get_or_create_service_context(
            service_id=content.get("service_id"),
            user_id=content.get("user_id"),
            transport_id=self.agent.jid,
            origin=origin,
            destination=dest,
            emit_requested=False,
        )
        if context is None:
            self.set_next_state(TRANSPORT_WAITING)
            return

        # Assignment is publicly owned by the customer after the origin station
        # supplies this vehicle.  The transport mirrors it and owns service start.
        self.mark_service_assigned(self.agent.jid)
        if not self.start_service(self.agent.jid):
            self.mark_service_failed("service_start_state_error")
            self.clear_service_context()
            self.set_next_state(TRANSPORT_WAITING)
            return

        self.agent.set_origin_station(self.agent.get_registration_fleet())
        self.agent.set_destination_station(destination_station)
        self.agent.add_customer_in_transport(
            customer_id=customer_id,
            origin=origin,
            dest=dest,
            service_id=self.get_service_context()["service_id"],
        )
        self.agent.set_registration(False)

        try:
            distance, _, _ = await self.agent.move_to(dest)
            if not self.set_pending_movement("service", distance):
                raise RuntimeError("Unable to register station-sharing service movement.")

        except AlreadyInDestination:
            self.set_pending_movement("service", 0)
            self.complete_pending_movement()
            await self.send_station_registration(destination_station)
            self.agent.status = TRANSPORT_WAITING_FOR_STATION_APPROVAL
            self.set_next_state(TRANSPORT_WAITING_FOR_STATION_APPROVAL)
            return

        except PathRequestException:
            logger.error(
                "Agent[{}]: Could not calculate path to destination station [{}].".format(
                    self.agent.name,
                    destination_station,
                )
            )
            reason = "service_route_failed"
            self.mark_service_failed(reason)
            self.discard_pending_movement()
            await self.inform_customer(
                customer_id,
                REFUSE_PERFORMATIVE,
                {
                    "reason": "path_unavailable",
                    "failure_reason": reason,
                    "station": destination_station,
                },
            )

            origin_station = self.agent.get_origin_station()
            if origin_station is not None:
                # The bike never started the physical service movement.
                # Restore it to the station from which it was picked.
                self.agent.set_destination_station(origin_station)

                await self.send_station_registration(origin_station)

                self.agent.status = TRANSPORT_WAITING_FOR_STATION_APPROVAL
                self.set_next_state(TRANSPORT_WAITING_FOR_STATION_APPROVAL)
                return

            return

        except Exception as exc:
            logger.error(
                "Agent[{}]: Unexpected station-sharing service error: {}".format(
                    self.agent.name,
                    exc,
                )
            )
            reason = "service_unexpected_error"
            self.mark_service_failed(reason)
            self.discard_pending_movement()
            await self.inform_customer(
                customer_id,
                REFUSE_PERFORMATIVE,
                {"failure_reason": reason, "reason": reason},
            )
            self.agent.remove_customer_in_transport(customer_id)
            self.clear_service_context()
            self.agent.status = TRANSPORT_IN_DEST
            self.set_next_state(TRANSPORT_IN_DEST)
            return

        await self.inform_customer(
            customer_id,
            INFORM_PERFORMATIVE,
            {
                "status": CUSTOMER_IN_TRANSPORT,
                "transport_id": str(self.agent.jid),
            },
        )
        self.agent.status = TRANSPORT_MOVING_TO_DESTINATION
        self.set_next_state(TRANSPORT_MOVING_TO_DESTINATION)


class StationSharingMovingToDestinationState(
    StationSharingStrategyBehaviour
):
    """
    Monitor the active station-to-station vehicle movement.

    MovableMixin performs physical movement while this state waits for arrival
    at the configured destination station.

    Confirmed arrival requires the pending ``phase="service"`` movement to be
    completed successfully before station registration is requested.

    The transport does not become available merely because it has physically
    reached the destination coordinates. It must first register successfully
    in the destination station.

    Missing active-customer state, missing service context, missing movement
    correlation, or missing destination-station identity follow the existing
    failure recovery paths and may terminate the transport through
    ``TRANSPORT_IN_DEST``.
    """
    async def on_start(self):
        await super().on_start()
        self.agent.status = TRANSPORT_MOVING_TO_DESTINATION
        logger.debug("{} moving to destination station".format(self.agent.jid))

    async def run(self):
        """
        Monitor physical StationSharing movement until station arrival.

        Missing active-customer or canonical service state triggers defensive
        recovery through ``TRANSPORT_IN_DEST``.

        While movement remains incomplete, the FSM stays in
        ``TRANSPORT_MOVING_TO_DESTINATION``.

        Physical arrival must successfully emit the pending canonical
        ``movement_completed`` event.

        Missing movement correlation fails the service with
        ``service_movement_missing``.

        A valid destination-station identifier is also required. When present, the
        vehicle requests station registration and advances to
        ``TRANSPORT_WAITING_FOR_STATION_APPROVAL``.

        Missing destination-station state is treated as terminal
        ``destination_station_missing`` failure.
        """
        current_customers = self.agent.get("current_customer") or {}
        context = self.get_service_context()
        if not current_customers or context is None:
            if context is not None:
                self.mark_service_failed("missing_active_customer")
                self.discard_pending_movement()
                self.clear_service_context()
            self.agent.status = TRANSPORT_IN_DEST
            self.set_next_state(TRANSPORT_IN_DEST)
            return

        customer_id = next(iter(current_customers))
        if not self.agent.is_in_destination():
            self.set_next_state(TRANSPORT_MOVING_TO_DESTINATION)
            await self.agent.sleep(1)
            return

        if not self.complete_pending_movement():
            reason = "service_movement_missing"
            self.mark_service_failed(reason)
            await self.inform_customer(
                customer_id,
                REFUSE_PERFORMATIVE,
                {"failure_reason": reason, "reason": reason},
            )
            self.clear_service_context()
            self.agent.remove_customer_in_transport(customer_id)
            self.agent.status = TRANSPORT_IN_DEST
            self.set_next_state(TRANSPORT_IN_DEST)
            return

        destination_station = self.agent.get_destination_station()
        if destination_station is None:
            reason = "destination_station_missing"
            self.mark_service_failed(reason)
            await self.inform_customer(
                customer_id,
                REFUSE_PERFORMATIVE,
                {"failure_reason": reason, "reason": reason},
            )
            self.clear_service_context()
            self.agent.remove_customer_in_transport(customer_id)
            self.agent.status = TRANSPORT_IN_DEST
            self.set_next_state(TRANSPORT_IN_DEST)
            return

        await self.send_station_registration(destination_station)
        self.agent.status = TRANSPORT_WAITING_FOR_STATION_APPROVAL
        self.set_next_state(TRANSPORT_WAITING_FOR_STATION_APPROVAL)


class StationSharingWaitingForStationApprovalState(
    StationSharingStrategyBehaviour
):
    """
    Wait for the target station to accept or refuse vehicle registration.

    The target station may represent either:

    - the normal destination station after successful physical service
      movement; or
    - the original station during recovery from a route failure that occurred
      before the vehicle could complete its service movement.

    Normal destination ACCEPT registers the vehicle, informs the customer that
    the vehicle reached the destination station, marks transport-side
    participation completed, clears local service state, and returns the
    transport to ``TRANSPORT_WAITING``.

    Recovery ACCEPT restores the failed vehicle to its origin station, clears
    the already-failed service context, and returns it to
    ``TRANSPORT_WAITING`` without emitting a second customer terminal message.

    Registration REFUSE represents station-operation failure. The customer is
    informed and the transport enters terminal ``TRANSPORT_IN_DEST``.

    Timeouts, unrelated protocols, wrong station senders, and unsupported
    performatives keep the transport waiting for station approval.
    """
    async def on_start(self):
        await super().on_start()
        self.agent.status = TRANSPORT_WAITING_FOR_STATION_APPROVAL
        logger.debug("{} waiting for destination station approval".format(self.agent.jid))

    async def run(self):
        """
        Resolve station registration for normal completion or route-failure
        recovery.

        A service context already marked failed identifies origin-station recovery.

        The active registration target must exist and station responses must use
        REGISTER_PROTOCOL and originate from that exact station.

        On ACCEPT:

        - station registration state is restored;
        - a failed recovery service clears its customer and service state and
          returns directly to waiting;
        - a normal service informs the customer with ``CUSTOMER_IN_DEST``, mirrors
          transport-side completion, increments completed assignments, clears
          station/service state, and returns to waiting.

        On REFUSE, the transport records ``station_operation_failed``, informs the
        customer with ``failure_operation="drop"``, clears active service state,
        and enters terminal ``TRANSPORT_IN_DEST``.
        """
        context = self.get_service_context()
        recovering_failed_service = (
            context is not None
            and context.get("terminal_status") == "failed"
        )

        destination_station = self.agent.get_destination_station()
        if destination_station is None:
            self.agent.status = TRANSPORT_IN_DEST
            self.set_next_state(TRANSPORT_IN_DEST)
            return

        msg = await self.receive(timeout=60)
        if not msg:
            self.set_next_state(TRANSPORT_WAITING_FOR_STATION_APPROVAL)
            return
        if msg.get_metadata("protocol") != REGISTER_PROTOCOL:
            self.set_next_state(TRANSPORT_WAITING_FOR_STATION_APPROVAL)
            return
        if not self.agent.is_same_jid(msg.sender, destination_station):
            self.set_next_state(TRANSPORT_WAITING_FOR_STATION_APPROVAL)
            return

        current_customers = self.agent.get("current_customer") or {}
        if not current_customers:
            self.agent.status = TRANSPORT_IN_DEST
            self.set_next_state(TRANSPORT_IN_DEST)
            return
        customer_id = next(iter(current_customers))
        performative = msg.get_metadata("performative")

        if performative == ACCEPT_PERFORMATIVE:
            try:
                content = json.loads(msg.body)
            except (json.JSONDecodeError, TypeError):
                content = None

            self.agent.configure_registration(destination_station, False)
            self.agent.set_registration(True, content)

            if recovering_failed_service:
                self.agent.remove_customer_in_transport(customer_id)

                self.agent.clear_origin_station()
                self.agent.clear_destination_station()

                self.clear_service_context()

                self.agent.status = TRANSPORT_WAITING
                self.set_next_state(TRANSPORT_WAITING)

                logger.info(
                    "Agent[{}]: Restored to origin station [{}] "
                    "after failed service route.".format(
                        self.agent.name,
                        destination_station,
                    )
                )
                return

            await self.inform_customer(
                customer_id,
                INFORM_PERFORMATIVE,
                {
                    "status": CUSTOMER_IN_DEST,
                    "station": destination_station,
                    "station_id": destination_station,
                    "transport_id": str(self.agent.jid),
                },
            )

            self.mark_service_completed()
            self.agent.remove_customer_in_transport(customer_id)
            self.agent.increment_completed_assignments()
            self.agent.clear_origin_station()
            self.agent.clear_destination_station()
            self.clear_service_context()
            self.agent.status = TRANSPORT_WAITING
            self.set_next_state(TRANSPORT_WAITING)
            logger.info(
                "Agent[{}]: Registered successfully in destination station [{}].".format(
                    self.agent.name,
                    destination_station,
                )
            )
            return

        if performative == REFUSE_PERFORMATIVE:
            self.mark_service_failed("station_operation_failed")
            await self.inform_customer(
                customer_id,
                REFUSE_PERFORMATIVE,
                {
                    "reason": "no_slots_available",
                    "failure_reason": "station_operation_failed",
                    "failure_operation": "drop",
                    "station": destination_station,
                    "station_id": destination_station,
                    "transport_id": str(self.agent.jid),
                },
            )
            self.agent.remove_customer_in_transport(customer_id)
            self.clear_service_context()
            self.agent.status = TRANSPORT_IN_DEST
            self.set_next_state(TRANSPORT_IN_DEST)
            logger.warning(
                "Agent[{}]: Destination station [{}] is full.".format(
                    self.agent.name,
                    destination_station,
                )
            )
            return

        self.set_next_state(TRANSPORT_WAITING_FOR_STATION_APPROVAL)


class StationSharingInDestinationState(
    StationSharingStrategyBehaviour
):
    """
    Terminal unsuccessful state of the StationSharing transport FSM.

    The normal successful path never terminates here; successful destination
    registration returns the vehicle to ``TRANSPORT_WAITING``.

    This state is reached when the vehicle cannot safely recover from a
    service, movement, or station-registration failure.

    Entering the state marks the transport as ``TRANSPORT_IN_DEST`` for
    diagnostic compatibility.

    ``run()`` stops the transport agent permanently under the current failure
    policy.
    """
    async def on_start(self):
        await super().on_start()

        self.agent.status = TRANSPORT_IN_DEST

        logger.warning(
            "Agent[{}]: Station-sharing transport "
            "finished with an unsuccessful trip.".format(
                self.agent.name
            )
        )

    async def run(self):
        """
        Stop the StationSharing transport after an unrecoverable trip failure.
        """
        await self.agent.stop()


class FSMStationSharingStrategyBehaviour(
    FSMSimfleetBehaviour
):
    """
    Finite-state operational strategy for a StationSharing transport.

    The FSM contains four states:

    ``TRANSPORT_WAITING``
        Receive the assigned customer's direct station-to-station trip request,
        emit service start, and initialize movement.

    ``TRANSPORT_MOVING_TO_DESTINATION``
        Monitor physical vehicle movement and request registration after
        destination-station arrival.

    ``TRANSPORT_WAITING_FOR_STATION_APPROVAL``
        Resolve either normal destination registration or origin-station
        recovery after a failed route.

    ``TRANSPORT_IN_DEST``
        Terminal unsuccessful state that stops an unrecoverable transport.

    Successful vehicle participation does not terminate the FSM. Instead,
    destination-station acceptance returns the vehicle to
    ``TRANSPORT_WAITING`` for future assignments.

    The customer owns public assignment and final door-to-door terminal events.
    The vehicle owns public ``service_started`` and station-to-station
    ``movement_completed``.

    Generic FSM lifecycle instrumentation is inherited from
    FSMSimfleetBehaviour.
    """
    def setup(self):

        self.add_state(
            TRANSPORT_WAITING,
            StationSharingWaitingState(),
            initial=True
        )

        self.add_state(
            TRANSPORT_MOVING_TO_DESTINATION,
            StationSharingMovingToDestinationState()
        )

        self.add_state(
            TRANSPORT_WAITING_FOR_STATION_APPROVAL,
            StationSharingWaitingForStationApprovalState()
        )

        self.add_state(
            TRANSPORT_IN_DEST,
            StationSharingInDestinationState()
        )

        self.add_transition(
            TRANSPORT_WAITING,
            TRANSPORT_WAITING
        )

        self.add_transition(
            TRANSPORT_WAITING,
            TRANSPORT_MOVING_TO_DESTINATION
        )

        self.add_transition(
            TRANSPORT_WAITING,
            TRANSPORT_WAITING_FOR_STATION_APPROVAL
        )

        self.add_transition(
            TRANSPORT_WAITING,
            TRANSPORT_IN_DEST
        )

        self.add_transition(
            TRANSPORT_MOVING_TO_DESTINATION,
            TRANSPORT_MOVING_TO_DESTINATION
        )

        self.add_transition(
            TRANSPORT_MOVING_TO_DESTINATION,
            TRANSPORT_WAITING_FOR_STATION_APPROVAL
        )

        self.add_transition(
            TRANSPORT_MOVING_TO_DESTINATION,
            TRANSPORT_IN_DEST
        )

        self.add_transition(
            TRANSPORT_WAITING_FOR_STATION_APPROVAL,
            TRANSPORT_WAITING_FOR_STATION_APPROVAL
        )

        self.add_transition(
            TRANSPORT_WAITING_FOR_STATION_APPROVAL,
            TRANSPORT_WAITING
        )

        self.add_transition(
            TRANSPORT_WAITING_FOR_STATION_APPROVAL,
            TRANSPORT_IN_DEST
        )
