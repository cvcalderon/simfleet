from simfleet.common.lib.customers.strategyprofiles import StrategyProfile
from simfleet.common.lib.customers.models.pedestrian import PedestrianAgent
from simfleet.common.mixins.customer.sharing import SharingMixin
from simfleet.communications.protocol import QUERY_PROTOCOL

import json

from loguru import logger
from spade.message import Message

from simfleet.common.lib.customers.models.sharingcustomer import SharingCustomerStrategyBehaviour

from simfleet.utils.abstractstrategies import FSMSimfleetBehaviour

from simfleet.communications.protocol import (
    INFORM_PERFORMATIVE,
    ACCEPT_PERFORMATIVE,
    REFUSE_PERFORMATIVE,
    CANCEL_PERFORMATIVE,
    REQUEST_PROTOCOL,
    REQUEST_PERFORMATIVE,
    PROPOSE_PERFORMATIVE,
)
from simfleet.utils.status import (
    CUSTOMER_WAITING,
    CUSTOMER_WAITING_FOR_APPROVAL,
    CUSTOMER_MOVING_TO_TRANSPORT,
    CUSTOMER_IN_TRANSPORT,
    CUSTOMER_IN_DEST,
)
from simfleet.utils.helpers import (
    PathRequestException,
    AlreadyInDestination,
)


# ==================================================================
# -------------------- Operational helpers -------------------------
# ==================================================================

async def _cancel_transport_booking(
    behaviour,
    transport_id
):
    """
    Cancel the current Sharing booking attempt.

    REQUEST_PROTOCOL / CANCEL_PERFORMATIVE propagates the same service
    identifiers and any recorded failure reason to the selected vehicle.

    Args:
        behaviour: Concrete sharing state performing this operation.
        transport_id: Sharing transport JID.

    """
    if transport_id is None:
        return

    msg = Message()

    msg.to = str(transport_id)

    msg.set_metadata(
        "protocol",
        REQUEST_PROTOCOL
    )

    msg.set_metadata(
        "performative",
        CANCEL_PERFORMATIVE
    )

    content = behaviour._service_message_content(
        {
            "customer_id": str(behaviour.agent.jid),
            "terminal_status": "failed",
        },
        transport_id=transport_id,
    )
    context = behaviour.get_service_context()
    if context is not None and context.get("failure_reason") is not None:
        content["failure_reason"] = context.get("failure_reason")
    msg.body = json.dumps(content)

    logger.info(
        "Customer [{}]: Cancelling booking "
        "with sharing transport [{}].".format(
            behaviour.agent.name,
            transport_id
        )
    )

    await behaviour.send(msg)


async def _inform_transport_arrival(behaviour):
    """
    Inform the reserved Sharing vehicle that the customer reached it.

    The message uses REQUEST_PROTOCOL / INFORM_PERFORMATIVE and carries
    ``status=CUSTOMER_IN_TRANSPORT``.

    This notification ends the pedestrian approach from the customer's
    perspective and allows the Sharing transport to emit the public
    ``service_started`` milestone.

    The method itself does not emit ``service_started``.

    Args:
        behaviour: Concrete sharing state performing this operation.
    """
    transport_id = (
        behaviour.agent.get_sharing_transport_id()
    )

    if transport_id is None:
        logger.warning(
            "Customer [{}]: Cannot inform arrival "
            "without a current transport.".format(
                behaviour.agent.name
            )
        )
        return

    msg = Message()

    msg.to = str(transport_id)

    msg.set_metadata(
        "protocol",
        REQUEST_PROTOCOL
    )

    msg.set_metadata(
        "performative",
        INFORM_PERFORMATIVE
    )

    msg.body = json.dumps(
        behaviour._service_message_content(
            {
                "customer_id": str(behaviour.agent.jid),
                "status": CUSTOMER_IN_TRANSPORT,
            },
            transport_id=transport_id,
        )
    )

    logger.info(
        "Customer [{}]: Arrived at sharing transport [{}].".format(
            behaviour.agent.name,
            transport_id
        )
    )

    await behaviour.send(msg)


async def _fail_and_stop(behaviour, failure_reason):
    """
    Emit the terminal Sharing failure, clear transient customer state, and
    stop the customer agent.

    Any pending movement is discarded before ``service_failed`` is emitted.
    The service context, pending booking, selected Sharing vehicle, and
    candidate cache are then cleared.

    Args:
        behaviour: Concrete sharing state performing this operation.
        failure_reason (str): Canonical failure reason.

    """
    behaviour.discard_pending_movement()
    behaviour.fail_service(failure_reason)
    behaviour.clear_service_context()
    behaviour.agent.clear_sharing_pending_transport()
    behaviour.agent.clear_sharing_transport()
    behaviour.agent.clear_sharing_transport_candidates()
    await behaviour.agent.stop()


class SharingCustomerWaitingState(SharingCustomerStrategyBehaviour):
    """
    Discover and select a usable free-floating Sharing transport.

    FleetManager discovery is treated as operational bootstrap. No canonical
    user service is created while no Sharing FleetManager is available.

    Once at least one FleetManager can receive a candidate query, the customer
    creates or reuses its canonical service context and emits
    ``service_requested`` exactly once.

    Candidate responses from multiple FleetManagers are correlated through the
    same ``service_id`` and merged by transport JID. Candidates are then
    filtered by pedestrian reachability and the nearest remaining vehicle is
    selected for booking.

    Candidate exhaustion after the service has started is terminal and emits
    ``service_failed`` through the common failure path.

    A selected vehicle is stored as the pending transport and execution
    advances to ``CUSTOMER_WAITING_FOR_APPROVAL``.
    """

    METRICS_MODALITY = "sharing"


    async def on_start(self):
        """Set the customer status before candidate discovery."""
        await super().on_start()
        self.agent.status = CUSTOMER_WAITING
        logger.debug(
            "Agent[{}]: The sharing customer is waiting.".format(
                self.agent.name
            )
        )

    async def run(self):
        """
        Discover FleetManagers, gather Sharing candidates, and select one vehicle.

        Absence of FleetManagers does not create a canonical service. The customer
        retries discovery after an operational delay.

        Once candidate querying can begin, ``service_requested`` is emitted through
        the persistent service context. Responses are accepted only when their
        protocol, performative, request type, and service identifiers match the
        open Sharing request.

        Candidate vehicles are deduplicated by JID, filtered by
        ``can_walk()``, and the nearest remaining candidate is selected.

        When no usable candidate remains, the service fails terminally and the
        customer agent stops.

        A selected candidate receives the booking request and the FSM advances to
        ``CUSTOMER_WAITING_FOR_APPROVAL``.
        """
        # Fleet discovery is operational.  Do not create a user service until
        # there is a FleetManager to which a candidate request can be sent.
        if not self.agent.get_fleetmanagers():
            logger.info(
                "Agent[{}]: Looking for sharing fleet managers.".format(
                    self.agent.name
                )
            )
            fleetmanagers = await self.agent.get_list_agent_position(
                self.agent.fleet_type,
                self.agent.get_fleetmanagers(),
            )
            self.agent.set_fleetmanagers(fleetmanagers)
            if not fleetmanagers:
                await self.agent.sleep(5)
            self.set_next_state(CUSTOMER_WAITING)
            return

        # Request candidates only when the local retry set is empty.  The
        # service context survives refusals, so a retry never creates a second
        # service_id.
        if not self.agent.get_sharing_transport_candidates():
            context = self.get_or_create_service_context(
                user_id=self.agent.jid,
                origin=self.agent.get_position(),
                destination=self.agent.customer_dest,
                emit_requested=True,
            )
            if context is None:
                await _fail_and_stop(self, "service_context_error")
                return

            fleetmanagers = self.agent.get_fleetmanagers() or {}
            for fleetmanager_id in fleetmanagers.keys():
                await self.request_transport_candidates(fleetmanager_id)

            candidates = {}
            responses = 0

            while responses < len(fleetmanagers):
                msg = await self.receive(timeout=5)
                if not msg:
                    break

                protocol = msg.get_metadata("protocol")
                performative = msg.get_metadata("performative")
                if (
                    protocol != REQUEST_PROTOCOL
                    or performative != INFORM_PERFORMATIVE
                ):
                    continue
                try:
                    content = json.loads(msg.body)
                except (json.JSONDecodeError, TypeError):
                    logger.warning(
                        "Agent[{}]: Invalid sharing candidates response.".format(
                            self.agent.name
                        )
                    )
                    continue
                if content.get("request_type") != "sharing_candidates":
                    continue
                if not self.message_matches_service(content):
                    logger.warning(
                        "Agent[{}]: Ignoring stale sharing candidate response from [{}].".format(
                            self.agent.name,
                            msg.sender,
                        )
                    )
                    continue

                responses += 1
                vehicles = content.get("vehicles", [])
                if not isinstance(vehicles, list):
                    continue
                for vehicle in vehicles:
                    if not isinstance(vehicle, dict):
                        continue
                    vehicle_id = vehicle.get("jid")
                    position = vehicle.get("position")
                    if vehicle_id is None or position is None:
                        continue
                    candidates[str(vehicle_id)] = vehicle

            self.agent.set_sharing_transport_candidates(list(candidates.values()))
            if not self.agent.get_sharing_transport_candidates():
                logger.info(
                    "Agent[{}]: No sharing transports are available for the request.".format(
                        self.agent.name
                    )
                )
                await _fail_and_stop(self, "no_usable_candidate")
                return

        valid_candidates = []
        for candidate in self.agent.get_sharing_transport_candidates():
            position = candidate.get("position")
            if position is None:
                continue
            if self.agent.can_walk(position):
                valid_candidates.append(candidate)

        self.agent.set_sharing_transport_candidates(valid_candidates)
        if not valid_candidates:
            logger.info(
                "Agent[{}]: No sharing transport is reachable on foot.".format(
                    self.agent.name
                )
            )
            await _fail_and_stop(self, "no_usable_candidate")
            return

        selected_transport = self.select_transport()
        if selected_transport is None:
            await _fail_and_stop(self, "no_usable_candidate")
            return

        transport_id = selected_transport.get("jid")
        if transport_id is None:
            self.agent.remove_sharing_transport_candidate(transport_id)
            await _fail_and_stop(self, "no_usable_candidate")
            return

        logger.info(
            "Agent[{}]: Selected sharing transport [{}].".format(
                self.agent.name,
                transport_id,
            )
        )
        self.agent.set_sharing_pending_transport(selected_transport)
        await self.request_transport_booking(selected_transport)
        self.agent.status = CUSTOMER_WAITING_FOR_APPROVAL
        self.set_next_state(CUSTOMER_WAITING_FOR_APPROVAL)
        return

    async def request_transport_candidates(
        self,
        fleetmanager_id
    ):
        """
        Request available free-floating Sharing vehicles from one FleetManager.

        The request carries the open service identifiers, customer ID, current
        origin, and optionally ``max_walking_distance``.

        Args:
            fleetmanager_id: FleetManager JID receiving the candidate query.

        Raises:
            ValueError: If no Sharing service context is open.
        """
        context = self.get_service_context()
        if context is None:
            raise ValueError("Cannot request sharing candidates without an open service context.")

        content = self._service_message_content(
            {
                "request_type": "sharing_candidates",
                "customer_id": str(self.agent.jid),
                "origin": self.agent.get_position(),
            }
        )

        if self.agent.max_walking_dist is not None:
            content["max_walking_distance"] = (
                self.agent.max_walking_dist
            )

        msg = Message()

        msg.to = str(fleetmanager_id)

        msg.set_metadata(
            "protocol",
            REQUEST_PROTOCOL
        )

        msg.set_metadata(
            "performative",
            REQUEST_PERFORMATIVE
        )

        msg.body = json.dumps(content)

        logger.debug(
            "Customer [{}]: Requesting sharing candidates "
            "from fleet manager [{}].".format(
                self.agent.name,
                fleetmanager_id
            )
        )

        await self.send(msg)

    def select_transport(self):
        """
        Select the nearest candidate remaining after customer-side filtering.

        Candidates are ordered by their precomputed ``distance`` field.

        Returns:
            dict | None: Selected Sharing transport candidate.
        """
        candidates = (
            self.agent.get_sharing_transport_candidates()
        )

        if not candidates:
            return None

        return min(
            candidates,
            key=lambda candidate: candidate["distance"]
        )

    async def request_transport_booking(
        self,
        transport
    ):
        """
        Request booking of one selected free-floating Sharing vehicle.

        The current protocol represents the customer booking request as
        REQUEST_PROTOCOL / PROPOSE_PERFORMATIVE.

        The payload carries the shared service identifiers together with customer
        origin and final destination.

        Args:
            transport (dict): Selected candidate containing at least its JID.
        """
        transport_id = transport.get("jid")

        if transport_id is None:
            logger.warning(
                "Customer [{}]: Cannot book transport "
                "without a jid.".format(
                    self.agent.name
                )
            )
            return

        context = self.get_service_context()
        if context is None:
            logger.warning(
                "Customer [{}]: Cannot book a sharing transport without an open service.".format(
                    self.agent.name
                )
            )
            return

        content = self._service_message_content(
            {
                "customer_id": str(self.agent.jid),
                "origin": context.get("origin"),
                "dest": self.agent.customer_dest,
            },
            transport_id=transport_id,
        )

        msg = Message()

        msg.to = str(transport_id)

        msg.set_metadata(
            "protocol",
            REQUEST_PROTOCOL
        )

        msg.set_metadata(
            "performative",
            PROPOSE_PERFORMATIVE
        )

        msg.body = json.dumps(content)

        logger.info(
            "Customer [{}]: Requesting booking "
            "of sharing transport [{}].".format(
                self.agent.name,
                transport_id
            )
        )

        await self.send(msg)


class SharingCustomerWaitingForApprovalState(
    SharingCustomerStrategyBehaviour
):
    """
    Resolve the selected Sharing vehicle's booking response.

    Only responses from the currently pending transport are considered.
    Protocol, performative, canonical service identifiers, payload transport
    ID, and XMPP sender must all match the open request.

    A matching REFUSE_PERFORMATIVE removes only that candidate. When other
    candidates remain, the customer returns to ``CUSTOMER_WAITING`` and retries
    another vehicle while preserving the same logical ``service_id``.

    A matching ACCEPT_PERFORMATIVE emits the unique public
    ``service_assigned`` milestone, stores the accepted Sharing vehicle, and
    begins pedestrian movement toward its reported position.

    Successful walking setup advances to
    ``CUSTOMER_MOVING_TO_TRANSPORT``.

    If the customer is already at the vehicle, an explicit zero-distance
    walking approach is emitted, the transport is immediately informed of
    customer arrival, and execution advances directly to
    ``CUSTOMER_IN_TRANSPORT``.

    Walking-route and unexpected setup failures terminate the Sharing service.
    """

    METRICS_MODALITY = "sharing"


    async def on_start(self):
        """Set the status while awaiting the selected vehicle booking response."""
        await super().on_start()
        self.agent.status = CUSTOMER_WAITING_FOR_APPROVAL
        logger.debug(
            "Agent[{}]: Waiting for sharing transport booking approval.".format(
                self.agent.name
            )
        )

    async def run(self):
        """
        Process acceptance or refusal of the current Sharing booking attempt.

        Timeouts, unrelated protocols, responses from another transport, malformed
        JSON, unsupported performatives, and stale service identifiers leave the
        current booking unresolved.

        A valid refusal removes the pending vehicle. If other candidates remain,
        the FSM returns to ``CUSTOMER_WAITING`` without clearing the service
        context, allowing the next candidate to be tried with the same
        ``service_id``.

        A valid acceptance emits ``service_assigned`` exactly once and stores the
        selected transport. Pedestrian movement to that vehicle is registered as
        canonical ``phase="approach"`` with ``movement_mode="walking"``.

        AlreadyInDestination emits an explicit zero-distance approach and enters
        ``CUSTOMER_IN_TRANSPORT`` directly after notifying the vehicle.

        Route or unexpected approach errors emit ``service_failed``, cancel the
        accepted booking, clear transient Sharing state, and stop the customer.
        """
        pending_transport = self.agent.get_sharing_pending_transport()
        if pending_transport is None:
            logger.warning(
                "Agent[{}]: Waiting for approval without a pending transport.".format(
                    self.agent.name
                )
            )
            await _fail_and_stop(self, "missing_pending_candidate")
            return

        pending_transport_id = self.agent.get_sharing_pending_transport_id()
        msg = await self.receive(timeout=60)
        if not msg:
            self.set_next_state(CUSTOMER_WAITING_FOR_APPROVAL)
            return

        if msg.get_metadata("protocol") != REQUEST_PROTOCOL:
            self.set_next_state(CUSTOMER_WAITING_FOR_APPROVAL)
            return
        if self.agent.bare_jid(msg.sender) != self.agent.bare_jid(pending_transport_id):
            logger.debug(
                "Agent[{}]: Ignoring booking response from transport [{}].".format(
                    self.agent.name,
                    msg.sender,
                )
            )
            self.set_next_state(CUSTOMER_WAITING_FOR_APPROVAL)
            return

        try:
            content = json.loads(msg.body)
        except (json.JSONDecodeError, TypeError):
            logger.warning(
                "Agent[{}]: Invalid booking response from transport [{}].".format(
                    self.agent.name,
                    pending_transport_id,
                )
            )
            self.set_next_state(CUSTOMER_WAITING_FOR_APPROVAL)
            return

        performative = msg.get_metadata("performative")
        if performative not in (ACCEPT_PERFORMATIVE, REFUSE_PERFORMATIVE):
            self.set_next_state(CUSTOMER_WAITING_FOR_APPROVAL)
            return

        if not (
            self._request_identity_matches(content)
            and self._message_sender_matches_transport(content, msg.sender)
            and self.agent.bare_jid(content.get("transport_id"))
            == self.agent.bare_jid(pending_transport_id)
        ):
            logger.warning(
                "Agent[{}]: Ignoring stale or malformed sharing booking response from [{}].".format(
                    self.agent.name,
                    msg.sender,
                )
            )
            self.set_next_state(CUSTOMER_WAITING_FOR_APPROVAL)
            return

        if performative == REFUSE_PERFORMATIVE:
            logger.info(
                "Agent[{}]: Sharing transport [{}] refused the booking.".format(
                    self.agent.name,
                    pending_transport_id,
                )
            )
            self.agent.remove_sharing_transport_candidate(pending_transport_id)
            self.agent.clear_sharing_pending_transport()
            if not self.agent.get_sharing_transport_candidates():
                await _fail_and_stop(self, "no_usable_candidate")
                return
            self.agent.status = CUSTOMER_WAITING
            self.set_next_state(CUSTOMER_WAITING)
            return

        # ACCEPT: the validated booking is the unique assignment milestone for
        # this free-floating service.
        if not self.assign_service(pending_transport_id):
            await _fail_and_stop(self, "assignment_state_error")
            return

        logger.info(
            "Agent[{}]: Sharing transport [{}] accepted the booking.".format(
                self.agent.name,
                pending_transport_id,
            )
        )
        transport = dict(pending_transport)
        position = content.get("position")
        if position is not None:
            transport["position"] = position
        self.agent.set_sharing_transport(transport)
        self.agent.clear_sharing_pending_transport()

        try:
            distance, _, _ = await self.go_to_transport()
            if not self.set_pending_movement(
                "approach",
                distance,
                extra_details={"movement_mode": "walking"},
            ):
                raise RuntimeError("Unable to register sharing approach movement.")

        except AlreadyInDestination:
            self.set_pending_movement(
                "approach",
                0,
                extra_details={"movement_mode": "walking"},
            )
            self.complete_pending_movement()
            self.agent.clear_sharing_transport_candidates()
            await _inform_transport_arrival(self)
            self.agent.status = CUSTOMER_IN_TRANSPORT
            self.set_next_state(CUSTOMER_IN_TRANSPORT)
            return

        except PathRequestException:
            reason = "approach_route_failed"
            self.fail_service(reason)
            await _cancel_transport_booking(self, pending_transport_id)
            self.discard_pending_movement()
            self.clear_service_context()
            self.agent.clear_sharing_transport()
            self.agent.clear_sharing_transport_candidates()
            await self.agent.stop()
            return

        except Exception as e:
            logger.error(
                "Unexpected error in sharing customer [{}]: {}".format(
                    self.agent.name,
                    e,
                )
            )
            reason = "approach_unexpected_error"
            self.fail_service(reason)
            await _cancel_transport_booking(self, pending_transport_id)
            self.discard_pending_movement()
            self.clear_service_context()
            self.agent.clear_sharing_transport()
            self.agent.clear_sharing_transport_candidates()
            await self.agent.stop()
            return

        self.agent.clear_sharing_transport_candidates()
        self.agent.status = CUSTOMER_MOVING_TO_TRANSPORT
        self.set_next_state(CUSTOMER_MOVING_TO_TRANSPORT)
        return

    async def go_to_transport(self):
        """
        Start pedestrian movement toward the currently reserved Sharing vehicle.

        The target vehicle and its last known position come from the customer's
        active Sharing transport context.

        Returns:
            tuple: Result returned by the customer's ``move_to()`` operation.

        Raises:
            RuntimeError: If no current Sharing transport or position is known.
        """
        transport_id = (
            self.agent.get_sharing_transport_id()
        )

        transport_position = (
            self.agent.get_sharing_transport_position()
        )

        if (
            transport_id is None
            or transport_position is None
        ):
            raise RuntimeError(
                "No current sharing transport is available to walk to."
            )

        logger.info(
            "Customer [{}]: Walking to sharing transport [{}].".format(
                self.agent.name,
                transport_id
            )
        )

        return await self.agent.move_to(
            transport_position
        )

    def _request_identity_matches(self, content):
        """
        Validate a booking response against the open Sharing request.

        Service ID, modality, user ID, and transport ID must be present. Service,
        modality, and user identity must match the current customer context.

        Returns:
            bool: True when the response is compatible with the open request.
        """
        context = self.get_service_context()
        if context is None or not isinstance(content, dict):
            return False
        for key in ("service_id", "modality", "user_id", "transport_id"):
            if content.get(key) is None:
                return False
        return (
            str(content["service_id"]) == context.get("service_id")
            and content["modality"] == context.get("modality")
            and self.agent.bare_jid(content["user_id"]) == context.get("user_id")
        )


class SharingCustomerMovingToTransportState(
    SharingCustomerStrategyBehaviour
):
    """
    Monitor the customer's pedestrian approach to the reserved Sharing vehicle.

    Physical walking is performed by the customer's movement infrastructure.
    This state remains active until the reserved vehicle position is reached.

    Confirmed arrival emits the pending ``phase="approach"``
    ``movement_completed`` event, including
    ``movement_mode="walking"``, and informs the reserved transport with
    ``CUSTOMER_IN_TRANSPORT``.

    Execution then advances to ``CUSTOMER_IN_TRANSPORT``.

    Missing reserved-transport state or inconsistent canonical movement is
    treated as terminal service failure.
    """

    METRICS_MODALITY = "sharing"


    async def on_start(self):
        """Set the status for the walking approach to the booked vehicle."""
        await super().on_start()
        self.agent.status = CUSTOMER_MOVING_TO_TRANSPORT
        logger.debug(
            "Agent[{}]: The sharing customer is moving to the reserved transport.".format(
                self.agent.name
            )
        )

    async def run(self):
        """
        Monitor pedestrian movement until the customer reaches the booked vehicle.

        Missing Sharing transport assignment terminates the service.

        While walking remains incomplete, execution stays in
        ``CUSTOMER_MOVING_TO_TRANSPORT`` after a one-second asynchronous wait.

        Physical arrival requires an existing pending approach movement.
        Successful completion emits ``movement_completed``, informs the vehicle of
        customer arrival, and enters ``CUSTOMER_IN_TRANSPORT``.

        Arrival without canonical pending movement fails the service with
        ``approach_movement_missing``, cancels the booking, clears Sharing state,
        and stops the customer.
        """
        transport_id = self.agent.get_sharing_transport_id()
        if transport_id is None:
            await _fail_and_stop(self, "missing_assigned_transport")
            return

        if not self.agent.is_in_destination():
            self.set_next_state(CUSTOMER_MOVING_TO_TRANSPORT)
            await self.agent.sleep(1)
            return

        if not self.complete_pending_movement():
            logger.error(
                "Agent[{}]: Sharing approach arrival has no pending movement.".format(
                    self.agent.name
                )
            )
            self.fail_service("approach_movement_missing")
            await _cancel_transport_booking(self, transport_id)
            self.clear_service_context()
            self.agent.clear_sharing_transport()
            await self.agent.stop()
            return

        logger.info(
            "Agent[{}]: Customer reached sharing transport [{}].".format(
                self.agent.name,
                transport_id,
            )
        )
        await _inform_transport_arrival(self)
        self.agent.status = CUSTOMER_IN_TRANSPORT
        self.set_next_state(CUSTOMER_IN_TRANSPORT)
        return


class SharingCustomerInTransportState(
    SharingCustomerStrategyBehaviour
):
    """
    Track the customer's active use of the reserved Sharing vehicle.

    The state accepts service messages only from the assigned transport and
    only when their canonical identifiers match the active Sharing service.

    ``CUSTOMER_IN_TRANSPORT`` mirrors the public ``service_started`` milestone
    already owned by the transport without emitting a duplicate event.

    ``CUSTOMER_IN_DEST`` closes the customer-owned service lifecycle. The
    customer first ensures that local start state is established and then
    emits the public ``service_completed`` event.

    Explicit start mirroring before completion also supports zero-distance
    vehicle services where the transport may notify destination directly
    without a preceding ``CUSTOMER_IN_TRANSPORT`` message.

    Transport cancellation emits the public ``service_failed`` terminal and
    stops the customer.
    """

    METRICS_MODALITY = "sharing"


    async def on_start(self):
        """Set the status for the active shared-vehicle trip."""
        await super().on_start()
        self.agent.status = CUSTOMER_IN_TRANSPORT
        logger.debug(
            "Agent[{}]: The sharing customer is in the transport.".format(
                self.agent.name
            )
        )

    async def run(self):
        """
        Process active service messages from the reserved Sharing transport.

        Timeouts, unrelated protocols, wrong senders, malformed payloads, stale
        service identifiers, and unsupported performatives keep the customer in
        ``CUSTOMER_IN_TRANSPORT``.

        A matching CANCEL_PERFORMATIVE emits ``service_failed`` using the
        transport-provided failure reason when available and terminates the
        customer.

        INFORM with ``CUSTOMER_IN_TRANSPORT`` mirrors ``service_started`` locally.

        INFORM with ``CUSTOMER_IN_DEST`` first guarantees local start state,
        allowing zero-distance services to preserve lifecycle ordering, and then
        emits customer-owned ``service_completed``.

        Successful terminal processing clears the Sharing transport and service
        context and advances to ``CUSTOMER_IN_DEST``.
        """
        transport_id = self.agent.get_sharing_transport_id()
        if transport_id is None:
            await _fail_and_stop(self, "missing_assigned_transport")
            return

        msg = await self.receive(timeout=60)
        if not msg:
            self.set_next_state(CUSTOMER_IN_TRANSPORT)
            return

        if msg.get_metadata("protocol") != REQUEST_PROTOCOL:
            self.set_next_state(CUSTOMER_IN_TRANSPORT)
            return
        if self.agent.bare_jid(msg.sender) != self.agent.bare_jid(transport_id):
            self.set_next_state(CUSTOMER_IN_TRANSPORT)
            return

        try:
            content = json.loads(msg.body)
        except (json.JSONDecodeError, TypeError):
            logger.warning(
                "Agent[{}]: Invalid message received from sharing transport [{}].".format(
                    self.agent.name,
                    transport_id,
                )
            )
            self.set_next_state(CUSTOMER_IN_TRANSPORT)
            return

        if not (
            self.message_matches_service(content)
            and self._message_sender_matches_transport(content, msg.sender)
        ):
            logger.warning(
                "Agent[{}]: Ignoring stale sharing service message from [{}].".format(
                    self.agent.name,
                    msg.sender,
                )
            )
            self.set_next_state(CUSTOMER_IN_TRANSPORT)
            return

        performative = msg.get_metadata("performative")
        if performative == CANCEL_PERFORMATIVE:
            reason = content.get("failure_reason") or "transport_cancelled_service"
            self.fail_service(reason)
            self.clear_service_context()
            self.agent.clear_sharing_transport()
            self.agent.clear_sharing_transport_candidates()
            await self.agent.stop()
            return

        if performative != INFORM_PERFORMATIVE:
            self.set_next_state(CUSTOMER_IN_TRANSPORT)
            return

        status = content.get("status")
        if status == CUSTOMER_IN_TRANSPORT:
            self.mark_service_started(transport_id)
            self.set_next_state(CUSTOMER_IN_TRANSPORT)
            return

        if status == CUSTOMER_IN_DEST:
            # The zero-distance service path may jump directly to destination,
            # so mirror the transport's start before closing the user service.
            self.mark_service_started(transport_id)
            if not self.complete_service():
                await _fail_and_stop(self, "terminal_state_error")
                return
            logger.info(
                "Agent[{}]: Customer reached the destination using sharing transport [{}].".format(
                    self.agent.name,
                    transport_id,
                )
            )
            self.agent.clear_sharing_transport()
            self.clear_service_context()
            self.agent.status = CUSTOMER_IN_DEST
            self.set_next_state(CUSTOMER_IN_DEST)
            return

        self.set_next_state(CUSTOMER_IN_TRANSPORT)
        return


class SharingCustomerInDestState(
    SharingCustomerStrategyBehaviour
):
    """
    Terminal successful state of the free-floating Sharing customer FSM.

    The canonical ``service_completed`` event has already been emitted before
    this state is entered.

    Entering the state defensively clears pending booking, active Sharing
    transport, and candidate-selection state.

    The state has no outgoing FSM transitions. Returning from ``run()`` allows
    the complete Sharing strategy to terminate normally.
    """

    METRICS_MODALITY = "sharing"


    async def on_start(self):
        """Set terminal status and clear the vehicle selection context."""
        await super().on_start()
        self.agent.status = CUSTOMER_IN_DEST
        self.agent.clear_sharing_pending_transport()
        self.agent.clear_sharing_transport()
        self.agent.clear_sharing_transport_candidates()
        logger.debug(
            "Agent[{}]: The sharing customer is at the destination.".format(
                self.agent.name
            )
        )

    async def run(self):
        """
        Log successful Sharing destination completion and terminate this FSM path.
        """
        logger.info(
            "Customer {} has reached their destination.".format(
                self.agent.name
            )
        )
        return


class FSMSharingCustomerStrategyBehaviour(
    FSMSimfleetBehaviour
):
    """
    Finite-state customer strategy for free-floating Sharing mobility.

    The FSM coordinates five phases:

    ``CUSTOMER_WAITING``
        Discover FleetManagers and usable Sharing vehicles.

    ``CUSTOMER_WAITING_FOR_APPROVAL``
        Resolve booking of the selected candidate. Refusal may retry another
        candidate with the same ``service_id``.

    ``CUSTOMER_MOVING_TO_TRANSPORT``
        Monitor the pedestrian approach to the reserved vehicle and emit its
        canonical walking movement.

    ``CUSTOMER_IN_TRANSPORT``
        Mirror transport-owned service start and process service completion or
        failure.

    ``CUSTOMER_IN_DEST``
        Terminal successful Sharing state.

    The customer owns ``service_requested``, ``service_assigned``,
    ``service_completed``, ``service_failed``, and walking-approach movement.
    The Sharing transport owns public ``service_started`` and vehicle-service
    movement.

    Normal FSM termination invokes ``notify_modal_completion()`` so a
    MultiModalCustomerAgent may continue to its next itinerary leg. For
    ordinary monomodal customers that hook remains a no-op.

    Generic FSM lifecycle instrumentation is inherited from
    FSMSimfleetBehaviour.
    """

    strategy_profile = StrategyProfile(
        family="sharing",
        capabilities=(SharingMixin, PedestrianAgent),
        protocols=(REQUEST_PROTOCOL, QUERY_PROTOCOL),
        reset_method="reset_sharing_context",
    )

    async def on_end(self):
        """
        Finalize the Sharing customer FSM and notify modal orchestration.

        ``FSMSimfleetBehaviour.on_end()`` emits the generic strategy lifecycle end
        event. The customer hook is then invoked so multimodal orchestration may
        observe successful modal completion.

        Monomodal customers retain the default no-op hook.
        """
        await super().on_end()
        self.agent.notify_modal_completion()

    def setup(self):
        """
        Register Sharing customer states and permitted transitions.
        """
        # States
        self.add_state(
            CUSTOMER_WAITING,
            SharingCustomerWaitingState(),
            initial=True
        )

        self.add_state(
            CUSTOMER_WAITING_FOR_APPROVAL,
            SharingCustomerWaitingForApprovalState()
        )

        self.add_state(
            CUSTOMER_MOVING_TO_TRANSPORT,
            SharingCustomerMovingToTransportState()
        )

        self.add_state(
            CUSTOMER_IN_TRANSPORT,
            SharingCustomerInTransportState()
        )

        self.add_state(
            CUSTOMER_IN_DEST,
            SharingCustomerInDestState()
        )

        # Waiting
        self.add_transition(
            CUSTOMER_WAITING,
            CUSTOMER_WAITING
        )

        self.add_transition(
            CUSTOMER_WAITING,
            CUSTOMER_WAITING_FOR_APPROVAL
        )

        # Waiting for booking approval
        self.add_transition(
            CUSTOMER_WAITING_FOR_APPROVAL,
            CUSTOMER_WAITING_FOR_APPROVAL
        )

        self.add_transition(
            CUSTOMER_WAITING_FOR_APPROVAL,
            CUSTOMER_WAITING
        )

        self.add_transition(
            CUSTOMER_WAITING_FOR_APPROVAL,
            CUSTOMER_MOVING_TO_TRANSPORT
        )

        self.add_transition(
            CUSTOMER_WAITING_FOR_APPROVAL,
            CUSTOMER_IN_TRANSPORT
        )

        # Moving to reserved transport
        self.add_transition(
            CUSTOMER_MOVING_TO_TRANSPORT,
            CUSTOMER_MOVING_TO_TRANSPORT
        )

        self.add_transition(
            CUSTOMER_MOVING_TO_TRANSPORT,
            CUSTOMER_WAITING
        )

        self.add_transition(
            CUSTOMER_MOVING_TO_TRANSPORT,
            CUSTOMER_IN_TRANSPORT
        )

        # In transport
        self.add_transition(
            CUSTOMER_IN_TRANSPORT,
            CUSTOMER_IN_TRANSPORT
        )

        self.add_transition(
            CUSTOMER_IN_TRANSPORT,
            CUSTOMER_WAITING
        )

        self.add_transition(
            CUSTOMER_IN_TRANSPORT,
            CUSTOMER_IN_DEST
        )
