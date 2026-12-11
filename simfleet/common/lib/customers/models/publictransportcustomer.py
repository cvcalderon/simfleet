import json
import math
from uuid import uuid4

from spade.behaviour import State
from spade.message import Message
from simfleet.communications.protocol import (
    REQUEST_PERFORMATIVE, CANCEL_PERFORMATIVE, INFORM_PERFORMATIVE,
    ACCEPT_PERFORMATIVE, REFUSE_PERFORMATIVE,
)
from simfleet.utils.helpers import AlreadyInDestination, PathRequestException

from loguru import logger
from spade.template import Template

from simfleet.common.lib.customers.models.pedestrian import (
    PedestrianAgent,
)
from simfleet.communications.protocol import (
    REQUEST_PROTOCOL,
)


from simfleet.common.mixins.customer.publictransport import PublicTransportMixin


class PublicTransportCustomerAgent(PublicTransportMixin, PedestrianAgent):
    """Customer capable of executing scheduled public transport journeys.

    The mixin owns planning constraints and local journey state. The configured
    strategy handles planning requests, negotiation, movements and progression.
    """

    def __init__(self, agentjid, password, **kwargs):
        """Initialize pedestrian infrastructure and the public transport capability.

        Args:
            agentjid (str): XMPP JID of the customer.
            password (str): XMPP authentication password.
            **kwargs: Optional public transport planning constraints.
        """
        PedestrianAgent.__init__(self, agentjid, password)
        self._init_public_transport_state(**kwargs)

    def run_strategy(
        self
    ):
        """
        Start the operational PublicTransport customer strategy once.

        Journey planning and execution use REQUEST_PROTOCOL. The inherited
        TravelBehaviour remains responsible for TRAVEL_PROTOCOL position updates
        while the customer is being transported.

        ``running_strategy`` prevents duplicate strategy instances.
        """

        if self.running_strategy:
            return

        if self.strategy is None:

            logger.error(
                "Public transport customer {} "
                "has no strategy configured.".format(
                    self.name
                )
            )

            return

        template = Template()

        template.set_metadata(
            "protocol",
            REQUEST_PROTOCOL
        )

        self.add_behaviour(
            self.strategy(),
            template
        )

        self.running_strategy = True


class PublicTransportCustomerStrategyBehaviour(
    State
):
    """
    Base SPADE State shared by the PublicTransport customer FSM.

    The customer owns one door-to-door PublicTransport service identified by a
    persistent ``service_id``. A selected journey may contain multiple walking
    and public-transport legs and may therefore use several different vehicles
    without creating additional logical services.

    The customer owns public ``service_requested``, ``service_started``,
    ``service_completed``, and ``service_failed`` events together with its
    pedestrian movement metrics.

    Each PublicTransport vehicle owns the public ``service_assigned`` event for
    the boarding it accepts. The customer mirrors those assignments locally
    through boarding-specific keys so several transfers can remain correlated
    with the same ``service_id``.

    The active service context tracks the current candidate or boarded vehicle,
    the unique vehicles used by the journey, boarding keys, lifecycle state,
    and pending customer movement.

    Journey discovery, stop-queue interaction, boarding requests, and canonical
    service correlation helpers are centralized here. Concrete state
    transitions belong to FSMPublicTransportCustomerStrategyBehaviour.
    """


    METRICS_MODALITY = "public_transport"
    _METRICS_SERVICE_CONTEXT_ATTR = "_metrics_service_context"
    _METRICS_PENDING_MOVEMENT_ATTR = "_metrics_pending_movement"
    _METRICS_MOVEMENT_PHASES = {"approach", "service", "auxiliary"}

    def _metrics_modality(self):
        """
        Return the canonical PublicTransport metrics modality.

        Returns:
            str: ``"public_transport"``.

        Raises:
            ValueError: If a concrete metrics strategy does not define a modality.
        """
        modality = self.METRICS_MODALITY
        if modality is None:
            raise ValueError(
                "A concrete metrics strategy must declare METRICS_MODALITY."
            )
        return modality

    def get_service_context(self):
        """
        Return the active door-to-door PublicTransport service context.

        Returns:
            dict | None: Current canonical service context.
        """
        return getattr(
            self.agent,
            self._METRICS_SERVICE_CONTEXT_ATTR,
            None,
        )

    def create_service_context(
        self,
        service_id=None,
        user_id=None,
        transport_id=None,
        origin=None,
        destination=None,
        emit_requested=False,
    ):
        """
        Create and store one canonical PublicTransport door-to-door service.

        A customer normally creates the ``service_id`` when journey requests are
        first sent and emits ``service_requested`` at that point.

        The same context persists across the complete selected journey, including
        walking access, transfers, multiple PublicTransport boardings, and final
        walking.

        ``transport_id`` represents the currently selected or active vehicle.
        ``transport_ids`` retains the unique vehicles used across boardings and
        ``assignment_keys`` prevents the same boarding from being mirrored twice.

        Args:
            service_id: Optional existing logical service identifier.
            user_id: PublicTransport customer JID.
            transport_id: Optional current vehicle JID.
            origin: Door-to-door journey origin.
            destination: Door-to-door final destination.
            emit_requested (bool): Whether to emit ``service_requested``.

        Returns:
            dict | None: Created or reusable service context.
        """
        current = self.get_service_context()
        if current is not None:
            requested_id = str(service_id) if service_id is not None else None
            if (
                current.get("terminal_status") is None
                and (
                    requested_id is None
                    or current.get("service_id") == requested_id
                )
            ):
                return current
            logger.warning(
                "Agent[{}]: Refusing to replace metrics service context [{}] "
                "with [{}] before it is cleared.".format(
                    self.agent.name,
                    current.get("service_id"),
                    requested_id,
                )
            )
            return None

        if service_id is None:
            if not emit_requested:
                logger.warning(
                    "Agent[{}]: A transport-side metrics context requires "
                    "the customer-created service_id.".format(self.agent.name)
                )
                return None
            service_id = str(uuid4())
        else:
            service_id = str(service_id)

        if not emit_requested and user_id is None:
            logger.warning(
                "Agent[{}]: A transport-side metrics context requires user_id.".format(
                    self.agent.name
                )
            )
            return None

        context = {
            "service_id": service_id,
            "modality": self._metrics_modality(),
            "user_id": self.agent.bare_jid(
                user_id if user_id is not None else self.agent.jid
            ),
            "transport_id": self.agent.bare_jid(transport_id),
            "origin": origin,
            "destination": destination,
            "requested": True,
            "request_emitted": False,
            "assigned": False,
            "transport_ids": [],
            "assignment_keys": set(),
            "started": False,
            "terminal_status": None,
            "pending_movement": None,
        }
        setattr(
            self.agent,
            self._METRICS_SERVICE_CONTEXT_ATTR,
            context,
        )

        if emit_requested:
            details = self._service_event_details(context)
            details["origin"] = origin
            details["destination"] = destination
            self.agent.events_store.emit(
                event_type="service_requested",
                details=details,
            )
            context["request_emitted"] = True

        return context


    def clear_service_context(self):
        """
        Clear a terminal PublicTransport service when no customer movement remains.

        An unfinished service or one still carrying pending movement is
        deliberately retained.

        Returns:
            bool: True when no active service context remains.
        """
        context = self.get_service_context()
        if context is None:
            return True
        if context.get("terminal_status") is None:
            logger.warning(
                "Agent[{}]: Refusing to clear unfinished metrics service [{}].".format(
                    self.agent.name,
                    context.get("service_id"),
                )
            )
            return False
        if context.get("pending_movement") is not None:
            logger.warning(
                "Agent[{}]: Refusing to clear metrics service [{}] with a "
                "pending movement.".format(
                    self.agent.name,
                    context.get("service_id"),
                )
            )
            return False
        setattr(
            self.agent,
            self._METRICS_SERVICE_CONTEXT_ATTR,
            None,
        )
        return True

    def _service_event_details(self, context=None):
        """
        Build canonical identifiers for PublicTransport customer service events.

        ``transport_id`` represents the vehicle currently correlated with the
        service and may change between PublicTransport legs.

        Returns:
            dict | None: Modality, service, user, and current transport
            identifiers.
        """
        context = context or self.get_service_context()
        if context is None:
            return None
        return {
            "modality": context["modality"],
            "service_id": context["service_id"],
            "user_id": context.get("user_id"),
            "transport_id": context.get("transport_id"),
        }

    def add_service_identifiers(
        self,
        content=None,
        context=None,
        transport_id=None,
    ):
        """
        Add canonical PublicTransport identifiers to a copied outgoing payload.

        When ``transport_id`` is supplied, that vehicle becomes the current
        candidate or active transport in the service context. A later boarding
        refusal may clear that candidate without destroying the complete journey
        service.

        Args:
            content (dict | None): Existing payload.
            context (dict | None): Service context.
            transport_id: Optional current PublicTransport vehicle JID.

        Returns:
            dict: Payload extended with canonical service identifiers.

        Raises:
            ValueError: If no service context is available.
        """
        context = context or self.get_service_context()
        if context is None:
            raise ValueError("Cannot propagate identifiers without a service context.")
        result = dict(content or {})
        if transport_id is not None:
            context["transport_id"] = self.agent.bare_jid(transport_id)
        result.update(self._service_event_details(context))
        return result

    def message_matches_service(self, content, context=None):
        """
        Validate that a message belongs to the active PublicTransport service.

        Service ID, modality, and user ID must match the customer context.

        When a current candidate or boarded transport is established, the incoming
        ``transport_id`` must also identify that same vehicle.

        Returns:
            bool: True when the message belongs to the expected service and
            transport context.
        """
        context = context or self.get_service_context()
        if context is None or not isinstance(content, dict):
            return False

        for key in ("service_id", "modality", "user_id"):
            if content.get(key) is None:
                return False

        if str(content["service_id"]) != context["service_id"]:
            return False
        if content["modality"] != context["modality"]:
            return False
        if self.agent.bare_jid(content["user_id"]) != context.get("user_id"):
            return False

        expected_transport = context.get("transport_id")
        received_transport = content.get("transport_id")
        if expected_transport is not None:
            if received_transport is None:
                return False
            if self.agent.bare_jid(received_transport) != expected_transport:
                return False
        return True

    def mark_service_assigned(
        self,
        transport_id,
        boarding_key=None,
    ):
        """
        Mirror one PublicTransport boarding assignment without emitting an event.

        A single logical service may board several vehicles during transfers.

        ``boarding_key`` identifies one journey boarding independently from the
        vehicle JID. Repeated processing of the same key is ignored, while a new
        boarding may append another vehicle to ``transport_ids`` and update the
        current ``transport_id``.

        The public ``service_assigned`` event is emitted by the vehicle that
        accepts that boarding.

        Args:
            transport_id: Accepted PublicTransport vehicle JID.
            boarding_key: Optional boarding-specific correlation key.

        Returns:
            bool: True when a new local boarding assignment was recorded.
        """
        context = self.get_service_context()
        if context is None or context.get("terminal_status") is not None:
            return False

        transport_id = self.agent.bare_jid(
            transport_id
        )
        if transport_id is None:
            return False

        key = str(
            boarding_key
            if boarding_key is not None
            else transport_id
        )

        if key in context["assignment_keys"]:
            context["transport_id"] = transport_id
            return False

        context["assignment_keys"].add(
            key
        )

        if transport_id not in context["transport_ids"]:
            context["transport_ids"].append(
                transport_id
            )

        context["transport_id"] = transport_id
        context["assigned"] = True
        return True

    def clear_candidate_transport(self, transport_id=None):
        """
        Clear the current PublicTransport boarding candidate without terminating
        the complete service.

        This is used after boarding refusal or invalid candidate state so the
        customer may continue waiting for another compatible vehicle on the same
        journey leg.

        Historical ``transport_ids`` and boarding assignments remain untouched.

        Args:
            transport_id: Optional expected candidate vehicle JID.

        Returns:
            bool: True when the current candidate transport was cleared.
        """
        context = self.get_service_context()
        if context is None or context.get("terminal_status") is not None:
            return False
        if transport_id is not None:
            transport_id = self.agent.bare_jid(transport_id)
            if context.get("transport_id") != transport_id:
                return False
        context["transport_id"] = None
        return True



    def start_service(self, transport_id=None, extra_details=None):
        """
        Mark the door-to-door PublicTransport service started and emit
        ``service_started`` exactly once.

        The current customer FSM calls this after an accepted boarding.

        For journeys containing transfers, later accepted boardings call the same
        helper again but no additional ``service_started`` event is emitted because
        the service is already marked started.

        Args:
            transport_id: Vehicle associated with the accepted boarding.
            extra_details (dict | None): Pattern, route, mode, stop, and leg
                metadata.

        Returns:
            bool: True only when the service start was newly emitted.
        """
        context = self.get_service_context()
        if context is None or context.get("terminal_status") is not None:
            return False
        if context.get("started"):
            return False
        if transport_id is not None:
            context["transport_id"] = self.agent.bare_jid(transport_id)
        if context.get("transport_id") is None:
            return False

        context["started"] = True
        details = self._service_event_details(context)
        details.update(extra_details or {})
        self.agent.events_store.emit(
            event_type="service_started",
            details=details,
        )
        return True

    def complete_service(self, extra_details=None):
        """
        Emit the successful terminal event for the complete PublicTransport
        door-to-door journey.

        Completion is allowed only after the service has started.

        The current customer FSM emits this after every selected journey leg,
        including any final walking leg, has been completed.

        Args:
            extra_details (dict | None): Optional final journey summary fields.

        Returns:
            bool: True when ``service_completed`` was newly emitted.
        """
        context = self.get_service_context()
        if context is None or context.get("terminal_status") is not None:
            return False
        if not context.get("started"):
            logger.warning(
                "Agent[{}]: Refusing to complete service [{}] before it starts.".format(
                    self.agent.name,
                    context.get("service_id"),
                )
            )
            return False

        context["terminal_status"] = "completed"
        details = self._service_event_details(context)
        details.update(extra_details or {})
        self.agent.events_store.emit(
            event_type="service_completed",
            details=details,
        )
        return True

    def fail_service(self, failure_reason=None, extra_details=None):
        """
        Mark the complete PublicTransport journey failed and emit
        ``service_failed``.

        The canonical service remains singular even when the failure occurs after
        one or more successful boardings or transfers.

        Args:
            failure_reason (str | None): Canonical terminal failure reason.
            extra_details (dict | None): Additional diagnostic fields.

        Returns:
            bool: True when failure was newly emitted.
        """
        context = self.get_service_context()
        if context is None or context.get("terminal_status") is not None:
            return False

        context["terminal_status"] = "failed"
        details = self._service_event_details(context)
        if failure_reason is not None:
            details["failure_reason"] = failure_reason
        details.update(extra_details or {})
        self.agent.events_store.emit(
            event_type="service_failed",
            details=details,
        )
        return True

    def set_pending_movement(
        self,
        phase,
        distance_m,
        extra_details=None,
        require_service=True,
    ):
        """
        Register one PublicTransport customer movement for deferred metric
        emission.

        Customer-side movement represents walking journey legs.

        Before the first successful boarding, walking is recorded as
        ``phase="approach"``.

        Once ``service_started`` has been emitted, subsequent transfer and final
        walking legs are recorded as ``phase="service"``.

        Walking movements additionally use ``movement_mode="walking"`` and normally
        set ``transport_id=None``.

        Returns:
            bool: True when the movement was registered.

        Raises:
            ValueError: If phase or distance violates the canonical movement
                contract.
        """
        if phase not in self._METRICS_MOVEMENT_PHASES:
            raise ValueError("Invalid metrics movement phase: {}".format(phase))
        if (
            isinstance(distance_m, bool)
            or not isinstance(distance_m, (int, float))
            or not math.isfinite(distance_m)
            or distance_m < 0
        ):
            raise ValueError("distance_m must be a finite non-negative number.")

        context = self.get_service_context()
        if require_service and context is None:
            return False
        if getattr(self.agent, self._METRICS_PENDING_MOVEMENT_ATTR, None) is not None:
            logger.warning(
                "Agent[{}]: Refusing to overwrite a pending metrics movement.".format(
                    self.agent.name
                )
            )
            return False

        details = {
            "modality": self._metrics_modality(),
            "transport_id": None,
            "user_id": None,
            "service_id": None,
            "phase": phase,
            "distance_m": float(distance_m),
        }
        if context is not None:
            details.update(self._service_event_details(context))
        else:
            details["transport_id"] = self.agent.bare_jid(self.agent.jid)
        details.update(extra_details or {})

        pending = {"details": details}
        setattr(
            self.agent,
            self._METRICS_PENDING_MOVEMENT_ATTR,
            pending,
        )
        if context is not None:
            context["pending_movement"] = pending
        return True

    def complete_pending_movement(self):
        """
        Emit the pending PublicTransport customer movement as
        ``movement_completed``.

        Returns:
            bool: True when one pending movement existed and was emitted.
        """
        pending = getattr(
            self.agent,
            self._METRICS_PENDING_MOVEMENT_ATTR,
            None,
        )
        if pending is None:
            return False

        self.agent.events_store.emit(
            event_type="movement_completed",
            details=dict(pending["details"]),
        )
        context = self.get_service_context()
        if context is not None and context.get("pending_movement") is pending:
            context["pending_movement"] = None
        setattr(
            self.agent,
            self._METRICS_PENDING_MOVEMENT_ATTR,
            None,
        )
        return True

    def discard_pending_movement(self):
        """
        Discard an incomplete PublicTransport customer movement without emitting a
        movement metric.

        Returns:
            bool: True when one pending movement existed.
        """
        pending = getattr(
            self.agent,
            self._METRICS_PENDING_MOVEMENT_ATTR,
            None,
        )
        if pending is None:
            return False
        context = self.get_service_context()
        if context is not None and context.get("pending_movement") is pending:
            context["pending_movement"] = None
        setattr(
            self.agent,
            self._METRICS_PENDING_MOVEMENT_ATTR,
            None,
        )
        return True

    async def on_start(
        self
    ):
        """
        Log entry into one concrete PublicTransport customer FSM state.

        Generic FSM lifecycle instrumentation belongs to
        FSMPublicTransportCustomerStrategyBehaviour.
        """
        logger.debug(
            "Strategy {} started in public transport customer {}".format(
                type(self).__name__,
                self.agent.name
            )
        )




    async def request_journeys(
        self,
        fleetmanager_id
    ):
        """
        Request PublicTransport journey candidates from one FleetManager.

        A valid request requires current customer origin and final destination.

        The first successfully prepared journey request creates the canonical
        ``service_id`` and emits ``service_requested``.

        The request carries walking constraints, maximum transfers, and canonical
        service identifiers through REQUEST_PROTOCOL / REQUEST_PERFORMATIVE.

        Args:
            fleetmanager_id: PublicTransport FleetManager JID.

        Returns:
            bool: True when the journey request was sent.
        """
        if fleetmanager_id is None:
            return False

        origin = (
            self.agent.get_position()
        )

        destination = (
            self.agent.get_target_position()
        )

        if (
            origin is None
            or destination is None
        ):

            logger.warning(
                "Public transport customer {} cannot request journeys "
                "without origin and destination.".format(
                    self.agent.name
                )
            )

            return False

        context = self.get_service_context()

        if context is None:
            context = self.create_service_context(
                origin=origin,
                destination=destination,
                emit_requested=True,
            )

        if context is None:
            return False

        content = self.add_service_identifiers(
            {
                "request_type":
                    "public_transport_journeys",

                "origin":
                    origin,

                "dest":
                    destination,

                "max_access_walking_distance":
                    self.agent.get_max_access_walking_distance(),

                "max_transfer_walking_distance":
                    self.agent.get_max_transfer_walking_distance(),

                "max_transfers":
                    self.agent.get_max_transfers(),
            },
            context=context,
        )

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

        logger.debug(
            "Public transport customer {} requesting journeys from {}".format(
                self.agent.name,
                fleetmanager_id
            )
        )

        await self.send(
            msg
        )

        return True

    async def request_stop_queue(
        self,
        stop,
        pattern_id,
        destination_stop
    ):
        """
        Request admission to the queue for one directional PublicTransport Pattern
        at a stop.

        The queue request is operational stop infrastructure rather than a
        canonical service lifecycle event.

        It identifies the directional ``pattern_id`` and the customer's intended
        destination stop through REQUEST_PROTOCOL / REQUEST_PERFORMATIVE.

        Args:
            stop: Origin-stop descriptor.
            pattern_id: Directional PublicTransport Pattern.
            destination_stop: Logical destination-stop identifier.

        Returns:
            bool: True when the queue request was sent.
        """
        stop_jid = (
            self.agent.get_stop_jid(
                stop
            )
        )

        stop_id = (
            self.agent.get_stop_id(
                stop
            )
        )

        if (
            stop_jid is None
            or stop_id is None
            or pattern_id is None
            or destination_stop is None
        ):

            logger.warning(
                "Public transport customer {} cannot enter stop queue: "
                "invalid stop or pattern data.".format(
                    self.agent.name
                )
            )

            return False

        content = {
            "service_name":
                pattern_id,

            "object_type":
                "customer",

            "args": {
                "pattern_id":
                    pattern_id,

                "destination_stop":
                    destination_stop,
            },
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
            REQUEST_PERFORMATIVE
        )

        msg.body = json.dumps(
            content
        )

        logger.debug(
            "Public transport customer {} requesting queue {} at stop {}".format(
                self.agent.name,
                pattern_id,
                stop_id
            )
        )

        await self.send(
            msg
        )

        return True

    async def cancel_stop_queue(
        self,
        stop,
        pattern_id
    ):
        """
        Cancel the customer's queue registration for one PublicTransport Pattern.

        REQUEST_PROTOCOL / CANCEL_PERFORMATIVE is sent directly to the stop using
        the directional ``pattern_id`` as service name.

        Args:
            stop: Stop descriptor.
            pattern_id: Pattern whose queue registration must be cancelled.

        Returns:
            bool: True when the cancellation request was sent.
        """
        stop_jid = (
            self.agent.get_stop_jid(
                stop
            )
        )

        if (
            stop_jid is None
            or pattern_id is None
        ):
            return False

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
            CANCEL_PERFORMATIVE
        )

        msg.body = json.dumps(
            {
                "service_name":
                    pattern_id,
            }
        )

        await self.send(
            msg
        )

        return True

    async def request_boarding(
        self,
        vehicle_id,
        leg
    ):
        """
        Request boarding of one compatible PublicTransport vehicle.

        The current journey leg supplies Pattern, origin stop, destination stop,
        route metadata, and leg index.

        A deterministic ``boarding_key`` is built from leg index, Pattern, origin
        stop, and destination stop so repeated processing of the same boarding can
        be distinguished from later transfers under the same ``service_id``.

        The candidate vehicle becomes the current ``transport_id`` in the service
        context before REQUEST_PROTOCOL / REQUEST_PERFORMATIVE is sent.

        Args:
            vehicle_id: Candidate PublicTransport vehicle JID.
            leg (dict): Current PublicTransport journey leg.

        Returns:
            bool: True when the boarding request was sent.
        """
        if (
            vehicle_id is None
            or leg is None
        ):
            return False

        context = self.get_service_context()
        if context is None or context.get("terminal_status") is not None:
            return False

        pattern_id = leg.get(
            "pattern_id"
        )

        origin_stop = (
            self.agent.get_stop_id(
                leg.get(
                    "origin_stop"
                )
            )
        )

        destination_stop = (
            self.agent.get_stop_id(
                leg.get(
                    "destination_stop"
                )
            )
        )

        if (
            pattern_id is None
            or origin_stop is None
            or destination_stop is None
        ):

            logger.warning(
                "Public transport customer {} cannot request boarding: "
                "invalid public transport leg.".format(
                    self.agent.name
                )
            )

            return False

        boarding_key = self.agent.get_public_transport_boarding_key(
            pattern_id, origin_stop, destination_stop
        )

        content = self.add_service_identifiers(
            {
                "request_type":
                    "public_transport_board",

                "pattern_id":
                    pattern_id,

                "origin_stop":
                    origin_stop,

                "destination_stop":
                    destination_stop,

                "leg_index":
                    self.agent.get_public_transport_leg_index(),

                "boarding_key":
                    boarding_key,
            },
            context=context,
            transport_id=vehicle_id,
        )

        msg = Message()

        msg.to = str(
            vehicle_id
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

        logger.debug(
            "Public transport customer {} requesting boarding to vehicle {} "
            "for pattern {} from {} to {}".format(
                self.agent.name,
                vehicle_id,
                pattern_id,
                origin_stop,
                destination_stop
            )
        )

        await self.send(
            msg
        )

        return True

    async def run(
        self
    ):
        """
        Execute the concrete PublicTransport customer FSM state.

        Raises:
            NotImplementedError: When a concrete state does not implement
                execution.
        """
        raise NotImplementedError

    async def discover_public_transport_fleetmanagers(self):
        """Return known fleet managers, discovering and storing them only when absent."""
        fleetmanagers = self.agent.get_fleetmanagers()
        if not fleetmanagers:
            logger.info(
                'Public transport customer {} looking for FleetManagers.'.format(
                    self.agent.name,
                )
            )
            fleetmanagers = await self.agent.get_list_agent_position(self.agent.fleet_type, self.agent.get_fleetmanagers())
            self.agent.set_fleetmanagers(fleetmanagers)
        return fleetmanagers

    async def request_journey_candidates(self, fleetmanagers):
        """Send a request to each known manager and return the number successfully sent."""
        requests_sent = 0
        for fleetmanager_id in fleetmanagers.keys():
            sent = await self.request_journeys(fleetmanager_id)
            if sent:
                requests_sent += 1
        return requests_sent

    async def receive_journey_candidates(self, fleetmanagers, timeout=5):
        """Collect journey lists until the expected response count or a receive timeout. Preserve the baseline counting and filtering rules."""
        journey_candidates = []
        expected_responses = len(fleetmanagers)
        received_responses = 0
        while received_responses < expected_responses:
            msg = await self.receive(timeout=timeout)
            if not msg:
                break
            protocol = msg.get_metadata('protocol')
            performative = msg.get_metadata('performative')
            if protocol != REQUEST_PROTOCOL or performative != INFORM_PERFORMATIVE:
                continue
            try:
                content = json.loads(msg.body) if msg.body else {}
            except (json.JSONDecodeError, TypeError):
                logger.warning(
                    'Public transport customer {} received an invalid journey response.'.format(
                        self.agent.name,
                    )
                )
                continue
            if content.get('request_type') != 'public_transport_journeys':
                continue
            received_responses += 1
            journeys = content.get('journeys', [])
            if not isinstance(journeys, list):
                continue
            journey_candidates.extend(journeys)
        return journey_candidates

    def complete_walking_movement(self, phase, movement_details):
        """Complete the pending walking movement, recording a zero-distance event if necessary."""
        if not self.complete_pending_movement():
            self.set_pending_movement(phase, 0, extra_details=movement_details)
            self.complete_pending_movement()

    async def execute_walking_leg(self, destination, phase, movement_details):
        """Execute one walking iteration without sleeping or selecting a next state. Return completed, moving, or route_failed."""
        self.agent.pedestrian_dest = destination
        if self.agent.get_position() == destination:
            self.complete_walking_movement(phase, movement_details)
            return 'completed'
        if self.agent.dest == destination:
            if self.agent.is_in_destination():
                self.complete_walking_movement(phase, movement_details)
                return 'completed'
            return 'moving'
        try:
            distance, _, _ = await self.agent.move_to(destination)
            self.set_pending_movement(phase, distance, extra_details=movement_details)
        except AlreadyInDestination:
            self.agent.dest = destination
            self.complete_walking_movement(phase, movement_details)
            return 'completed'
        except PathRequestException:
            logger.error(
                'Public transport customer {} could not obtain a walking route to {}.'.format(
                    self.agent.name,
                    destination,
                )
            )
            self.discard_pending_movement()
            return 'route_failed'
        return 'moving'

    def _bare_jid(self, jid):
        """Return the bare JID using the baseline split rule, or None for a missing JID."""
        if jid is None:
            return None
        return str(jid).split('/')[0]

    async def receive_stop_queue_response(self, origin_stop_jid, timeout=30):
        """Read one queue response. Return (outcome, station_id), distinguishing timeout, invalid sender/protocol, invalid JSON, wrong station, acceptance, refusal and unexpected performative."""
        msg = await self.receive(timeout=timeout)
        if not msg:
            return ('timeout', None)
        protocol = msg.get_metadata('protocol')
        performative = msg.get_metadata('performative')
        sender = self._bare_jid(msg.sender)
        expected_sender = self._bare_jid(origin_stop_jid)
        if protocol != REQUEST_PROTOCOL or sender != expected_sender:
            return ('invalid_sender', None)
        try:
            content = json.loads(msg.body) if msg.body else {}
        except (json.JSONDecodeError, TypeError):
            return ('invalid_json', None)
        if performative == ACCEPT_PERFORMATIVE:
            station_id = self._bare_jid(content.get('station_id'))
            if station_id != expected_sender:
                return ('wrong_station', station_id)
            return ('accepted', station_id)
        if performative == REFUSE_PERFORMATIVE:
            return ('refused', None)
        return ('unexpected', None)

    async def receive_available_vehicle(self, origin_stop_id, pattern_id, expected_sender, timeout=3600):
        """Receive one availability notification, returning its compatible vehicle ID or None when it must be ignored."""
        msg = await self.receive(timeout=timeout)
        if not msg:
            return None
        protocol = msg.get_metadata('protocol')
        performative = msg.get_metadata('performative')
        if protocol != REQUEST_PROTOCOL or performative != INFORM_PERFORMATIVE:
            return None
        try:
            content = json.loads(msg.body) if msg.body else {}
        except (json.JSONDecodeError, TypeError):
            logger.warning(
                'Public transport customer {} received an invalid message while waiting at '
                'stop {}.'.format(
                    self.agent.name,
                    origin_stop_id,
                )
            )
            return None
        if content.get('request_type') != 'public_transport_vehicle_available':
            return None
        vehicle_id = content.get('vehicle_id')
        informed_pattern_id = content.get('pattern_id')
        informed_stop_id = content.get('stop')
        sender = self._bare_jid(str(msg.sender))
        if sender != expected_sender:
            logger.warning(
                'Public transport customer {} ignored vehicle notification from unexpected '
                'stop {}.'.format(
                    self.agent.name,
                    sender,
                )
            )
            return None
        if informed_stop_id != origin_stop_id:
            logger.warning(
                'Public transport customer {} ignored vehicle notification for stop {} while '
                'waiting at {}.'.format(
                    self.agent.name,
                    informed_stop_id,
                    origin_stop_id,
                )
            )
            return None
        if informed_pattern_id != pattern_id:
            logger.debug(
                'Public transport customer {} ignored vehicle for pattern {} while waiting '
                'for {}.'.format(
                    self.agent.name,
                    informed_pattern_id,
                    pattern_id,
                )
            )
            return None
        if vehicle_id is None:
            logger.warning(
                'Public transport customer {} received vehicle availability without '
                'vehicle_id at stop {}.'.format(
                    self.agent.name,
                    origin_stop_id,
                )
            )
            return None
        return vehicle_id

    async def receive_boarding_response(
        self,
        expected_vehicle,
        pattern_id,
        origin_stop_id,
        destination_stop_id,
        timeout=3600,
    ):
        """Receive one correlated boarding response. Return (performative, content) for acceptance or refusal, or None for a message to ignore."""
        msg = await self.receive(timeout=timeout)
        if not msg:
            return None
        protocol = msg.get_metadata('protocol')
        performative = msg.get_metadata('performative')
        sender = self._bare_jid(msg.sender)
        if protocol != REQUEST_PROTOCOL or sender != expected_vehicle:
            return None
        if performative not in (ACCEPT_PERFORMATIVE, REFUSE_PERFORMATIVE):
            return None
        try:
            content = json.loads(msg.body) if msg.body else {}
        except (json.JSONDecodeError, TypeError):
            logger.error(
                'Public transport customer {} received an invalid boarding response from '
                'vehicle {}.'.format(
                    self.agent.name,
                    expected_vehicle,
                )
            )
            return None
        if content.get('request_type') != 'public_transport_board':
            return None
        if not self.message_matches_service(content):
            logger.warning(
                'Public transport customer {} ignored a stale or uncorrelated boarding '
                'response from {}.'.format(
                    self.agent.name,
                    expected_vehicle,
                )
            )
            return None
        if content.get('pattern_id') != pattern_id or content.get('origin_stop') != origin_stop_id or content.get('destination_stop') != destination_stop_id:
            logger.warning(
                'Public transport customer {} received a boarding response from {} that does '
                'not match the current leg.'.format(
                    self.agent.name,
                    expected_vehicle,
                )
            )
            return None
        return (performative, content)

    def register_boarding_service(
        self,
        expected_vehicle,
        content,
        leg,
        pattern_id,
        origin_stop_id,
        destination_stop_id,
    ):
        """Mirror the vehicle-owned assignment and emit the customer-owned first service start. Later transfers retain the original service ID."""
        boarding_key = content.get('boarding_key')
        self.mark_service_assigned(expected_vehicle, boarding_key=boarding_key)
        self.start_service(
            expected_vehicle,
            extra_details={
                'pattern_id': pattern_id,
                'route_id': leg.get('route_id'),
                'mode': leg.get('mode'),
                'origin_stop': origin_stop_id,
                'destination_stop': destination_stop_id,
                'leg_index': self.agent.get_public_transport_leg_index(),
            },
        )

    async def receive_transport_arrival(
        self,
        expected_vehicle,
        pattern_id,
        destination_stop_id,
        timeout=3600,
    ):
        """Receive one arrival notification, returning its correlated payload or None for a message to ignore."""
        msg = await self.receive(timeout=timeout)
        if not msg:
            return None
        protocol = msg.get_metadata('protocol')
        performative = msg.get_metadata('performative')
        sender = self._bare_jid(msg.sender)
        if protocol != REQUEST_PROTOCOL or performative != INFORM_PERFORMATIVE:
            return None
        if sender != expected_vehicle:
            return None
        try:
            content = json.loads(msg.body) if msg.body else {}
        except (json.JSONDecodeError, TypeError):
            logger.warning(
                'Public transport customer {} received invalid transport message from vehicle'
                ' {}.'.format(
                    self.agent.name,
                    expected_vehicle,
                )
            )
            return None
        if content.get('request_type') != 'public_transport_arrival':
            return None
        if not self.message_matches_service(content):
            logger.warning(
                'Public transport customer {} ignored a stale or uncorrelated arrival from '
                '{}.'.format(
                    self.agent.name,
                    expected_vehicle,
                )
            )
            return None
        informed_vehicle = self._bare_jid(content.get('vehicle_id'))
        informed_pattern = content.get('pattern_id')
        informed_stop = content.get('stop')
        if informed_vehicle != expected_vehicle:
            return None
        if informed_pattern != pattern_id:
            return None
        if informed_stop != destination_stop_id:
            return None
        return content

    async def synchronise_arrival_position(self, destination_stop):
        """Synchronise the physical customer position with the planned destination-stop coordinates when present."""
        destination_position = destination_stop.get('position')
        if destination_position is not None:
            await self.agent.set_position(destination_position)
