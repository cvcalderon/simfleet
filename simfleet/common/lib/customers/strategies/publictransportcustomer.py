from simfleet.common.mixins.customer.multimodal import ModalResult
from simfleet.common.lib.customers.strategyprofiles import StrategyProfile
from simfleet.common.lib.customers.models.pedestrian import PedestrianAgent
from simfleet.common.mixins.customer.publictransport import PublicTransportMixin
from simfleet.communications.protocol import REQUEST_PROTOCOL

from loguru import logger

from simfleet.communications.protocol import ACCEPT_PERFORMATIVE, REFUSE_PERFORMATIVE
from simfleet.utils.status import (
    CUSTOMER_WAITING, CUSTOMER_WAITING_TO_MOVE, CUSTOMER_WAITING_FOR_JOURNEY,
    CUSTOMER_MOVING_TO_DEST, CUSTOMER_IN_STOP, CUSTOMER_WAITING_FOR_APPROVAL,
    CUSTOMER_IN_TRANSPORT, CUSTOMER_IN_DEST, CUSTOMER_JOURNEY_FAILED,
)
from simfleet.utils.abstractstrategies import FSMSimfleetBehaviour
from simfleet.common.lib.customers.models.publictransportcustomer import (
    PublicTransportCustomerStrategyBehaviour,
)


class PublicTransportCustomerWaitingToMoveState(PublicTransportCustomerStrategyBehaviour):
    """
    Dispatch PublicTransport journey planning and execution.

    Before a journey has been selected, this state discovers PublicTransport
    FleetManagers and asks every known manager for journey candidates.

    FleetManager discovery is operational bootstrap and does not itself create
    the canonical service. ``service_requested`` is emitted only when at least
    one journey request can actually be sent.

    After a journey has been selected, the state becomes the central
    leg dispatcher:

    - a walking leg enters ``CUSTOMER_MOVING_TO_DEST``;
    - a PublicTransport leg enters ``CUSTOMER_IN_STOP``;
    - a finished journey enters terminal ``CUSTOMER_IN_DEST``.

    The selected journey remains the runtime source of truth and
    ``public_transport_leg_index`` determines which leg is dispatched next.

    Unsupported leg types are currently treated as retryable configuration
    errors: the customer remains on the same leg and retries this dispatcher.
    """

    async def on_start(self):
        """Set the operational state after running the common startup hook."""
        await super().on_start()
        self.agent.status = CUSTOMER_WAITING_TO_MOVE

    async def run(self):
        """Plan a journey if necessary; otherwise dispatch the current leg. Retry missing managers, unsuccessful requests and unsupported leg types."""
        self.agent.end_travel()
        if self.agent.get_public_transport_journey() is None:
            fleetmanagers = await self.discover_public_transport_fleetmanagers()
            if not fleetmanagers:
                logger.warning(
                    'Public transport customer {} found no FleetManagers.'.format(
                        self.agent.name,
                    )
                )
                await self.agent.sleep(5)
                self.set_next_state(CUSTOMER_WAITING_TO_MOVE)
                return
            requests_sent = await self.request_journey_candidates(fleetmanagers)
            if requests_sent == 0:
                logger.warning(
                    'Public transport customer {} could not send any journey request.'.format(
                        self.agent.name,
                    )
                )
                await self.agent.sleep(5)
                self.set_next_state(CUSTOMER_WAITING_TO_MOVE)
                return
            self.set_next_state(CUSTOMER_WAITING_FOR_JOURNEY)
            return
        if self.agent.is_public_transport_journey_finished():
            self.set_next_state(CUSTOMER_IN_DEST)
            return
        leg = self.agent.get_public_transport_current_leg()
        if leg is None:
            self.set_next_state(CUSTOMER_IN_DEST)
            return
        leg_type = leg.get('type')
        if leg_type == 'walking':
            self.set_next_state(CUSTOMER_MOVING_TO_DEST)
            return
        if leg_type == 'public_transport':
            self.set_next_state(CUSTOMER_IN_STOP)
            return
        logger.error(
            'Public transport customer {} has unsupported journey leg type {}.'.format(
                self.agent.name,
                leg_type,
            )
        )
        await self.agent.sleep(5)
        self.set_next_state(CUSTOMER_WAITING_TO_MOVE)


class PublicTransportCustomerWaitingForJourneyState(PublicTransportCustomerStrategyBehaviour):
    """
    Collect PublicTransport journey responses and select one feasible journey.

    The customer expects up to one response from every currently known
    FleetManager but uses a bounded receive window. Missing responses do not
    prevent selection when other FleetManagers already supplied viable
    journeys.

    Valid journey lists are combined into one candidate collection and the
    baseline lexicographic selection policy chooses the preferred journey.

    Once selected, that journey becomes the customer's runtime source of truth
    and execution returns to ``CUSTOMER_WAITING_TO_MOVE`` for leg dispatch.

    If no feasible journey is available, execution enters terminal
    ``CUSTOMER_JOURNEY_FAILED``.
    """

    def select_journey(self, journeys=None):
        """
        Select one feasible journey with the baseline lexicographic policy.

        Candidates are ordered by:

        1. fewer PublicTransport transfers;
        2. less total walking distance;
        3. fewer PublicTransport stops.

        This is a lexicographic preference, not a weighted cost function. A
        journey with fewer transfers therefore wins before walking distance is
        considered.

        Args:
            journeys (list | None): Candidate journeys. When omitted, candidates
                stored by the customer are used.

        Returns:
            dict | None: Selected journey or None when no candidate exists.
        """
        if journeys is None:
            journeys = self.agent.get_public_transport_journey_candidates()
        if not journeys:
            return None
        return min(
            journeys,
            key=lambda journey: (
                journey.get('transfers', float('inf')),
                journey.get('walking_distance', float('inf')),
                journey.get('public_transport_stops', float('inf')),
            ),
        )

    async def on_start(self):
        """Set the operational state after running the common startup hook."""
        await super().on_start()
        self.agent.status = CUSTOMER_WAITING_FOR_JOURNEY

    async def run(self):
        """Collect journey candidates and select one using the concrete strategy policy. Fail if no feasible candidate is available."""
        fleetmanagers = self.agent.get_fleetmanagers()
        if not fleetmanagers:
            self.set_next_state(CUSTOMER_WAITING_TO_MOVE)
            return
        journey_candidates = await self.receive_journey_candidates(fleetmanagers)
        self.agent.set_public_transport_journey_candidates(journey_candidates)
        selected_journey = self.select_journey(journey_candidates)
        if selected_journey is None:
            logger.warning(
                'Public transport customer {} could not find a feasible journey.'.format(
                    self.agent.name,
                )
            )
            self.agent.clear_public_transport_journey()
            self.set_next_state(CUSTOMER_JOURNEY_FAILED)
            return
        self.agent.set_public_transport_journey(selected_journey)
        logger.info(
            'Public transport customer {} selected journey with {} transfers, {} walking '
            'distance and {} public transport stops.'.format(
                self.agent.name,
                selected_journey.get('transfers', 0),
                selected_journey.get('walking_distance', 0),
                selected_journey.get('public_transport_stops', 0),
            )
        )
        self.set_next_state(CUSTOMER_WAITING_TO_MOVE)


class PublicTransportCustomerJourneyFailedState(PublicTransportCustomerStrategyBehaviour):
    """
    Terminal unsuccessful state for PublicTransport journey planning.

    This state is entered when journey collection produces no feasible
    candidate.

    On entry, any walk in progress is forgotten and the service emits
    ``service_failed`` with ``failure_reason="no_feasible_journey"``.

    The current position and leg index are included in the failure event for
    diagnostics.

    ``run()`` clears transient vehicle, Pattern, and pedestrian state and does
    not select another FSM state, allowing this PublicTransport strategy
    execution to terminate naturally.
    """

    async def on_start(self):
        """
        Emit the journey failure and clear the service.
        """
        await super().on_start()
        self.agent.status = CUSTOMER_JOURNEY_FAILED
        logger.warning(
            'Public transport customer {} finished with an incomplete journey at position'
            ' {}.'.format(
                self.agent.name,
                self.agent.get_position(),
            )
        )
        self.agent.set("walking_distance", None)

        if self.agent.get("service") is not None:
            # Event: service_failed
            self.agent.events_store.emit(
                event_type="service_failed",
                details=dict(
                    self.agent.get("service"),
                    failure_reason='no_feasible_journey',
                    position=self.agent.get_position(),
                    leg_index=self.agent.get_public_transport_leg_index(),
                ),
            )
            self.agent.set("service", None)
            self.agent.set("service_started", None)

    async def run(self):
        """
        Clear transient PublicTransport execution state and terminate this failed
        FSM path.

        No next state is selected.
        """
        self.agent.end_travel()
        self.agent.clear_public_transport_vehicle()
        self.agent.clear_public_transport_waiting_pattern()
        self.agent.pedestrian_dest = None
        self.agent.report_modal_result(ModalResult.FAILED)
        return


class PublicTransportCustomerMovingToDestState(PublicTransportCustomerStrategyBehaviour):
    """
    Execute and monitor one walking leg of the selected PublicTransport
    journey.

    The same state handles:

    - access walking from the customer origin to the first stop;
    - transfer walking between PublicTransport stops;
    - final walking from the last stop to the door-to-door destination.

    Walking before the first accepted boarding is recorded as
    ``phase="approach"``.

    Once the PublicTransport service has started, transfer and final walking
    are recorded as ``phase="service"``.

    Every walking movement uses ``movement_mode="walking"`` and explicitly
    clears ``transport_id`` because the customer is not inside a
    PublicTransport vehicle during that movement.

    Successful completion advances the current journey leg and returns to
    ``CUSTOMER_WAITING_TO_MOVE`` for dispatch of the next leg.
    """

    async def on_start(self):
        """Set the operational state after running the common startup hook."""
        await super().on_start()
        self.agent.status = CUSTOMER_MOVING_TO_DEST

    async def run(self):
        """Execute one walking iteration, then advance, wait or retry according to its outcome."""
        leg = self.agent.get_public_transport_current_leg()
        if leg is None:
            self.set_next_state(CUSTOMER_WAITING_TO_MOVE)
            return
        if leg.get('type') != 'walking':
            self.set_next_state(CUSTOMER_WAITING_TO_MOVE)
            return
        destination = leg.get('destination')
        if destination is None:
            logger.error(
                'Public transport customer {} has a walking leg without destination.'.format(
                    self.agent.name,
                )
            )
            await self.agent.sleep(5)
            self.set_next_state(CUSTOMER_MOVING_TO_DEST)
            return
        if self.agent.get("service") is None:
            logger.error(
                'Public transport customer {} has no service while executing '
                'a walking leg.'.format(
                    self.agent.name,
                )
            )
            self.set_next_state(CUSTOMER_WAITING_TO_MOVE)
            return
        phase = 'service' if self.agent.get("service_started") else 'approach'
        movement_details = {
            'transport_id': None,
            'leg_index': self.agent.get_public_transport_leg_index(),
            'movement_mode': 'walking',
        }
        outcome = await self.execute_walking_leg(destination, phase, movement_details)
        if outcome == 'completed':
            self.agent.complete_public_transport_walking_leg(leg)
            self.set_next_state(CUSTOMER_WAITING_TO_MOVE)
            return
        await self.agent.sleep(2 if outcome == 'route_failed' else 1)
        self.set_next_state(CUSTOMER_MOVING_TO_DEST)


class PublicTransportCustomerInStopState(PublicTransportCustomerStrategyBehaviour):
    """
    Request queue admission for the current PublicTransport leg.

    The current journey leg must define a directional Pattern, an origin stop,
    and a destination stop.

    ``current_stop`` may legitimately be unset when the journey begins directly
    at a stop. In that case the stop infrastructure performs the physical
    proximity validation. A different explicitly known current stop is treated
    as inconsistent journey state.

    Queue registration is operational stop infrastructure and is correlated by
    stop JID, Pattern, and destination stop rather than by canonical
    ``service_id``.

    After sending the queue request, the customer waits for one station reply.

    A valid ACCEPT establishes the logical current stop and waiting Pattern and
    advances to ``CUSTOMER_WAITING``.

    REFUSE, malformed responses, request failures, and queue-confirmation
    timeouts are retryable and remain in ``CUSTOMER_IN_STOP``.

    On timeout or an invalid response after a queue request, the customer
    cancels the queue entry before retrying because the stop queue does not
    guarantee duplicate suppression.
    """

    async def on_start(self):
        """Set the operational state after running the common startup hook."""
        await super().on_start()
        self.agent.status = CUSTOMER_IN_STOP

    async def run(self):
        """Request queue admission and cancel uncertain requests before retrying. A valid refusal clears only the waiting pattern."""
        leg = self.agent.get_public_transport_current_leg()
        if leg is None:
            self.set_next_state(CUSTOMER_WAITING_TO_MOVE)
            return
        if leg.get('type') != 'public_transport':
            self.set_next_state(CUSTOMER_WAITING_TO_MOVE)
            return
        details = self.agent.get_public_transport_leg_details(leg, require_stop_jid=True)
        if details is None:
            logger.error(
                'Public transport customer {} has an invalid public transport leg while '
                'entering a stop.'.format(
                    self.agent.name,
                )
            )
            self.set_next_state(CUSTOMER_WAITING_TO_MOVE)
            return
        pattern_id = details['pattern_id']
        origin_stop = details['origin_stop']
        origin_stop_id = details['origin_stop_id']
        origin_stop_jid = details['origin_stop_jid']
        destination_stop_id = details['destination_stop_id']
        current_stop = self.agent.get_public_transport_stop_id()
        if current_stop is not None and current_stop != origin_stop_id:
            logger.error(
                'Public transport customer {} cannot enter queue at stop {} because current '
                'logical stop is {}.'.format(
                    self.agent.name,
                    origin_stop_id,
                    current_stop,
                )
            )
            self.set_next_state(CUSTOMER_WAITING_TO_MOVE)
            return
        sent = await self.request_stop_queue(origin_stop, pattern_id, destination_stop_id)
        if not sent:
            logger.warning(
                'Public transport customer {} could not request queue {} at stop {}.'.format(
                    self.agent.name,
                    pattern_id,
                    origin_stop_id,
                )
            )
            self.set_next_state(CUSTOMER_IN_STOP)
            return
        outcome, station_id = await self.receive_stop_queue_response(origin_stop_jid)
        if outcome == 'accepted':
            self.agent.register_public_transport_queue(origin_stop_id, pattern_id)
            logger.info(
                'Public transport customer {} registered at stop {} waiting for pattern {} to'
                ' destination {}.'.format(
                    self.agent.name,
                    origin_stop_id,
                    pattern_id,
                    destination_stop_id,
                )
            )
            self.set_next_state(CUSTOMER_WAITING)
            return
        if outcome == 'refused':
            self.agent.clear_public_transport_waiting_pattern()
            logger.info(
                'Public transport customer {} was refused queue access at stop {} for pattern'
                ' {}.'.format(
                    self.agent.name,
                    origin_stop_id,
                    pattern_id,
                )
            )
            self.set_next_state(CUSTOMER_IN_STOP)
            return
        await self.cancel_stop_queue(origin_stop, pattern_id)
        if outcome == 'timeout':
            logger.warning(
                'Public transport customer {} did not receive queue confirmation from stop {}'
                ' for pattern {}. Cancelling before retry.'.format(
                    self.agent.name,
                    origin_stop_id,
                    pattern_id,
                )
            )
        elif outcome == 'invalid_json':
            logger.warning(
                'Public transport customer {} received invalid queue response from stop {}.'.format(
                    self.agent.name,
                    origin_stop_id,
                )
            )
        elif outcome == 'wrong_station':
            logger.warning(
                'Public transport customer {} received queue acceptance for unexpected '
                'station {}.'.format(
                    self.agent.name,
                    station_id,
                )
            )
        self.set_next_state(CUSTOMER_IN_STOP)


class PublicTransportCustomerWaitingState(PublicTransportCustomerStrategyBehaviour):
    """
    Wait reactively at a PublicTransport stop for a compatible vehicle.

    The customer has already been accepted into the queue associated with the
    current directional Pattern.

    No polling of FleetManagers, stops, or vehicles is performed.

    The state waits for REQUEST_PROTOCOL / INFORM_PERFORMATIVE
    ``public_transport_vehicle_available`` notifications sent by the exact
    origin stop.

    A notification is accepted only when stop and Pattern match the current
    journey leg and a concrete ``vehicle_id`` is supplied.

    The customer then sends a boarding request directly to that vehicle and
    stores it as the current provisional vehicle before entering
    ``CUSTOMER_WAITING_FOR_APPROVAL``.

    Unrelated, malformed, stale, or incompatible availability notifications are
    ignored while the customer remains reactively queued.
    """

    async def on_start(self):
        """Set the operational state after running the common startup hook."""
        await super().on_start()
        self.agent.status = CUSTOMER_WAITING

    async def run(self):
        """Wait for the first compatible vehicle whose boarding request can be sent. Ignore incompatible notifications and retry unsent requests."""
        leg = self.agent.get_public_transport_current_leg()
        if leg is None:
            self.set_next_state(CUSTOMER_WAITING_TO_MOVE)
            return
        if leg.get('type') != 'public_transport':
            self.set_next_state(CUSTOMER_WAITING_TO_MOVE)
            return
        details = self.agent.get_public_transport_leg_details(leg, require_stop_jid=True)
        if details is None:
            logger.error(
                'Public transport customer {} has an invalid public transport leg while '
                'waiting at stop.'.format(
                    self.agent.name,
                )
            )
            self.set_next_state(CUSTOMER_WAITING_TO_MOVE)
            return
        pattern_id = details['pattern_id']
        origin_stop_id = details['origin_stop_id']
        origin_stop_jid = details['origin_stop_jid']
        destination_stop_id = details['destination_stop_id']
        if self.agent.get_public_transport_stop_id() != origin_stop_id:
            logger.error(
                'Public transport customer {} is waiting at logical stop {}, but current leg '
                'starts at {}.'.format(
                    self.agent.name,
                    self.agent.get_public_transport_stop_id(),
                    origin_stop_id,
                )
            )
            self.set_next_state(CUSTOMER_WAITING_TO_MOVE)
            return
        if self.agent.get_public_transport_waiting_pattern_id() != pattern_id:
            logger.error(
                'Public transport customer {} is waiting for pattern {}, but current leg '
                'requires {}.'.format(
                    self.agent.name,
                    self.agent.get_public_transport_waiting_pattern_id(),
                    pattern_id,
                )
            )
            self.set_next_state(CUSTOMER_WAITING_TO_MOVE)
            return
        expected_sender = self._bare_jid(str(origin_stop_jid))
        while True:
            vehicle_id = await self.receive_available_vehicle(origin_stop_id, pattern_id, expected_sender)
            if vehicle_id is None:
                continue
            sent = await self.request_boarding(vehicle_id, leg)
            if not sent:
                logger.warning(
                    'Public transport customer {} could not request boarding to vehicle {}.'.format(
                        self.agent.name,
                        vehicle_id,
                    )
                )
                continue
            self.agent.set_public_transport_vehicle_id(vehicle_id)
            logger.info(
                'Public transport customer {} requesting boarding to vehicle {} at stop {} '
                'for pattern {} towards {}.'.format(
                    self.agent.name,
                    vehicle_id,
                    origin_stop_id,
                    pattern_id,
                    destination_stop_id,
                )
            )
            self.set_next_state(CUSTOMER_WAITING_FOR_APPROVAL)
            return


class PublicTransportCustomerWaitingForApprovalState(PublicTransportCustomerStrategyBehaviour):
    """
    Resolve one direct PublicTransport boarding request.

    The state waits only for ACCEPT_PERFORMATIVE or REFUSE_PERFORMATIVE from the
    currently selected candidate vehicle.

    Boarding responses must carry the current ``service_id`` and match the
    directional Pattern, origin stop, and destination stop.

    The first accepted boarding emits ``service_started``. Later transfers reuse
    the same ``service_id`` and emit no second start; each vehicle emits its own
    ``service_assigned``.

    After acceptance, the customer clears stop-queue execution state and enters
    ``CUSTOMER_IN_TRANSPORT``.

    REFUSE clears only the candidate vehicle and returns to ``CUSTOMER_WAITING``.
    The customer remains in the same stop queue and may board a later
    compatible vehicle without creating a new service.
    """

    async def on_start(self):
        """Set the operational state after running the common startup hook."""
        await super().on_start()
        self.agent.status = CUSTOMER_WAITING_FOR_APPROVAL

    async def run(self):
        """
        Process one boarding acceptance or refusal for the current service.
        """
        leg = self.agent.get_public_transport_current_leg()
        if leg is None:
            self.agent.clear_public_transport_vehicle()
            self.set_next_state(CUSTOMER_WAITING_TO_MOVE)
            return
        if leg.get('type') != 'public_transport':
            self.agent.clear_public_transport_vehicle()
            self.set_next_state(CUSTOMER_WAITING_TO_MOVE)
            return
        vehicle_id = self.agent.get_public_transport_vehicle_id()
        if vehicle_id is None:
            self.set_next_state(CUSTOMER_WAITING)
            return
        details = self.agent.get_public_transport_leg_details(leg, require_stop_jid=False)
        if details is None:
            logger.error(
                'Public transport customer {} has an invalid public transport leg while '
                'waiting for boarding approval.'.format(
                    self.agent.name,
                )
            )
            self.agent.clear_public_transport_vehicle()
            self.agent.get("service")["transport_id"] = None
            self.set_next_state(CUSTOMER_WAITING)
            return
        pattern_id = details['pattern_id']
        origin_stop_id = details['origin_stop_id']
        destination_stop_id = details['destination_stop_id']
        expected_vehicle = self._bare_jid(vehicle_id)
        while True:
            response = await self.receive_boarding_response(expected_vehicle, pattern_id, origin_stop_id, destination_stop_id)
            if response is None:
                continue
            performative, content = response
            if performative == ACCEPT_PERFORMATIVE:
                logger.info(
                    'Public transport customer {} boarded vehicle {} at stop {} on pattern {} '
                    'towards {}.'.format(
                        self.agent.name,
                        expected_vehicle,
                        origin_stop_id,
                        pattern_id,
                        destination_stop_id,
                    )
                )
                self.register_boarding_service(expected_vehicle, content, leg, pattern_id, origin_stop_id, destination_stop_id)
                self.agent.register_public_transport_boarding(vehicle_id)
                self.set_next_state(CUSTOMER_IN_TRANSPORT)
                return
            if performative == REFUSE_PERFORMATIVE:
                logger.info(
                    'Public transport customer {} was refused boarding by vehicle {} at stop {} '
                    'on pattern {}.'.format(
                        self.agent.name,
                        expected_vehicle,
                        origin_stop_id,
                        pattern_id,
                    )
                )
                self.agent.get("service")["transport_id"] = None
                self.agent.clear_public_transport_vehicle()
                self.set_next_state(CUSTOMER_WAITING)
                return


class PublicTransportCustomerInTransportState(PublicTransportCustomerStrategyBehaviour):
    """
    Track one accepted PublicTransport vehicle leg until the requested
    alighting stop is reached.

    The current vehicle, Pattern, origin stop, and destination stop are derived
    from the selected journey leg.

    The customer waits reactively for
    ``public_transport_arrival`` from the exact boarded vehicle.

    Arrival messages must match the active canonical service and additionally
    identify the expected vehicle, Pattern, and destination stop.

    On valid arrival, the customer's physical position is synchronized with
    the destination-stop position when available.

    The destination stop becomes the new logical current stop, provisional
    vehicle and waiting-Pattern state are cleared, and the completed
    PublicTransport leg advances exactly once.

    Execution then returns to ``CUSTOMER_WAITING_TO_MOVE`` so the next walking,
    transfer, PublicTransport, or terminal leg can be dispatched.

    Vehicle arrival does not emit ``service_completed`` because the complete
    door-to-door Journey may still contain additional legs.
    """

    async def on_start(self):
        """Set the operational state after running the common startup hook."""
        await super().on_start()
        self.agent.status = CUSTOMER_IN_TRANSPORT

    async def run(self):
        """Wait for a correlated arrival, synchronise position and complete the current leg."""
        leg = self.agent.get_public_transport_current_leg()
        if leg is None:
            logger.error(
                'Public transport customer {} has no current leg while travelling.'.format(
                    self.agent.name,
                )
            )
            self.agent.clear_public_transport_vehicle()
            self.set_next_state(CUSTOMER_WAITING_TO_MOVE)
            return
        if leg.get('type') != 'public_transport':
            logger.error(
                'Public transport customer {} is in transport but current leg type is {}.'.format(
                    self.agent.name,
                    leg.get('type'),
                )
            )
            self.agent.clear_public_transport_vehicle()
            self.set_next_state(CUSTOMER_WAITING_TO_MOVE)
            return
        vehicle_id = self.agent.get_public_transport_vehicle_id()
        if vehicle_id is None:
            logger.error(
                'Public transport customer {} is in transport without current_vehicle.'.format(
                    self.agent.name,
                )
            )
            self.set_next_state(CUSTOMER_WAITING_TO_MOVE)
            return
        details = self.agent.get_public_transport_leg_details(leg, require_stop_jid=False)
        if details is None:
            logger.error(
                'Public transport customer {} has an invalid public transport leg while '
                'travelling.'.format(
                    self.agent.name,
                )
            )
            self.set_next_state(CUSTOMER_WAITING_TO_MOVE)
            return
        pattern_id = details['pattern_id']
        destination_stop = details['destination_stop']
        destination_stop_id = details['destination_stop_id']
        expected_vehicle = self._bare_jid(vehicle_id)
        while True:
            arrival = await self.receive_transport_arrival(expected_vehicle, pattern_id, destination_stop_id)
            if arrival is None:
                continue
            await self.synchronise_arrival_position(destination_stop)
            self.agent.complete_public_transport_vehicle_leg(destination_stop_id)
            logger.info(
                'Public transport customer {} left vehicle {} at stop {} after completing '
                'pattern {}.'.format(
                    self.agent.name,
                    expected_vehicle,
                    destination_stop_id,
                    pattern_id,
                )
            )
            self.set_next_state(CUSTOMER_WAITING_TO_MOVE)
            return


class PublicTransportCustomerInDestState(PublicTransportCustomerStrategyBehaviour):
    """
    Terminal successful state of the complete PublicTransport door-to-door
    Journey.

    This state is reached only after the central dispatcher determines that all
    selected journey legs have been consumed.

    If the customer boarded at least one vehicle, it emits ``service_completed``
    with final journey summary metadata including transfers, walking distance,
    PublicTransport stops, and total leg count, and the service is cleared.
    A journey without any boarding is reported as a failed modal step.

    Vehicle execution state, waiting Pattern and pedestrian destination are
    cleared in ``run()``.

    No next state is selected, allowing the PublicTransport FSM to terminate
    naturally with its explicitly reported outcome.
    """

    async def on_start(self):
        """Initialize the operational state and record its entry."""
        await super().on_start()
        self.agent.status = CUSTOMER_IN_DEST
        journey = self.agent.get_public_transport_journey() or {}
        # A journey is completed only if the customer boarded a vehicle.
        completed = bool(self.agent.get("service_started"))
        if completed:
            # Event: service_completed
            self.agent.events_store.emit(
                event_type="service_completed",
                details=dict(
                    self.agent.get("service"),
                    final_position=self.agent.get_position(),
                    transfers=journey.get('transfers', 0),
                    walking_distance_m=journey.get('walking_distance', 0),
                    public_transport_stops=journey.get('public_transport_stops', 0),
                    legs=len(journey.get('legs', [])),
                ),
            )
            self.agent.set("service", None)
            self.agent.set("service_started", None)
            logger.info(
                'Public transport customer {} completed its journey at {}.'.format(
                    self.agent.name,
                    self.agent.get_position(),
                )
            )
        self.agent.report_modal_result(
            ModalResult.SUCCESS if completed else ModalResult.FAILED
        )

    async def run(self):
        """
        Clear residual PublicTransport execution state and terminate the successful
        FSM path.
        """
        self.agent.end_travel()
        self.agent.clear_public_transport_vehicle()
        self.agent.clear_public_transport_waiting_pattern()
        self.agent.pedestrian_dest = None
        return


class FSMPublicTransportCustomerStrategyBehaviour(
    FSMSimfleetBehaviour
):
    """
    Finite-state customer strategy for door-to-door PublicTransport journeys.

    The FSM coordinates nine states covering:

    - FleetManager discovery and journey planning;
    - walking access, transfer, and final walking legs;
    - stop-queue admission;
    - reactive waiting for compatible vehicles;
    - boarding negotiation;
    - active PublicTransport travel;
    - successful and failed terminal outcomes.

    One persistent ``service_id`` spans the complete Journey even when several
    vehicles and transfers are used.

    Public ``service_assigned`` may occur once per accepted boarding and is
    emitted by the corresponding vehicle.

    The customer emits ``service_started`` only for the first successful
    boarding, and owns the unique ``service_completed`` or ``service_failed``
    terminal for the complete door-to-door Journey.

    Terminal states report an explicit modal outcome. The orchestrator
    waits for full FSM termination before inspecting that outcome.

    Generic FSM lifecycle instrumentation is inherited from
    FSMSimfleetBehaviour.
    """

    strategy_profile = StrategyProfile(
        family="public_transport",
        capabilities=(PublicTransportMixin, PedestrianAgent),
        protocols=(REQUEST_PROTOCOL,),
        reset_method="reset_public_transport_context",
    )


    def setup(
        self
    ):
        """
        Register PublicTransport customer states and permitted transitions.
        """
        #
        # States
        #

        self.add_state(
            CUSTOMER_WAITING_TO_MOVE,
            PublicTransportCustomerWaitingToMoveState(),
            initial=True
        )

        self.add_state(
            CUSTOMER_WAITING_FOR_JOURNEY,
            PublicTransportCustomerWaitingForJourneyState()
        )

        self.add_state(
            CUSTOMER_MOVING_TO_DEST,
            PublicTransportCustomerMovingToDestState()
        )

        self.add_state(
            CUSTOMER_IN_STOP,
            PublicTransportCustomerInStopState()
        )

        self.add_state(
            CUSTOMER_WAITING,
            PublicTransportCustomerWaitingState()
        )

        self.add_state(
            CUSTOMER_WAITING_FOR_APPROVAL,
            PublicTransportCustomerWaitingForApprovalState()
        )

        self.add_state(
            CUSTOMER_IN_TRANSPORT,
            PublicTransportCustomerInTransportState()
        )

        self.add_state(
            CUSTOMER_IN_DEST,
            PublicTransportCustomerInDestState()
        )

        self.add_state(
            CUSTOMER_JOURNEY_FAILED,
            PublicTransportCustomerJourneyFailedState()
        )

        #
        # CUSTOMER_WAITING_TO_MOVE
        #

        self.add_transition(
            CUSTOMER_WAITING_TO_MOVE,
            CUSTOMER_WAITING_TO_MOVE
        )

        self.add_transition(
            CUSTOMER_WAITING_TO_MOVE,
            CUSTOMER_WAITING_FOR_JOURNEY
        )

        self.add_transition(
            CUSTOMER_WAITING_TO_MOVE,
            CUSTOMER_MOVING_TO_DEST
        )

        self.add_transition(
            CUSTOMER_WAITING_TO_MOVE,
            CUSTOMER_IN_STOP
        )

        self.add_transition(
            CUSTOMER_WAITING_TO_MOVE,
            CUSTOMER_IN_DEST
        )

        #
        # CUSTOMER_WAITING_FOR_JOURNEY
        #

        self.add_transition(
            CUSTOMER_WAITING_FOR_JOURNEY,
            CUSTOMER_WAITING_TO_MOVE
        )

        self.add_transition(
            CUSTOMER_WAITING_FOR_JOURNEY,
            CUSTOMER_JOURNEY_FAILED
        )

        #
        # CUSTOMER_MOVING_TO_DEST
        #

        self.add_transition(
            CUSTOMER_MOVING_TO_DEST,
            CUSTOMER_MOVING_TO_DEST
        )

        self.add_transition(
            CUSTOMER_MOVING_TO_DEST,
            CUSTOMER_WAITING_TO_MOVE
        )

        #
        # CUSTOMER_IN_STOP
        #

        self.add_transition(
            CUSTOMER_IN_STOP,
            CUSTOMER_IN_STOP
        )

        self.add_transition(
            CUSTOMER_IN_STOP,
            CUSTOMER_WAITING
        )

        self.add_transition(
            CUSTOMER_IN_STOP,
            CUSTOMER_WAITING_TO_MOVE
        )

        #
        # CUSTOMER_WAITING
        #

        self.add_transition(
            CUSTOMER_WAITING,
            CUSTOMER_WAITING
        )

        self.add_transition(
            CUSTOMER_WAITING,
            CUSTOMER_WAITING_FOR_APPROVAL
        )

        self.add_transition(
            CUSTOMER_WAITING,
            CUSTOMER_WAITING_TO_MOVE
        )

        #
        # CUSTOMER_WAITING_FOR_APPROVAL
        #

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
            CUSTOMER_IN_TRANSPORT
        )

        self.add_transition(
            CUSTOMER_WAITING_FOR_APPROVAL,
            CUSTOMER_WAITING_TO_MOVE
        )

        #
        # CUSTOMER_IN_TRANSPORT
        #

        self.add_transition(
            CUSTOMER_IN_TRANSPORT,
            CUSTOMER_IN_TRANSPORT
        )

        self.add_transition(
            CUSTOMER_IN_TRANSPORT,
            CUSTOMER_WAITING_TO_MOVE
        )

        #
        # Successful terminal state
        #

        self.add_transition(
            CUSTOMER_IN_DEST,
            CUSTOMER_IN_DEST
        )

        #
        # Failed terminal state
        #

        self.add_transition(
            CUSTOMER_JOURNEY_FAILED,
            CUSTOMER_JOURNEY_FAILED
        )
