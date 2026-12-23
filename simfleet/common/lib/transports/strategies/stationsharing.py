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


class StationSharingStrategyBehaviour(State):
    """
    Base SPADE State shared by the StationSharing transport FSM.

    The vehicle takes part in a trip that the customer started. The customer
    creates the service, emits ``service_requested`` and ``service_assigned``,
    and closes the trip with ``service_completed`` or ``service_failed``.

    The vehicle stores the same identifiers in ``self.agent.get("service")`` and
    emits:

    - ``service_started`` when the assigned customer asks for the trip;
    - ``movement_completed`` with ``phase="service"`` on arrival at the
      destination station.

    A successful registration at the destination station ends the vehicle's part
    of the trip. The customer's trip may still go on with a final walk.

    State registration and transitions belong to
    FSMStationSharingStrategyBehaviour.
    """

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
        Send a StationSharing service message to the active customer.

        Messages use REQUEST_PROTOCOL and the given performative. The identifiers of
        the active service are added to the content.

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
        msg.body = json.dumps(dict(content, **self.agent.get("service")))

        await self.send(
            msg
        )

    async def send_station_registration(
        self,
        station_id
    ):
        """
        Ask a station to register this StationSharing vehicle.

        The request uses REGISTER_PROTOCOL / REQUEST_PERFORMATIVE and carries the
        vehicle name, JID and fleet type. When a service is active, its identifiers
        are added to the content.

        It is used for the normal registration at the destination station and for the
        return to the origin station after a route failure. It emits no event.

        Args:
            station_id: Target sharing-station JID.
        """
        content = {
            "name": self.agent.name,
            "jid": str(self.agent.jid),
            "fleet_type": self.agent.fleet_type,
        }
        service = self.agent.get("service")
        if service is not None:
            content.update(service)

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
    Wait for a trip request from the customer assigned to this vehicle.

    A valid REQUEST_PROTOCOL / PROPOSE_PERFORMATIVE message stores the service,
    emits ``service_started``, adds the customer as onboard and removes the
    vehicle's station registration before moving.

    A successful route goes to ``TRANSPORT_MOVING_TO_DESTINATION``. If the vehicle
    is already at the destination station, a zero-distance ``movement_completed``
    is emitted and registration is requested at once.

    If no route is found, the customer is informed. When the origin station is
    known, the vehicle sets ``returning_to_origin`` and asks that station to
    register it again.

    Other errors stop the vehicle through ``TRANSPORT_IN_DEST``.
    """
    async def on_start(self):
        await super().on_start()
        self.agent.status = TRANSPORT_WAITING
        logger.debug("{} in Station Sharing Waiting State".format(self.agent.jid))

    async def run(self):
        """
        Start one StationSharing vehicle trip.

        Timeouts, other protocols or performatives, messages that are not JSON and
        requests without customer, destination or destination station keep the
        vehicle waiting.

        A valid request:

        1. stores the service in ``self.agent.get("service")``;
        2. emits ``service_started``;
        3. remembers the origin and destination stations;
        4. adds the customer as onboard;
        5. marks the vehicle as not registered in a station;
        6. moves to the destination station.

        AlreadyInDestination emits ``movement_completed`` with distance 0.0 and
        requests destination registration.

        PathRequestException informs the customer with ``service_route_failed``. When
        an origin station is known, ``returning_to_origin`` is set and the vehicle
        asks to be registered there again.

        Other errors inform the customer, clear the service and enter
        ``TRANSPORT_IN_DEST``.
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

        customer_id = content.get("customer_id") or content.get("user_id")
        origin = content.get("origin")
        dest = content.get("dest")
        destination_station = content.get("destination_station")
        if (
            customer_id is None
            or dest is None
            or destination_station is None
            or content.get("service_id") is None
            or content.get("user_id") is None
        ):
            self.set_next_state(TRANSPORT_WAITING)
            return

        # The customer emits service_assigned when the origin station supplies
        # this vehicle; the vehicle emits service_started.
        service = {
            "service_id": content["service_id"],
            "modality": "station_sharing",
            "user_id": self.agent.bare_jid(content["user_id"]),
            "transport_id": self.agent.bare_jid(self.agent.jid),
        }
        self.agent.set("service", service)
        # Event: service_started
        self.agent.events_store.emit(
            event_type="service_started",
            details=dict(service),
        )

        self.agent.set_origin_station(self.agent.get_registration_fleet())
        self.agent.set_destination_station(destination_station)
        self.agent.add_customer_in_transport(
            customer_id=customer_id,
            origin=origin,
            dest=dest,
            service_id=self.agent.get("service")["service_id"],
        )
        self.agent.set_registration(False)

        try:
            await self.agent.move_to(dest)

        except AlreadyInDestination:
            # Event: movement_completed
            self.agent.events_store.emit(
                event_type="movement_completed",
                details=dict(self.agent.get("service"), phase="service", distance_m=0.0),
            )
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
                self.agent.set("returning_to_origin", True)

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
            await self.inform_customer(
                customer_id,
                REFUSE_PERFORMATIVE,
                {"failure_reason": reason, "reason": reason},
            )
            self.agent.remove_customer_in_transport(customer_id)
            self.agent.set("service", None)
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
    Wait for the vehicle to reach the destination station.

    MovableMixin moves the vehicle. On arrival, ``movement_completed`` with
    ``phase="service"`` is emitted and registration at the destination station is
    requested.

    The vehicle is not available again until that station accepts it.
    """
    async def on_start(self):
        await super().on_start()
        self.agent.status = TRANSPORT_MOVING_TO_DESTINATION
        logger.debug("{} moving to destination station".format(self.agent.jid))

    async def run(self):
        """
        Check arrival at the destination station.

        Without an onboard customer or an active service, the vehicle enters
        ``TRANSPORT_IN_DEST``.

        While moving, the FSM stays in ``TRANSPORT_MOVING_TO_DESTINATION``.

        On arrival, ``movement_completed`` is emitted with the route distance. The
        vehicle then asks the destination station to register it and enters
        ``TRANSPORT_WAITING_FOR_STATION_APPROVAL``. Without a destination station, the
        customer is informed with ``destination_station_missing`` and the vehicle
        enters ``TRANSPORT_IN_DEST``.
        """
        current_customers = self.agent.get("current_customer") or {}
        service = self.agent.get("service")
        if not current_customers or service is None:
            if service is not None:
                self.agent.set("service", None)
            self.agent.status = TRANSPORT_IN_DEST
            self.set_next_state(TRANSPORT_IN_DEST)
            return

        customer_id = next(iter(current_customers))
        if not self.agent.is_in_destination():
            self.set_next_state(TRANSPORT_MOVING_TO_DESTINATION)
            await self.agent.sleep(1)
            return

        # Event: movement_completed
        self.agent.events_store.emit(
            event_type="movement_completed",
            details=dict(self.agent.get("service"), phase="service", distance_m=float(self.agent.last_route_distance)),
        )

        destination_station = self.agent.get_destination_station()
        if destination_station is None:
            reason = "destination_station_missing"
            await self.inform_customer(
                customer_id,
                REFUSE_PERFORMATIVE,
                {"failure_reason": reason, "reason": reason},
            )
            self.agent.set("service", None)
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
    Wait for the target station to accept or refuse the registration.

    The target station is either:

    - the destination station, after a completed trip; or
    - the origin station, after a route failure (``returning_to_origin`` set).

    ACCEPT at the destination informs the customer that the vehicle arrived,
    clears the service and returns to ``TRANSPORT_WAITING``.

    ACCEPT at the origin clears the failed service and returns to
    ``TRANSPORT_WAITING`` without a new message to the customer.

    REFUSE informs the customer of the station failure and enters
    ``TRANSPORT_IN_DEST``.

    Timeouts, other protocols, other senders and other performatives keep the
    vehicle waiting.
    """
    async def on_start(self):
        await super().on_start()
        self.agent.status = TRANSPORT_WAITING_FOR_STATION_APPROVAL
        logger.debug("{} waiting for destination station approval".format(self.agent.jid))

    async def run(self):
        """
        Handle the station's answer to the registration request.

        ``returning_to_origin`` tells whether the vehicle is going back to its origin
        station after a route failure.

        The answer must use REGISTER_PROTOCOL and come from the target station.

        On ACCEPT:

        - the station registration is restored;
        - after a route failure, ``returning_to_origin`` is cleared, the customer and
          the service are removed and the vehicle returns to waiting;
        - otherwise the customer is informed with ``CUSTOMER_IN_DEST``, the completed
          assignments are counted, the service is cleared and the vehicle returns to
          waiting.

        On REFUSE, the customer is informed with ``station_operation_failed`` and
        ``failure_operation="drop"``, the service is cleared and the vehicle enters
        ``TRANSPORT_IN_DEST``.
        """
        # Set after a route failure, when the vehicle goes back to its origin station.
        recovering_failed_service = bool(self.agent.get("returning_to_origin"))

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
                self.agent.set("returning_to_origin", None)
                self.agent.remove_customer_in_transport(customer_id)

                self.agent.clear_origin_station()
                self.agent.clear_destination_station()

                self.agent.set("service", None)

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

            self.agent.remove_customer_in_transport(customer_id)
            self.agent.increment_completed_assignments()
            self.agent.clear_origin_station()
            self.agent.clear_destination_station()
            self.agent.set("service", None)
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
            self.agent.set("returning_to_origin", None)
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
            self.agent.set("service", None)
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
    Terminal failure state of the StationSharing transport FSM.

    A successful trip never ends here: destination registration returns the
    vehicle to ``TRANSPORT_WAITING``.

    The vehicle enters this state when it cannot recover from a trip or station
    failure. ``run()`` stops the agent.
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
        Stop the StationSharing transport after a failure.
        """
        await self.agent.stop()


class FSMStationSharingStrategyBehaviour(
    FSMSimfleetBehaviour
):
    """
    Finite-state strategy for a StationSharing transport.

    The FSM contains four states:

    ``TRANSPORT_WAITING``
        Receive the assigned customer's trip request, emit ``service_started``
        and start moving.

    ``TRANSPORT_MOVING_TO_DESTINATION``
        Wait for arrival, emit ``movement_completed`` and request registration
        at the destination station.

    ``TRANSPORT_WAITING_FOR_STATION_APPROVAL``
        Handle the registration at the destination station, or at the origin
        station after a route failure.

    ``TRANSPORT_IN_DEST``
        Terminal failure state that stops the vehicle.

    After a successful trip the vehicle returns to ``TRANSPORT_WAITING`` for new
    customers.

    The customer emits ``service_requested``, ``service_assigned`` and the final
    ``service_completed`` / ``service_failed``. The vehicle emits
    ``service_started`` and the station-to-station ``movement_completed``.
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
