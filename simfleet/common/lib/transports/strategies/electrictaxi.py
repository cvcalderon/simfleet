from uuid import uuid4
import json

from loguru import logger
from simfleet.utils.abstractstrategies import FSMSimfleetBehaviour

from spade.behaviour import State
from spade.message import Message

from simfleet.communications.protocol import (
    REQUEST_PROTOCOL,
    REQUEST_PERFORMATIVE,
    INFORM_PERFORMATIVE,
    CANCEL_PERFORMATIVE,
    ACCEPT_PERFORMATIVE,
    REFUSE_PERFORMATIVE,
    PROPOSE_PERFORMATIVE
)

from simfleet.utils.helpers import (
    PathRequestException,
    AlreadyInDestination
)
from simfleet.utils.status import TRANSPORT_WAITING, TRANSPORT_WAITING_FOR_APPROVAL, TRANSPORT_MOVING_TO_CUSTOMER, \
    TRANSPORT_ARRIVED_AT_CUSTOMER, TRANSPORT_IN_CUSTOMER_PLACE, TRANSPORT_MOVING_TO_DESTINATION, \
    TRANSPORT_ARRIVED_AT_DESTINATION, TRANSPORT_MOVING_TO_STATION, TRANSPORT_IN_STATION_PLACE, \
    TRANSPORT_IN_WAITING_LIST, TRANSPORT_NEEDS_CHARGING, TRANSPORT_CHARGING, CUSTOMER_IN_TRANSPORT, CUSTOMER_IN_DEST, \
    TRANSPORT_WAITING_FOR_RETURN, TRANSPORT_MOVING_TO_RETURN


# ==================================================================
# ---------------------- Strategy Behaviour ------------------------
# ==================================================================

class ElectricTaxiStrategyBehaviour(State):
    """
    Base SPADE State shared by the ElectricTaxi transport FSMs.

    The class provides the common ElectricTaxi helpers:

    - REQUEST_PROTOCOL messaging with customers;
    - charging-station selection and access requests;
    - autonomy checks;
    - Taxi-style return-point requests.

    The ElectricTaxi keeps two independent records in the agent:

    - ``self.agent.get("service")``: the current customer service
      (``service_id``, ``modality``, ``user_id``, ``transport_id``). The
      customer creates the ``service_id``.
    - ``self.agent.get("charging")``: the current charging session
      (``charging_id``, ``modality``, ``transport_id``, ``station_id``). The
      ElectricTaxi creates the ``charging_id``.

    The two identifiers belong to different metric entities. Each state emits
    its events directly with ``self.agent.events_store.emit``.

    This class is an FSM state helper; state registration and transitions
    belong to FSMElectricTaxiBehaviour and FSMNPRElectricTaxiBehaviour.
    """

    async def on_start(self):
        """
        Log entry into one concrete ElectricTaxi FSM state.

        Generic FSM lifecycle instrumentation belongs to
        FSMElectricTaxiBehaviour rather than to individual State transitions.
        """
        # await super().on_start()
        logger.debug(
            "Agent[{}]: Strategy {} started.".format(
                self.agent.name, type(self).__name__
            )
        )

    async def on_end(self):
        """
        Log exit from one concrete ElectricTaxi FSM state.
        """
        # await super().on_start()
        logger.debug(
            "Agent[{}]: Strategy {} finished.".format(
                self.agent.name, type(self).__name__
            )
        )

    async def go_to_the_station(self, station_id, dest):
        """
        Bind the selected charging station as the ElectricTaxi current station.

        This helper does not perform physical movement and does not modify
        autonomy. Route execution is started separately by the charging FSM state
        through ``move_to()``.

        Args:
            station_id: Selected charging-station JID.
            dest: Station coordinates retained by the caller for route planning.
        """
        logger.info(
            "Agent[{}]: On route to station [{}]".format(
                self.agent.name,
                station_id
            )
        )

        self.agent.set_current_station(
            station_id
        )

    def check_and_decrease_autonomy(
        self,
        customer_orig,
        customer_dest
    ):
        """
        Validate and reserve autonomy for one complete customer service.

        Required distance is estimated as current position to customer origin plus
        customer origin to destination using ChargeableMixin's straight-line
        distance model.

        When sufficient autonomy remains above the configured reserve, the full
        estimated service distance is immediately deducted.

        Args:
            customer_orig: Customer pickup coordinates.
            customer_dest: Customer destination coordinates.

        Returns:
            bool: True when sufficient autonomy existed and was deducted.
        """
        travel_km = self.agent.calculate_service_km(
            customer_orig,
            customer_dest
        )

        if not self.agent.has_enough_autonomy_km(
            travel_km
        ):
            return False

        self.agent.decrease_autonomy_km(
            travel_km
        )

        return True

    async def drop_station(self):
        """
        Clear ElectricTaxi charging-station assignment state.

        Both the current station and cached nearby-station selection are removed.
        """

        logger.debug(
            "Agent[{}]: The agent has dropped the station [{}].".format(
                self.agent.agent_id,
                self.agent.get_current_station()
            )
        )

        self.agent.clear_current_station()
        self.agent.clear_nearby_station()

    async def request_access_station(self, station_id, content):
        """
        Request access to one charging-station service.

        A REQUEST_PROTOCOL / REQUEST_PERFORMATIVE message containing the supplied
        service payload is sent directly to the selected station.

        Args:
            station_id: Charging-station JID.
            content (dict | None): Requested service data.
        """

        if content is None:
            content = {}
        reply = Message()
        reply.to = station_id
        reply.set_metadata("protocol", REQUEST_PROTOCOL)
        reply.set_metadata("performative", REQUEST_PERFORMATIVE)
        reply.body = json.dumps(content)
        logger.debug(
            "Agent[{}]: The agent requesting access to [{}]".format(
                self.agent.name,
                station_id,
                reply.body
            )
        )
        await self.send(reply)

    async def send_proposal(self, customer_id, content=None):
        """
        Send an ElectricTaxi service proposal to a customer.

        The message uses REQUEST_PROTOCOL / PROPOSE_PERFORMATIVE.

        Args:
            customer_id: Customer JID.
            content (dict | None): Proposal payload.
        """
        if content is None:
            content = {}
        logger.info(
            "Agent[{}]: The agent sent proposal to agent [{}]".format(self.agent.name, customer_id)
        )
        reply = Message()
        reply.to = customer_id
        reply.set_metadata("protocol", REQUEST_PROTOCOL)
        reply.set_metadata("performative", PROPOSE_PERFORMATIVE)
        reply.body = json.dumps(content)
        await self.send(reply)

    async def cancel_proposal(self, agent_id, content=None):
        """
        Cancels a previously sent proposal.

        Args:
            agent_id (str): The ID of the customer.
            content (dict, optional): Additional content for the cancellation. Defaults to None.
        """
        if content is None:
            content = {}
        service = self.agent.get("service")
        if service is not None:
            content = dict(content, **service)
        logger.info(
            "Agent[{}]: The agent sent cancel proposal to agent [{}]".format(
                self.agent.name, agent_id
            )
        )
        reply = Message()
        reply.to = agent_id
        reply.set_metadata("protocol", REQUEST_PROTOCOL)
        reply.set_metadata("performative", CANCEL_PERFORMATIVE)
        reply.body = json.dumps(content)
        await self.send(reply)

    async def inform_customer(self, customer_id, status, data=None):
        """
        Sends a message to inform the customer of the transport's new status.

        Args:
            customer_id (str): The ID of the customer.
            status (int): The new status code.
            data (dict, optional): Additional information about the status.
        """
        if data is None:
            data = {}
        service = self.agent.get("service")
        if service is not None:
            data = dict(data, **service)
        msg = Message()
        msg.to = customer_id
        msg.set_metadata("protocol", REQUEST_PROTOCOL)
        msg.set_metadata("performative", INFORM_PERFORMATIVE)
        data["status"] = status
        if status == CUSTOMER_IN_DEST:
            data["location"] = self.agent.get_position()
        msg.body = json.dumps(data)
        await self.send(msg)

    async def cancel_customer(self, customer_id, data=None):
        """
        Cancels the assignment of a customer and informs them via a message.

        Args:
            customer_id (str): The ID of the customer.
            data (dict, optional): Additional cancellation-related information.
        """
        logger.error(
            "Agent[{}]: The agent could not get a path to customer [{}].".format(
                self.agent.agent_id, self.agent.get("current_customer")
            )
        )
        if data is None:
            data = {}
        service = self.agent.get("service")
        if service is not None:
            data = dict(data, **service)
        reply = Message()
        reply.to = customer_id
        reply.set_metadata("protocol", REQUEST_PROTOCOL)
        reply.set_metadata("performative", CANCEL_PERFORMATIVE)
        reply.body = json.dumps(data)
        logger.debug(
            "Agent[{}]: The agent sent cancel proposal to customer [{}]".format(
                self.agent.agent_id, customer_id
            )
        )
        await self.send(reply)

    async def request_return_position(self):
        """
        Request an operational ElectricTaxi return point from its FleetManager.

        A ``taxi_return`` REQUEST_PROTOCOL message containing the current position
        is sent to the registered FleetManager.

        If no FleetManager is configured, the request is skipped.
        """
        fleetmanager = self.agent.get_registration_fleet()

        if not fleetmanager:
            logger.warning(
                "Agent[{}]: No fleet manager configured for electric taxi return.".format(
                    self.agent.name
                )
            )
            return

        msg = Message()

        msg.to = str(fleetmanager)
        msg.set_metadata(
            "protocol",
            REQUEST_PROTOCOL
        )
        msg.set_metadata(
            "performative",
            REQUEST_PERFORMATIVE
        )

        msg.body = json.dumps(
            {
                "request_type": "taxi_return",
                "position": self.agent.get_position(),
            }
        )

        logger.debug(
            "Agent[{}]: Requesting return point from [{}] at position {}.".format(
                self.agent.name,
                fleetmanager,
                self.agent.get_position()
            )
        )

        await self.send(msg)

    async def run(self):
        """
        Execute the concrete ElectricTaxi FSM state.

        Raises:
            NotImplementedError: When a concrete state does not provide an
                implementation.
        """
        raise NotImplementedError

# ==================================================================
# -------------------------End Behaviour----------------------------
# ==================================================================


################################################################
#                                                              #
#              Point Of Return Electric Taxi Strategy          #
#                                                              #
################################################################

class ElectricTaxiWaitingState(ElectricTaxiStrategyBehaviour):
    """
    Wait for customer requests while the ElectricTaxi is available.

    A REQUEST_PERFORMATIVE creates the service from the request. With enough
    autonomy for the whole service the ElectricTaxi proposes it; otherwise it
    cancels the proposal, forgets the service and goes to charge.
    """

    async def on_start(self):
        """
        Enter ElectricTaxi request waiting and mark the operational status as
        ``TRANSPORT_WAITING``.
        """
        await super().on_start()
        self.agent.status = TRANSPORT_WAITING

    async def run(self):
        """
        Receive one customer request and answer it.

        The service identifiers are stored with ``self.agent.set("service", ...)``
        and sent in the PROPOSE_PERFORMATIVE, so the customer can match the answer
        to its request.

        Without enough autonomy for the service, the proposal is cancelled with
        the same identifiers, the service is forgotten and execution enters
        ``TRANSPORT_NEEDS_CHARGING``.

        Other or missing messages keep the ElectricTaxi waiting.
        """
        msg = await self.receive(timeout=60)
        if not msg:
            self.set_next_state(TRANSPORT_WAITING)
            return
        logger.debug("Agent[{}]: The agent received: {}".format(self.agent.jid, msg.body))
        content = json.loads(msg.body)
        performative = msg.get_metadata("performative")
        if performative == REQUEST_PERFORMATIVE:
            if content.get("service_id") is None:
                logger.warning("Agent[{}]: Ignoring request without service_id.".format(self.agent.name))
                self.set_next_state(TRANSPORT_WAITING)
                return
            service = {
                "service_id": content["service_id"],
                "modality": "electric_taxi",
                "user_id": self.agent.bare_jid(content["customer_id"]),
                "transport_id": self.agent.bare_jid(self.agent.jid),
            }
            self.agent.set("service", service)

            if not self.agent.has_enough_autonomy_for_service(
                content["origin"],
                content["dest"]
            ):

                await self.cancel_proposal(
                    content["customer_id"],
                    dict(self.agent.get("service")),
                )
                self.agent.set("service", None)
                self.set_next_state(TRANSPORT_NEEDS_CHARGING)
                return
            else:

                await self.send_proposal(
                    content["customer_id"],
                    dict(self.agent.get("service")),
                )
                self.set_next_state(TRANSPORT_WAITING_FOR_APPROVAL)
                return
        else:
            self.set_next_state(TRANSPORT_WAITING)
            return


class ElectricTaxiNeedsChargingState(ElectricTaxiStrategyBehaviour):
    """
    Choose a charging station and start travelling to it.

    Entering the state marks the ElectricTaxi busy so it cannot accept a new
    customer while charging is required.

    When no usable station list is available, station positions are requested
    for the configured charging ``service_type`` and the state retries.

    The nearest station is selected and a charging session is created in
    ``self.agent.get("charging")`` with a new ``charging_id``. The same
    session is used for arrival, charging start and charging completion.

    Travel to the station is an auxiliary movement, emitted on arrival.
    Autonomy is reduced with ChargeableMixin's straight-line estimate to the
    station.

    If the ElectricTaxi is already at the station, a zero-distance auxiliary
    ``movement_completed`` and ``charging_arrived`` are emitted, station access
    is requested, and execution advances to ``TRANSPORT_IN_STATION_PLACE``.

    A route or unexpected failure forgets the charging session, clears the
    station selection and retries from ``TRANSPORT_NEEDS_CHARGING``.
    """

    async def on_start(self):
        await super().on_start()
        self.agent.status = TRANSPORT_NEEDS_CHARGING
        self.agent.set_busy()

    async def run(self):
        """
        Resolve one charging station and start travel toward it.

        Missing station candidates keep the FSM in ``TRANSPORT_NEEDS_CHARGING``.

        Once a station is selected, the charging session is created if there is
        none. Successful route planning enters ``TRANSPORT_MOVING_TO_STATION``.

        Being already at the station emits the zero-distance auxiliary movement and
        ``charging_arrived`` and requests station access directly.

        The auxiliary movement carries the identifiers of the service still open
        (an interrupted return), or ``None`` for ``service_id`` and ``user_id``
        when there is none.

        Failed route setup forgets the charging session and retries station
        selection.
        """
        if self.agent.get_stations() is None or self.agent.get_number_stations() < 1:
            logger.info(
                "Agent[{}]: The agent looking for a station.".format(
                    self.agent.name
                )
            )
            stations = await self.agent.get_list_agent_position(
                self.agent.service_type,
                self.agent.get_stations()
            )
            self.agent.set_stations(stations)

            if not stations:
                await self.agent.sleep(1)

            self.set_next_state(TRANSPORT_NEEDS_CHARGING)
            return

        nearby_station_dest = self.agent.nearst_agent(
            self.agent.get_stations(),
            self.agent.get_position()
        )

        if nearby_station_dest is None:
            logger.warning(
                "Agent[{}]: No charging station available.".format(
                    self.agent.name
                )
            )

            await self.agent.sleep(1)

            self.set_next_state(TRANSPORT_NEEDS_CHARGING)
            return

        self.agent.set_nearby_station(nearby_station_dest)
        station_id = self.agent.get_nearby_station_id()
        station_position = self.agent.get_nearby_station_position()
        logger.info("Agent[{}]: The agent selected station [{}].".format(self.agent.name, station_id))

        # A charging_id is independent from service_id. It is created before travel
        # so the same session is used for physical arrival/start/completion.
        if self.agent.get("charging") is None:
            self.agent.set("charging", {
                "charging_id": str(uuid4()),
                "modality": "electric_taxi",
                "transport_id": self.agent.bare_jid(self.agent.jid),
                "station_id": self.agent.bare_jid(station_id),
            })

        try:
            await self.go_to_the_station(station_id, station_position)
            travel_km = self.agent.calculate_distance_km(
                self.agent.get_position(), station_position
            )
            try:
                await self.agent.move_to(station_position)
                self.agent.decrease_autonomy_km(travel_km)
                self.agent.status = TRANSPORT_MOVING_TO_STATION
                self.set_next_state(TRANSPORT_MOVING_TO_STATION)
                return
            except AlreadyInDestination:
                service = self.agent.get("service") or {
                    "service_id": None,
                    "modality": "electric_taxi",
                    "user_id": None,
                    "transport_id": self.agent.bare_jid(self.agent.jid),
                }
                # Event: movement_completed
                self.agent.events_store.emit(
                    event_type="movement_completed",
                    details=dict(service, phase="auxiliary", distance_m=0.0),
                )
                # Event: charging_arrived
                self.agent.events_store.emit(
                    event_type="charging_arrived",
                    details=dict(self.agent.get("charging")),
                )
                arguments = {
                    "transport_need": self.agent.max_autonomy_km - self.agent.current_autonomy_km
                }
                await self.request_access_station(
                    station_id,
                    {"service_name": self.agent.service_type, "object_type": "transport", "args": arguments},
                )
                self.agent.status = TRANSPORT_IN_STATION_PLACE
                self.set_next_state(TRANSPORT_IN_STATION_PLACE)
                return
        except PathRequestException:
            logger.error("Agent[{}]: The agent could not get a path to station [{}].".format(self.agent.name, station_id))
            self.agent.set("charging", None)
            await self.drop_station()
            self.agent.status = TRANSPORT_NEEDS_CHARGING
            self.set_next_state(TRANSPORT_NEEDS_CHARGING)
            return
        except Exception as e:
            logger.error("Unexpected error in transport [{}]: {}".format(self.agent.name, e))
            self.agent.set("charging", None)
            await self.drop_station()
            self.agent.status = TRANSPORT_NEEDS_CHARGING
            self.set_next_state(TRANSPORT_NEEDS_CHARGING)
            return


class ElectricTaxiMovingToStationState(ElectricTaxiStrategyBehaviour):
    """
    Monitor travel to the selected charging station.

    Physical movement is performed by MovableMixin. On arrival, the auxiliary
    ``movement_completed`` and ``charging_arrived`` are emitted and station
    access is requested.

    A route or unexpected failure forgets the charging session, drops the
    station and returns to ``TRANSPORT_NEEDS_CHARGING``.
    """

    async def on_start(self):
        """
        Enter charging-station movement monitoring.
        """
        await super().on_start()
        self.agent.status = TRANSPORT_MOVING_TO_STATION

    async def _arrive_and_request(self):
        """
        Emit the station arrival and request charging access.

        The auxiliary ``movement_completed`` uses the route distance of the trip
        and the identifiers of the service still open, or ``None`` for
        ``service_id`` and ``user_id`` when there is none. The charging session is
        created if there is none, ``charging_arrived`` is emitted, and the station
        receives a request with the ElectricTaxi's remaining charging need.

        Returns:
            bool: True once the station access request has been sent.
        """
        station_id = self.agent.get_current_station()
        service = self.agent.get("service") or {
            "service_id": None,
            "modality": "electric_taxi",
            "user_id": None,
            "transport_id": self.agent.bare_jid(self.agent.jid),
        }
        # Event: movement_completed
        self.agent.events_store.emit(
            event_type="movement_completed",
            details=dict(service, phase="auxiliary", distance_m=float(self.agent.last_route_distance)),
        )
        if self.agent.get("charging") is None:
            self.agent.set("charging", {
                "charging_id": str(uuid4()),
                "modality": "electric_taxi",
                "transport_id": self.agent.bare_jid(self.agent.jid),
                "station_id": self.agent.bare_jid(station_id),
            })
        # Event: charging_arrived
        self.agent.events_store.emit(
            event_type="charging_arrived",
            details=dict(self.agent.get("charging")),
        )
        arguments = {
            "transport_need": self.agent.max_autonomy_km - self.agent.current_autonomy_km
        }
        await self.request_access_station(
            station_id,
            {"service_name": self.agent.service_type, "object_type": "transport", "args": arguments},
        )
        self.agent.status = TRANSPORT_IN_STATION_PLACE
        self.set_next_state(TRANSPORT_IN_STATION_PLACE)
        return True

    async def run(self):
        """
        Monitor movement to the charging station until arrival or recovery.

        Incomplete movement remains in ``TRANSPORT_MOVING_TO_STATION`` after a
        one-second asynchronous wait.

        Arrival delegates to ``_arrive_and_request()``.

        Route and unexpected failures forget the charging session and return to
        station selection.
        """
        try:
            if not self.agent.is_in_destination():
                await self.agent.sleep(1)
                self.set_next_state(TRANSPORT_MOVING_TO_STATION)
                return
            await self._arrive_and_request()
            return
        except AlreadyInDestination:
            await self._arrive_and_request()
            return
        except PathRequestException:
            logger.error("Agent[{}]: The agent could not complete the path to charging station.".format(self.agent.name))
            self.agent.set("charging", None)
            await self.drop_station()
            self.agent.status = TRANSPORT_NEEDS_CHARGING
            self.set_next_state(TRANSPORT_NEEDS_CHARGING)
            return
        except Exception as e:
            logger.error("Unexpected charging-route error in [{}]: {}".format(self.agent.name, e))
            self.agent.set("charging", None)
            await self.drop_station()
            self.agent.status = TRANSPORT_NEEDS_CHARGING
            self.set_next_state(TRANSPORT_NEEDS_CHARGING)
            return


class ElectricTaxiInStationState(ElectricTaxiStrategyBehaviour):
    """
    Wait for the station's admission answer.

    Only messages from the station of the current charging session are
    considered. ACCEPT_PERFORMATIVE moves the ElectricTaxi to the waiting list.
    REFUSE_PERFORMATIVE forgets the charging session without an event, drops
    the station and returns to ``TRANSPORT_NEEDS_CHARGING``.
    """

    async def on_start(self):
        """
        Enter charging-station admission waiting.
        """
        await super().on_start()
        self.agent.status = TRANSPORT_IN_STATION_PLACE

    async def run(self):
        """
        Resolve the station's admission answer.

        Messages from another station, invalid JSON and other performatives keep
        the ElectricTaxi in ``TRANSPORT_IN_STATION_PLACE``.

        Acceptance enters ``TRANSPORT_IN_WAITING_LIST``. Refusal forgets the
        charging session, drops the station and restarts station selection; the
        already emitted ``charging_arrived`` remains an unfinished session.
        """
        msg = await self.receive(timeout=60)
        if not msg:
            self.set_next_state(TRANSPORT_IN_STATION_PLACE)
            return
        try:
            json.loads(msg.body)  # Messages that are not JSON are ignored.
        except (json.JSONDecodeError, TypeError):
            self.set_next_state(TRANSPORT_IN_STATION_PLACE)
            return
        performative = msg.get_metadata("performative")
        if performative == ACCEPT_PERFORMATIVE:
            if self.agent.bare_jid(msg.sender) != self.agent.get("charging")["station_id"]:
                logger.warning("Agent[{}]: Ignoring charging-station ACCEPT with mismatched station.".format(self.agent.name))
                self.set_next_state(TRANSPORT_IN_STATION_PLACE)
                return
            self.agent.status = TRANSPORT_IN_WAITING_LIST
            self.set_next_state(TRANSPORT_IN_WAITING_LIST)
            return
        if performative == REFUSE_PERFORMATIVE:
            if self.agent.bare_jid(msg.sender) != self.agent.get("charging")["station_id"]:
                self.set_next_state(TRANSPORT_IN_STATION_PLACE)
                return
            # The already-emitted arrival remains an unfinished charging session.
            self.agent.set("charging", None)
            await self.drop_station()
            self.agent.status = TRANSPORT_NEEDS_CHARGING
            self.set_next_state(TRANSPORT_NEEDS_CHARGING)
            return
        self.set_next_state(TRANSPORT_IN_STATION_PLACE)


class ElectricTaxiInWaitingListState(ElectricTaxiStrategyBehaviour):
    """
    Wait in the station queue until charging starts.

    INFORM_PERFORMATIVE with ``serving`` from the session's station emits
    ``charging_started`` and enters ``TRANSPORT_CHARGING``. A refusal forgets
    the charging session and returns to ``TRANSPORT_NEEDS_CHARGING``.
    """

    async def on_start(self):
        await super().on_start()
        self.agent.status = TRANSPORT_IN_WAITING_LIST

    async def run(self):
        """
        Resolve one waiting-list message from the charging station.

        Messages from another station, invalid JSON and unrelated messages keep the
        ElectricTaxi in ``TRANSPORT_IN_WAITING_LIST``.

        ``serving`` emits ``charging_started`` and enters ``TRANSPORT_CHARGING``.
        A refusal forgets the charging session, drops the station and returns to
        ``TRANSPORT_NEEDS_CHARGING``.
        """
        msg = await self.receive(timeout=5)
        if not msg:
            self.set_next_state(TRANSPORT_IN_WAITING_LIST)
            return
        try:
            content = json.loads(msg.body)
        except (json.JSONDecodeError, TypeError):
            self.set_next_state(TRANSPORT_IN_WAITING_LIST)
            return
        performative = msg.get_metadata("performative")
        if performative == INFORM_PERFORMATIVE:
            if self.agent.bare_jid(msg.sender) != self.agent.get("charging")["station_id"]:
                self.set_next_state(TRANSPORT_IN_WAITING_LIST)
                return
            if content.get("serving"):
                # Event: charging_started
                self.agent.events_store.emit(
                    event_type="charging_started",
                    details=dict(self.agent.get("charging")),
                )
                self.agent.status = TRANSPORT_CHARGING
                self.set_next_state(TRANSPORT_CHARGING)
                return
        elif performative == REFUSE_PERFORMATIVE:
            if self.agent.bare_jid(msg.sender) != self.agent.get("charging")["station_id"]:
                self.set_next_state(TRANSPORT_IN_WAITING_LIST)
                return
            self.agent.set("charging", None)
            await self.drop_station()
            self.agent.status = TRANSPORT_NEEDS_CHARGING
            self.set_next_state(TRANSPORT_NEEDS_CHARGING)
            return
        self.set_next_state(TRANSPORT_IN_WAITING_LIST)


class ElectricTaxiChargingState(ElectricTaxiStrategyBehaviour):
    """
    Wait until the station reports that charging has finished.

    INFORM_PERFORMATIVE with ``charged`` from the session's station emits
    ``charging_completed``, restores full autonomy, drops the station and
    forgets the charging session. The ElectricTaxi then resumes a pending
    return or becomes available.
    """

    async def on_start(self):
        await super().on_start()
        self.agent.status = TRANSPORT_CHARGING

    async def run(self):
        """
        Resolve the station's charging-completion message.

        Messages from another station, invalid JSON and unrelated messages keep the
        ElectricTaxi in ``TRANSPORT_CHARGING``.

        On ``charged``, ``charging_completed`` is emitted, autonomy is restored,
        the station is dropped and the charging session is forgotten. With a
        pending return position execution enters ``TRANSPORT_WAITING_FOR_RETURN``;
        otherwise the ElectricTaxi becomes available in ``TRANSPORT_WAITING``.
        """
        msg = await self.receive(timeout=60)
        if not msg:
            self.set_next_state(TRANSPORT_CHARGING)
            return
        try:
            content = json.loads(msg.body)
        except (json.JSONDecodeError, TypeError):
            self.set_next_state(TRANSPORT_CHARGING)
            return
        protocol = msg.get_metadata("protocol")
        performative = msg.get_metadata("performative")
        if protocol == REQUEST_PROTOCOL and performative == INFORM_PERFORMATIVE and content.get("charged"):
            if self.agent.bare_jid(msg.sender) != self.agent.get("charging")["station_id"]:
                self.set_next_state(TRANSPORT_CHARGING)
                return
            # Event: charging_completed
            self.agent.events_store.emit(
                event_type="charging_completed",
                details=dict(self.agent.get("charging")),
            )
            self.agent.increase_full_autonomy_km()
            await self.drop_station()
            self.agent.set("charging", None)
            if self.agent.has_return_position():
                logger.info("Agent[{}]: Charging completed. Continuing pending return to {}.".format(self.agent.name, self.agent.get_return_position()))
                self.agent.status = TRANSPORT_WAITING_FOR_RETURN
                self.agent.set_busy()
                self.set_next_state(TRANSPORT_WAITING_FOR_RETURN)
                return
            self.agent.status = TRANSPORT_WAITING
            self.agent.set_available()
            self.set_next_state(TRANSPORT_WAITING)
            return
        self.set_next_state(TRANSPORT_CHARGING)


class ElectricTaxiWaitingForApprovalState(ElectricTaxiStrategyBehaviour):
    """
    Resolve the customer response to an ElectricTaxi proposal.

    Only answers about the proposed service are considered.

    On ACCEPT_PERFORMATIVE the complete service distance is checked against the
    remaining autonomy. Without enough autonomy the proposal is cancelled, the
    service is forgotten and the ElectricTaxi goes to charge.

    With enough autonomy the ElectricTaxi emits ``service_assigned``, binds the
    customer, informs it and starts the approach movement.

    A refusal forgets the proposed service and returns to waiting.
    """

    async def on_start(self):
        await super().on_start()
        self.agent.status = TRANSPORT_WAITING_FOR_APPROVAL

    async def run(self):
        """
        Process acceptance or refusal of the current ElectricTaxi proposal.

        On acceptance with enough autonomy the state:

        1. emits ``service_assigned``;
        2. binds the customer and marks the ElectricTaxi busy;
        3. informs the customer that approach movement is starting;
        4. requests a route to the customer origin and reduces autonomy.

        The approach ``movement_completed`` is emitted on arrival, in
        ``ElectricTaxiMovingToCustomerState``. Already being at the pickup emits a
        zero-distance approach movement and enters ``TRANSPORT_ARRIVED_AT_CUSTOMER``.

        Route failure or an unexpected error emits ``service_failed``, cancels the
        customer interaction, forgets the service and returns to waiting.

        Invalid JSON, answers about another service and other performatives keep
        the ElectricTaxi waiting for the answer.
        """
        msg = await self.receive(timeout=60)
        if not msg:
            self.set_next_state(TRANSPORT_WAITING_FOR_APPROVAL)
            return
        try:
            content = json.loads(msg.body)
        except (json.JSONDecodeError, TypeError):
            self.set_next_state(TRANSPORT_WAITING_FOR_APPROVAL)
            return
        performative = msg.get_metadata("performative")
        if performative == ACCEPT_PERFORMATIVE:
            if content.get("service_id") != self.agent.get("service")["service_id"]:
                logger.warning("Agent[{}]: Ignoring stale or mismatched acceptance.".format(self.agent.name))
                self.set_next_state(TRANSPORT_WAITING_FOR_APPROVAL)
                return
            customer_id = content["customer_id"]

            travel_km = self.agent.calculate_service_km(
                content["origin"],
                content["dest"],
            )

            if not self.agent.has_enough_autonomy_km(travel_km):
                await self.cancel_proposal(customer_id)
                self.agent.set("service", None)
                self.agent.set_busy()
                self.set_next_state(TRANSPORT_NEEDS_CHARGING)
                return
            try:
                # Event: service_assigned
                self.agent.events_store.emit(
                    event_type="service_assigned",
                    details=dict(self.agent.get("service")),
                )
                self.agent.add_assigned_customer(
                    customer_id=customer_id, origin=content["origin"], dest=content["dest"]
                )
                self.agent.set_busy()
                await self.inform_customer(customer_id=customer_id, status=TRANSPORT_MOVING_TO_CUSTOMER)
                await self.agent.move_to(content["origin"])

                self.agent.decrease_autonomy_km(travel_km)

                self.agent.status = TRANSPORT_MOVING_TO_CUSTOMER
                self.set_next_state(TRANSPORT_MOVING_TO_CUSTOMER)
                return
            except AlreadyInDestination:
                self.agent.decrease_autonomy_km(travel_km)

                # Event: movement_completed
                self.agent.events_store.emit(
                    event_type="movement_completed",
                    details=dict(self.agent.get("service"), phase="approach", distance_m=0.0),
                )

                await self.inform_customer(
                    customer_id=customer_id,
                    status=TRANSPORT_IN_CUSTOMER_PLACE,
                )

                self.agent.status = TRANSPORT_ARRIVED_AT_CUSTOMER
                self.set_next_state(TRANSPORT_ARRIVED_AT_CUSTOMER)
                return
            except PathRequestException:
                # Event: service_failed
                self.agent.events_store.emit(
                    event_type="service_failed",
                    details=dict(self.agent.get("service"), failure_reason="approach_route_failed"),
                )
                await self.cancel_proposal(customer_id, {"terminal_status": "failed", "failure_reason": "approach_route_failed"})
                self.agent.set("service", None)
                if self.agent.get("assigned_customer"):
                    self.agent.remove_assigned_customer()
                self.agent.status = TRANSPORT_WAITING
                self.agent.set_available()
                self.set_next_state(TRANSPORT_WAITING)
                return
            except Exception as e:
                logger.error("Unexpected error in transport [{}]: {}".format(self.agent.name, e))
                # Event: service_failed
                self.agent.events_store.emit(
                    event_type="service_failed",
                    details=dict(self.agent.get("service"), failure_reason="approach_unexpected_error"),
                )
                await self.cancel_proposal(customer_id, {"terminal_status": "failed", "failure_reason": "approach_unexpected_error"})
                self.agent.set("service", None)
                if self.agent.get("assigned_customer"):
                    self.agent.remove_assigned_customer()
                self.agent.status = TRANSPORT_WAITING
                self.agent.set_available()
                self.set_next_state(TRANSPORT_WAITING)
                return
        elif performative == REFUSE_PERFORMATIVE:
            if content.get("service_id") != self.agent.get("service")["service_id"]:
                self.set_next_state(TRANSPORT_WAITING_FOR_APPROVAL)
                return
            self.agent.set("service", None)
            self.agent.set_available()
            self.set_next_state(TRANSPORT_WAITING)
            return
        self.set_next_state(TRANSPORT_WAITING_FOR_APPROVAL)


class ElectricTaxiMovingToCustomerState(ElectricTaxiStrategyBehaviour):
    """
    Monitor the approach movement toward the assigned customer.

    Physical movement is performed by MovableMixin. A REFUSE_PERFORMATIVE about
    the current service cancels before pickup: ``service_failed`` is emitted,
    the customer assignment is removed and the ElectricTaxi returns to waiting.

    On arrival the approach ``movement_completed`` is emitted with the route
    distance and the customer is informed that the ElectricTaxi is at the
    pickup location.
    """

    async def on_start(self):
        await super().on_start()
        self.agent.status = TRANSPORT_MOVING_TO_CUSTOMER

    async def run(self):
        """
        Check arrival at the customer origin and react to cancellation.

        While the ElectricTaxi has not arrived, messages are received with a short
        timeout. A refusal about the current service emits ``service_failed`` with
        ``customer_cancelled_before_pickup``.

        Arrival emits the approach ``movement_completed``, informs the customer with
        ``TRANSPORT_IN_CUSTOMER_PLACE`` and advances to
        ``TRANSPORT_ARRIVED_AT_CUSTOMER``.

        Route and unexpected-error recovery returns the ElectricTaxi to waiting.
        """
        customers = self.get("assigned_customer")
        if not customers:
            self.agent.status = TRANSPORT_WAITING
            self.agent.set_available()
            self.set_next_state(TRANSPORT_WAITING)
            return
        customer_id = next(iter(customers.items()))[0]
        try:
            if not self.agent.is_in_destination():
                msg = await self.receive(timeout=2)
                if msg and msg.get_metadata("performative") == REFUSE_PERFORMATIVE:
                    try:
                        content = json.loads(msg.body)
                    except (json.JSONDecodeError, TypeError):
                        self.set_next_state(TRANSPORT_MOVING_TO_CUSTOMER)
                        return
                    if content.get("service_id") != self.agent.get("service")["service_id"]:
                        self.set_next_state(TRANSPORT_MOVING_TO_CUSTOMER)
                        return
                    # Event: service_failed
                    self.agent.events_store.emit(
                        event_type="service_failed",
                        details=dict(self.agent.get("service"), failure_reason="customer_cancelled_before_pickup"),
                    )
                    await self.cancel_proposal(customer_id, {"terminal_status": "failed", "failure_reason": "customer_cancelled_before_pickup"})
                    self.agent.set("service", None)
                    self.agent.remove_assigned_customer()
                    self.agent.status = TRANSPORT_WAITING
                    self.agent.set_available()
                    self.set_next_state(TRANSPORT_WAITING)
                    return
                self.set_next_state(TRANSPORT_MOVING_TO_CUSTOMER)
                return
            # Event: movement_completed
            self.agent.events_store.emit(
                event_type="movement_completed",
                details=dict(self.agent.get("service"), phase="approach", distance_m=float(self.agent.last_route_distance)),
            )
            await self.inform_customer(customer_id=customer_id, status=TRANSPORT_IN_CUSTOMER_PLACE)
            self.agent.status = TRANSPORT_ARRIVED_AT_CUSTOMER
            self.set_next_state(TRANSPORT_ARRIVED_AT_CUSTOMER)
            return
        except AlreadyInDestination:
            # Event: movement_completed
            self.agent.events_store.emit(
                event_type="movement_completed",
                details=dict(self.agent.get("service"), phase="approach", distance_m=float(self.agent.last_route_distance)),
            )
            await self.inform_customer(customer_id=customer_id, status=TRANSPORT_IN_CUSTOMER_PLACE)
            self.agent.status = TRANSPORT_ARRIVED_AT_CUSTOMER
            self.set_next_state(TRANSPORT_ARRIVED_AT_CUSTOMER)
            return
        except PathRequestException:
            # Event: service_failed
            self.agent.events_store.emit(
                event_type="service_failed",
                details=dict(self.agent.get("service"), failure_reason="approach_route_failed"),
            )
            await self.cancel_proposal(customer_id, {"terminal_status": "failed", "failure_reason": "approach_route_failed"})
            self.agent.set("service", None)
            self.agent.remove_assigned_customer()
            self.agent.status = TRANSPORT_WAITING
            self.agent.set_available()
            self.set_next_state(TRANSPORT_WAITING)
            return
        except Exception as e:
            logger.error("Unexpected error in transport [{}]: {}".format(self.agent.name, e))
            # Event: service_failed
            self.agent.events_store.emit(
                event_type="service_failed",
                details=dict(self.agent.get("service"), failure_reason="approach_unexpected_error"),
            )
            await self.cancel_proposal(customer_id, {"terminal_status": "failed", "failure_reason": "approach_unexpected_error"})
            self.agent.set("service", None)
            self.agent.remove_assigned_customer()
            self.agent.status = TRANSPORT_WAITING
            self.agent.set_available()
            self.set_next_state(TRANSPORT_WAITING)
            return


class ElectricTaxiArrivedAtCustomerState(ElectricTaxiStrategyBehaviour):
    """
    Wait for the customer to board after ElectricTaxi pickup arrival.

    Matching INFORM_PERFORMATIVE with ``CUSTOMER_IN_TRANSPORT`` transfers the
    customer into onboard state, emits ``service_started``, and starts physical
    movement toward the customer destination.

    The destination leg is not charged again against autonomy because the
    complete estimated customer trip was already deducted when the proposal
    was accepted.

    A matching cancellation fails the service at pickup and restores normal
    ElectricTaxi availability.
    """

    async def on_start(self):
        await super().on_start()
        self.agent.status = TRANSPORT_ARRIVED_AT_CUSTOMER

    async def run(self):
        """
        Process customer boarding or cancellation at the pickup point.

        CUSTOMER_IN_TRANSPORT moves the customer into onboard state and emits
        ``service_started`` before destination route resolution.

        Successful route planning advances to ``TRANSPORT_MOVING_TO_DESTINATION``;
        the service ``movement_completed`` is emitted on arrival.

        If pickup and destination already coincide, a zero-distance service
        movement is emitted and the FSM advances directly to
        ``TRANSPORT_ARRIVED_AT_DESTINATION``.

        A destination PathRequestException restores the straight-line
        ``service_km`` reserved for the unexecuted destination leg, emits
        ``service_failed``, forgets the service, and returns to waiting.

        Other unexpected service-setup failures follow the existing failure path.
        """
        msg = await self.receive(timeout=60)
        if not msg:
            self.set_next_state(TRANSPORT_ARRIVED_AT_CUSTOMER)
            return
        try:
            content = json.loads(msg.body)
        except (json.JSONDecodeError, TypeError):
            self.set_next_state(TRANSPORT_ARRIVED_AT_CUSTOMER)
            return
        performative = msg.get_metadata("performative")
        if (performative in (INFORM_PERFORMATIVE, CANCEL_PERFORMATIVE)
                and content.get("service_id") != self.agent.get("service")["service_id"]):
            self.set_next_state(TRANSPORT_ARRIVED_AT_CUSTOMER)
            return
        if performative == INFORM_PERFORMATIVE and content.get("status") == CUSTOMER_IN_TRANSPORT:
            customers = self.get("assigned_customer")
            if not customers:
                self.set_next_state(TRANSPORT_ARRIVED_AT_CUSTOMER)
                return
            customer_id = next(iter(customers.items()))[0]
            dest = next(iter(customers.items()))[1]["destination"]

            service_km = self.agent.calculate_distance_km(
                self.agent.get_position(),
                dest,
            )

            try:
                self.agent.add_customer_in_transport(
                    customer_id=customer_id,
                    dest=dest,
                    service_id=self.agent.get("service")["service_id"],
                )

                # Event: service_started
                self.agent.events_store.emit(
                    event_type="service_started",
                    details=dict(self.agent.get("service")),
                )

                self.agent.remove_assigned_customer()

                await self.agent.move_to(dest)

                self.agent.status = TRANSPORT_MOVING_TO_DESTINATION
                self.set_next_state(TRANSPORT_MOVING_TO_DESTINATION)
                return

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

                self.agent.status = TRANSPORT_ARRIVED_AT_DESTINATION
                self.set_next_state(TRANSPORT_ARRIVED_AT_DESTINATION)
                return

            except PathRequestException:
                # The service leg never started physically. Restore the
                # autonomy that had been reserved for that unexecuted leg.
                self.agent.increase_autonomy_km(service_km)

                # Event: service_failed
                self.agent.events_store.emit(
                    event_type="service_failed",
                    details=dict(self.agent.get("service"), failure_reason="service_route_failed"),
                )

                await self.cancel_customer(
                    customer_id,
                    {
                        "terminal_status": "failed",
                        "failure_reason": "service_route_failed",
                    },
                )

                self.agent.set("service", None)

                if customer_id in self.agent.get("current_customer"):
                    self.agent.remove_customer_in_transport(customer_id)

                self.agent.status = TRANSPORT_WAITING
                self.agent.set_available()
                self.set_next_state(TRANSPORT_WAITING)
                return
            except Exception as e:
                logger.error("Unexpected error in transport [{}]: {}".format(self.agent.name, e))
                # Event: service_failed
                self.agent.events_store.emit(
                    event_type="service_failed",
                    details=dict(self.agent.get("service"), failure_reason="service_unexpected_error"),
                )
                await self.cancel_customer(customer_id, {"terminal_status": "failed", "failure_reason": "service_unexpected_error"})
                self.agent.set("service", None)
                if customer_id in self.agent.get("current_customer"):
                    self.agent.remove_customer_in_transport(customer_id)
                self.agent.status = TRANSPORT_WAITING
                self.agent.set_available()
                self.set_next_state(TRANSPORT_WAITING)
                return
        elif performative == CANCEL_PERFORMATIVE:
            # Event: service_failed
            self.agent.events_store.emit(
                event_type="service_failed",
                details=dict(self.agent.get("service"), failure_reason="customer_cancelled_at_pickup"),
            )
            self.agent.set("service", None)
            if self.agent.get("assigned_customer"):
                self.agent.remove_assigned_customer()
            self.agent.status = TRANSPORT_WAITING
            self.agent.set_available()
            self.set_next_state(TRANSPORT_WAITING)
            return
        self.set_next_state(TRANSPORT_ARRIVED_AT_CUSTOMER)


class ElectricTaxiMovingToCustomerDestState(ElectricTaxiStrategyBehaviour):
    """
    Monitor passenger transport toward the service destination.

    Physical movement is performed by MovableMixin. On arrival the service
    ``movement_completed`` is emitted with the route distance and the customer
    is informed with ``CUSTOMER_IN_DEST``. Route and unexpected failures emit
    ``service_failed`` and return to waiting.
    """

    async def on_start(self):
        await super().on_start()
        self.agent.status = TRANSPORT_MOVING_TO_DESTINATION

    async def run(self):
        """
        Check arrival at the service destination.

        Without a current customer the ElectricTaxi returns to waiting. Arrival
        emits the service ``movement_completed``, informs the customer and enters
        ``TRANSPORT_ARRIVED_AT_DESTINATION``.

        Route failure or an unexpected error emits ``service_failed``, cancels the
        customer, forgets the service and returns to waiting.
        """
        customers = self.get("current_customer")
        if not customers:
            self.agent.status = TRANSPORT_WAITING
            self.agent.set_available()
            self.set_next_state(TRANSPORT_WAITING)
            return
        customer_id = next(iter(customers.items()))[0]
        try:
            if not self.agent.is_in_destination():
                await self.agent.sleep(1)
                self.set_next_state(TRANSPORT_MOVING_TO_DESTINATION)
                return
            # Event: movement_completed
            self.agent.events_store.emit(
                event_type="movement_completed",
                details=dict(self.agent.get("service"), phase="service", distance_m=float(self.agent.last_route_distance)),
            )
            await self.inform_customer(customer_id=customer_id, status=CUSTOMER_IN_DEST)
            self.agent.status = TRANSPORT_ARRIVED_AT_DESTINATION
            self.set_next_state(TRANSPORT_ARRIVED_AT_DESTINATION)
            return
        except AlreadyInDestination:
            # Event: movement_completed
            self.agent.events_store.emit(
                event_type="movement_completed",
                details=dict(self.agent.get("service"), phase="service", distance_m=float(self.agent.last_route_distance)),
            )
            await self.inform_customer(customer_id=customer_id, status=CUSTOMER_IN_DEST)
            self.agent.status = TRANSPORT_ARRIVED_AT_DESTINATION
            self.set_next_state(TRANSPORT_ARRIVED_AT_DESTINATION)
            return
        except PathRequestException:
            # Event: service_failed
            self.agent.events_store.emit(
                event_type="service_failed",
                details=dict(self.agent.get("service"), failure_reason="service_route_failed"),
            )
            await self.cancel_customer(customer_id, {"terminal_status": "failed", "failure_reason": "service_route_failed"})
            self.agent.set("service", None)
            if customer_id in self.agent.get("current_customer"):
                self.agent.remove_customer_in_transport(customer_id)
            self.agent.status = TRANSPORT_WAITING
            self.agent.set_available()
            self.set_next_state(TRANSPORT_WAITING)
            return
        except Exception as e:
            logger.error("Unexpected error in transport [{}]: {}".format(self.agent.name, e))
            # Event: service_failed
            self.agent.events_store.emit(
                event_type="service_failed",
                details=dict(self.agent.get("service"), failure_reason="service_unexpected_error"),
            )
            await self.cancel_customer(customer_id, {"terminal_status": "failed", "failure_reason": "service_unexpected_error"})
            self.agent.set("service", None)
            if customer_id in self.agent.get("current_customer"):
                self.agent.remove_customer_in_transport(customer_id)
            self.agent.status = TRANSPORT_WAITING
            self.agent.set_available()
            self.set_next_state(TRANSPORT_WAITING)
            return


class ElectricTaxiArrivedAtCustomerDestState(ElectricTaxiStrategyBehaviour):
    """
    Wait for the customer's confirmation at the destination.

    The customer emits ``service_completed``. When it confirms
    ``CUSTOMER_IN_DEST``, the ElectricTaxi removes the onboard customer,
    increments its completed assignments and enters the return phase, keeping
    ``service`` until the return movement is emitted.

    A cancellation about the current service emits ``service_failed`` and
    returns to waiting.
    """

    async def on_start(self):
        await super().on_start()
        self.agent.status = TRANSPORT_ARRIVED_AT_DESTINATION

    async def run(self):
        """
        Resolve the customer's terminal message.

        INFORM_PERFORMATIVE with ``CUSTOMER_IN_DEST`` emits nothing: the customer
        already emitted ``service_completed``. The ElectricTaxi stays busy and
        enters ``TRANSPORT_WAITING_FOR_RETURN``.

        A cancellation emits ``service_failed`` with
        ``customer_cancelled_at_destination``, forgets the service and returns to
        ``TRANSPORT_WAITING``.

        Invalid JSON and messages about another service keep the ElectricTaxi in
        ``TRANSPORT_ARRIVED_AT_DESTINATION``.
        """
        customers = self.get("current_customer")
        if not customers:
            self.set_next_state(TRANSPORT_ARRIVED_AT_DESTINATION)
            return
        customer_id = next(iter(customers.items()))[0]
        msg = await self.receive(timeout=60)
        if not msg:
            self.set_next_state(TRANSPORT_ARRIVED_AT_DESTINATION)
            return
        try:
            content = json.loads(msg.body)
        except (json.JSONDecodeError, TypeError):
            self.set_next_state(TRANSPORT_ARRIVED_AT_DESTINATION)
            return
        performative = msg.get_metadata("performative")
        if (performative in (INFORM_PERFORMATIVE, CANCEL_PERFORMATIVE)
                and content.get("service_id") != self.agent.get("service")["service_id"]):
            self.set_next_state(TRANSPORT_ARRIVED_AT_DESTINATION)
            return
        if performative == INFORM_PERFORMATIVE and content.get("status") == CUSTOMER_IN_DEST:
            self.agent.remove_customer_in_transport(customer_id)
            self.agent.increment_completed_assignments()
            self.agent.status = TRANSPORT_WAITING_FOR_RETURN
            self.agent.set_busy()
            self.set_next_state(TRANSPORT_WAITING_FOR_RETURN)
            return
        if performative == CANCEL_PERFORMATIVE:
            # Event: service_failed
            self.agent.events_store.emit(
                event_type="service_failed",
                details=dict(self.agent.get("service"), failure_reason="customer_cancelled_at_destination"),
            )
            self.agent.set("service", None)
            if customer_id in self.agent.get("current_customer"):
                self.agent.remove_customer_in_transport(customer_id)
            self.agent.status = TRANSPORT_WAITING
            self.agent.set_available()
            self.set_next_state(TRANSPORT_WAITING)
            return
        self.set_next_state(TRANSPORT_ARRIVED_AT_DESTINATION)


class ElectricTaxiWaitingForReturnState(ElectricTaxiStrategyBehaviour):
    """
    Obtain a return point and start the return movement.

    The return belongs to the last service: ``service`` is kept until the
    auxiliary ``movement_completed`` of the return is emitted, as in fbb4fcf.

    Without enough autonomy for the return the ElectricTaxi goes to charge with
    the service still open, and comes back to this state after charging.
    """

    async def on_start(self):
        await super().on_start()
        self.agent.status = TRANSPORT_WAITING_FOR_RETURN
        self.return_requested = False

    async def run(self):
        """
        Request or use a return position and plan the return movement.

        Without a known return position, one request is sent to the fleet manager
        and the state waits for a ``taxi_return`` answer.

        Without enough autonomy for the return, execution enters
        ``TRANSPORT_NEEDS_CHARGING`` with the service still open.

        Successful route planning reduces autonomy and enters
        ``TRANSPORT_MOVING_TO_RETURN``. Already being at the return point emits a
        zero-distance auxiliary movement, forgets the service and the return
        position, and makes the ElectricTaxi available.

        Route and unexpected failures keep the ElectricTaxi in
        ``TRANSPORT_WAITING_FOR_RETURN``.
        """
        if not self.agent.has_return_position():
            if not self.return_requested:
                await self.request_return_position()
                self.return_requested = True
            msg = await self.receive(timeout=5)
            if not msg:
                self.return_requested = False
                self.set_next_state(TRANSPORT_WAITING_FOR_RETURN)
                return
            if msg.get_metadata("performative") != INFORM_PERFORMATIVE:
                self.set_next_state(TRANSPORT_WAITING_FOR_RETURN)
                return
            try:
                content = json.loads(msg.body)
            except (json.JSONDecodeError, TypeError):
                self.return_requested = False
                self.set_next_state(TRANSPORT_WAITING_FOR_RETURN)
                return
            if content.get("request_type") != "taxi_return":
                self.set_next_state(TRANSPORT_WAITING_FOR_RETURN)
                return
            return_position = content.get("return_position")
            if return_position is None:
                self.return_requested = False
                self.set_next_state(TRANSPORT_WAITING_FOR_RETURN)
                return
            self.agent.set_return_position(return_position)
        return_position = self.agent.get_return_position()
        if return_position is None:
            self.set_next_state(TRANSPORT_WAITING_FOR_RETURN)
            return
        return_km = self.agent.calculate_distance_km(self.agent.get_position(), return_position)
        if not self.agent.has_enough_autonomy_km(return_km):
            self.agent.status = TRANSPORT_NEEDS_CHARGING
            self.agent.set_busy()
            self.set_next_state(TRANSPORT_NEEDS_CHARGING)
            return
        try:
            await self.agent.move_to(return_position)
            self.agent.decrease_autonomy_km(return_km)
            self.agent.status = TRANSPORT_MOVING_TO_RETURN
            self.set_next_state(TRANSPORT_MOVING_TO_RETURN)
            return
        except AlreadyInDestination:
            # Event: movement_completed
            self.agent.events_store.emit(
                event_type="movement_completed",
                details=dict(self.agent.get("service"), phase="auxiliary", distance_m=0.0),
            )
            self.agent.set("service", None)
            self.agent.clear_return_position()
            self.agent.status = TRANSPORT_WAITING
            self.agent.set_available()
            self.set_next_state(TRANSPORT_WAITING)
            return
        except PathRequestException:
            await self.agent.sleep(1)
            self.agent.status = TRANSPORT_WAITING_FOR_RETURN
            self.set_next_state(TRANSPORT_WAITING_FOR_RETURN)
            return
        except Exception as e:
            logger.error("Unexpected error returning electric taxi [{}]: {}".format(self.agent.name, e))
            self.agent.status = TRANSPORT_WAITING_FOR_RETURN
            self.set_next_state(TRANSPORT_WAITING_FOR_RETURN)
            return


class ElectricTaxiMovingToReturnState(ElectricTaxiStrategyBehaviour):
    """
    Monitor the movement back to the return point.

    On arrival the auxiliary ``movement_completed`` is emitted with the route
    distance, the service and the return position are forgotten, and the
    ElectricTaxi becomes available.
    """

    async def on_start(self):
        await super().on_start()
        self.agent.status = TRANSPORT_MOVING_TO_RETURN

    async def run(self):
        """
        Check arrival at the return point.

        A missing return position goes back to ``TRANSPORT_WAITING_FOR_RETURN``.
        Before arrival the state waits one second. Arrival emits the auxiliary
        movement, forgets the service and the return position, and enters
        ``TRANSPORT_WAITING``.
        """
        return_position = self.agent.get_return_position()
        if return_position is None:
            self.agent.status = TRANSPORT_WAITING_FOR_RETURN
            self.set_next_state(TRANSPORT_WAITING_FOR_RETURN)
            return
        if not self.agent.is_in_destination():
            await self.agent.sleep(1)
            self.set_next_state(TRANSPORT_MOVING_TO_RETURN)
            return
        # Event: movement_completed
        self.agent.events_store.emit(
            event_type="movement_completed",
            details=dict(self.agent.get("service"), phase="auxiliary", distance_m=float(self.agent.last_route_distance)),
        )
        self.agent.set("service", None)
        self.agent.clear_return_position()
        self.agent.status = TRANSPORT_WAITING
        self.agent.set_available()
        self.set_next_state(TRANSPORT_WAITING)
        return


class FSMElectricTaxiBehaviour(FSMSimfleetBehaviour):
    """
    Finite-state operational strategy for the standard ElectricTaxi agent.

    The FSM combines three coordinated operational flows:

    Customer service
        Request negotiation, approach, pickup, passenger movement, and
        customer-confirmed completion.

    Charging
        Charging-station discovery, auxiliary station travel, admission,
        waiting-list service, and charging completion through an independent
        ``charging_id``.

    Post-service Taxi return
        FleetManager return-point resolution and auxiliary return movement
        before the ElectricTaxi becomes available again.

    Charging may be entered before accepting a customer when autonomy is
    insufficient, or during the post-service return when the retained return
    point cannot be reached safely.

    When charging interrupts a return operation, successful charging resumes
    ``TRANSPORT_WAITING_FOR_RETURN`` instead of returning directly to normal
    waiting.

    Generic FSM lifecycle instrumentation is inherited from
    FSMSimfleetBehaviour.
    """

    def setup(self):
        """
        Register standard ElectricTaxi states and permitted transitions.
        """

        # Add states to the FSM
        self.add_state(TRANSPORT_WAITING, ElectricTaxiWaitingState(), initial=True)
        self.add_state(TRANSPORT_NEEDS_CHARGING, ElectricTaxiNeedsChargingState())
        self.add_state(TRANSPORT_WAITING_FOR_APPROVAL, ElectricTaxiWaitingForApprovalState())
        self.add_state(TRANSPORT_MOVING_TO_CUSTOMER, ElectricTaxiMovingToCustomerState())
        self.add_state(TRANSPORT_ARRIVED_AT_CUSTOMER, ElectricTaxiArrivedAtCustomerState())
        self.add_state(TRANSPORT_MOVING_TO_DESTINATION, ElectricTaxiMovingToCustomerDestState())
        self.add_state(TRANSPORT_ARRIVED_AT_DESTINATION, ElectricTaxiArrivedAtCustomerDestState())
        self.add_state(TRANSPORT_MOVING_TO_STATION, ElectricTaxiMovingToStationState())
        self.add_state(TRANSPORT_IN_STATION_PLACE, ElectricTaxiInStationState())
        self.add_state(TRANSPORT_IN_WAITING_LIST, ElectricTaxiInWaitingListState())
        self.add_state(TRANSPORT_CHARGING, ElectricTaxiChargingState())
        self.add_state(TRANSPORT_WAITING_FOR_RETURN, ElectricTaxiWaitingForReturnState())
        self.add_state(TRANSPORT_MOVING_TO_RETURN, ElectricTaxiMovingToReturnState())

        # Define transitions between states

        # Transitions related to the 'Waiting' state
        self.add_transition(TRANSPORT_WAITING, TRANSPORT_WAITING)  # Remains in waiting if no new action
        self.add_transition(TRANSPORT_WAITING, TRANSPORT_WAITING_FOR_APPROVAL)  # When a customer accepts a proposal
        self.add_transition(TRANSPORT_WAITING, TRANSPORT_NEEDS_CHARGING)  # If the taxi needs charging

        # Transitions from 'Waiting For Approval' state
        self.add_transition(TRANSPORT_WAITING_FOR_APPROVAL, TRANSPORT_WAITING_FOR_APPROVAL)  # Keep waiting for approval
        self.add_transition(TRANSPORT_WAITING_FOR_APPROVAL, TRANSPORT_WAITING)  # If the proposal is refused
        self.add_transition(TRANSPORT_WAITING_FOR_APPROVAL, TRANSPORT_MOVING_TO_CUSTOMER)  # If the customer accepts
        self.add_transition(TRANSPORT_WAITING_FOR_APPROVAL, TRANSPORT_ARRIVED_AT_CUSTOMER)  # Direct arrival scenario

        # Transitions from 'Moving To Customer' state
        self.add_transition(TRANSPORT_MOVING_TO_CUSTOMER, TRANSPORT_MOVING_TO_CUSTOMER)  # Still moving
        self.add_transition(TRANSPORT_MOVING_TO_CUSTOMER, TRANSPORT_WAITING)  # Encounter an issue, go back to waiting
        self.add_transition(TRANSPORT_MOVING_TO_CUSTOMER, TRANSPORT_ARRIVED_AT_CUSTOMER)  # Successfully arrive

        # Transitions from 'Arrived At Customer' state
        self.add_transition(TRANSPORT_ARRIVED_AT_CUSTOMER, TRANSPORT_ARRIVED_AT_CUSTOMER)  # Waiting at customer's location
        self.add_transition(TRANSPORT_ARRIVED_AT_CUSTOMER, TRANSPORT_MOVING_TO_DESTINATION)  # Begin journey to destination
        self.add_transition(TRANSPORT_ARRIVED_AT_CUSTOMER, TRANSPORT_ARRIVED_AT_DESTINATION)  # Direct destination arrival
        self.add_transition(TRANSPORT_ARRIVED_AT_CUSTOMER, TRANSPORT_WAITING)  # Cancel and return to waiting

        # Transitions from 'Moving To Destination' state
        self.add_transition(TRANSPORT_MOVING_TO_DESTINATION, TRANSPORT_MOVING_TO_DESTINATION)  # Still moving to destination
        self.add_transition(TRANSPORT_MOVING_TO_DESTINATION, TRANSPORT_WAITING)  # An issue encountered, return to waiting
        self.add_transition(TRANSPORT_MOVING_TO_DESTINATION, TRANSPORT_ARRIVED_AT_DESTINATION)  # Arrival at destination

        # Transitions from 'Arrived At Destination' state
        self.add_transition(TRANSPORT_ARRIVED_AT_DESTINATION, TRANSPORT_ARRIVED_AT_DESTINATION)  # Stay at destination
        self.add_transition(TRANSPORT_ARRIVED_AT_DESTINATION, TRANSPORT_WAITING)  # Drop customer and return to waiting

        # Transitions related to the 'Needs Charging' state
        self.add_transition(TRANSPORT_NEEDS_CHARGING, TRANSPORT_NEEDS_CHARGING)  # Continue searching for a station
        self.add_transition(TRANSPORT_NEEDS_CHARGING, TRANSPORT_WAITING)  # Issue finding station, return to waiting
        self.add_transition(TRANSPORT_NEEDS_CHARGING, TRANSPORT_MOVING_TO_STATION)  # Successfully heading to station
        self.add_transition(TRANSPORT_NEEDS_CHARGING, TRANSPORT_IN_STATION_PLACE)  # Arrives at the station

        # Transitions from 'Moving To Station' state
        self.add_transition(TRANSPORT_MOVING_TO_STATION, TRANSPORT_MOVING_TO_STATION)  # Still heading to the station
        self.add_transition(TRANSPORT_MOVING_TO_STATION, TRANSPORT_IN_STATION_PLACE)  # Arrives at station
        self.add_transition(TRANSPORT_MOVING_TO_STATION, TRANSPORT_NEEDS_CHARGING)

        # Transitions from 'In Station Place' state
        self.add_transition(TRANSPORT_IN_STATION_PLACE, TRANSPORT_IN_STATION_PLACE)  # Waiting in station queue
        self.add_transition(TRANSPORT_IN_STATION_PLACE, TRANSPORT_NEEDS_CHARGING)  # Transition if refused service
        self.add_transition(TRANSPORT_IN_STATION_PLACE, TRANSPORT_IN_WAITING_LIST)  # Moved to waiting list for service

        # Transitions from 'In Waiting List' state
        self.add_transition(TRANSPORT_IN_WAITING_LIST, TRANSPORT_IN_WAITING_LIST)  # Remain in queue
        self.add_transition(TRANSPORT_IN_WAITING_LIST, TRANSPORT_CHARGING)  # Begin charging process
        self.add_transition(TRANSPORT_IN_WAITING_LIST, TRANSPORT_NEEDS_CHARGING)

        # Transitions from 'Charging' state
        self.add_transition(TRANSPORT_CHARGING, TRANSPORT_CHARGING)  # Continue charging
        self.add_transition(TRANSPORT_CHARGING, TRANSPORT_WAITING)  # Finish charging and return to waiting

        # Additional transitions for customer movement and destination states
        self.add_transition(TRANSPORT_MOVING_TO_CUSTOMER, TRANSPORT_MOVING_TO_CUSTOMER)  # Still en route to customer
        self.add_transition(TRANSPORT_MOVING_TO_CUSTOMER, TRANSPORT_WAITING)  # Return to waiting if issue arises

        self.add_transition(TRANSPORT_ARRIVED_AT_DESTINATION, TRANSPORT_WAITING_FOR_RETURN)

        self.add_transition(TRANSPORT_WAITING_FOR_RETURN, TRANSPORT_WAITING_FOR_RETURN)
        self.add_transition(TRANSPORT_WAITING_FOR_RETURN, TRANSPORT_MOVING_TO_RETURN)
        self.add_transition(TRANSPORT_WAITING_FOR_RETURN, TRANSPORT_NEEDS_CHARGING)
        self.add_transition(TRANSPORT_WAITING_FOR_RETURN, TRANSPORT_WAITING)

        self.add_transition(TRANSPORT_MOVING_TO_RETURN, TRANSPORT_MOVING_TO_RETURN)
        self.add_transition(TRANSPORT_MOVING_TO_RETURN, TRANSPORT_WAITING_FOR_RETURN)
        self.add_transition(TRANSPORT_MOVING_TO_RETURN, TRANSPORT_WAITING)

        self.add_transition(TRANSPORT_CHARGING, TRANSPORT_WAITING_FOR_RETURN)


################################################################
#                                                              #
#           NO Point Of Return Electric Taxi Strategy          #
#                                                              #
################################################################

class NRPElectricTaxiWaitingState(ElectricTaxiStrategyBehaviour):
    """
    Wait for customer requests while the NPR ElectricTaxi is available.

    A REQUEST_PERFORMATIVE creates the service from the request. With enough
    autonomy for the whole service the NPR ElectricTaxi proposes it; otherwise it
    cancels the proposal, forgets the service and goes to charge.
    """

    async def on_start(self):
        await super().on_start()
        self.agent.status = TRANSPORT_WAITING

    async def run(self):
        """
        Receive one customer request and answer it.

        The service identifiers are stored with ``self.agent.set("service", ...)``
        and sent in the PROPOSE_PERFORMATIVE, so the customer can match the answer
        to its request.

        Without enough autonomy for the service, the proposal is cancelled with
        the same identifiers, the service is forgotten and execution enters
        ``TRANSPORT_NEEDS_CHARGING``.

        Other or missing messages keep the NPR ElectricTaxi waiting.
        """
        msg = await self.receive(timeout=60)
        if not msg:
            self.set_next_state(TRANSPORT_WAITING)
            return
        logger.debug("Agent[{}]: The agent received: {}".format(self.agent.jid, msg.body))
        content = json.loads(msg.body)
        performative = msg.get_metadata("performative")
        if performative == REQUEST_PERFORMATIVE:
            if content.get("service_id") is None:
                logger.warning("Agent[{}]: Ignoring request without service_id.".format(self.agent.name))
                self.set_next_state(TRANSPORT_WAITING)
                return
            service = {
                "service_id": content["service_id"],
                "modality": "electric_taxi",
                "user_id": self.agent.bare_jid(content["customer_id"]),
                "transport_id": self.agent.bare_jid(self.agent.jid),
            }
            self.agent.set("service", service)

            if not self.agent.has_enough_autonomy_for_service(
                content["origin"],
                content["dest"]
            ):

                await self.cancel_proposal(
                    content["customer_id"],
                    dict(self.agent.get("service")),
                )
                self.agent.set("service", None)
                self.set_next_state(TRANSPORT_NEEDS_CHARGING)
                return
            else:

                await self.send_proposal(
                    content["customer_id"],
                    dict(self.agent.get("service")),
                )
                self.set_next_state(TRANSPORT_WAITING_FOR_APPROVAL)
                return
        else:
            self.set_next_state(TRANSPORT_WAITING)
            return


class NPRElectricTaxiWaitingForApprovalState(ElectricTaxiStrategyBehaviour):
    """
    Resolve the customer response to an NPR ElectricTaxi proposal.

    Only answers about the proposed service are considered.

    On ACCEPT_PERFORMATIVE the complete service distance is checked against the
    remaining autonomy. Without enough autonomy the proposal is cancelled, the
    service is forgotten and the NPR ElectricTaxi goes to charge.

    With enough autonomy the NPR ElectricTaxi emits ``service_assigned``, binds the
    customer, informs it and starts the approach movement.

    A refusal forgets the proposed service and returns to waiting.
    """

    async def on_start(self):
        await super().on_start()
        self.agent.status = TRANSPORT_WAITING_FOR_APPROVAL

    async def run(self):
        """
        Process acceptance or refusal of the current NPR ElectricTaxi proposal.

        On acceptance with enough autonomy the state:

        1. emits ``service_assigned``;
        2. binds the customer and marks the NPR ElectricTaxi busy;
        3. informs the customer that approach movement is starting;
        4. requests a route to the customer origin and reduces autonomy.

        The approach ``movement_completed`` is emitted on arrival, in
        ``NPRElectricTaxiMovingToCustomerState``. Already being at the pickup emits a
        zero-distance approach movement and enters ``TRANSPORT_ARRIVED_AT_CUSTOMER``.

        Route failure or an unexpected error emits ``service_failed``, cancels the
        customer interaction, forgets the service and returns to waiting.

        Invalid JSON, answers about another service and other performatives keep
        the NPR ElectricTaxi waiting for the answer.
        """
        msg = await self.receive(timeout=60)
        if not msg:
            self.set_next_state(TRANSPORT_WAITING_FOR_APPROVAL)
            return
        try:
            content = json.loads(msg.body)
        except (json.JSONDecodeError, TypeError):
            self.set_next_state(TRANSPORT_WAITING_FOR_APPROVAL)
            return
        performative = msg.get_metadata("performative")
        if performative == ACCEPT_PERFORMATIVE:
            if content.get("service_id") != self.agent.get("service")["service_id"]:
                logger.warning("Agent[{}]: Ignoring stale or mismatched acceptance.".format(self.agent.name))
                self.set_next_state(TRANSPORT_WAITING_FOR_APPROVAL)
                return
            customer_id = content["customer_id"]
            if not self.agent.has_enough_autonomy_km(self.agent.calculate_service_km(content["origin"], content["dest"])):
                await self.cancel_proposal(customer_id)
                self.agent.set("service", None)
                self.agent.set_busy()
                self.agent.status = TRANSPORT_NEEDS_CHARGING
                self.set_next_state(TRANSPORT_NEEDS_CHARGING)
                return
            try:
                # Event: service_assigned
                self.agent.events_store.emit(
                    event_type="service_assigned",
                    details=dict(self.agent.get("service")),
                )
                self.agent.add_assigned_customer(
                    customer_id=customer_id, origin=content["origin"], dest=content["dest"]
                )
                self.agent.set_busy()
                await self.inform_customer(customer_id=customer_id, status=TRANSPORT_MOVING_TO_CUSTOMER)
                await self.agent.move_to(content["origin"])
                self.agent.decrease_autonomy_km(self.agent.calculate_service_km(content["origin"], content["dest"]))
                self.agent.status = TRANSPORT_MOVING_TO_CUSTOMER
                self.set_next_state(TRANSPORT_MOVING_TO_CUSTOMER)
                return
            except AlreadyInDestination:
                self.agent.decrease_autonomy_km(
                    self.agent.calculate_service_km(
                        content["origin"],
                        content["dest"]
                    )
                )

                # Event: movement_completed
                self.agent.events_store.emit(
                    event_type="movement_completed",
                    details=dict(self.agent.get("service"), phase="approach", distance_m=0.0),
                )

                await self.inform_customer(
                    customer_id=customer_id,
                    status=TRANSPORT_IN_CUSTOMER_PLACE
                )

                self.agent.status = TRANSPORT_ARRIVED_AT_CUSTOMER
                self.set_next_state(TRANSPORT_ARRIVED_AT_CUSTOMER)
                return
            except PathRequestException:
                # Event: service_failed
                self.agent.events_store.emit(
                    event_type="service_failed",
                    details=dict(self.agent.get("service"), failure_reason="approach_route_failed"),
                )
                await self.cancel_proposal(customer_id, {"terminal_status": "failed", "failure_reason": "approach_route_failed"})
                self.agent.set("service", None)
                if self.agent.get("assigned_customer"):
                    self.agent.remove_assigned_customer()
                self.agent.status = TRANSPORT_WAITING
                self.agent.set_available()
                self.set_next_state(TRANSPORT_WAITING)
                return
            except Exception as e:
                logger.error("Unexpected error in transport [{}]: {}".format(self.agent.name, e))
                # Event: service_failed
                self.agent.events_store.emit(
                    event_type="service_failed",
                    details=dict(self.agent.get("service"), failure_reason="approach_unexpected_error"),
                )
                await self.cancel_proposal(customer_id, {"terminal_status": "failed", "failure_reason": "approach_unexpected_error"})
                self.agent.set("service", None)
                if self.agent.get("assigned_customer"):
                    self.agent.remove_assigned_customer()
                self.agent.status = TRANSPORT_WAITING
                self.agent.set_available()
                self.set_next_state(TRANSPORT_WAITING)
                return
        elif performative == REFUSE_PERFORMATIVE:
            if content.get("service_id") != self.agent.get("service")["service_id"]:
                self.set_next_state(TRANSPORT_WAITING_FOR_APPROVAL)
                return
            self.agent.set("service", None)
            self.agent.set_available()
            self.set_next_state(TRANSPORT_WAITING)
            return
        self.set_next_state(TRANSPORT_WAITING_FOR_APPROVAL)


class NPRElectricTaxiMovingToCustomerState(ElectricTaxiStrategyBehaviour):
    """
    Monitor the approach movement toward the assigned customer.

    Physical movement is performed by MovableMixin. A REFUSE_PERFORMATIVE about
    the current service cancels before pickup: ``service_failed`` is emitted,
    the customer assignment is removed and the NPR ElectricTaxi returns to waiting.

    On arrival the approach ``movement_completed`` is emitted with the route
    distance and the customer is informed that the NPR ElectricTaxi is at the
    pickup location.
    """

    async def on_start(self):
        await super().on_start()
        self.agent.status = TRANSPORT_MOVING_TO_CUSTOMER

    async def run(self):
        """
        Check arrival at the customer origin and react to cancellation.

        While the NPR ElectricTaxi has not arrived, messages are received with a short
        timeout. A refusal about the current service emits ``service_failed`` with
        ``customer_cancelled_before_pickup``.

        Arrival emits the approach ``movement_completed``, informs the customer with
        ``TRANSPORT_IN_CUSTOMER_PLACE`` and advances to
        ``TRANSPORT_ARRIVED_AT_CUSTOMER``.

        Route and unexpected-error recovery returns the NPR ElectricTaxi to waiting.
        """
        customers = self.get("assigned_customer")
        if not customers:
            self.agent.status = TRANSPORT_WAITING
            self.agent.set_available()
            self.set_next_state(TRANSPORT_WAITING)
            return
        customer_id = next(iter(customers.items()))[0]
        try:
            if not self.agent.is_in_destination():
                msg = await self.receive(timeout=2)
                if msg and msg.get_metadata("performative") == REFUSE_PERFORMATIVE:
                    try:
                        content = json.loads(msg.body)
                    except (json.JSONDecodeError, TypeError):
                        self.set_next_state(TRANSPORT_MOVING_TO_CUSTOMER)
                        return
                    if content.get("service_id") != self.agent.get("service")["service_id"]:
                        self.set_next_state(TRANSPORT_MOVING_TO_CUSTOMER)
                        return
                    # Event: service_failed
                    self.agent.events_store.emit(
                        event_type="service_failed",
                        details=dict(self.agent.get("service"), failure_reason="customer_cancelled_before_pickup"),
                    )
                    await self.cancel_proposal(customer_id, {"terminal_status": "failed", "failure_reason": "customer_cancelled_before_pickup"})
                    self.agent.set("service", None)
                    self.agent.remove_assigned_customer()
                    self.agent.status = TRANSPORT_WAITING
                    self.agent.set_available()
                    self.set_next_state(TRANSPORT_WAITING)
                    return
                self.set_next_state(TRANSPORT_MOVING_TO_CUSTOMER)
                return
            # Event: movement_completed
            self.agent.events_store.emit(
                event_type="movement_completed",
                details=dict(self.agent.get("service"), phase="approach", distance_m=float(self.agent.last_route_distance)),
            )
            await self.inform_customer(customer_id=customer_id, status=TRANSPORT_IN_CUSTOMER_PLACE)
            self.agent.status = TRANSPORT_ARRIVED_AT_CUSTOMER
            self.set_next_state(TRANSPORT_ARRIVED_AT_CUSTOMER)
            return
        except AlreadyInDestination:
            # Event: movement_completed
            self.agent.events_store.emit(
                event_type="movement_completed",
                details=dict(self.agent.get("service"), phase="approach", distance_m=float(self.agent.last_route_distance)),
            )
            await self.inform_customer(customer_id=customer_id, status=TRANSPORT_IN_CUSTOMER_PLACE)
            self.agent.status = TRANSPORT_ARRIVED_AT_CUSTOMER
            self.set_next_state(TRANSPORT_ARRIVED_AT_CUSTOMER)
            return
        except PathRequestException:
            # Event: service_failed
            self.agent.events_store.emit(
                event_type="service_failed",
                details=dict(self.agent.get("service"), failure_reason="approach_route_failed"),
            )
            await self.cancel_proposal(customer_id, {"terminal_status": "failed", "failure_reason": "approach_route_failed"})
            self.agent.set("service", None)
            self.agent.remove_assigned_customer()
            self.agent.status = TRANSPORT_WAITING
            self.agent.set_available()
            self.set_next_state(TRANSPORT_WAITING)
            return
        except Exception as e:
            logger.error("Unexpected error in transport [{}]: {}".format(self.agent.name, e))
            # Event: service_failed
            self.agent.events_store.emit(
                event_type="service_failed",
                details=dict(self.agent.get("service"), failure_reason="approach_unexpected_error"),
            )
            await self.cancel_proposal(customer_id, {"terminal_status": "failed", "failure_reason": "approach_unexpected_error"})
            self.agent.set("service", None)
            self.agent.remove_assigned_customer()
            self.agent.status = TRANSPORT_WAITING
            self.agent.set_available()
            self.set_next_state(TRANSPORT_WAITING)
            return


class NPRElectricTaxiArrivedAtCustomerState(ElectricTaxiStrategyBehaviour):
    """
    Wait for customer boarding at the NPR ElectricTaxi pickup location.

    Matching INFORM_PERFORMATIVE with ``CUSTOMER_IN_TRANSPORT`` transfers the
    customer into onboard state, emits ``service_started`` and starts the
    movement toward the customer destination; the service ``movement_completed``
    is emitted on arrival.

    The destination leg is not deducted from autonomy a second time because the
    complete estimated customer trip was reserved during proposal acceptance.

    Matching cancellation fails the service at pickup and restores the
    NPR ElectricTaxi to normal waiting.
    """

    async def on_start(self):
        await super().on_start()
        self.agent.status = TRANSPORT_ARRIVED_AT_CUSTOMER

    async def run(self):
        """
        Process customer boarding or cancellation at the pickup point.

        CUSTOMER_IN_TRANSPORT moves the customer into onboard state and emits
        ``service_started`` before destination route resolution.

        Successful route planning advances to ``TRANSPORT_MOVING_TO_DESTINATION``;
        the service ``movement_completed`` is emitted on arrival.

        If pickup and destination already coincide, a zero-distance service
        movement is emitted and the FSM advances directly to
        ``TRANSPORT_ARRIVED_AT_DESTINATION``.

        A destination PathRequestException restores the straight-line
        ``service_km`` reserved for the unexecuted destination leg, emits
        ``service_failed``, forgets the service, and returns to waiting.

        Other unexpected service-setup failures follow the existing failure path.
        """
        msg = await self.receive(timeout=60)
        if not msg:
            self.set_next_state(TRANSPORT_ARRIVED_AT_CUSTOMER)
            return
        try:
            content = json.loads(msg.body)
        except (json.JSONDecodeError, TypeError):
            self.set_next_state(TRANSPORT_ARRIVED_AT_CUSTOMER)
            return
        performative = msg.get_metadata("performative")
        if (performative in (INFORM_PERFORMATIVE, CANCEL_PERFORMATIVE)
                and content.get("service_id") != self.agent.get("service")["service_id"]):
            self.set_next_state(TRANSPORT_ARRIVED_AT_CUSTOMER)
            return
        if performative == INFORM_PERFORMATIVE and content.get("status") == CUSTOMER_IN_TRANSPORT:
            customers = self.get("assigned_customer")
            if not customers:
                self.set_next_state(TRANSPORT_ARRIVED_AT_CUSTOMER)
                return
            customer_id = next(iter(customers.items()))[0]
            dest = next(iter(customers.items()))[1]["destination"]

            service_km = self.agent.calculate_distance_km(
                self.agent.get_position(),
                dest,
            )

            try:
                self.agent.add_customer_in_transport(
                    customer_id=customer_id,
                    dest=dest,
                    service_id=self.agent.get("service")["service_id"],
                )

                # Event: service_started
                self.agent.events_store.emit(
                    event_type="service_started",
                    details=dict(self.agent.get("service")),
                )

                self.agent.remove_assigned_customer()

                await self.agent.move_to(dest)

                self.agent.status = TRANSPORT_MOVING_TO_DESTINATION
                self.set_next_state(TRANSPORT_MOVING_TO_DESTINATION)
                return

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

                self.agent.status = TRANSPORT_ARRIVED_AT_DESTINATION
                self.set_next_state(TRANSPORT_ARRIVED_AT_DESTINATION)
                return

            except PathRequestException:
                # The service leg never started physically. Restore the
                # autonomy that had been reserved for that unexecuted leg.
                self.agent.increase_autonomy_km(service_km)

                # Event: service_failed
                self.agent.events_store.emit(
                    event_type="service_failed",
                    details=dict(self.agent.get("service"), failure_reason="service_route_failed"),
                )

                await self.cancel_customer(
                    customer_id,
                    {
                        "terminal_status": "failed",
                        "failure_reason": "service_route_failed",
                    },
                )

                self.agent.set("service", None)

                if customer_id in self.agent.get("current_customer"):
                    self.agent.remove_customer_in_transport(customer_id)

                self.agent.status = TRANSPORT_WAITING
                self.agent.set_available()
                self.set_next_state(TRANSPORT_WAITING)
                return
            except Exception as e:
                logger.error("Unexpected error in transport [{}]: {}".format(self.agent.name, e))
                # Event: service_failed
                self.agent.events_store.emit(
                    event_type="service_failed",
                    details=dict(self.agent.get("service"), failure_reason="service_unexpected_error"),
                )
                await self.cancel_customer(customer_id, {"terminal_status": "failed", "failure_reason": "service_unexpected_error"})
                self.agent.set("service", None)
                if customer_id in self.agent.get("current_customer"):
                    self.agent.remove_customer_in_transport(customer_id)
                self.agent.status = TRANSPORT_WAITING
                self.agent.set_available()
                self.set_next_state(TRANSPORT_WAITING)
                return
        elif performative == CANCEL_PERFORMATIVE:
            # Event: service_failed
            self.agent.events_store.emit(
                event_type="service_failed",
                details=dict(self.agent.get("service"), failure_reason="customer_cancelled_at_pickup"),
            )
            self.agent.set("service", None)
            if self.agent.get("assigned_customer"):
                self.agent.remove_assigned_customer()
            self.agent.status = TRANSPORT_WAITING
            self.agent.set_available()
            self.set_next_state(TRANSPORT_WAITING)
            return
        self.set_next_state(TRANSPORT_ARRIVED_AT_CUSTOMER)


class NPRElectricTaxiMovingToCustomerDestState(ElectricTaxiStrategyBehaviour):
    """
    Monitor passenger transport toward the service destination.

    Physical movement is performed by MovableMixin. On arrival the service
    ``movement_completed`` is emitted with the route distance and the customer
    is informed with ``CUSTOMER_IN_DEST``. Route and unexpected failures emit
    ``service_failed`` and return to waiting.
    """

    async def on_start(self):
        await super().on_start()
        self.agent.status = TRANSPORT_MOVING_TO_DESTINATION

    async def run(self):
        """
        Check arrival at the service destination.

        Without a current customer the NPR ElectricTaxi returns to waiting. Arrival
        emits the service ``movement_completed``, informs the customer and enters
        ``TRANSPORT_ARRIVED_AT_DESTINATION``.

        Route failure or an unexpected error emits ``service_failed``, cancels the
        customer, forgets the service and returns to waiting.
        """
        customers = self.get("current_customer")
        if not customers:
            self.agent.status = TRANSPORT_WAITING
            self.agent.set_available()
            self.set_next_state(TRANSPORT_WAITING)
            return
        customer_id = next(iter(customers.items()))[0]
        try:
            if not self.agent.is_in_destination():
                await self.agent.sleep(1)
                self.set_next_state(TRANSPORT_MOVING_TO_DESTINATION)
                return
            # Event: movement_completed
            self.agent.events_store.emit(
                event_type="movement_completed",
                details=dict(self.agent.get("service"), phase="service", distance_m=float(self.agent.last_route_distance)),
            )
            await self.inform_customer(customer_id=customer_id, status=CUSTOMER_IN_DEST)
            self.agent.status = TRANSPORT_ARRIVED_AT_DESTINATION
            self.set_next_state(TRANSPORT_ARRIVED_AT_DESTINATION)
            return
        except AlreadyInDestination:
            # Event: movement_completed
            self.agent.events_store.emit(
                event_type="movement_completed",
                details=dict(self.agent.get("service"), phase="service", distance_m=float(self.agent.last_route_distance)),
            )
            await self.inform_customer(customer_id=customer_id, status=CUSTOMER_IN_DEST)
            self.agent.status = TRANSPORT_ARRIVED_AT_DESTINATION
            self.set_next_state(TRANSPORT_ARRIVED_AT_DESTINATION)
            return
        except PathRequestException:
            # Event: service_failed
            self.agent.events_store.emit(
                event_type="service_failed",
                details=dict(self.agent.get("service"), failure_reason="service_route_failed"),
            )
            await self.cancel_customer(customer_id, {"terminal_status": "failed", "failure_reason": "service_route_failed"})
            self.agent.set("service", None)
            if customer_id in self.agent.get("current_customer"):
                self.agent.remove_customer_in_transport(customer_id)
            self.agent.status = TRANSPORT_WAITING
            self.agent.set_available()
            self.set_next_state(TRANSPORT_WAITING)
            return
        except Exception as e:
            logger.error("Unexpected error in transport [{}]: {}".format(self.agent.name, e))
            # Event: service_failed
            self.agent.events_store.emit(
                event_type="service_failed",
                details=dict(self.agent.get("service"), failure_reason="service_unexpected_error"),
            )
            await self.cancel_customer(customer_id, {"terminal_status": "failed", "failure_reason": "service_unexpected_error"})
            self.agent.set("service", None)
            if customer_id in self.agent.get("current_customer"):
                self.agent.remove_customer_in_transport(customer_id)
            self.agent.status = TRANSPORT_WAITING
            self.agent.set_available()
            self.set_next_state(TRANSPORT_WAITING)
            return


class NPRElectricTaxiArrivedAtCustomerDestState(ElectricTaxiStrategyBehaviour):
    """
    Wait for the customer's confirmation at the destination.

    The customer emits ``service_completed``. When it confirms
    ``CUSTOMER_IN_DEST``, the NPR ElectricTaxi removes the onboard customer,
    increments its completed assignments, forgets the service and returns
    directly to ``TRANSPORT_WAITING``: this variant has no return point.

    A cancellation about the current service emits ``service_failed`` and
    returns to waiting.
    """

    async def on_start(self):
        await super().on_start()
        self.agent.status = TRANSPORT_ARRIVED_AT_DESTINATION

    async def run(self):
        """
        Resolve the customer's terminal message.

        INFORM_PERFORMATIVE with ``CUSTOMER_IN_DEST`` emits nothing: the customer
        already emitted ``service_completed``. The service is forgotten and the
        NPR ElectricTaxi becomes available in ``TRANSPORT_WAITING``.

        A cancellation emits ``service_failed`` with
        ``customer_cancelled_at_destination``, forgets the service and returns to
        ``TRANSPORT_WAITING``.

        Invalid JSON and messages about another service keep the NPR ElectricTaxi
        in ``TRANSPORT_ARRIVED_AT_DESTINATION``.
        """
        customers = self.get("current_customer")
        if not customers:
            self.agent.status = TRANSPORT_WAITING
            self.agent.set_available()
            self.set_next_state(TRANSPORT_WAITING)
            return
        customer_id = next(iter(customers.items()))[0]
        msg = await self.receive(timeout=60)
        if not msg:
            self.set_next_state(TRANSPORT_ARRIVED_AT_DESTINATION)
            return
        try:
            content = json.loads(msg.body)
        except (json.JSONDecodeError, TypeError):
            self.set_next_state(TRANSPORT_ARRIVED_AT_DESTINATION)
            return
        performative = msg.get_metadata("performative")
        if (performative in (INFORM_PERFORMATIVE, CANCEL_PERFORMATIVE)
                and content.get("service_id") != self.agent.get("service")["service_id"]):
            self.set_next_state(TRANSPORT_ARRIVED_AT_DESTINATION)
            return
        if performative == INFORM_PERFORMATIVE and content.get("status") == CUSTOMER_IN_DEST:
            self.agent.remove_customer_in_transport(customer_id)
            self.agent.increment_completed_assignments()
            self.agent.set("service", None)
            self.agent.status = TRANSPORT_WAITING
            self.agent.set_available()
            self.set_next_state(TRANSPORT_WAITING)
            return
        if performative == CANCEL_PERFORMATIVE:
            # Event: service_failed
            self.agent.events_store.emit(
                event_type="service_failed",
                details=dict(self.agent.get("service"), failure_reason="customer_cancelled_at_destination"),
            )
            self.agent.set("service", None)
            if customer_id in self.agent.get("current_customer"):
                self.agent.remove_customer_in_transport(customer_id)
            self.agent.status = TRANSPORT_WAITING
            self.agent.set_available()
            self.set_next_state(TRANSPORT_WAITING)
            return
        self.set_next_state(TRANSPORT_ARRIVED_AT_DESTINATION)


class NPRElectricTaxiNeedsChargingState(ElectricTaxiStrategyBehaviour):
    """
    Choose a charging station and start travelling to it.

    Entering the state marks the NPR ElectricTaxi busy so it cannot accept a new
    customer while charging is required.

    When no usable station list is available, station positions are requested
    for the configured charging ``service_type`` and the state retries.

    The nearest station is selected and a charging session is created in
    ``self.agent.get("charging")`` with a new ``charging_id``. The same
    session is used for arrival, charging start and charging completion.

    Travel to the station is an auxiliary movement, emitted on arrival.
    Autonomy is reduced with ChargeableMixin's straight-line estimate to the
    station.

    If the NPR ElectricTaxi is already at the station, a zero-distance auxiliary
    ``movement_completed`` and ``charging_arrived`` are emitted, station access
    is requested, and execution advances to ``TRANSPORT_IN_STATION_PLACE``.

    A route or unexpected failure forgets the charging session, clears the
    station selection and retries from ``TRANSPORT_NEEDS_CHARGING``.
    """

    async def on_start(self):
        await super().on_start()
        self.agent.status = TRANSPORT_NEEDS_CHARGING
        self.agent.set_busy()

    async def run(self):
        """
        Resolve one charging station and start travel toward it.

        Missing station candidates keep the FSM in ``TRANSPORT_NEEDS_CHARGING``.

        Once a station is selected, the charging session is created if there is
        none. Successful route planning enters ``TRANSPORT_MOVING_TO_STATION``.

        Being already at the station emits the zero-distance auxiliary movement and
        ``charging_arrived`` and requests station access directly.

        The auxiliary movement has ``None`` for ``service_id`` and ``user_id``
        when no service is open.

        Failed route setup forgets the charging session and retries station
        selection.
        """
        if self.agent.get_stations() is None or self.agent.get_number_stations() < 1:
            logger.info(
                "Agent[{}]: The agent looking for a station.".format(
                    self.agent.name
                )
            )
            stations = await self.agent.get_list_agent_position(
                self.agent.service_type,
                self.agent.get_stations()
            )
            self.agent.set_stations(stations)

            if not stations:
                await self.agent.sleep(1)

            self.set_next_state(TRANSPORT_NEEDS_CHARGING)
            return

        nearby_station_dest = self.agent.nearst_agent(
            self.agent.get_stations(),
            self.agent.get_position()
        )

        if nearby_station_dest is None:
            logger.warning(
                "Agent[{}]: No charging station available.".format(
                    self.agent.name
                )
            )

            await self.agent.sleep(1)

            self.set_next_state(TRANSPORT_NEEDS_CHARGING)
            return

        self.agent.set_nearby_station(nearby_station_dest)
        station_id = self.agent.get_nearby_station_id()
        station_position = self.agent.get_nearby_station_position()
        logger.info("Agent[{}]: The agent selected station [{}].".format(self.agent.name, station_id))

        # A charging_id is independent from service_id. It is created before travel
        # so the same session is used for physical arrival/start/completion.
        if self.agent.get("charging") is None:
            self.agent.set("charging", {
                "charging_id": str(uuid4()),
                "modality": "electric_taxi",
                "transport_id": self.agent.bare_jid(self.agent.jid),
                "station_id": self.agent.bare_jid(station_id),
            })

        try:
            await self.go_to_the_station(station_id, station_position)
            travel_km = self.agent.calculate_distance_km(
                self.agent.get_position(), station_position
            )
            try:
                await self.agent.move_to(station_position)
                self.agent.decrease_autonomy_km(travel_km)
                self.agent.status = TRANSPORT_MOVING_TO_STATION
                self.set_next_state(TRANSPORT_MOVING_TO_STATION)
                return
            except AlreadyInDestination:
                service = self.agent.get("service") or {
                    "service_id": None,
                    "modality": "electric_taxi",
                    "user_id": None,
                    "transport_id": self.agent.bare_jid(self.agent.jid),
                }
                # Event: movement_completed
                self.agent.events_store.emit(
                    event_type="movement_completed",
                    details=dict(service, phase="auxiliary", distance_m=0.0),
                )
                # Event: charging_arrived
                self.agent.events_store.emit(
                    event_type="charging_arrived",
                    details=dict(self.agent.get("charging")),
                )
                arguments = {
                    "transport_need": self.agent.max_autonomy_km - self.agent.current_autonomy_km
                }
                await self.request_access_station(
                    station_id,
                    {"service_name": self.agent.service_type, "object_type": "transport", "args": arguments},
                )
                self.agent.status = TRANSPORT_IN_STATION_PLACE
                self.set_next_state(TRANSPORT_IN_STATION_PLACE)
                return
        except PathRequestException:
            logger.error("Agent[{}]: The agent could not get a path to station [{}].".format(self.agent.name, station_id))
            self.agent.set("charging", None)
            await self.drop_station()
            self.agent.status = TRANSPORT_NEEDS_CHARGING
            self.set_next_state(TRANSPORT_NEEDS_CHARGING)
            return
        except Exception as e:
            logger.error("Unexpected error in transport [{}]: {}".format(self.agent.name, e))
            self.agent.set("charging", None)
            await self.drop_station()
            self.agent.status = TRANSPORT_NEEDS_CHARGING
            self.set_next_state(TRANSPORT_NEEDS_CHARGING)
            return


class NPRElectricTaxiMovingToStationState(ElectricTaxiStrategyBehaviour):
    """
    Monitor travel to the selected charging station.

    Physical movement is performed by MovableMixin. On arrival, the auxiliary
    ``movement_completed`` and ``charging_arrived`` are emitted and station
    access is requested.

    A route or unexpected failure forgets the charging session, drops the
    station and returns to ``TRANSPORT_NEEDS_CHARGING``.
    """

    async def on_start(self):
        await super().on_start()
        self.agent.status = TRANSPORT_MOVING_TO_STATION

    async def _arrive_and_request(self):
        """
        Emit the station arrival and request charging access.

        The auxiliary ``movement_completed`` uses the route distance of the trip
        and the identifiers of the service still open, or ``None`` for
        ``service_id`` and ``user_id`` when there is none. The charging session is
        created if there is none, ``charging_arrived`` is emitted, and the station
        receives a request with the NPR ElectricTaxi's remaining charging need.

        Returns:
            bool: True once the station access request has been sent.
        """
        station_id = self.agent.get_current_station()
        service = self.agent.get("service") or {
            "service_id": None,
            "modality": "electric_taxi",
            "user_id": None,
            "transport_id": self.agent.bare_jid(self.agent.jid),
        }
        # Event: movement_completed
        self.agent.events_store.emit(
            event_type="movement_completed",
            details=dict(service, phase="auxiliary", distance_m=float(self.agent.last_route_distance)),
        )
        if self.agent.get("charging") is None:
            self.agent.set("charging", {
                "charging_id": str(uuid4()),
                "modality": "electric_taxi",
                "transport_id": self.agent.bare_jid(self.agent.jid),
                "station_id": self.agent.bare_jid(station_id),
            })
        # Event: charging_arrived
        self.agent.events_store.emit(
            event_type="charging_arrived",
            details=dict(self.agent.get("charging")),
        )
        arguments = {
            "transport_need": self.agent.max_autonomy_km - self.agent.current_autonomy_km
        }
        await self.request_access_station(
            station_id,
            {"service_name": self.agent.service_type, "object_type": "transport", "args": arguments},
        )
        self.agent.status = TRANSPORT_IN_STATION_PLACE
        self.set_next_state(TRANSPORT_IN_STATION_PLACE)
        return True

    async def run(self):
        """
        Monitor movement to the charging station until arrival or recovery.

        Incomplete movement remains in ``TRANSPORT_MOVING_TO_STATION`` after a
        one-second asynchronous wait.

        Arrival delegates to ``_arrive_and_request()``.

        Route and unexpected failures forget the charging session and return to
        station selection.
        """
        try:
            if not self.agent.is_in_destination():
                await self.agent.sleep(1)
                self.set_next_state(TRANSPORT_MOVING_TO_STATION)
                return
            await self._arrive_and_request()
            return
        except AlreadyInDestination:
            await self._arrive_and_request()
            return
        except PathRequestException:
            logger.error("Agent[{}]: The agent could not complete the path to charging station.".format(self.agent.name))
            self.agent.set("charging", None)
            await self.drop_station()
            self.agent.status = TRANSPORT_NEEDS_CHARGING
            self.set_next_state(TRANSPORT_NEEDS_CHARGING)
            return
        except Exception as e:
            logger.error("Unexpected charging-route error in [{}]: {}".format(self.agent.name, e))
            self.agent.set("charging", None)
            await self.drop_station()
            self.agent.status = TRANSPORT_NEEDS_CHARGING
            self.set_next_state(TRANSPORT_NEEDS_CHARGING)
            return


class NPRElectricTaxiInStationState(ElectricTaxiStrategyBehaviour):
    """
    Wait for the station's admission answer.

    Only messages from the station of the current charging session are
    considered. ACCEPT_PERFORMATIVE moves the NPR ElectricTaxi to the waiting list.
    REFUSE_PERFORMATIVE forgets the charging session without an event, drops
    the station and returns to ``TRANSPORT_NEEDS_CHARGING``.
    """

    async def on_start(self):
        await super().on_start()
        self.agent.status = TRANSPORT_IN_STATION_PLACE

    async def run(self):
        """
        Resolve the station's admission answer.

        Messages from another station, invalid JSON and other performatives keep
        the NPR ElectricTaxi in ``TRANSPORT_IN_STATION_PLACE``.

        Acceptance enters ``TRANSPORT_IN_WAITING_LIST``. Refusal forgets the
        charging session, drops the station and restarts station selection; the
        already emitted ``charging_arrived`` remains an unfinished session.
        """
        msg = await self.receive(timeout=60)
        if not msg:
            self.set_next_state(TRANSPORT_IN_STATION_PLACE)
            return
        try:
            json.loads(msg.body)  # Messages that are not JSON are ignored.
        except (json.JSONDecodeError, TypeError):
            self.set_next_state(TRANSPORT_IN_STATION_PLACE)
            return
        performative = msg.get_metadata("performative")
        if performative == ACCEPT_PERFORMATIVE:
            if self.agent.bare_jid(msg.sender) != self.agent.get("charging")["station_id"]:
                logger.warning("Agent[{}]: Ignoring charging-station ACCEPT with mismatched station.".format(self.agent.name))
                self.set_next_state(TRANSPORT_IN_STATION_PLACE)
                return
            self.agent.status = TRANSPORT_IN_WAITING_LIST
            self.set_next_state(TRANSPORT_IN_WAITING_LIST)
            return
        if performative == REFUSE_PERFORMATIVE:
            if self.agent.bare_jid(msg.sender) != self.agent.get("charging")["station_id"]:
                self.set_next_state(TRANSPORT_IN_STATION_PLACE)
                return
            # The already-emitted arrival remains an unfinished charging session.
            self.agent.set("charging", None)
            await self.drop_station()
            self.agent.status = TRANSPORT_NEEDS_CHARGING
            self.set_next_state(TRANSPORT_NEEDS_CHARGING)
            return
        self.set_next_state(TRANSPORT_IN_STATION_PLACE)


class NPRElectricTaxiInWaitingListState(ElectricTaxiStrategyBehaviour):
    """
    Wait in the station queue until charging starts.

    INFORM_PERFORMATIVE with ``serving`` from the session's station emits
    ``charging_started`` and enters ``TRANSPORT_CHARGING``. A refusal forgets
    the charging session and returns to ``TRANSPORT_NEEDS_CHARGING``.
    """

    async def on_start(self):
        await super().on_start()
        self.agent.status = TRANSPORT_IN_WAITING_LIST

    async def run(self):
        """
        Resolve one waiting-list message from the charging station.

        Messages from another station, invalid JSON and unrelated messages keep the
        NPR ElectricTaxi in ``TRANSPORT_IN_WAITING_LIST``.

        ``serving`` emits ``charging_started`` and enters ``TRANSPORT_CHARGING``.
        A refusal forgets the charging session, drops the station and returns to
        ``TRANSPORT_NEEDS_CHARGING``.
        """
        msg = await self.receive(timeout=5)
        if not msg:
            self.set_next_state(TRANSPORT_IN_WAITING_LIST)
            return
        try:
            content = json.loads(msg.body)
        except (json.JSONDecodeError, TypeError):
            self.set_next_state(TRANSPORT_IN_WAITING_LIST)
            return
        performative = msg.get_metadata("performative")
        if performative == INFORM_PERFORMATIVE:
            if self.agent.bare_jid(msg.sender) != self.agent.get("charging")["station_id"]:
                self.set_next_state(TRANSPORT_IN_WAITING_LIST)
                return
            if content.get("serving"):
                # Event: charging_started
                self.agent.events_store.emit(
                    event_type="charging_started",
                    details=dict(self.agent.get("charging")),
                )
                self.agent.status = TRANSPORT_CHARGING
                self.set_next_state(TRANSPORT_CHARGING)
                return
        elif performative == REFUSE_PERFORMATIVE:
            if self.agent.bare_jid(msg.sender) != self.agent.get("charging")["station_id"]:
                self.set_next_state(TRANSPORT_IN_WAITING_LIST)
                return
            self.agent.set("charging", None)
            await self.drop_station()
            self.agent.status = TRANSPORT_NEEDS_CHARGING
            self.set_next_state(TRANSPORT_NEEDS_CHARGING)
            return
        self.set_next_state(TRANSPORT_IN_WAITING_LIST)


class NPRElectricTaxiChargingState(ElectricTaxiStrategyBehaviour):
    """
    Wait until the station reports that charging has finished.

    INFORM_PERFORMATIVE with ``charged`` from the session's station emits
    ``charging_completed``, restores full autonomy, drops the station and
    forgets the charging session. The NPR ElectricTaxi then becomes available:
    this variant has no return point to resume.
    """

    async def on_start(self):
        await super().on_start()
        self.agent.status = TRANSPORT_CHARGING

    async def run(self):
        """
        Resolve the station's charging-completion message.

        Messages from another station, invalid JSON and unrelated messages keep the
        NPR ElectricTaxi in ``TRANSPORT_CHARGING``.

        On ``charged``, ``charging_completed`` is emitted, autonomy is restored,
        the station is dropped, the charging session is forgotten and the NPR
        ElectricTaxi becomes available in ``TRANSPORT_WAITING``.
        """
        msg = await self.receive(timeout=60)
        if not msg:
            self.set_next_state(TRANSPORT_CHARGING)
            return
        try:
            content = json.loads(msg.body)
        except (json.JSONDecodeError, TypeError):
            self.set_next_state(TRANSPORT_CHARGING)
            return
        if msg.get_metadata("protocol") == REQUEST_PROTOCOL and msg.get_metadata("performative") == INFORM_PERFORMATIVE and content.get("charged"):
            if self.agent.bare_jid(msg.sender) != self.agent.get("charging")["station_id"]:
                self.set_next_state(TRANSPORT_CHARGING)
                return
            # Event: charging_completed
            self.agent.events_store.emit(
                event_type="charging_completed",
                details=dict(self.agent.get("charging")),
            )
            self.agent.increase_full_autonomy_km()
            await self.drop_station()
            self.agent.set("charging", None)
            self.agent.status = TRANSPORT_WAITING
            self.agent.set_available()
            self.set_next_state(TRANSPORT_WAITING)
            return
        self.set_next_state(TRANSPORT_CHARGING)


class FSMNPRElectricTaxiBehaviour(FSMSimfleetBehaviour):
    """
    Finite-state operational strategy for the No-Return-Point ElectricTaxi.

    The FSM combines two operational flows:

    Customer service
        Request negotiation, autonomy screening, approach, pickup, passenger
        movement, and customer-confirmed completion.

    Charging
        Charging-station discovery, auxiliary station travel, admission,
        waiting-list service, and charging completion through an independent
        ``charging_id``.

    The strategy deliberately omits the standard ElectricTaxi post-service
    return-point lifecycle. Successful customer completion forgets the service
    and returns directly to ``TRANSPORT_WAITING``.

    Likewise, successful charging always restores availability and returns to
    ``TRANSPORT_WAITING``; there is no
    ``TRANSPORT_WAITING_FOR_RETURN`` recovery branch.

    NPR emits its events with the ``electric_taxi`` modality; it is not a
    separate metrics modality.

    Generic FSM lifecycle instrumentation is inherited from
    FSMSimfleetBehaviour.
    """

    def setup(self):
        """
        Register NPR ElectricTaxi states and permitted transitions.
        """
        # ============================================================
        # States
        # ============================================================

        self.add_state(
            TRANSPORT_WAITING,
            NRPElectricTaxiWaitingState(),
            initial=True
        )

        self.add_state(
            TRANSPORT_WAITING_FOR_APPROVAL,
            NPRElectricTaxiWaitingForApprovalState()
        )

        self.add_state(
            TRANSPORT_MOVING_TO_CUSTOMER,
            NPRElectricTaxiMovingToCustomerState()
        )

        self.add_state(
            TRANSPORT_ARRIVED_AT_CUSTOMER,
            NPRElectricTaxiArrivedAtCustomerState()
        )

        self.add_state(
            TRANSPORT_MOVING_TO_DESTINATION,
            NPRElectricTaxiMovingToCustomerDestState()
        )

        self.add_state(
            TRANSPORT_ARRIVED_AT_DESTINATION,
            NPRElectricTaxiArrivedAtCustomerDestState()
        )

        self.add_state(
            TRANSPORT_NEEDS_CHARGING,
            NPRElectricTaxiNeedsChargingState()
        )

        self.add_state(
            TRANSPORT_MOVING_TO_STATION,
            NPRElectricTaxiMovingToStationState()
        )

        self.add_state(
            TRANSPORT_IN_STATION_PLACE,
            NPRElectricTaxiInStationState()
        )

        self.add_state(
            TRANSPORT_IN_WAITING_LIST,
            NPRElectricTaxiInWaitingListState()
        )

        self.add_state(
            TRANSPORT_CHARGING,
            NPRElectricTaxiChargingState()
        )

        # ============================================================
        # WAITING
        # ============================================================

        self.add_transition(
            TRANSPORT_WAITING,
            TRANSPORT_WAITING
        )

        self.add_transition(
            TRANSPORT_WAITING,
            TRANSPORT_WAITING_FOR_APPROVAL
        )

        self.add_transition(
            TRANSPORT_WAITING,
            TRANSPORT_NEEDS_CHARGING
        )

        # ============================================================
        # WAITING FOR APPROVAL
        # ============================================================

        self.add_transition(
            TRANSPORT_WAITING_FOR_APPROVAL,
            TRANSPORT_WAITING_FOR_APPROVAL
        )

        self.add_transition(
            TRANSPORT_WAITING_FOR_APPROVAL,
            TRANSPORT_WAITING
        )

        self.add_transition(
            TRANSPORT_WAITING_FOR_APPROVAL,
            TRANSPORT_NEEDS_CHARGING
        )

        self.add_transition(
            TRANSPORT_WAITING_FOR_APPROVAL,
            TRANSPORT_MOVING_TO_CUSTOMER
        )

        self.add_transition(
            TRANSPORT_WAITING_FOR_APPROVAL,
            TRANSPORT_ARRIVED_AT_CUSTOMER
        )

        # ============================================================
        # MOVING TO CUSTOMER
        # ============================================================

        self.add_transition(
            TRANSPORT_MOVING_TO_CUSTOMER,
            TRANSPORT_MOVING_TO_CUSTOMER
        )

        self.add_transition(
            TRANSPORT_MOVING_TO_CUSTOMER,
            TRANSPORT_ARRIVED_AT_CUSTOMER
        )

        self.add_transition(
            TRANSPORT_MOVING_TO_CUSTOMER,
            TRANSPORT_WAITING
        )

        # ============================================================
        # ARRIVED AT CUSTOMER
        # ============================================================

        self.add_transition(
            TRANSPORT_ARRIVED_AT_CUSTOMER,
            TRANSPORT_ARRIVED_AT_CUSTOMER
        )

        self.add_transition(
            TRANSPORT_ARRIVED_AT_CUSTOMER,
            TRANSPORT_MOVING_TO_DESTINATION
        )

        self.add_transition(
            TRANSPORT_ARRIVED_AT_CUSTOMER,
            TRANSPORT_ARRIVED_AT_DESTINATION
        )

        self.add_transition(
            TRANSPORT_ARRIVED_AT_CUSTOMER,
            TRANSPORT_WAITING
        )

        # ============================================================
        # MOVING TO DESTINATION
        # ============================================================

        self.add_transition(
            TRANSPORT_MOVING_TO_DESTINATION,
            TRANSPORT_MOVING_TO_DESTINATION
        )

        self.add_transition(
            TRANSPORT_MOVING_TO_DESTINATION,
            TRANSPORT_ARRIVED_AT_DESTINATION
        )

        self.add_transition(
            TRANSPORT_MOVING_TO_DESTINATION,
            TRANSPORT_WAITING
        )

        # ============================================================
        # ARRIVED AT DESTINATION
        # ============================================================

        self.add_transition(
            TRANSPORT_ARRIVED_AT_DESTINATION,
            TRANSPORT_ARRIVED_AT_DESTINATION
        )

        self.add_transition(
            TRANSPORT_ARRIVED_AT_DESTINATION,
            TRANSPORT_WAITING
        )

        # ============================================================
        # NEEDS CHARGING
        # ============================================================

        self.add_transition(
            TRANSPORT_NEEDS_CHARGING,
            TRANSPORT_NEEDS_CHARGING
        )

        self.add_transition(
            TRANSPORT_NEEDS_CHARGING,
            TRANSPORT_MOVING_TO_STATION
        )

        self.add_transition(
            TRANSPORT_NEEDS_CHARGING,
            TRANSPORT_IN_STATION_PLACE
        )

        # ============================================================
        # MOVING TO STATION
        # ============================================================

        self.add_transition(
            TRANSPORT_MOVING_TO_STATION,
            TRANSPORT_MOVING_TO_STATION
        )

        self.add_transition(
            TRANSPORT_MOVING_TO_STATION,
            TRANSPORT_IN_STATION_PLACE
        )

        self.add_transition(
            TRANSPORT_MOVING_TO_STATION,
            TRANSPORT_NEEDS_CHARGING
        )

        # ============================================================
        # IN STATION PLACE
        # ============================================================

        self.add_transition(
            TRANSPORT_IN_STATION_PLACE,
            TRANSPORT_IN_STATION_PLACE
        )

        self.add_transition(
            TRANSPORT_IN_STATION_PLACE,
            TRANSPORT_IN_WAITING_LIST
        )

        self.add_transition(
            TRANSPORT_IN_STATION_PLACE,
            TRANSPORT_NEEDS_CHARGING
        )

        # ============================================================
        # IN WAITING LIST
        # ============================================================

        self.add_transition(
            TRANSPORT_IN_WAITING_LIST,
            TRANSPORT_IN_WAITING_LIST
        )

        self.add_transition(
            TRANSPORT_IN_WAITING_LIST,
            TRANSPORT_CHARGING
        )

        self.add_transition(
            TRANSPORT_IN_WAITING_LIST,
            TRANSPORT_NEEDS_CHARGING
        )

        # ============================================================
        # CHARGING
        # ============================================================

        self.add_transition(
            TRANSPORT_CHARGING,
            TRANSPORT_CHARGING
        )

        self.add_transition(
            TRANSPORT_CHARGING,
            TRANSPORT_WAITING
        )
