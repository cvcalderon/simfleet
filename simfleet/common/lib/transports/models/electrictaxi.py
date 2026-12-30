import json

from loguru import logger
from spade.behaviour import State
from spade.message import Message

from simfleet.communications.protocol import (
    REQUEST_PROTOCOL,
    REQUEST_PERFORMATIVE,
    INFORM_PERFORMATIVE,
    CANCEL_PERFORMATIVE,
    PROPOSE_PERFORMATIVE,
)
from simfleet.utils.status import CUSTOMER_IN_DEST
from simfleet.common.mixins.chargeable import ChargeableMixin
from simfleet.common.lib.transports.models.taxi import TaxiAgent


class ElectricTaxiAgent(ChargeableMixin, TaxiAgent):
    """
    Taxi model with battery and charging-station context.

    ElectricTaxiAgent combines the taxi service lifecycle with the charging
    capabilities provided by ChargeableMixin. The model stores charging
    infrastructure discovered by the strategy and tracks the station being
    considered or currently used.

    Charging decisions and FSM transitions remain responsibilities of the
    electric-taxi strategy.
    """

    # Icon category used when the scenario does not give one
    default_icon = "ecar"

    def __init__(self, agentjid, password, **kwargs):
        """
        Initialize taxi and charging-specific runtime state.

        Args:
            agentjid (str): XMPP JID used by the electric taxi.
            password (str): XMPP authentication password.
            **kwargs: Additional taxi configuration arguments.
        """
        ChargeableMixin.__init__(self)
        TaxiAgent.__init__(self, agentjid, password, **kwargs)

        self.stations = None
        self.nearby_station = None
        self.current_station = None

        self.arguments = {}

    def set_stations(self, stations):
        """
               Set the list of charging stations.

               Args:
                   stations (list): A list of charging station details.
        """
        self.stations = stations

    def get_stations(self):
        """
                Retrieve the list of charging stations.

                Returns:
                    list: A list of charging station details.
        """
        return self.stations

    def get_number_stations(self):
        """
                Retrieve the number of available charging stations.

                Returns:
                    int: The number of charging stations in the list.
        """
        if self.stations is None:
            return 0

        return len(self.stations)

    def set_nearby_station(self, station):
        """
                Set the nearest charging station.

                Args:
                    station (tuple): A tuple containing the ID and position of the station.
        """
        self.nearby_station = station

    def get_nearby_station(self):
        """
                Retrieve the nearest charging station.

                Returns:
                    tuple: A tuple containing the JID and position of the nearest charging station.
        """
        return self.nearby_station

    def get_nearby_station_id(self):
        """
        Return the identifier of the selected nearby charging station.

        Returns:
            Any: Station identifier stored in the nearby-station tuple.
        """
        return self.nearby_station[0]

    def get_nearby_station_position(self):
        """
        Return the position of the selected nearby charging station.

        Returns:
            Any: Station position stored in the nearby-station tuple.
        """
        return self.nearby_station[1]

    def clear_nearby_station(self):
        """
        Clear the currently selected nearby charging station.
        """
        self.nearby_station = None

    def set_current_station(self, station_id):
        """
        Store the charging station currently associated with the taxi.

        Args:
            station_id: Charging-station identifier.
        """
        self.current_station = station_id

    def get_current_station(self):
        """
        Return the charging station currently associated with the taxi.
        """
        return self.current_station

    def clear_current_station(self):
        """
        Clear the current charging-station association.
        """
        self.current_station = None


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
