import json
#import ast
from loguru import logger
#from rich.status import Status

from spade.behaviour import State
from spade.message import Message

from simfleet.communications.protocol import (
    REQUEST_PROTOCOL,
    PROPOSE_PERFORMATIVE,
    CANCEL_PERFORMATIVE,
    INFORM_PERFORMATIVE,
    REQUEST_PERFORMATIVE,
#    ACCEPT_PERFORMATIVE,
#    QUERY_PROTOCOL,
)

from simfleet.common.agents.transport import TransportAgent
from simfleet.utils.status import CUSTOMER_IN_DEST


class TaxiAgent(TransportAgent):
    """
    Transport model for on-demand taxi services.

    TaxiAgent extends TransportAgent with the positional context required by
    the taxi strategy:

    ``initial_position``
        Position from which the taxi started its operational lifecycle.

    ``return_position``
        Pending position to which the taxi must return after completing a
        service when the active strategy requires a return journey.

    Customer assignment, service progression, movement, availability, and
    return decisions are handled by the taxi strategy.
    """

    # Icon category used when the scenario does not give one
    default_icon = "taxi"

    def __init__(self, agentjid, password, **kwargs):
        """
        Initialize taxi-specific positional context.

        Args:
            agentjid (str): XMPP JID used by the taxi.
            password (str): XMPP authentication password.
            **kwargs: Additional compatibility arguments accepted by the model.
        """
        super().__init__(agentjid, password)

        self.initial_position = None
        self.return_position = None

    async def setup(self):
        """
        Initialize the taxi using the common TransportAgent lifecycle.
        """
        await super().setup()


    def set_initial_position(self, coords=None):
        """
        Set and preserve the taxi initial physical position.

        The common transport initialization is performed first and the resolved
        position is then copied into ``initial_position``.

        Args:
            coords (list | None): Initial coordinates.
        """
        super().set_initial_position(coords)

        position = self.get_position()

        if position:
            self.initial_position = list(position)

    def get_initial_position(self):
        """
        Return the taxi initial position.

        Returns:
            list | None: Initial coordinates when available.
        """
        return self.initial_position

    def set_return_position(self, position):
        """
        Store a pending return destination for the taxi.

        Args:
            position (list | None): Return coordinates. ``None`` clears the
            pending return destination.
        """
        if position:
            self.return_position = list(position)
        else:
            self.return_position = None

    def get_return_position(self):
        """
        Return the currently configured return destination.

        Returns:
            list | None: Pending return coordinates.
        """
        return self.return_position

    def has_return_position(self):
        """
        Return whether the taxi has a pending return destination.
        """
        return self.return_position is not None

    def clear_return_position(self):
        """
        Clear the pending taxi return destination.
        """
        self.return_position = None


class TaxiStrategyBehaviour(State):
    """
    Base SPADE State shared by the Taxi transport FSM.

    The class provides the common helpers used by all Taxi states:

    - transport/customer assignment helpers;
    - REQUEST_PROTOCOL Taxi messaging primitives;
    - optional Taxi return-point requests.

    A customer creates the logical ``service_id``. The Taxi stores the
    identifiers of the current service in the agent (``self.agent.get("service")``:
    ``service_id``, ``modality``, ``user_id`` and ``transport_id``) and adds
    them to its messages, so events emitted by different agents can be
    reconstructed as one service by MobilityStatisticsClass. Each state emits
    its events directly with ``self.agent.events_store.emit``.

    This class represents an FSM state helper, not the complete Taxi FSM.
    State registration, transitions, and generic FSM lifecycle events belong
    to FSMTaxiBehaviour and FSMSimfleetBehaviour.
    """


    async def on_start(self):
        """
        Log entry into one concrete Taxi FSM state.

        Generic ``initial_event`` emission belongs to the surrounding
        FSMTaxiBehaviour through FSMSimfleetBehaviour, not to each individual
        Taxi State.
        """
        logger.debug(
            "Agent[{}]: Strategy {} started.".format(
                self.agent.name, type(self).__name__
            )
        )

    async def on_end(self):
        """
        Log exit from one concrete Taxi FSM state.

        Generic ``final_event`` emission belongs to the complete Taxi FSM rather
        than to individual state transitions.
        """
        logger.debug(
            "Agent[{}]: Strategy {} finished.".format(
                self.agent.name, type(self).__name__
            )
        )


    async def assigned_taxicustomer(
        self,
        customer_id,
        origin=None,
        dest=None
    ):
        """
        Bind a customer to the Taxi and mark the transport unavailable.

        Customer assignment data are delegated to TransportAgent's generic
        assigned-customer state. The Taxi is then marked busy.

        Args:
            customer_id: Assigned customer JID.
            origin: Customer pickup coordinates.
            dest: Customer destination coordinates.
        """
        self.agent.add_assigned_customer(
            customer_id,
            origin,
            dest
        )

        self.agent.set_busy()

    async def unassigned_taxicustomer(self):
        """
        Remove the current assigned-customer context from the Taxi.

        Availability is managed separately by the FSM state that performs the
        unassignment.
        """
        self.agent.remove_assigned_customer()


    async def send_proposal(self, customer_id, content=None):
        """
        Send a Taxi service proposal to a customer.

        The message uses REQUEST_PROTOCOL / PROPOSE_PERFORMATIVE. The caller
        supplies the service identifiers in ``content``.

        Args:
            customer_id: Customer JID receiving the proposal.
            content (dict | None): Proposal payload.
        """
        if content is None:
            content = {}
        logger.info(
            "Agent[{}]: The agent sent proposal to [{}]".format(self.agent.name, customer_id)
        )
        reply = Message()
        reply.to = customer_id
        reply.set_metadata("protocol", REQUEST_PROTOCOL)
        reply.set_metadata("performative", PROPOSE_PERFORMATIVE)
        reply.body = json.dumps(content)
        await self.send(reply)

    async def cancel_proposal(self, agent_id, content=None):
        """
        Cancel an accepted or active Taxi proposal.

        Active service identifiers are added to the payload before a
        REQUEST_PROTOCOL / CANCEL_PERFORMATIVE message is sent.

        Args:
            agent_id: Customer JID receiving the cancellation.
            content (dict | None): Additional cancellation fields.
        """
        if content is None:
            content = {}
        service = self.agent.get("service")
        if service is not None:
            content = dict(content, **service)
        logger.info(
            "Agent[{}]: The agent sent cancel proposal to [{}]".format(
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
        Inform the active customer of a Taxi service status change.

        The identifiers of the current service are included together with
        ``status`` in a REQUEST_PROTOCOL / INFORM_PERFORMATIVE message.

        Args:
            customer_id: Customer JID receiving the update.
            status: Operational Taxi/customer status.
            data (dict | None): Additional status fields.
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
        Inform the active customer that the current Taxi service is cancelled.

        The identifiers of the current service are propagated through
        REQUEST_PROTOCOL / CANCEL_PERFORMATIVE.

        Args:
            customer_id: Customer JID receiving the cancellation.
            data (dict | None): Additional terminal or failure information.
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
        Request an operational Taxi return point from the registered FleetManager.

        A REQUEST_PROTOCOL / REQUEST_PERFORMATIVE message with
        ``request_type="taxi_return"`` and the Taxi's current position is sent to
        its registration FleetManager.

        If no FleetManager is configured, the request is skipped.

        The response is processed by the Taxi return FSM states; this helper only
        sends the request.
        """
        fleetmanager = self.agent.get_registration_fleet()

        if not fleetmanager:
            logger.warning(
                "Agent[{}]: No fleet manager configured for taxi return.".format(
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
        Execute the concrete Taxi FSM state.

        State subclasses implement negotiation, movement monitoring, pickup,
        service progression, return movement, and transitions.

        Raises:
            NotImplementedError: When a concrete Taxi state does not implement
                execution.
        """
        raise NotImplementedError


class DeliveryStrategyBehaviour(State):
    """
    Base SPADE State shared by the Delivery transport FSM.

    The class provides the common helpers used by all Delivery states:

    - transport/customer assignment helpers;
    - REQUEST_PROTOCOL Delivery messaging primitives.

    A customer creates the logical ``service_id``. The Delivery transport stores the
    identifiers of the current service in the agent (``self.agent.get("service")``:
    ``service_id``, ``modality``, ``user_id`` and ``transport_id``) and adds
    them to its messages, so events emitted by different agents can be
    reconstructed as one service by MobilityStatisticsClass. Each state emits
    its events directly with ``self.agent.events_store.emit``.

    This class represents an FSM state helper, not the complete Delivery FSM.
    State registration, transitions, and generic FSM lifecycle events belong
    to FSMDeliveryBehaviour and FSMSimfleetBehaviour.
    """


    async def on_start(self):
        """
        Log entry into one concrete Delivery FSM state.

        Generic ``initial_event`` emission belongs to the surrounding
        FSMDeliveryBehaviour through FSMSimfleetBehaviour, not to each individual
        Delivery State.
        """
        logger.debug(
            "Agent[{}]: Strategy {} started.".format(
                self.agent.name, type(self).__name__
            )
        )

    async def on_end(self):
        """
        Log exit from one concrete Delivery FSM state.

        Generic ``final_event`` emission belongs to the complete Delivery FSM rather
        than to individual state transitions.
        """
        logger.debug(
            "Agent[{}]: Strategy {} finished.".format(
                self.agent.name, type(self).__name__
            )
        )


    async def assigned_customer(self, customer_id, origin=None, dest=None):
        """
        Bind one requester/customer to the Delivery transport and mark it busy.

        Args:
            customer_id: Assigned requester JID.
            origin: Service collection origin.
            dest: Service destination.
        """
        self.agent.add_assigned_customer(
            customer_id,
            origin,
            dest
        )

        self.agent.set_busy()

    async def unassigned_customer(self):
        """
        Remove the current pre-service assigned-customer context.

        Transport availability is managed separately by the concrete FSM state.
        """
        self.agent.remove_assigned_customer()


    async def send_proposal(self, customer_id, content=None):
        """
        Send a Delivery transport service proposal to a customer.

        The message uses REQUEST_PROTOCOL / PROPOSE_PERFORMATIVE. The caller
        supplies the service identifiers in ``content``.

        Args:
            customer_id: Customer JID receiving the proposal.
            content (dict | None): Proposal payload.
        """
        if content is None:
            content = {}
        logger.info(
            "Agent[{}]: The agent sent proposal to [{}]".format(self.agent.name, customer_id)
        )
        reply = Message()
        reply.to = customer_id
        reply.set_metadata("protocol", REQUEST_PROTOCOL)
        reply.set_metadata("performative", PROPOSE_PERFORMATIVE)
        reply.body = json.dumps(content)
        await self.send(reply)

    async def cancel_proposal(self, agent_id, content=None):
        """
        Cancel an accepted or active Delivery proposal.

        Active service identifiers are added to the payload before a
        REQUEST_PROTOCOL / CANCEL_PERFORMATIVE message is sent.

        Args:
            agent_id: Customer JID receiving the cancellation.
            content (dict | None): Additional cancellation fields.
        """
        if content is None:
            content = {}
        service = self.agent.get("service")
        if service is not None:
            content = dict(content, **service)
        logger.info(
            "Agent[{}]: The agent sent cancel proposal to [{}]".format(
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
        Inform the active customer of a Delivery transport service status change.

        The identifiers of the current service are included together with
        ``status`` in a REQUEST_PROTOCOL / INFORM_PERFORMATIVE message.

        Args:
            customer_id: Customer JID receiving the update.
            status: Operational transport/customer status.
            data (dict | None): Additional status fields.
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
        Inform the active customer that the current Delivery service is cancelled.

        The identifiers of the current service are propagated through
        REQUEST_PROTOCOL / CANCEL_PERFORMATIVE.

        Args:
            customer_id: Customer JID receiving the cancellation.
            data (dict | None): Additional terminal or failure information.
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


    async def run(self):
        """
        Execute the concrete Delivery FSM state.

        State subclasses implement negotiation, movement monitoring, pickup,
        service progression, return movement, and transitions.

        Raises:
            NotImplementedError: When a concrete Delivery state does not implement
                execution.
        """
        raise NotImplementedError
