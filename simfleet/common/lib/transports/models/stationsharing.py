import json

from loguru import logger
from spade.behaviour import State
from spade.message import Message
from spade.template import Template

from simfleet.common.agents.transport import TransportAgent
from simfleet.communications.protocol import (
    REQUEST_PROTOCOL,
    REQUEST_PERFORMATIVE,
    REGISTER_PROTOCOL,
)
from simfleet.utils.status import CUSTOMER_IN_DEST


class StationSharingAgent(TransportAgent):
    """
    Transport model for station-based sharing services.

    A StationSharingAgent belongs to a station while it is available. During
    a customer trip the vehicle leaves its origin station and later registers
    with the destination station.

    The model stores only the station context required by that lifecycle.
    Station selection, registration messages, movement, recovery, and FSM
    transitions are implemented by the StationSharing strategy.
    """

    # Icon category used when the scenario does not give one
    default_icon = "bike"

    # Speed (km/h) used when the scenario does not give one
    default_speed = 150

    def __init__(self, agentjid, password):
        """
        Initialize station-sharing transfer context.

        Args:
            agentjid (str): XMPP JID used by the shared vehicle.
            password (str): XMPP authentication password.
        """
        super().__init__(agentjid, password)

        self.origin_station = None
        self.destination_station = None

    def set_origin_station(self, station_id):
        """
        Store the station from which the current sharing trip originated.

        Args:
            station_id: Origin station JID or identifier.
        """
        self.origin_station = station_id

    def get_origin_station(self):
        """
        Return the current trip origin station.
        """
        return self.origin_station

    def clear_origin_station(self):
        """
        Clear the current trip origin-station context.
        """
        self.origin_station = None

    def set_destination_station(self, station_id):
        """
        Store the station in which the vehicle must finish the current trip.

        Args:
            station_id: Destination station JID or identifier.
        """
        self.destination_station = station_id

    def get_destination_station(self):
        """
        Return the current trip destination station.
        """
        return self.destination_station

    def clear_destination_station(self):
        """
        Clear the current trip destination-station context.
        """
        self.destination_station = None

    def run_strategy(self):
        """
        Start the StationSharing operational strategy once.

        The strategy listens to both REQUEST_PROTOCOL service messages and
        REGISTER_PROTOCOL station-registration messages. The combined template
        allows the same FSM to manage customer service and station transfer
        lifecycle events.

        ``running_strategy`` prevents duplicate strategy instances.
        """
        if not self.running_strategy:

            request_template = Template()
            request_template.set_metadata(
                "protocol",
                REQUEST_PROTOCOL
            )

            register_template = Template()
            register_template.set_metadata(
                "protocol",
                REGISTER_PROTOCOL
            )

            self.add_behaviour(
                self.strategy(),
                request_template | register_template
            )

            self.running_strategy = True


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
