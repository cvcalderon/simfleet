import json
from asyncio import CancelledError

from loguru import logger
from spade.behaviour import CyclicBehaviour
from spade.template import Template

from simfleet.utils.helpers import new_random_position
from simfleet.communications.protocol import TRAVEL_PROTOCOL
from simfleet.common.lib.customers.strategyprofiles import resolve_strategy_profile
from simfleet.utils.status import CUSTOMER_LOCATION

from simfleet.common.geolocatedagent import GeoLocatedAgent


class CustomerAgent(GeoLocatedAgent):
    """
    Base model for customers requesting mobility services.

    CustomerAgent owns the state shared by all customer modalities:

    - the requested destination;
    - the set of FleetManagers available to the customer;
    - the generic travel-position update behaviour;
    - the configured operational customer strategy.

    Modalities extend this model with their own transient service context.
    The base class also provides neutral completion hooks used by the
    multimodal customer orchestrator without changing legacy customers.
    """

    # Icon category used when the scenario does not give one
    default_icon = "customer"

    def __init__(self, agentjid, password):
        """
        Initialize common customer state.

        Args:
            agentjid (str): XMPP JID used by the customer.
            password (str): XMPP authentication password.
        """
        super().__init__(agentjid, password)

        self.customer_dest = None
        self.fleetmanagers = None
        self._travel_context = None


    async def setup(self):
        """
            Sets up the customer agent, ensuring that the agent is prepared for travel by creating the required
            behaviours and assigning a travel strategy.
        """

        await super().setup()

        try:
            template = Template()
            template.set_metadata("protocol", TRAVEL_PROTOCOL)
            travel_behaviour = TravelBehaviour()
            self.add_behaviour(travel_behaviour, template)
            while not self.has_behaviour(travel_behaviour):
                logger.warning(
                    "Agent[{}]: The agent could not create TravelBehaviour. Retrying...".format(
                        self.agent_id
                    )
                )
                self.add_behaviour(travel_behaviour, template)
            self.ready = True
        except Exception as e:
            logger.error(
                "EXCEPTION creating TravelBehaviour in Customer [{}]: {}".format(
                    self.agent_id, e
                )
            )

    def run_strategy(self):
        """Start the configured customer strategy once using its declared profile."""
        if self.running_strategy:
            return

        if self.strategy is None:
            raise RuntimeError("Customer has no strategy configured.")

        profile = resolve_strategy_profile(self.strategy)
        self.add_behaviour(self.strategy(), profile.build_template())
        self.running_strategy = True

    def set_target_position(self, coords=None):
        """
        Sets the target position of the customer (i.e., its destination).
        If no position is provided, the destination is set to a random position.

        Args:
            coords (list): A list of coordinates (longitude and latitude) for the destination.
        """
        if coords:
            self.customer_dest = coords
        else:
            self.customer_dest = new_random_position(self.boundingbox, self.route_host, self.route_profile)
        logger.debug(
            "Agent[{}]: The agent target position is ({})".format(self.agent_id, self.customer_dest)
        )

    def get_target_position(self):
        """
        Return the destination currently requested by the customer.

        Returns:
            list | None: Destination coordinates.
        """
        return self.customer_dest

    async def set_position(self, coords=None):
        """
        Sets the current position of the customer. If no coordinates are provided, the customer is
        placed at a random position.

        Args:
            coords (list): A list of coordinates (longitude and latitude) representing the customer's position.
        """
        super().set_position(coords)
        self.set("current_pos", coords)

    def begin_travel(self, transport_id, service_id, boarding_key=None):
        """Authorize position updates from one passenger service and boarding.

        Use the existing service identifier and, for journeys with several
        boardings, the existing boarding key. A resource-qualified sender is
        normalized to its bare JID. Autonomous movement has no authorization.
        """
        transport_id = self.bare_jid(transport_id)
        if not transport_id or not isinstance(service_id, str) or not service_id:
            raise ValueError("Travel requires a transport JID and service_id.")
        self._travel_context = (transport_id, service_id, boarding_key)

    def end_travel(self):
        """Revoke authorization without changing the current physical position."""
        self._travel_context = None

    async def finish_travel(self, position):
        """Revoke travel updates and synchronize the correlated arrival position.

        The caller must first validate the terminal service notification.
        """
        self.end_travel()
        await self.set_position(position)

    async def update_travel_position(self, sender, content):
        """Apply one position update only for the authorized passenger service."""
        identity = (self.bare_jid(sender), content.get("service_id"),
                    content.get("boarding_key"))
        if self._travel_context is None or identity != self._travel_context:
            return False
        await self.set_position(content["location"])
        return True

    def to_json(self):
        """
        Serialize the customer state used by the simulator and frontend.

        Extends the geolocated-agent representation with the requested
        destination, which may be unset for a dynamic itinerary.

        Returns:
            dict: Serializable customer state.
        """
        data = super().to_json()
        data.update({
            "dest": (None if self.customer_dest is None else
                     [float("{0:.6f}".format(coord)) for coord in self.customer_dest]),
        })
        return data


    def set_fleetmanagers(self, fleetmanagers):
        """
        Sets the fleet manager's JID list for the customer agent.

        Args:
            fleetmanagers (dict): The JID list of the fleet manager(s).
        """
        self.fleetmanagers = fleetmanagers

    def get_fleetmanagers(self):
        """
                Retrieves the fleet managers' JIDs.

                Returns:
                    dict: The dictionary of fleet managers' JIDs.
                """
        return self.fleetmanagers

    def report_modal_result(self, result):
        """Ignore modal outcome reports during ordinary monomodal execution."""

    async def fail_modal_strategy(self):
        """Preserve the existing agent-stop policy for monomodal failures."""
        await self.stop()

    def should_stop_completed_modal_strategy(self):
        """
        Return whether a completed modal strategy should terminate
        its Behaviour after finishing the current service.
        """
        return False


class TravelBehaviour(CyclicBehaviour):
    """Receive travel-position updates for the currently authorized passenger service.

    The common customer context correlates each update independently of the
    concrete mobility strategy. Autonomous movement requires no travel sender.
    """

    async def on_start(self):
        """
            Called when the behaviour is started. Logs a message indicating the customer has started travel.
        """
        logger.debug("Agent[{}]: The agent started TravelBehavior.".format(self.agent.name))

    async def run(self):
        """
            Continuously runs, checking for messages from the transport. Upon receiving information
            (such as new coordinates or status), it updates the position of the customer.
        """
        try:
            msg = await self.receive(timeout=5)
            if not msg:
                return
            content = json.loads(msg.body)
            logger.debug("Agent[{}]: The agent informed of: {}".format(self.agent.name, content))
            if "status" in content:
                status = content["status"]
                if status == CUSTOMER_LOCATION:
                    await self.agent.update_travel_position(msg.sender, content)
        except CancelledError:
            logger.debug("Cancelling async tasks...")
            raise
        except Exception as e:
            logger.error(
                "EXCEPTION in Travel Behaviour of Customer [{}]: {}".format(
                    self.agent.name, e
                )
            )

