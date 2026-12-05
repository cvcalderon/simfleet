import json
import math
from loguru import logger
from spade.behaviour import CyclicBehaviour
from spade.message import Message
from spade.template import Template

from simfleet.utils.abstractstrategies import StrategyBehaviour
from simfleet.common.agents.fleetmanager import FleetManagerAgent

from simfleet.communications.protocol import (
    REQUEST_PROTOCOL,
    REGISTER_PROTOCOL,
    ACCEPT_PERFORMATIVE,
    REQUEST_PERFORMATIVE,
    REFUSE_PERFORMATIVE,
    INFORM_PERFORMATIVE
)

from simfleet.utils.presenceutils import (
    presence_bare_jid,
    subscribe_presence,
    approve_presence,
)

from spade.presence import PresenceManager
from spade.presence import PresenceType, PresenceShow, PresenceInfo
from spade.presence import ContactNotFound, PresenceNotFound

_UNSET = object()


class LogisticFleetManagerAgent(FleetManagerAgent):
    """
        The VehicleAgent class represents a vehicle in the system. It inherits from both MovableMixin and GeoLocatedAgent,
        combining the functionality of movement and geolocation. This agent can register with a fleet manager, move to a
        destination, and execute strategies defined by specific behaviors.

        Attributes:
            fleetmanager_id (str): The ID of the fleet manager the vehicle is registered with.
    """
    def __init__(self, agentjid, password, epsilon_time_s=_UNSET,
                 epsilon_workload_s=_UNSET):
        """
            Initializes the VehicleAgent with its unique JID and password. The vehicle agent also has attributes
            to store the fleet manager's ID and manages its own state regarding its location and registration.

            Args:
                agentjid (str): The Jabber ID of the agent.
                password (str): The password used for agent authentication.
        """
        super().__init__(agentjid, password)

        self.fleetmanager_id = None
        self.vehicle_dest = None
        self.epsilon_time_s = epsilon_time_s
        self.epsilon_workload_s = epsilon_workload_s
        self.allocation_policy = None

    @staticmethod
    def _validate_tolerance(value, name):
        """Validate a tolerance expressed in nominal seconds."""
        if type(value) not in (int, float):
            raise ValueError("{} must be a finite non-negative number".format(name))
        try:
            value = float(value)
        except OverflowError as exc:
            raise ValueError("{} is too large".format(name)) from exc
        if not math.isfinite(value) or value < 0:
            raise ValueError("{} must be a finite non-negative number".format(name))
        return value

    def configure_allocation_policy(self):
        """Configure the selected strategy before starting the agent."""
        policy = getattr(self.strategy, "allocation_policy", None)
        time = self.epsilon_time_s
        workload = self.epsilon_workload_s

        if policy == "S3":
            if time is _UNSET or workload is _UNSET:
                raise ValueError("S3 requires epsilon_time_s and epsilon_workload_s")
            if time is not None:
                time = self._validate_tolerance(time, "epsilon_time_s")
            workload = self._validate_tolerance(workload, "epsilon_workload_s")
        else:
            if policy in ("S1", "S2") and any(
                value is not _UNSET and value is not None
                for value in (time, workload)
            ):
                raise ValueError("Tolerances do not apply to {}".format(policy))
            time = workload = None

        self.allocation_policy = policy
        self.epsilon_time_s = time
        self.epsilon_workload_s = workload

        if policy is not None:
            logger.info(
                "Manager {}: allocation policy {}, epsilon time {}, epsilon workload {} (nominal s)".format(
                    self.name, policy, time, workload
                )
            )

    async def setup(self):
        """Initialize registration and presence callbacks."""

        self.presence.on_subscribe = self.on_subscribe
        self.presence.on_subscribed = self.on_subscribed
        self.presence.on_available = self.on_available

        if self.uses_registered_presence():
            self.presence.approve_all = False

        await super().setup()

        logger.info(
            "LogisticFleetManager agent {} running".format(
                self.name
            )
        )

    def uses_registered_presence(self):
        """Enable the registered-presence contract for educational policies."""
        return self.allocation_policy in ("S1", "S2", "S3")

    def registered_presence_jids(self):
        """Read unique identities from the fleet inventory."""
        registry = self.get("transport_agents") or {}

        jids = []
        seen = set()

        for resource in registry.values():

            jid = presence_bare_jid(resource.get("jid"))

            if jid is None:
                logger.warning(
                    "Agent[{}]: Invalid registered transport JID".format(
                        self.name
                    )
                )

            elif jid not in seen:
                seen.add(jid)
                jids.append(jid)

        return jids

    def is_registered_presence_peer(self, peer_jid):
        """Check whether the peer belongs to the registered fleet."""
        jid = presence_bare_jid(peer_jid)

        return (
                jid is not None
                and jid in self.registered_presence_jids()
        )

    def subscribe_registered_transport(self, peer_jid):
        """Subscribe to a transport already registered in the fleet."""
        jid = presence_bare_jid(peer_jid)

        if not self.is_registered_presence_peer(jid):
            raise ValueError(
                "Transport must be registered before subscription"
            )

        subscribe_presence(self, jid)

    def get_resource_presence(self, resource_jid):
        """
        Return the presence of a resource.

        Missing presence information is treated as an
        operational condition, not as a fatal error.
        """
        try:
            return self.presence.get_contact_presence(resource_jid)

        except (ContactNotFound, PresenceNotFound) as exc:
            logger.warning(
                "Agent[{}]: Missing presence for resource [{}]: {}".format(
                    self.name, resource_jid, exc
                )
            )
            return None


    # Presence
    # -------------------------
    def on_available(self, peer_jid, presence_info, last_presence):

        if self.uses_registered_presence():

            if not self.is_registered_presence_peer(peer_jid):
                logger.debug(
                    "Agent[{}]: Presence from unregistered peer {}".format(
                        self.name, peer_jid
                    )
                )

                return

        logger.info(
            "[{}] Agent {} is {}".format(
                self.name,
                peer_jid,
                presence_info.show.value
            )
        )

    def on_subscribed(self, peer_jid):

        if self.uses_registered_presence():

            jid = presence_bare_jid(peer_jid)

            if not self.is_registered_presence_peer(jid):
                logger.warning(
                    "Agent[{}]: Ignoring subscription confirmation from {}".format(
                        self.name, peer_jid
                    )
                )

                return

            peer_jid = jid

        logger.info(
            "[{}] Agent {} has accepted the subscription".format(
                self.name, peer_jid
            )
        )

        contacts = self.presence.get_contacts()

        logger.info(
            "[{}] Contacts List: {}".format(
                self.name, contacts
            )
        )

        self.presence.set_presence(
            presence_type=PresenceType.AVAILABLE,
            show=PresenceShow.CHAT,
            status="FleetManager ready",
        )

    def on_subscribe(self, peer_jid):

        if self.uses_registered_presence():

            jid = presence_bare_jid(peer_jid)

            if not self.is_registered_presence_peer(jid):
                logger.warning(
                    "Agent[{}]: Subscription not approved for {}".format(
                        self.name, peer_jid
                    )
                )

                return

            approve_presence(self, jid)

            logger.debug(
                "Agent[{}]: Subscription approved for {}".format(
                    self.name, jid
                )
            )

            return

        logger.info(
            "[{}] Agent {} asked for subscription. Let's approve it".format(
                self.name, peer_jid
            )
        )

        self.presence.approve_subscription(peer_jid)
        self.presence.subscribe(peer_jid)

    # -------------------------

    def _is_available(self, presence_type):

        if presence_type is None:
            return False

        try:
            if presence_type == PresenceType.AVAILABLE:
                return True
        except Exception:
            pass

    def is_operationally_available(self, presence):
        """Check whether a transport is connected and ready."""
        return (
            presence is not None
            and presence.type == PresenceType.AVAILABLE
            and presence.show == PresenceShow.CHAT
        )

class LogisticFleetManagerStrategyBehaviour(StrategyBehaviour):
    """
    The FleetManagerStrategyBehaviour class defines the main strategy for coordinating customer and transport
    agents in the fleet. This behavior needs to implement a `_process` method for custom strategies.
    """

    async def on_start(self):
        """
            Logs that the strategy has started in the Fleet Manager.
        """
        logger.debug("Strategy {} started in manager".format(type(self).__name__))

    def get_transport_agents(self):
        """
        Returns the list of transport agents currently registered with the FleetManager.

        Returns:
            list: A list of transport agents.
        """
        return self.get("transport_agents")


    async def send_registration(self):
        """
        Sends a registration request to the directory service to register the FleetManager.
        """
        logger.info(
            "Manager {} sent proposal to register to directory {}".format(
                self.agent.name, self.agent.directory_id
            )
        )
        content = {"jid": str(self.agent.jid), "type": self.agent.fleet_type}
        msg = Message()
        msg.to = str(self.agent.directory_id)
        msg.set_metadata("protocol", REGISTER_PROTOCOL)
        msg.set_metadata("performative", REQUEST_PERFORMATIVE)
        msg.body = json.dumps(content)
        await self.send(msg)

    async def inform_customer(self, customer_id, data=None):
        """
        Sends a message to inform the customer of the transport's new status.

        Args:
            customer_id (str): The ID of the customer.
            status (int): The new status code.
            data (dict, optional): Additional information about the status.
        """
        if data is None:
            data = {}
        msg = Message()
        msg.to = customer_id
        msg.set_metadata("protocol", REQUEST_PROTOCOL)
        msg.set_metadata("performative", INFORM_PERFORMATIVE)
        msg.body = json.dumps(data)
        await self.send(msg)

    async def run(self):
        """
            A placeholder method that needs to be implemented by any subclass defining specific fleet management strategies.
        """
        raise NotImplementedError
