import json
import ast
import math
from uuid import uuid4
from loguru import logger
from rich.status import Status

from spade.behaviour import State
from spade.message import Message

from simfleet.communications.protocol import (
    REQUEST_PROTOCOL,
    PROPOSE_PERFORMATIVE,
    CANCEL_PERFORMATIVE,
    INFORM_PERFORMATIVE,
    REQUEST_PERFORMATIVE,
    ACCEPT_PERFORMATIVE,
    QUERY_PROTOCOL,
)

from simfleet.common.agents.transport import TransportAgent
from simfleet.utils.helpers import AlreadyInDestination, PathRequestException
from simfleet.utils.simulationtime import nominal_duration
from simfleet.utils.servicetrace import attach_trace, bare_jid
from simfleet.common.mixins.movable import MovingBehaviour

from spade.presence import PresenceManager
from spade.presence import PresenceType, PresenceShow, PresenceInfo

from simfleet.utils.presenceutils import (
    presence_bare_jid,
    subscribe_presence,
    approve_presence,
)

class TaxiAgent(TransportAgent):
    """
        Represents a taxi agent, inheriting from `TransportAgent`. This class provides
        functionalities specific to taxis, such as managing assigned customers.

        Attributes:
            fleetmanager_id (str): The ID of the fleet manager the taxi belongs to.
            assigned_customer (dict): A dictionary storing the currently assigned customer's
                                      ID, origin, and destination.

        Methods:
            async add_assigned_taxicustomer(customer_id, origin=None, dest=None):
                Adds a customer to the taxi's assigned customer list.
            async remove_assigned_taxicustomer():
                Removes all assigned customers from the taxi's customer list.
        """
    def __init__(self, agentjid, password, **kwargs):
        super().__init__(agentjid, password)

        self.set("assigned_customer", {})
        self.fleetmanager_id = kwargs.get('fleet', None)

        # Presence variable
        self.status_info = None

        # Educational workload
        self.educational_workload = kwargs.get("educational_workload", False)
        if type(self.educational_workload) is not bool:
            raise ValueError("educational_workload must be a boolean")
        self.accumulated_workload_s = 0.0
        self.pending_movement = None
        self.pickup_counter = 0
        self.educational_available = True
        self.service_trace = None

    @property
    def pending_workload_s(self):
        """Return the nominal duration of the pending movement, if any."""
        if self.pending_movement is None:
            return None
        return self.pending_movement["nominal_duration_s"]

    def emit_movement_event(self, event_type, movement, reason=None):
        """Record the movement without reconstructing missing service identities."""
        trace = getattr(self, "service_trace", None)
        if trace is None:
            trace = {
                "customer_id": None,
                "request_id": None,
                "decision_id": None,
                "assignment_id": None,
                "correlation_issues": ["no_correlatable_assignment"],
            }

        details = {
            **trace,
            **movement,
            "actor": "transport",
            "transport_id": bare_jid(self.jid),
        }

        if event_type in ("movement_cancelled", "movement_failed"):
            details.update(
                planned_distance_m=movement.get("distance_m"),
                planned_nominal_duration_s=movement.get("nominal_duration_s"),
                distance_m=None,
                nominal_duration_s=None,
                workload_after_s=self.accumulated_workload_s,
                reason=reason,
            )

        self.events_store.emit(event_type=event_type, details=details)

    async def start_workload_movement(self, destination, phase):
        """Start a movement and retain its actual route data without adding workload."""
        if not self.educational_workload:
            raise RuntimeError("Educational workload is disabled")
        if phase not in ("pickup", "delivery"):
            raise ValueError("Invalid movement phase")
        if self.pending_movement is not None:
            raise RuntimeError("A movement is already pending")

        speed = self.get("speed_in_kmh")
        movement = {
            "movement_id": uuid4().hex,
            "phase": phase,
            "origin": list(self.get("current_pos")),
            "destination": list(destination),
            "configured_speed_kmh": None,
            "workload_before_s": self.accumulated_workload_s,
            "distance_m": None,
            "osrm_duration_s": None,
            "nominal_duration_s": None,
        }
        previous_count = len(self.distances)
        previous_duration_count = len(self.durations)
        stage = "speed_validation"

        try:
            nominal_duration(0, speed)  # Validate before starting motion
            movement["configured_speed_kmh"] = float(speed)
            stage = "move_to"
            await self.move_to(destination)
            stage = "route_validation"
            if (len(self.distances) != previous_count + 1
                    or len(self.durations) != previous_duration_count + 1):
                raise RuntimeError("Unexpected route information")

            distance = self.distances[-1]
            duration = nominal_duration(distance, speed)
            osrm_duration = self.durations[-1]
            # OSRM duration is optional diagnostic data, not the workload.
            try:
                if (type(osrm_duration) not in (int, float)
                        or not math.isfinite(osrm_duration) or osrm_duration < 0):
                    osrm_duration = None
            except OverflowError:
                osrm_duration = None
            movement.update(
                distance_m=float(distance),
                osrm_duration_s=osrm_duration,
                nominal_duration_s=duration,
            )

        except AlreadyInDestination:
            movement.update(
                distance_m=0.0,
                osrm_duration_s=None,
                nominal_duration_s=0.0,
            )
            self.pending_movement = movement
            self.emit_movement_event("movement_started", movement)
            logger.debug("Agent[{}]: Zero-distance {} movement.".format(self.name, phase))
            raise
        except Exception as exc:
            reason = ("path_request_failed" if isinstance(exc, PathRequestException)
                      else "invalid_movement_data" if stage != "move_to"
                      else "unexpected_error")
            self.emit_movement_event("movement_failed", movement, reason=reason)
            raise

        self.pending_movement = movement
        self.emit_movement_event("movement_started", movement)
        logger.debug(
            "Agent[{}]: Pending {} workload: {} s.".format(
                self.name, phase, duration
            )
        )

    def complete_workload_movement(self):
        """Add the nominal duration once, after arriving at the destination."""
        movement = self.pending_movement
        if movement is None:
            return None
        if list(self.get("current_pos")) != movement["destination"]:
            raise RuntimeError("Cannot complete a movement before arrival")

        self.accumulated_workload_s += movement["nominal_duration_s"]
        self.pending_movement = None
        completed = {**movement, "workload_after_s": self.accumulated_workload_s}
        self.emit_movement_event("movement_completed", completed)
        logger.debug(
            "Agent[{}]: Completed {} movement. Accumulated workload: {} s.".format(
                self.name, movement["phase"], self.accumulated_workload_s
            )
        )
        return completed

    def discard_workload_movement(self, reason="cancelled"):
        """Discard pending workload without changing completed workload."""
        movement = self.pending_movement
        self.pending_movement = None
        if movement is not None:
            event_type = ("movement_failed" if reason in (
                "path_request_failed", "unexpected_error"
            ) else "movement_cancelled")
            self.emit_movement_event(event_type, movement, reason=reason)
            logger.debug(
                "Agent[{}]: Discarded pending {} workload.".format(
                    self.name, movement["phase"]
                )
            )
        return movement

    async def settle_workload_movement(self, cancelled=False, reason="cancelled"):
        """Resolve the current movement before the FSM releases the taxi."""
        if not self.educational_workload:
            return None

        movement = self.pending_movement
        if not cancelled:
            if movement is None:
                raise RuntimeError("No pending movement at arrival")
            if list(self.get("current_pos")) != movement["destination"]:
                raise RuntimeError("Cannot complete a movement before arrival")

        # MovingBehaviour is independent of the taxi FSM.
        behaviours = [behaviour for behaviour in list(self.behaviours)
                      if isinstance(behaviour, MovingBehaviour)]

        if cancelled:
            self.chunked_path = None
            for behaviour in behaviours:
                behaviour.kill()

        # Do not release or start a new movement while the old behaviour
        # can still update the position or clear the path.
        for behaviour in behaviours:
            await behaviour.join()

        if cancelled:
            self.set("path", None)
            self.chunked_path = None
            self.dest = self.get("current_pos")

        if movement is None:
            return None

        if list(self.get("current_pos")) == movement["destination"]:
            return self.complete_workload_movement()

        return self.discard_workload_movement(reason=reason)

    async def setup(self):

        self.presence.on_subscribe = self.on_subscribe
        self.presence.on_subscribed = self.on_subscribed
        self.presence.on_available = self.on_available

        if self.educational_workload:
            self.presence.approve_all = False

        await super().setup()

        if not self.educational_workload:
            self.presence.subscribe(self.fleetmanager_id)


    def is_registration_fleet_peer(self, peer_jid):
        """Check whether the peer is the configured fleet manager."""
        expected = presence_bare_jid(self.fleetmanager_id)

        return (
                expected is not None
                and presence_bare_jid(peer_jid) == expected
        )

    def start_registered_presence(self):
        """Start presence after successful fleet registration."""
        jid = presence_bare_jid(self.fleetmanager_id)

        if not self.registration or jid is None:
            raise ValueError(
                "Presence requires a registered fleet manager"
            )

        subscribe_presence(self, jid)

        self.publish_educational_presence(
            self.educational_available
        )

    # Presence
    # -------------------------
    def get_presence_status(self):
        """Build the educational presence from current agent data."""
        return (
            list(self.get("current_pos")),
            self.pickup_counter,
            self.get("speed_in_kmh"),
            self.accumulated_workload_s,
        )

    def can_publish_available(self):
        """Do not announce availability with an unfinished service."""
        return (
            self.pending_movement is None
            and not self.get("assigned_customer")
            and not self.get("current_customer")
            and self.get("path") is None
            and self.chunked_path is None
        )

    def publish_educational_presence(self, available):
        """Publish the current educational presence using SPADE."""

        if available and not self.can_publish_available():
            logger.warning(
                "Agent[{}]: Cannot publish availability with an active service.".format(
                    self.name
                )
            )

            available = False

        self.educational_available = available
        self.status_info = self.get_presence_status()

        if not self.registration:
            return

        manager = presence_bare_jid(self.fleetmanager_id)

        if manager is None:
            raise ValueError(
                "Invalid fleet manager JID for educational presence"
            )

        presence_type = PresenceType.AVAILABLE

        show = (
            PresenceShow.CHAT if available
            else PresenceShow.DND
        )

        self.presence.set_presence(
            presence_type=presence_type,
            show=show,
            status=str(self.status_info),
        )

        self.client.send_presence(
            pto=manager,
            ptype=presence_type.value,
            pshow=show.value,
            pstatus=str(self.status_info),
            ppriority="0",
        )

        logger.info(
            "Agent[{}]: Educational presence {} (fleet={}): {}".format(
                self.name,
                "available" if available else "busy",
                manager,
                self.status_info
            )
        )

    def on_available(self, peer_jid, presence_info, last_presence):
        """Marca un transporte como 'available' cuando se vuelve activo."""

        logger.info(
            "[PRESENCE AUDIT][{}] on_available peer_jid={!r}".format(
                self.name, peer_jid
            )
        )

        logger.info(f"[{self.name}] Agent {peer_jid.split('@')[0]} is {presence_info.show.value}")

    def on_subscribed(self, peer_jid):

        if self.educational_workload:

            if not self.is_registration_fleet_peer(peer_jid):
                logger.warning(
                    "Agent[{}]: Ignoring subscription confirmation from {}".format(
                        self.name, peer_jid
                    )
                )

                return

            peer_jid = presence_bare_jid(peer_jid)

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

        if self.educational_workload:

            if self.registration:
                self.publish_educational_presence(
                    self.educational_available
                )

            return

        if self.status_info is None:
            self.status_info = (self.get("current_pos"), 0)

        self.presence.set_presence(
            presence_type=PresenceType.AVAILABLE,
            show=PresenceShow.CHAT,
            status=str(self.status_info),
        )

    def on_subscribe(self, peer_jid):

        if self.educational_workload:

            if not self.is_registration_fleet_peer(peer_jid):
                logger.warning(
                    "Agent[{}]: Subscription not approved for {}".format(
                        self.name, peer_jid
                    )
                )

                return

            approve_presence(self, peer_jid)

            if self.registration:
                self.publish_educational_presence(
                    self.educational_available
                )

            return

        logger.info(
            "[{}] Agent {} asked for subscription. Let's approve it".format(
                self.name, peer_jid
            )
        )

        self.presence.approve_subscription(peer_jid)

    # -------------------------


    async def add_assigned_taxicustomer(self, customer_id, origin=None, dest=None):
        customers = self.get("assigned_customer")
        customers[customer_id] = {"origin": origin, "destination": dest}
        self.set("assigned_customer", customers)

    async def remove_assigned_taxicustomer(self):
        self.set("assigned_customer", {})


    # Using Presence
    #-------------------------

    async def update_presence_info(self, type: str, status: str):

        if self.educational_workload:
            if type in ("available", "busy"):
                self.publish_educational_presence(type == "available")
            return

        if type == "available":
            self.presence.set_presence(
                presence_type=PresenceType.AVAILABLE,
                show=PresenceShow.CHAT,
                status=status,
            )

        elif type == "busy":
            self.presence.set_presence(
                presence_type=PresenceType.UNAVAILABLE,
                show=PresenceShow.CHAT,
                status=status,
            )



class TaxiStrategyBehaviour(State):
    """
    Base class to define the transport strategy for a taxi.
    This class should be inherited and extended to create custom strategies.
    Subclasses must override the `run` coroutine to define specific behaviors.

    Methods:
        async on_start():
            Logs the beginning of the strategy execution.
        async on_end():
            Logs the end of the strategy execution.
        async send_proposal(customer_id, content=None):
            Sends a transport proposal to a customer.
        async cancel_proposal(agent_id, content=None):
            Cancels a previously sent proposal to a customer.
        async run():
            Abstract method that must be implemented by subclasses.
    """

    async def on_start(self):
        # await super().on_start()
        logger.debug(
            "Agent[{}]: Strategy {} started.".format(
                self.agent.name, type(self).__name__
            )
        )

    async def on_end(self):
        # await super().on_start()
        logger.debug(
            "Agent[{}]: Strategy {} finished.".format(
                self.agent.name, type(self).__name__
            )
        )

    async def move_for_service(self, destination, phase):
        if self.agent.educational_workload:
            await self.agent.start_workload_movement(destination, phase)
        else:
            await self.agent.move_to(destination)

    async def complete_service_movement(self):
        if self.agent.educational_workload:
            await self.agent.settle_workload_movement()

    async def recover_workload_service(self, reason="cancelled"):
        """Clean up the educational service without publishing presence."""
        if not self.agent.educational_workload:
            return

        await self.agent.settle_workload_movement(cancelled=True, reason=reason)
        await self.agent.remove_assigned_taxicustomer()
        for customer_id in list(self.agent.get("current_customer")):
            self.agent.remove_customer_in_transport(customer_id)

        logger.debug("Agent[{}]: Educational service cleared.".format(
            self.agent.name
        ))

    async def assigned_taxicustomer(self, customer_id, origin=None, dest=None):

        await self.agent.add_assigned_taxicustomer(customer_id, origin, dest)

        await self.agent.update_presence_info(type="busy", status=str(self.agent.status_info))

    async def unassigned_taxicustomer(self):

        await self.agent.remove_assigned_taxicustomer()

        self.prepare_status_info()

        # The educational taxi is still delivering the customer.
        if not self.agent.educational_workload:
            await self.agent.update_presence_info(type="available", status=str(self.agent.status_info))

    def prepare_status_info(self):

        if self.agent.educational_workload:
            self.agent.pickup_counter += 1
            self.agent.status_info = self.agent.get_presence_status()
            return

        position, value = self.agent.status_info
        value += 1

        new_info = (self.agent.get("current_pos"), value)

        self.agent.status_info = new_info


    async def send_proposal(self, customer_id, content=None):
        """
        Send a ``spade.message.Message`` with a proposal to a customer to pick up him.
        If the content is empty the proposal is sent without content.

        Args:
            customer_id (str): the id of the customer
            content (dict, optional): the optional content of the message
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

        if self.agent.educational_workload:
            attach_trace(reply, self.agent.service_trace, customer_id=customer_id)

        reply.body = json.dumps(content)
        await self.send(reply)

    async def cancel_proposal(self, agent_id, content=None):
        """
        Send a ``spade.message.Message`` to cancel a proposal.
        If the content is empty the proposal is sent without content.

        Args:
            agent_id (str): the id of the customer
            content (dict, optional): the optional content of the message
        """
        if content is None:
            content = {}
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
        if self.agent.educational_workload:
            attach_trace(reply, self.agent.service_trace, customer_id=agent_id)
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
        msg = Message()
        msg.to = customer_id
        msg.set_metadata("protocol", REQUEST_PROTOCOL)
        msg.set_metadata("performative", INFORM_PERFORMATIVE)
        data["status"] = status
        msg.body = json.dumps(data)
        if self.agent.educational_workload:
            attach_trace(msg, self.agent.service_trace, customer_id=customer_id)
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
        if self.agent.educational_workload:
            attach_trace(reply, self.agent.service_trace, customer_id=customer_id)
        await self.send(reply)

    async def run(self):
        raise NotImplementedError
