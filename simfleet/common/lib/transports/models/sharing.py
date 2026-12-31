import json

from loguru import logger
from spade.behaviour import State
from spade.message import Message

from simfleet.common.agents.transport import TransportAgent
from simfleet.utils.status import (
    TRANSPORT_WAITING,
    TRANSPORT_MOVING_TO_DESTINATION,
    TRANSPORT_IN_CUSTOMER_PLACE,
    CUSTOMER_IN_DEST,
)
from simfleet.communications.protocol import (
    CANCEL_PERFORMATIVE,
    INFORM_PERFORMATIVE,
    REQUEST_PROTOCOL,
    ACCEPT_PERFORMATIVE,
    REFUSE_PERFORMATIVE,
)
from simfleet.utils.helpers import PathRequestException


class SharingAgent(TransportAgent):
    """
    Transport agent for free-floating sharing services.

    The model relies on ``TransportAgent`` for its runtime state,
    registration, mobility, and service lifecycle. Sharing-specific
    operational behaviour is implemented by the corresponding strategy.
    """

    # Icon category used when the scenario does not give one
    default_icon = "bike"

    # Speed (km/h) used when the scenario does not give one
    default_speed = 150


class SharingStrategyBehaviour(State):
    """
    Base SPADE State shared by the free-floating Sharing transport FSM.

    The transport takes part in a service whose ``service_id`` the customer
    creates. The identifiers of the current service live in the agent as
    ``self.agent.get("service")`` (``service_id``, ``modality``, ``user_id``,
    ``transport_id``).

    Its responsibilities include:

    - accepting or refusing reservations;
    - emitting ``service_started`` when the customer physically reaches the
      reserved vehicle;
    - emitting the service ``movement_completed`` when the vehicle reaches the
      destination;
    - sending the service identifiers in every transport message.

    The customer emits ``service_requested``, ``service_assigned``, its walking
    approach, ``service_completed`` and ``service_failed``.

    This class is an FSM State helper. State registration and transitions
    belong to FSMSharingStrategyBehaviour.
    """

    async def on_start(self):
        logger.debug(
            "Strategy {} started in transport {}".format(
                type(self).__name__,
                self.agent.name
            )
        )


    async def pick_up_customer(self, customer_id, origin, dest):
        """
        Legacy helper for directly starting Sharing transport with a customer.

        The helper stores the customer as onboard and attempts to start movement
        toward the supplied destination.

        The current free-floating Sharing FSM does not use this helper; booking,
        service start, and movement are implemented explicitly in
        SharingBookedState.

        Args:
            customer_id: Customer JID.
            origin: Customer origin.
            dest: Customer destination.
        """
        self.agent.add_customer_in_transport(
            customer_id=customer_id, origin=origin, dest=dest,
            service_id=self.agent.get("service")["service_id"],
        )

        if not self.agent.is_customer_in_transport():
            try:
                # try to pick up the customer and move towards its destination
                self.set("customer_in_transport", customer_id)
                await self.agent.move_to(dest)
            except PathRequestException:
                # if there is no path to customer's destination, cancel it
                await self.cancel_customer()
                self.agent.status = TRANSPORT_WAITING
            else:
                await self.inform_customer(customer_id, TRANSPORT_IN_CUSTOMER_PLACE)
                self.agent.status = TRANSPORT_MOVING_TO_DESTINATION

                logger.info("Transport {} has picked up the customer {}.".format(
                    self.agent.agent_id, customer_id))

    async def accept_customer(self, customer_id):
        """
        Accept one free-floating Sharing booking request.

        REQUEST_PROTOCOL / ACCEPT_PERFORMATIVE is sent to the requesting customer
        with the active service identifiers, this transport's JID, and current
        position.

        The method itself does not emit ``service_assigned``; assignment ownership
        belongs to the customer after it validates this ACCEPT.

        Args:
            customer_id: Customer JID.
        """
        reply = Message()

        reply.to = str(customer_id)
        reply.set_metadata(
            "protocol",
            REQUEST_PROTOCOL
        )
        reply.set_metadata(
            "performative",
            ACCEPT_PERFORMATIVE
        )

        content = {
            "transport_id": str(self.agent.jid),
            "position": self.agent.get_position(),
        }
        reply.body = json.dumps(dict(content, **self.agent.get("service")))

        await self.send(reply)

        logger.info(
            "Transport {} accepted booking from customer {}".format(
                self.agent.name,
                customer_id
            )
        )

    async def refuse_customer(self, customer_id, request_content=None):
        """
        Refuse one Sharing booking request.

        When refusing a request for the currently active service, the active
        service identifiers are used.

        When ``request_content`` is supplied, identifiers are copied from that
        request instead. This allows the vehicle to reject stale or competing
        booking attempts without associating them with its active customer.

        Args:
            customer_id: Customer JID.
            request_content (dict | None): Original request when refusing a
                non-active or competing booking.
        """
        reply = Message()

        reply.to = str(customer_id)
        reply.set_metadata(
            "protocol",
            REQUEST_PROTOCOL
        )
        reply.set_metadata(
            "performative",
            REFUSE_PERFORMATIVE
        )

        payload = {
            "transport_id": str(self.agent.jid),
            "position": self.agent.get_position(),
        }
        if request_content is None:
            payload.update(self.agent.get("service"))
        else:
            # Answer another customer's request with that request's own ids.
            for key in ("service_id", "modality", "user_id", "transport_id"):
                if request_content.get(key) is not None:
                    payload[key] = request_content[key]
        reply.body = json.dumps(payload)

        await self.send(reply)

        logger.info(
            "Transport {} refused booking from customer {}".format(
                self.agent.name,
                customer_id
            )
        )

    async def inform_customer(
        self,
        customer_id,
        status,
        data=None
    ):
        """
        Inform the active Sharing customer of a transport status change.

        REQUEST_PROTOCOL / INFORM_PERFORMATIVE carries the active service
        identifiers together with ``status``.

        Args:
            customer_id: Customer JID.
            status: Operational Sharing status.
            data (dict | None): Additional payload fields.
        """
        if data is None:
            data = {}

        msg = Message()

        msg.to = str(customer_id)
        msg.set_metadata(
            "protocol",
            REQUEST_PROTOCOL
        )
        msg.set_metadata(
            "performative",
            INFORM_PERFORMATIVE
        )

        data["status"] = status
        if status == CUSTOMER_IN_DEST:
            data["location"] = self.agent.get_position()

        msg.body = json.dumps(dict(data, **self.agent.get("service")))

        await self.send(msg)

    async def cancel_customer(
        self,
        customer_id,
        data=None
    ):
        """
        Notify the active Sharing customer that service execution is cancelled.

        REQUEST_PROTOCOL / CANCEL_PERFORMATIVE propagates the active service
        identifiers and any failure information.

        The method does not itself emit ``service_failed``.

        Args:
            customer_id: Customer JID.
            data (dict | None): Failure or cancellation fields.
        """
        if data is None:
            data = {}

        msg = Message()

        msg.to = str(customer_id)
        msg.set_metadata(
            "protocol",
            REQUEST_PROTOCOL
        )
        msg.set_metadata(
            "performative",
            CANCEL_PERFORMATIVE
        )

        msg.body = json.dumps(dict(data, **self.agent.get("service")))

        await self.send(msg)

        logger.debug(
            "Agent[{}]: Cancelled booking with customer [{}].".format(
                self.agent.agent_id,
                customer_id
            )
        )
    async def deassign_customer(self):
        """
        Legacy helper for clearing historical Sharing customer-assignment fields.

        The current free-floating Sharing FSM does not use this method; active
        assignment and onboard-customer state are managed through the generic
        TransportAgent customer mappings.

        The helper is retained temporarily for compatibility review.
        """
        # Delete saved values (destination, etc.) belonging to booked customer
        self.agent.set("current_customer", None)
        self.agent.current_customer_orig = None
        self.agent.current_customer_dest = None

    async def run(self):
        """
        Execute the concrete Sharing transport FSM state.

        Raises:
            NotImplementedError: When a concrete state does not implement
                execution.
        """
        raise NotImplementedError
