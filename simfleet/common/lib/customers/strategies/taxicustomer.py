from simfleet.common.mixins.customer.multimodal import ModalResult
from uuid import uuid4
import json
from loguru import logger
from asyncio import CancelledError
from spade.message import Message

from simfleet.common.lib.customers.models.taxicustomer import TaxiCustomerStrategyBehaviour
from simfleet.communications.protocol import (
    REQUEST_PROTOCOL,
    REQUEST_PERFORMATIVE,
    INFORM_PERFORMATIVE,
    CANCEL_PERFORMATIVE,
    PROPOSE_PERFORMATIVE,
    ACCEPT_PERFORMATIVE,
    REFUSE_PERFORMATIVE,
)
from simfleet.utils.helpers import new_random_position
from simfleet.utils.status import TRANSPORT_WAITING, TRANSPORT_MOVING_TO_CUSTOMER, TRANSPORT_IN_CUSTOMER_PLACE, CUSTOMER_WAITING, \
    CUSTOMER_IN_TRANSPORT, CUSTOMER_IN_DEST, CUSTOMER_ASSIGNED

################################################################
#                                                              #
#                       Customer Strategy                      #
#                                                              #
################################################################

class AcceptFirstRequestBehaviour(TaxiCustomerStrategyBehaviour):
    """
    A customer strategy behavior that accepts the first proposal it receives from a transport agent.
    It defines how the customer agent interacts with transport agents and handles different communication protocols.

    The customer creates the identifiers of its service on the first request
    and keeps them in the agent (``self.agent.get("service")``:
    ``service_id``, ``modality``, ``user_id`` and ``transport_id``). Its
    messages carry them, and it emits ``service_requested`` and
    ``service_completed``; the transport emits the other service events.

    Inherits from:
        TaxiCustomerStrategyBehaviour: A base class for customer behaviors in the electric taxi fleet system.

    Attributes:
        METRICS_MODALITY (str): Modality of the service, set by each family
            (``taxi``, ``delivery`` or ``electric_taxi``).

    Methods:
        run(): The main coroutine responsible for the strategy's execution. It listens for messages
               and reacts based on the agent's current status and the message's performative.
    """

    METRICS_MODALITY = None

    async def send_service_request(self):
        """
        Send the request of the current service to the fleet.

        The first request of a service creates its identifiers and emits
        ``service_requested``; the following ones only repeat the request.

        Raises:
            ValueError: If the strategy does not declare ``METRICS_MODALITY``
                (use one of the concrete subclasses).
        """
        if not self.agent.customer_dest:
            self.agent.customer_dest = new_random_position(
                self.agent.boundingbox,
                self.agent.route_host,
                self.route_profile,
            )

        origin = self.agent.get("current_pos")
        destination = self.agent.customer_dest

        if self.agent.get("service") is None:
            if self.METRICS_MODALITY is None:
                raise ValueError("A concrete metrics strategy must declare METRICS_MODALITY.")
            service = {
                "service_id": str(uuid4()),
                "modality": self.METRICS_MODALITY,
                "user_id": self.agent.bare_jid(self.agent.jid),
                "transport_id": None,
            }
            self.agent.set("service", service)

            # Event: service_requested
            self.agent.events_store.emit(
                event_type="service_requested",
                details=dict(service, origin=origin, destination=destination),
            )

        content = {
            "customer_id": str(self.agent.jid),
            "origin": origin,
            "dest": destination,
        }
        content.update(self.agent.get("service"))
        await super().send_request(content=content)

    async def accept_transport(self, transport_id):
        """Accept a proposal and send the identifiers of the service."""
        reply = Message()
        reply.to = str(transport_id)
        reply.set_metadata("protocol", REQUEST_PROTOCOL)
        reply.set_metadata("performative", ACCEPT_PERFORMATIVE)
        content = {
            "customer_id": str(self.agent.jid),
            "origin": self.agent.get("current_pos"),
            "dest": self.agent.customer_dest,
        }
        content.update(self.agent.get("service"), transport_id=self.agent.bare_jid(transport_id))
        reply.body = json.dumps(content)
        await self.send(reply)
        self.agent.set_taxi_transport_id(str(transport_id))
        logger.info(
            "Agent[{}]: The agent accepted proposal from transport [{}]".format(
                self.agent.name, transport_id
            )
        )

    async def refuse_transport(self, transport_id):
        """Refuse one candidate without changing the assigned transport."""
        reply = Message()
        reply.to = str(transport_id)
        reply.set_metadata("protocol", REQUEST_PROTOCOL)
        reply.set_metadata("performative", REFUSE_PERFORMATIVE)
        content = {
            "customer_id": str(self.agent.jid),
            "origin": self.agent.get("current_pos"),
            "dest": self.agent.customer_dest,
        }
        content.update(self.agent.get("service"), transport_id=self.agent.bare_jid(transport_id))
        reply.body = json.dumps(content)
        await self.send(reply)
        logger.info(
            "Agent[{}]: The agent refused proposal from transport [{}]".format(
                self.agent.name, transport_id
            )
        )

    async def inform_transport(self, transport_id, status, data=None):
        """Inform the assigned transport, with the identifiers of the service."""
        reply = Message()
        reply.to = str(transport_id)
        reply.set_metadata("protocol", REQUEST_PROTOCOL)
        reply.set_metadata("performative", INFORM_PERFORMATIVE)
        payload = dict(data or {})
        payload["status"] = status
        payload.update(self.agent.get("service"), transport_id=self.agent.bare_jid(transport_id))
        reply.body = json.dumps(payload)
        await self.send(reply)
        if status != CUSTOMER_IN_DEST:
            self.agent.set_taxi_transport_id(str(transport_id))
        else:
            self.agent.clear_taxi_transport()
        logger.info(
            "Agent[{}]: The agent informs the transport [{}]".format(
                self.agent.name, transport_id
            )
        )

    async def run(self):
        """
        The core coroutine that implements the customer strategy.

        While waiting, the customer repeats its request. It accepts the first
        proposal, follows the status updates of the assigned transport and
        ignores messages about another service or from another transport.
        """
        if self.agent.status is None:
            self.agent.status = CUSTOMER_WAITING
            return

        # fleet_type remains operational: it is used only to discover the fleet.
        if self.agent.get_fleetmanagers() is None:
            fleetmanager_list = await self.agent.get_list_agent_position(
                self.agent.fleet_type,
                self.agent.get_fleetmanagers(),
            )
            self.agent.set_fleetmanagers(fleetmanager_list)
            return

        if self.agent.status == CUSTOMER_WAITING:
            await self.send_service_request()

        try:
            msg = await self.receive(timeout=5)
            if not msg:
                return

            performative = msg.get_metadata("performative")
            transport_id = msg.sender
            try:
                content = json.loads(msg.body)
            except (json.JSONDecodeError, TypeError):
                logger.warning(
                    "Agent[{}]: Ignoring service message with invalid JSON.".format(
                        self.agent.name
                    )
                )
                return
            logger.debug(
                "Agent[{}]: The agent informed of: {}".format(
                    self.agent.name, content
                )
            )

            # Messages about another service are old messages.
            service = self.agent.get("service")
            if service is None or content.get("service_id") != service["service_id"]:
                logger.warning(
                    "Agent[{}]: Ignoring a message about another service from [{}].".format(
                        self.agent.name, transport_id
                    )
                )
                return

            if performative == PROPOSE_PERFORMATIVE:
                if self.agent.status == CUSTOMER_WAITING:
                    logger.debug(
                        "Agent[{}]: The agent received proposal from transport [{}]".format(
                            self.agent.name, transport_id
                        )
                    )
                    service["transport_id"] = self.agent.bare_jid(transport_id)
                    await self.accept_transport(transport_id)
                    self.agent.status = CUSTOMER_ASSIGNED
                else:
                    await self.refuse_transport(transport_id)
                return

            # Only the assigned transport can cancel or update the service.
            if self.agent.bare_jid(transport_id) != service["transport_id"]:
                logger.warning(
                    "Agent[{}]: Ignoring a message from [{}], which is not the assigned transport.".format(
                        self.agent.name, transport_id
                    )
                )
                return

            if performative == CANCEL_PERFORMATIVE:
                logger.warning(
                    "Agent[{}]: The agent received a CANCEL from Transport [{}].".format(
                        self.agent.name, transport_id
                    )
                )
                self.agent.end_travel()
                if content.get("terminal_status") == "failed":
                    # The transport emitted service_failed: the next request opens a new service.
                    self.agent.clear_taxi_transport()
                    self.agent.set("service", None)
                    self.agent.status = CUSTOMER_WAITING
                elif self.agent.status != CUSTOMER_IN_TRANSPORT:
                    # Before boarding, the same service waits for another transport.
                    self.agent.clear_taxi_transport()
                    service["transport_id"] = None
                    self.agent.status = CUSTOMER_WAITING
                return

            if performative != INFORM_PERFORMATIVE:
                return

            status = content.get("status")

            if status == TRANSPORT_MOVING_TO_CUSTOMER:
                logger.info(
                    "Agent[{}]: The agent waiting for transport.".format(
                        self.agent.name
                    )
                )

            elif status == TRANSPORT_IN_CUSTOMER_PLACE and self.agent.status != CUSTOMER_IN_TRANSPORT:
                self.agent.begin_travel(transport_id, service["service_id"])
                self.agent.status = CUSTOMER_IN_TRANSPORT
                logger.info(
                    "Agent[{}]: The agent in transport.".format(self.agent.name)
                )
                await self.inform_transport(transport_id, CUSTOMER_IN_TRANSPORT)

            elif status == CUSTOMER_IN_DEST:
                await self.agent.finish_travel(content["location"])
                self.agent.status = CUSTOMER_IN_DEST

                # Event: service_completed
                self.agent.events_store.emit(
                    event_type="service_completed",
                    details=dict(service),
                )

                await self.inform_transport(transport_id, CUSTOMER_IN_DEST)
                logger.info(
                    "Agent[{}]: The agent arrived to destination.".format(
                        self.agent.name
                    )
                )
                self.agent.set("service", None)
                if self.agent.should_stop_completed_modal_strategy():
                    self.kill(exit_code=ModalResult.SUCCESS)

        except CancelledError:
            logger.debug("Cancelling async tasks...")
            raise

        except Exception as e:
            logger.error(
                "EXCEPTION in {} of agent [{}]: {}".format(
                    type(self).__name__, self.agent.name, e
                )
            )


class AcceptFirstTaxiRequestBehaviour(AcceptFirstRequestBehaviour):
    """Explicit Taxi specialization of the shared negotiation strategy."""

    METRICS_MODALITY = "taxi"


class AcceptFirstDeliveryRequestBehaviour(AcceptFirstRequestBehaviour):
    """Explicit Delivery specialization of the shared negotiation strategy."""

    METRICS_MODALITY = "delivery"


class AcceptFirstElectricTaxiRequestBehaviour(AcceptFirstRequestBehaviour):
    """Explicit Electric Taxi specialization of the shared negotiation strategy."""

    METRICS_MODALITY = "electric_taxi"
