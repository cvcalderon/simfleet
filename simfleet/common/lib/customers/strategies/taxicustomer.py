from simfleet.metrics.servicemetrics import SingleAssignmentServiceMetricsMixin
from simfleet.common.mixins.customer.multimodal import ModalResult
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

class AcceptFirstRequestBehaviour(SingleAssignmentServiceMetricsMixin, TaxiCustomerStrategyBehaviour):
    """
    A customer strategy behavior that accepts the first proposal it receives from a transport agent.
    It defines how the customer agent interacts with transport agents and handles different communication protocols.

    Inherits from:
        TaxiCustomerStrategyBehaviour: A base class for customer behaviors in the electric taxi fleet system.

    Methods:
        run(): The main coroutine responsible for the strategy's execution. It listens for messages
               and reacts based on the agent's current status and the message's performative.
    """


    def reset_service_assignment(self):
        """Reset a pre-start assignment while keeping the same logical request."""
        context = self.get_service_context()
        if (
            context is None
            or context.get("terminal_status") is not None
            or context.get("started")
        ):
            return False
        context["transport_id"] = None
        context["assigned"] = False
        return True

    def _request_identity_matches(self, content):
        """Match a proposal to the open request without binding a transport yet."""
        context = self.get_service_context()
        if context is None or not isinstance(content, dict):
            return False
        for key in ("service_id", "modality", "user_id", "transport_id"):
            if content.get(key) is None:
                return False
        return (
            str(content["service_id"]) == context.get("service_id")
            and content["modality"] == context.get("modality")
            and self.agent.bare_jid(content["user_id"]) == context.get("user_id")
        )

    def _message_sender_matches_transport(self, content, sender):
        if not isinstance(content, dict) or content.get("transport_id") is None:
            return False
        return self.agent.bare_jid(content["transport_id"]) == self.agent.bare_jid(sender)

    async def send_service_request(self):
        """Send/retry the current logical request with the schema-1.0 identifiers."""
        if not self.agent.customer_dest:
            self.agent.customer_dest = new_random_position(
                self.agent.boundingbox,
                self.agent.route_host,
                self.route_profile,
            )

        origin = self.agent.get("current_pos")
        destination = self.agent.customer_dest
        context = self.get_or_create_service_context(
            user_id=self.agent.jid,
            origin=origin,
            destination=destination,
            emit_requested=True,
        )
        if context is None:
            return False

        content = self._service_message_content(
            {
                "customer_id": str(self.agent.jid),
                "origin": origin,
                "dest": destination,
            }
        )
        await super().send_request(content=content)
        return True

    async def accept_transport(self, transport_id):
        """Accept a proposal and propagate the canonical service identifiers."""
        reply = Message()
        reply.to = str(transport_id)
        reply.set_metadata("protocol", REQUEST_PROTOCOL)
        reply.set_metadata("performative", ACCEPT_PERFORMATIVE)
        content = self._service_message_content(
            {
                "customer_id": str(self.agent.jid),
                "origin": self.agent.get("current_pos"),
                "dest": self.agent.customer_dest,
            },
            transport_id=transport_id,
        )
        reply.body = json.dumps(content)
        await self.send(reply)
        self.agent.set_taxi_transport_id(str(transport_id))
        logger.info(
            "Agent[{}]: The agent accepted proposal from transport [{}]".format(
                self.agent.name, transport_id
            )
        )

    async def refuse_transport(self, transport_id):
        """Refuse one candidate without changing the selected transport context."""
        reply = Message()
        reply.to = str(transport_id)
        reply.set_metadata("protocol", REQUEST_PROTOCOL)
        reply.set_metadata("performative", REFUSE_PERFORMATIVE)
        content = self._service_message_content(
            {
                "customer_id": str(self.agent.jid),
                "origin": self.agent.get("current_pos"),
                "dest": self.agent.customer_dest,
            },
            transport_id=transport_id,
        )
        reply.body = json.dumps(content)
        await self.send(reply)
        logger.info(
            "Agent[{}]: The agent refused proposal from transport [{}]".format(
                self.agent.name, transport_id
            )
        )

    async def inform_transport(self, transport_id, status, data=None):
        """Inform the assigned transport while preserving service correlation."""
        reply = Message()
        reply.to = str(transport_id)
        reply.set_metadata("protocol", REQUEST_PROTOCOL)
        reply.set_metadata("performative", INFORM_PERFORMATIVE)
        payload = dict(data or {})
        payload["status"] = status
        payload = self._service_message_content(payload, transport_id=transport_id)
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
        """Run the strict schema-1.0 Taxi-like customer negotiation."""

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

            if performative == PROPOSE_PERFORMATIVE:
                if not (
                    self._request_identity_matches(content)
                    and self._message_sender_matches_transport(content, transport_id)
                ):
                    logger.warning(
                        "Agent[{}]: Ignoring stale or malformed proposal from [{}].".format(
                            self.agent.name, transport_id
                        )
                    )
                    return

                if self.agent.status == CUSTOMER_WAITING:
                    if not self.mark_service_assigned(transport_id):
                        return
                    logger.debug(
                        "Agent[{}]: The agent received proposal from transport [{}]".format(
                            self.agent.name, transport_id
                        )
                    )
                    await self.accept_transport(transport_id)
                    self.agent.status = CUSTOMER_ASSIGNED
                else:
                    await self.refuse_transport(transport_id)
                return

            if performative == CANCEL_PERFORMATIVE:
                context = self.get_service_context()
                if not (
                    context is not None
                    and context.get("assigned")
                    and self.message_matches_service(content)
                    and self._message_sender_matches_transport(content, transport_id)
                ):
                    logger.warning(
                        "Agent[{}]: Ignoring stale cancellation from [{}].".format(
                            self.agent.name, transport_id
                        )
                    )
                    return
                if self.agent.get_taxi_transport_id() == str(transport_id):
                    logger.warning(
                        "Agent[{}]: The agent received a CANCEL from Transport [{}].".format(
                            self.agent.name, transport_id
                        )
                    )
                    self.agent.end_travel()
                    if content.get("terminal_status") == "failed":
                        if self.mark_service_failed(content.get("failure_reason")):
                            self.agent.clear_taxi_transport()
                            self.clear_service_context()
                            # A later cycle may start a new logical request with a new service_id.
                            self.agent.status = CUSTOMER_WAITING
                    elif self.reset_service_assignment():
                        self.agent.clear_taxi_transport()
                        self.agent.status = CUSTOMER_WAITING
                return

            if performative != INFORM_PERFORMATIVE:
                return

            context = self.get_service_context()
            if not (
                context is not None
                and context.get("assigned")
                and self.message_matches_service(content)
                and self._message_sender_matches_transport(content, transport_id)
            ):
                logger.warning(
                    "Agent[{}]: Ignoring stale service update from [{}].".format(
                        self.agent.name, transport_id
                    )
                )
                return

            status = content.get("status")

            if status == TRANSPORT_MOVING_TO_CUSTOMER:
                logger.info(
                    "Agent[{}]: The agent waiting for transport.".format(
                        self.agent.name
                    )
                )
                return

            if status == TRANSPORT_IN_CUSTOMER_PLACE:
                if not self.mark_service_started(transport_id):
                    return
                self.agent.begin_travel(transport_id, context["service_id"])
                self.agent.status = CUSTOMER_IN_TRANSPORT
                logger.info(
                    "Agent[{}]: The agent in transport.".format(self.agent.name)
                )
                await self.inform_transport(transport_id, CUSTOMER_IN_TRANSPORT)
                return

            if status == CUSTOMER_IN_DEST:
                await self.agent.finish_travel(content["location"])
                self.agent.status = CUSTOMER_IN_DEST
                if not self.complete_service():
                    if self.agent.should_stop_completed_modal_strategy():
                        self.kill(exit_code=ModalResult.FAILED)
                    return
                await self.inform_transport(transport_id, CUSTOMER_IN_DEST)
                logger.info(
                    "Agent[{}]: The agent arrived to destination.".format(
                        self.agent.name
                    )
                )
                self.clear_service_context()
                if self.agent.should_stop_completed_modal_strategy():
                    self.kill(exit_code=ModalResult.SUCCESS)

                return

        except CancelledError:
            logger.debug("Cancelling async tasks...")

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
