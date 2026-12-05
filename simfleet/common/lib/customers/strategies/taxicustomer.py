import json
from loguru import logger
from asyncio import CancelledError

from simfleet.utils.servicetrace import TRACE_KEYS, bare_jid, read_trace, correlate_trace

from simfleet.common.lib.customers.models.taxicustomer import TaxiCustomerStrategyBehaviour
from simfleet.communications.protocol import (
    INFORM_PERFORMATIVE,
    CANCEL_PERFORMATIVE,
    PROPOSE_PERFORMATIVE
)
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

    Inherits from:
        TaxiCustomerStrategyBehaviour: A base class for customer behaviors in the electric taxi fleet system.

    Methods:
        run(): The main coroutine responsible for the strategy's execution. It listens for messages
               and reacts based on the agent's current status and the message's performative.
    """

    async def run(self):
        """
                The core coroutine that implements the customer strategy.
                It handles message receiving, proposal acceptance, refusal, and status updates.
                The customer will accept the first valid transport proposal and update its status
                based on the incoming messages from transport agents.
        """

        if self.agent.status is None:
            self.agent.status = CUSTOMER_WAITING
            return

        # If the customer does not have a fleet manager assigned, get the list of fleet managers.
        if self.agent.get_fleetmanagers() is None:

            fleetmanager_list = await self.agent.get_list_agent_position(self.agent.fleet_type, self.agent.get_fleetmanagers())

            self.agent.set_fleetmanagers(fleetmanager_list)

            return

        if self.agent.status == CUSTOMER_WAITING:

            await self.send_request(content={})

        try:
            msg = await self.receive(timeout=5)

            if msg:
                performative = msg.get_metadata("performative")
                transport_id = msg.sender
                content = json.loads(msg.body)
                logger.debug("Agent[{}]: The agent informed of: {}".format(self.agent.name, content))

                # Handle transport proposals.
                if performative == PROPOSE_PERFORMATIVE:
                    trace = read_trace(msg, self.agent.jid, transport_id)
                    if self.agent.status == CUSTOMER_WAITING:
                        logger.debug(
                            "Agent[{}]: The agent received proposal from transport [{}]".format(
                                self.agent.name, transport_id
                            )
                        )

                        # New statistics
                        # Event 3: Transport Offer Acceptance
                        self.agent.events_store.emit(
                            event_type="transport_offer_acceptance",
                            details={**trace, "actor": "customer"}
                        )

                        await self.accept_transport(transport_id, trace=trace)
                        self.agent.status = CUSTOMER_ASSIGNED
                    else:
                        await self.refuse_transport(transport_id, trace=trace)
                        self.agent.events_store.emit(
                            event_type="assignment_cancelled",
                            details={**trace, "actor": "customer",
                                     "reason": "proposal_refused", "terminal": False}
                        )

                # Handle transport cancellation.
                elif performative == CANCEL_PERFORMATIVE:
                    if self.agent.transport_assigned == str(transport_id):
                        logger.warning(
                            "Agent[{}]: The agent received a CANCEL from Transport [{}].".format(
                                self.agent.name, transport_id
                            )
                        )
                        trace = correlate_trace(
                            self.agent.service_trace, msg, self.agent.jid,
                            transport_id, "transport_id"
                        )
                        self.agent.events_store.emit(
                            event_type="assignment_cancelled",
                            details={**trace, "actor": "customer",
                                     "reason": "transport_cancelled", "terminal": False}
                        )
                        self.agent.service_trace = None
                        self.agent.status = CUSTOMER_WAITING

                # Handle status updates from the transport.
                elif performative == INFORM_PERFORMATIVE:
                    if "status" in content:
                        status = content["status"]
                        if status in (TRANSPORT_MOVING_TO_CUSTOMER,
                                      TRANSPORT_IN_CUSTOMER_PLACE, CUSTOMER_IN_DEST):
                            expected = self.agent.service_trace
                            trace = correlate_trace(
                                expected, msg, self.agent.jid,
                                transport_id, "transport_id"
                            )

                            # Statistical validity only; keep the original FSM.
                            if status in (TRANSPORT_IN_CUSTOMER_PLACE, CUSTOMER_IN_DEST):
                                issues = []
                                pickup_valid = (expected or {}).get("pickup_notification_valid")
                                assigned = bare_jid(self.agent.transport_assigned)
                                sender = bare_jid(transport_id)
                                if assigned is None or sender is None or assigned != sender:
                                    issues.append("unexpected_transport")
                                required_status = (CUSTOMER_ASSIGNED
                                                   if status == TRANSPORT_IN_CUSTOMER_PLACE
                                                   else CUSTOMER_IN_TRANSPORT)
                                if self.agent.status != required_status:
                                    issues.append("unexpected_customer_status")
                                for key in TRACE_KEYS:
                                    previous = (expected or {}).get(key)
                                    received = msg.get_metadata(key)
                                    if (previous is not None and isinstance(received, str)
                                            and received.strip() and previous != received):
                                        issues.append("conflicting_{}".format(key))
                                if status == CUSTOMER_IN_DEST and pickup_valid is False:
                                    issues.append("invalid_pickup_notification")
                                trace["notification_issues"] = list(dict.fromkeys(issues))
                                trace["notification_valid"] = not issues
                                if (status == TRANSPORT_IN_CUSTOMER_PLACE
                                        and self.agent.status != CUSTOMER_IN_TRANSPORT):
                                    pickup_valid = not issues
                                trace["pickup_notification_valid"] = pickup_valid
                                if issues:
                                    logger.warning(
                                        "Agent[{}]: Invalid statistical notification: {}".format(
                                            self.agent.name, trace["notification_issues"]
                                        )
                                    )
                            elif expected is not None:
                                # Preserve evidence of the pickup across progress notices.
                                trace["pickup_notification_valid"] = expected.get("pickup_notification_valid")

                            self.agent.service_trace = trace
                            if trace["correlation_issues"]:
                                logger.warning(
                                    "Agent[{}]: Incomplete service trace: {}".format(
                                        self.agent.name, trace["correlation_issues"]
                                    )
                                )

                        if status == TRANSPORT_MOVING_TO_CUSTOMER:
                            logger.info(
                                "Agent[{}]: The agent waiting for transport.".format(self.agent.name)
                            )

                            # New statistics
                            # Event 4: Travel for Pickup
                            self.agent.events_store.emit(
                                event_type="wait_for_pickup",
                                details={**trace, "actor": "customer"}
                            )

                        elif status == TRANSPORT_IN_CUSTOMER_PLACE:
                            self.agent.status = CUSTOMER_IN_TRANSPORT
                            logger.info("Agent[{}]: The agent in transport.".format(self.agent.name))

                            # New statistics
                            # Event 5: Customer Pickup
                            self.agent.events_store.emit(
                                event_type="customer_pickup",
                                details={**trace, "actor": "customer"}
                            )

                            # New statistics
                            # Event 6: Travel to destination
                            self.agent.events_store.emit(
                                event_type="travel_to_destination",
                                details={**trace, "actor": "customer"}
                            )

                            await self.inform_transport(transport_id, CUSTOMER_IN_TRANSPORT, trace=trace)
                        elif status == CUSTOMER_IN_DEST:
                            self.agent.status = CUSTOMER_IN_DEST

                            # New statistics
                            # Event 7: Travel to destination
                            self.agent.events_store.emit(
                                event_type="trip_completion",
                                details={**trace, "actor": "customer"}
                            )

                            await self.inform_transport(transport_id, CUSTOMER_IN_DEST, trace=trace)
                            logger.info(
                                "Agent[{}]: The agent arrived to destination.".format(
                                    self.agent.name
                                )
                            )

        except CancelledError:
            logger.debug("Cancelling async tasks...")

        except Exception as e:
            logger.error(
                "EXCEPTION in AcceptFirstRequestBehaviour of agent [{}]: {}".format(
                    self.agent.name, e
                )
            )
