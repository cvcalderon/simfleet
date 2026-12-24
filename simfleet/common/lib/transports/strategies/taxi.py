import json
import asyncio

from loguru import logger
from simfleet.utils.abstractstrategies import FSMSimfleetBehaviour

from spade.behaviour import State
from spade.message import Message

from simfleet.communications.protocol import (
    ACCEPT_PERFORMATIVE,
    REFUSE_PERFORMATIVE
)

from simfleet.utils.helpers import (
    PathRequestException,
    AlreadyInDestination
)
from simfleet.utils.status import TRANSPORT_WAITING, TRANSPORT_WAITING_FOR_APPROVAL, TRANSPORT_MOVING_TO_CUSTOMER, \
    TRANSPORT_ARRIVED_AT_CUSTOMER, TRANSPORT_IN_CUSTOMER_PLACE, TRANSPORT_MOVING_TO_DESTINATION, \
    TRANSPORT_ARRIVED_AT_DESTINATION, CUSTOMER_IN_TRANSPORT, CUSTOMER_IN_DEST, TRANSPORT_WAITING_FOR_RETURN , \
    TRANSPORT_MOVING_TO_RETURN

from simfleet.communications.protocol import (
    REQUEST_PROTOCOL,
    PROPOSE_PERFORMATIVE,
    CANCEL_PERFORMATIVE,
    INFORM_PERFORMATIVE,
    REQUEST_PERFORMATIVE,
)

# ==================================================================
# ---------------------- Strategy Behaviour ------------------------
# ==================================================================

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

# ==================================================================
# -------------------------End Behaviour----------------------------
# ==================================================================


################################################################
#                                                              #
#                        Taxi Strategy                         #
#                                                              #
################################################################

class TaxiWaitingState(TaxiStrategyBehaviour):
    """
    Idle and proposal-entry state of the Taxi FSM.

    The Taxi remains available for new service requests and waits for incoming
    REQUEST_PROTOCOL messages.

    A REQUEST_PERFORMATIVE stores the identifiers of the requested service in
    the agent, a PROPOSE_PERFORMATIVE response is sent to the customer, and
    the FSM advances to ``TRANSPORT_WAITING_FOR_APPROVAL``.

    Unsupported or absent messages keep the Taxi in ``TRANSPORT_WAITING``.
    """
    async def on_start(self):
        """
        Enter the idle Taxi state and mark the transport as waiting.
        """
        await super().on_start()
        self.agent.status = TRANSPORT_WAITING

    async def run(self):
        """
        Wait for and validate one new Taxi service request.

        A REQUEST_PERFORMATIVE stores the identifiers of the requested service
        in the agent (``service``) and receives a Taxi PROPOSE_PERFORMATIVE
        containing them.

        The Taxi then waits for customer approval. Missing messages and
        unsupported performatives remain in the waiting state.
        """
        msg = await self.receive(timeout=60)
        if not msg:
            self.set_next_state(TRANSPORT_WAITING)
            return
        logger.debug("Agent[{}]: The agent received: {}".format(self.agent.jid, msg.body))
        content = json.loads(msg.body)
        performative = msg.get_metadata("performative")
        if performative == REQUEST_PERFORMATIVE:
            if content.get("service_id") is None:
                logger.warning("Agent[{}]: Ignoring request without service_id.".format(self.agent.name))
                self.set_next_state(TRANSPORT_WAITING)
                return
            # Identifiers of the service, created by the customer.
            service = {
                "service_id": content["service_id"],
                "modality": "taxi",
                "user_id": self.agent.bare_jid(content["customer_id"]),
                "transport_id": self.agent.bare_jid(self.agent.jid),
            }
            self.agent.set("service", service)

            await self.send_proposal(content["customer_id"], dict(service))
            self.set_next_state(TRANSPORT_WAITING_FOR_APPROVAL)
            return

        else:
            self.set_next_state(TRANSPORT_WAITING)
            return


class TaxiWaitingForApprovalState(TaxiStrategyBehaviour):
    """
    Resolve the customer response to a pending Taxi proposal.

    An ACCEPT_PERFORMATIVE for the proposed service emits
    ``service_assigned``, binds the customer to the Taxi, and starts the
    approach movement toward the pickup origin.

    A REFUSE_PERFORMATIVE forgets the proposed service and returns the Taxi
    to waiting.

    Responses about another service are old messages: they are ignored and
    keep the Taxi waiting for the answer to the current proposal.
    """
    async def on_start(self):
        """
        Enter proposal resolution and mark the Taxi as waiting for approval.
        """
        await super().on_start()
        self.agent.status = TRANSPORT_WAITING_FOR_APPROVAL

    async def run(self):
        """
        Process acceptance or refusal of the current Taxi proposal.

        On acceptance the state:

        1. emits ``service_assigned``;
        2. informs the customer that approach movement is starting;
        3. binds the customer and marks the Taxi busy;
        4. requests a route to the customer origin.

        The approach ``movement_completed`` is emitted on arrival, in
        ``TaxiMovingToCustomerState``.

        Successful route planning advances to
        ``TRANSPORT_MOVING_TO_CUSTOMER``.

        If the Taxi is already at the pickup origin, a zero-distance approach
        ``movement_completed`` is emitted and execution advances directly to
        ``TRANSPORT_ARRIVED_AT_CUSTOMER``.

        Route failure or an unexpected approach error emits ``service_failed``,
        cancels the customer interaction, clears service state, restores
        availability, and returns to ``TRANSPORT_WAITING``.

        A customer refusal forgets the proposed service and returns to waiting.
        """
        msg = await self.receive(timeout=60)
        if not msg:
            self.set_next_state(TRANSPORT_WAITING_FOR_APPROVAL)
            return
        content = json.loads(msg.body)
        performative = msg.get_metadata("performative")
        # Answers about another service are old messages.
        if content.get("service_id") != self.agent.get("service")["service_id"]:
            logger.warning(
                "Agent[{}]: Ignoring a response about another service.".format(self.agent.name)
            )
            self.set_next_state(TRANSPORT_WAITING_FOR_APPROVAL)
            return

        if performative == ACCEPT_PERFORMATIVE:
            # Handle acceptance by the customer or station
            try:
                logger.debug(
                    "Agent[{}]: The agent got accept from [{}]".format(
                        self.agent.name, content["customer_id"]
                    )
                )

                # Event: service_assigned
                self.agent.events_store.emit(
                    event_type="service_assigned",
                    details=dict(self.agent.get("service")),
                )

                await self.inform_customer(
                    customer_id=content["customer_id"], status=TRANSPORT_MOVING_TO_CUSTOMER
                )

                await self.assigned_taxicustomer(
                    customer_id=content["customer_id"],
                    origin=content["origin"], dest=content["dest"]
                )

                await self.agent.move_to(content["origin"])

                self.agent.status = TRANSPORT_MOVING_TO_CUSTOMER
                self.set_next_state(TRANSPORT_MOVING_TO_CUSTOMER)
                return

            except PathRequestException:
                logger.error(
                    "Agent[{}]: The agent could not get a path to customer [{}]. Cancelling...".format(
                        self.agent.name, content["customer_id"]
                    )
                )

                # Event: service_failed
                self.agent.events_store.emit(
                    event_type="service_failed",
                    details=dict(self.agent.get("service"), failure_reason="approach_route_failed"),
                )
                await self.cancel_proposal(
                    content["customer_id"],
                    {
                        "terminal_status": "failed",
                        "failure_reason": "approach_route_failed",
                    },
                )
                self.agent.set("service", None)
                self.agent.remove_assigned_customer()
                self.agent.status = TRANSPORT_WAITING
                self.agent.set_available()
                self.set_next_state(TRANSPORT_WAITING)
                return

            except AlreadyInDestination:
                # Event: movement_completed
                self.agent.events_store.emit(
                    event_type="movement_completed",
                    details=dict(self.agent.get("service"), phase="approach", distance_m=0.0),
                )
                await self.inform_customer(
                    customer_id=content["customer_id"], status=TRANSPORT_IN_CUSTOMER_PLACE
                )
                self.agent.status = TRANSPORT_ARRIVED_AT_CUSTOMER
                self.set_next_state(TRANSPORT_ARRIVED_AT_CUSTOMER)
                return

            except Exception as e:
                logger.error(
                    "Unexpected error in agent [{}]: {}".format(
                        self.agent.name, e
                    )
                )

                # Event: service_failed
                self.agent.events_store.emit(
                    event_type="service_failed",
                    details=dict(self.agent.get("service"), failure_reason="approach_unexpected_error"),
                )
                await self.cancel_proposal(
                    content["customer_id"],
                    {
                        "terminal_status": "failed",
                        "failure_reason": "approach_unexpected_error",
                    },
                )
                self.agent.set("service", None)
                self.agent.remove_assigned_customer()
                self.agent.status = TRANSPORT_WAITING
                self.agent.set_available()
                self.set_next_state(TRANSPORT_WAITING)
                return

        elif performative == REFUSE_PERFORMATIVE:
            logger.debug(
                "Agent[{}]: The agent got refusal from customer/station".format(self.agent.name)
            )
            self.agent.set("service", None)
            self.set_next_state(TRANSPORT_WAITING)
            return

        else:
            self.set_next_state(TRANSPORT_WAITING_FOR_APPROVAL)
            return

class TaxiMovingToCustomerState(TaxiStrategyBehaviour):
    """
    Monitor Taxi approach movement toward the assigned customer.

    Physical movement is executed independently by MovableMixin's
    MovingBehaviour. This state monitors arrival and listens briefly for
    customer messages while the approach is in progress.

    A REFUSE_PERFORMATIVE about the current service represents cancellation
    before pickup. ``service_failed`` is emitted, the incomplete approach
    movement is not, assignment state is cleared, and the Taxi returns to
    waiting.

    When physical arrival is confirmed, the approach movement is emitted as
    ``movement_completed`` with the route distance and the customer is
    informed that the Taxi is at the pickup location.
    """
    async def on_start(self):
        """
        Enter approach monitoring and mark the Taxi as moving to the customer.
        """
        await super().on_start()
        self.agent.status = TRANSPORT_MOVING_TO_CUSTOMER
        logger.debug("{} in Transport Moving To Customer State".format(self.agent.jid))

    async def run(self):
        """
        Monitor approach movement until arrival or cancellation.

        While the Taxi has not reached the pickup origin, the state receives
        messages with a short timeout and otherwise remains in
        ``TRANSPORT_MOVING_TO_CUSTOMER``.

        A customer refusal about the current service emits ``service_failed``
        with ``customer_cancelled_before_pickup``; the incomplete approach
        movement is not emitted.

        Physical arrival emits the ``approach`` ``movement_completed`` with the
        route distance, informs the customer with ``TRANSPORT_IN_CUSTOMER_PLACE``,
        and advances to ``TRANSPORT_ARRIVED_AT_CUSTOMER``.

        Existing route and unexpected-error recovery returns the Taxi to waiting.
        """
        customers = self.get("assigned_customer")
        customer_id = next(iter(customers.items()))[0]

        try:

            if not self.agent.is_in_destination():

                msg = await self.receive(timeout=2)

                if msg:

                    performative = msg.get_metadata("performative")

                    if performative == REQUEST_PERFORMATIVE:
                        self.set_next_state(TRANSPORT_MOVING_TO_CUSTOMER)
                        return

                    elif performative == REFUSE_PERFORMATIVE:
                        try:
                            content = json.loads(msg.body)
                        except (json.JSONDecodeError, TypeError):
                            self.set_next_state(TRANSPORT_MOVING_TO_CUSTOMER)
                            return
                        # A refusal about another service is an old message.
                        if content.get("service_id") != self.agent.get("service")["service_id"]:
                            self.set_next_state(TRANSPORT_MOVING_TO_CUSTOMER)
                            return
                        logger.debug(
                            "Agent[{}]: The agent got refusal from customer/station".format(
                                self.agent.name
                            )
                        )

                        # Event: service_failed
                        self.agent.events_store.emit(
                            event_type="service_failed",
                            details=dict(self.agent.get("service"), failure_reason="customer_cancelled_before_pickup"),
                        )
                        await self.cancel_proposal(
                            customer_id,
                            {
                                "terminal_status": "failed",
                                "failure_reason": "customer_cancelled_before_pickup",
                            },
                        )
                        self.agent.set("service", None)
                        self.agent.remove_assigned_customer()
                        self.agent.status = TRANSPORT_WAITING
                        self.agent.set_available()
                        self.set_next_state(TRANSPORT_WAITING)
                        return
                    else:
                        logger.warning(
                            "Agent[{}]: Unexpected message with performative [{}] ignored.".format(
                                self.agent.name, performative
                            )
                        )
                        self.set_next_state(TRANSPORT_MOVING_TO_CUSTOMER)
                        return

                else:
                    self.set_next_state(TRANSPORT_MOVING_TO_CUSTOMER)
            else:
                logger.info(
                    "Agent[{}]: The agent has arrived to destination. Status: {}".format(
                        self.agent.agent_id, self.agent.status
                    )
                )
                # Event: movement_completed
                self.agent.events_store.emit(
                    event_type="movement_completed",
                    details=dict(self.agent.get("service"), phase="approach", distance_m=float(self.agent.last_route_distance)),
                )
                await self.inform_customer(
                    customer_id=customer_id, status=TRANSPORT_IN_CUSTOMER_PLACE
                )
                self.agent.status = TRANSPORT_ARRIVED_AT_CUSTOMER
                self.set_next_state(TRANSPORT_ARRIVED_AT_CUSTOMER)
                return

        except PathRequestException:
            logger.error(
                "Agent[{}]: The agent could not get a path to customer [{}]. Cancelling...".format(
                    self.agent.name, customer_id
                )
            )
            # Event: service_failed
            self.agent.events_store.emit(
                event_type="service_failed",
                details=dict(self.agent.get("service"), failure_reason="approach_route_failed"),
            )
            await self.cancel_proposal(
                customer_id,
                {
                    "terminal_status": "failed",
                    "failure_reason": "approach_route_failed",
                },
            )
            self.agent.set("service", None)
            self.agent.remove_assigned_customer()
            self.agent.status = TRANSPORT_WAITING
            self.agent.set_available()
            self.set_next_state(TRANSPORT_WAITING)
            return

        except AlreadyInDestination:
            # Event: movement_completed
            self.agent.events_store.emit(
                event_type="movement_completed",
                details=dict(self.agent.get("service"), phase="approach", distance_m=float(self.agent.last_route_distance)),
            )
            await self.inform_customer(
                customer_id=customer_id, status=TRANSPORT_IN_CUSTOMER_PLACE
            )
            self.agent.status = TRANSPORT_ARRIVED_AT_CUSTOMER
            self.set_next_state(TRANSPORT_ARRIVED_AT_CUSTOMER)
            return
        except Exception as e:
            logger.error(
                "Unexpected error in transport [{}]: {}".format(self.agent.name, e)
            )
            # Event: service_failed
            self.agent.events_store.emit(
                event_type="service_failed",
                details=dict(self.agent.get("service"), failure_reason="approach_unexpected_error"),
            )
            await self.cancel_proposal(
                customer_id,
                {
                    "terminal_status": "failed",
                    "failure_reason": "approach_unexpected_error",
                },
            )
            self.agent.set("service", None)
            self.agent.remove_assigned_customer()
            self.agent.status = TRANSPORT_WAITING
            self.agent.set_available()
            self.set_next_state(TRANSPORT_WAITING)
            return


class TaxiArrivedAtCustomerState(TaxiStrategyBehaviour):
    """
    Wait for the customer to board after Taxi pickup arrival.

    The Taxi remains at the pickup location until it receives a message that
    matches the active service.

    ``CUSTOMER_IN_TRANSPORT`` starts passenger service: the customer is moved
    from assigned-customer state into current-customer state,
    ``service_started`` is emitted, and route-based movement to the customer's
    destination begins.

    A matching CANCEL_PERFORMATIVE fails the service at pickup and restores the
    Taxi to waiting.
    """

    async def on_start(self):
        """
        Enter pickup waiting and mark the Taxi as arrived at the customer.
        """
        await super().on_start()
        self.agent.status = TRANSPORT_ARRIVED_AT_CUSTOMER

    async def run(self):
        """
        Process customer boarding or cancellation at the pickup point.

        INFORM_PERFORMATIVE with ``CUSTOMER_IN_TRANSPORT``:

        - transfers the customer into onboard state;
        - emits ``service_started``;
        - clears the pre-pickup assignment;
        - plans movement to the service destination (its ``movement_completed``
          is emitted on arrival, in ``TaxiMovingToCustomerDestState``).

        Successful planning advances to
        ``TRANSPORT_MOVING_TO_DESTINATION``.

        If the Taxi is already at the customer destination, a zero-distance
        service movement is completed immediately and the FSM advances directly to
        ``TRANSPORT_ARRIVED_AT_DESTINATION``.

        Route failure or an unexpected error emits ``service_failed`` and returns
        the Taxi to waiting.

        A matching CANCEL_PERFORMATIVE fails the service with
        ``customer_cancelled_at_pickup`` and clears customer state.
        """
        msg = await self.receive(timeout=60)

        if not msg:
            self.set_next_state(TRANSPORT_ARRIVED_AT_CUSTOMER)
            return
        content = json.loads(msg.body)
        performative = msg.get_metadata("performative")

        # Messages about another service are old messages.
        if content.get("service_id") != self.agent.get("service")["service_id"]:
            logger.warning(
                "Agent[{}]: Ignoring stale message at customer pickup.".format(
                    self.agent.name
                )
            )
            self.set_next_state(TRANSPORT_ARRIVED_AT_CUSTOMER)
            return

        if performative == INFORM_PERFORMATIVE:
            if "status" in content:
                status = content["status"]

                if status == CUSTOMER_IN_TRANSPORT:

                    customers = self.get("assigned_customer")
                    customer_id = next(iter(customers.items()))[0]
                    dest = next(iter(customers.items()))[1]["destination"]

                    try:
                        logger.debug(
                            "Agent[{}]: Customer [{}] in transport.".format(self.agent.name, customer_id)
                        )

                        self.agent.add_customer_in_transport(
                            customer_id=customer_id, dest=dest,
                            service_id=self.agent.get("service")["service_id"],
                        )

                        # Event: service_started
                        self.agent.events_store.emit(
                            event_type="service_started",
                            details=dict(self.agent.get("service")),
                        )

                        await self.unassigned_taxicustomer()

                        logger.info(
                            "Agent[{}]: The agent on route to [{}] destination.".format(self.agent.name, customer_id)
                        )

                        await self.agent.move_to(dest)

                        self.agent.status = TRANSPORT_MOVING_TO_DESTINATION
                        self.set_next_state(TRANSPORT_MOVING_TO_DESTINATION)

                    except PathRequestException:
                        # Event: service_failed
                        self.agent.events_store.emit(
                            event_type="service_failed",
                            details=dict(self.agent.get("service"), failure_reason="service_route_failed"),
                        )
                        await self.cancel_customer(
                            customer_id=customer_id,
                            data={
                                "terminal_status": "failed",
                                "failure_reason": "service_route_failed",
                            },
                        )
                        self.agent.set("service", None)

                        if customer_id in self.agent.get("current_customer"):
                            self.agent.remove_customer_in_transport(customer_id)

                        self.agent.status = TRANSPORT_WAITING
                        self.agent.set_available()
                        self.set_next_state(TRANSPORT_WAITING)
                        return

                    except AlreadyInDestination:
                        # Event: movement_completed
                        self.agent.events_store.emit(
                            event_type="movement_completed",
                            details=dict(self.agent.get("service"), phase="service", distance_m=0.0),
                        )
                        await self.inform_customer(
                            customer_id=customer_id, status=CUSTOMER_IN_DEST
                        )
                        self.agent.status = TRANSPORT_ARRIVED_AT_DESTINATION
                        self.set_next_state(TRANSPORT_ARRIVED_AT_DESTINATION)
                        return

                    except Exception as e:
                        logger.error(
                            "Unexpected error in transport [{}]: {}".format(
                                self.agent.name, e
                            )
                        )
                        # Event: service_failed
                        self.agent.events_store.emit(
                            event_type="service_failed",
                            details=dict(self.agent.get("service"), failure_reason="service_unexpected_error"),
                        )
                        await self.cancel_customer(
                            customer_id=customer_id,
                            data={
                                "terminal_status": "failed",
                                "failure_reason": "service_unexpected_error",
                            },
                        )

                        if customer_id in self.agent.get("current_customer"):
                            self.agent.remove_customer_in_transport(customer_id)

                        self.agent.set("service", None)
                        self.agent.status = TRANSPORT_WAITING
                        self.agent.set_available()
                        self.set_next_state(TRANSPORT_WAITING)
                        return
                else:
                    logger.warning(
                        "Agent[{}]: Unexpected INFORM status [{}] ignored.".format(
                            self.agent.name, status
                        )
                    )
                    self.set_next_state(TRANSPORT_ARRIVED_AT_CUSTOMER)
                    return
            else:
                logger.warning(
                    "Agent[{}]: INFORM without status ignored.".format(
                        self.agent.name
                    )
                )
                self.set_next_state(TRANSPORT_ARRIVED_AT_CUSTOMER)
                return

        elif performative == CANCEL_PERFORMATIVE:
            # Event: service_failed
            self.agent.events_store.emit(
                event_type="service_failed",
                details=dict(self.agent.get("service"), failure_reason="customer_cancelled_at_pickup"),
            )
            self.agent.set("service", None)

            if self.agent.get("assigned_customer"):
                self.agent.remove_assigned_customer()

            current_customers = self.agent.get("current_customer")

            for customer_id in list(current_customers.keys()):
                self.agent.remove_customer_in_transport(customer_id)

            self.agent.status = TRANSPORT_WAITING
            self.agent.set_available()
            self.set_next_state(TRANSPORT_WAITING)

            return
        else:
            self.agent.status = TRANSPORT_ARRIVED_AT_CUSTOMER
            self.set_next_state(TRANSPORT_ARRIVED_AT_CUSTOMER)
            return


class TaxiMovingToCustomerDestState(TaxiStrategyBehaviour):
    """
    Monitor passenger transport from pickup origin to service destination.

    MovableMixin performs physical position updates. This FSM state polls
    destination completion while the customer remains onboard.

    Confirmed arrival emits the ``phase="service"`` ``movement_completed``
    event with the route distance and informs the customer with
    ``CUSTOMER_IN_DEST``.

    The Taxi then waits in ``TRANSPORT_ARRIVED_AT_DESTINATION`` for the
    customer's explicit completion confirmation.
    """
    async def on_start(self):
        """
        Enter passenger-trip monitoring and mark the Taxi as moving to destination.
        """
        await super().on_start()
        self.agent.status = TRANSPORT_MOVING_TO_DESTINATION


    async def run(self):
        """
        Monitor service movement until destination or failure.

        While physical movement remains incomplete, the state sleeps for one
        second and remains active.

        Arrival emits the ``service`` movement and informs the customer that
        the destination has been reached.

        Route or unexpected service errors emit ``service_failed``, cancel the
        customer interaction, remove onboard state, restore Taxi availability, and
        return to waiting.

        An AlreadyInDestination path emits the ``service`` movement with the
        last route distance.
        """
        customers = self.get("current_customer")
        customer_id = next(iter(customers.items()))[0]

        try:

            if not self.agent.is_in_destination():
                await asyncio.sleep(1)
                self.set_next_state(TRANSPORT_MOVING_TO_DESTINATION)
            else:
                logger.info(
                    "Agent[{}]: The agent has arrived to destination. Status: {}".format(
                        self.agent.agent_id, self.agent.status
                    )
                )

                # Event: movement_completed
                self.agent.events_store.emit(
                    event_type="movement_completed",
                    details=dict(self.agent.get("service"), phase="service", distance_m=float(self.agent.last_route_distance)),
                )
                await self.inform_customer(
                    customer_id=customer_id, status=CUSTOMER_IN_DEST
                )
                self.agent.status = TRANSPORT_ARRIVED_AT_DESTINATION
                self.set_next_state(TRANSPORT_ARRIVED_AT_DESTINATION)

        except PathRequestException:
            logger.error(
                "Agent[{}]: The agent could not get a path to customer [{}]. Cancelling...".format(
                    self.agent.name, customer_id
                )
            )
            # Event: service_failed
            self.agent.events_store.emit(
                event_type="service_failed",
                details=dict(self.agent.get("service"), failure_reason="service_route_failed"),
            )
            await self.cancel_customer(
                customer_id=customer_id,
                data={
                    "terminal_status": "failed",
                    "failure_reason": "service_route_failed",
                },
            )
            self.agent.set("service", None)

            if customer_id in self.agent.get("current_customer"):
                self.agent.remove_customer_in_transport(customer_id)

            self.agent.status = TRANSPORT_WAITING
            self.agent.set_available()
            self.set_next_state(TRANSPORT_WAITING)
            return

        except AlreadyInDestination:
            # Event: movement_completed
            self.agent.events_store.emit(
                event_type="movement_completed",
                details=dict(self.agent.get("service"), phase="service", distance_m=float(self.agent.last_route_distance)),
            )
            await self.inform_customer(
                customer_id=customer_id, status=CUSTOMER_IN_DEST
            )
            self.agent.status = TRANSPORT_ARRIVED_AT_DESTINATION
            self.set_next_state(TRANSPORT_ARRIVED_AT_DESTINATION)
            return

        except Exception as e:
            logger.error(
                "Unexpected error in transport [{}]: {}".format(
                    self.agent.name, e
                )
            )

            # Event: service_failed
            self.agent.events_store.emit(
                event_type="service_failed",
                details=dict(self.agent.get("service"), failure_reason="service_unexpected_error"),
            )
            await self.cancel_customer(
                customer_id=customer_id,
                data={
                    "terminal_status": "failed",
                    "failure_reason": "service_unexpected_error",
                },
            )
            self.agent.set("service", None)

            if customer_id in self.agent.get("current_customer"):
                self.agent.remove_customer_in_transport(customer_id)

            self.agent.status = TRANSPORT_WAITING
            self.agent.set_available()
            self.set_next_state(TRANSPORT_WAITING)
            return

class TaxiArrivedAtCustomerDestState(TaxiStrategyBehaviour):
    """
    Wait for customer confirmation after physical arrival at destination.

    Taxi arrival alone does not complete the service: the customer emits
    ``service_completed``.

    When an INFORM_PERFORMATIVE about the current service confirms
    ``CUSTOMER_IN_DEST``, the Taxi removes the onboard customer, increments its
    completed-assignment counter, and remains busy while entering the return
    phase.

    A matching cancellation before completion instead emits
    ``service_failed`` and returns directly to normal waiting.
    """
    async def on_start(self):
        """
        Enter destination-confirmation waiting and mark physical Taxi arrival.
        """
        await super().on_start()
        self.agent.status = TRANSPORT_ARRIVED_AT_DESTINATION

    async def run(self):
        """
        Resolve the customer-side terminal service message.

        INFORM_PERFORMATIVE with ``CUSTOMER_IN_DEST`` emits nothing: the
        customer already emitted ``service_completed``.

        The onboard customer is removed, the completed-assignment counter is
        incremented, and the Taxi enters ``TRANSPORT_WAITING_FOR_RETURN`` while
        remaining unavailable.

        Matching cancellation emits ``service_failed`` with
        ``customer_cancelled_at_destination`` and restores normal Taxi
        availability.

        Stale service messages and timeouts keep the Taxi in the destination state.
        """
        customers = self.get("current_customer")
        customer_id = next(iter(customers.items()))[0]

        msg = await self.receive(timeout=60)

        if not msg:
            self.set_next_state(TRANSPORT_ARRIVED_AT_DESTINATION)
            return
        else:
            content = json.loads(msg.body)
            performative = msg.get_metadata("performative")

            # Messages about another service are old messages.
            if content.get("service_id") != self.agent.get("service")["service_id"]:
                logger.warning(
                    "Agent[{}]: Ignoring stale message at service completion.".format(
                        self.agent.name
                    )
                )
                self.set_next_state(TRANSPORT_ARRIVED_AT_DESTINATION)
                return

            if performative == INFORM_PERFORMATIVE:
                if "status" in content:
                    status = content["status"]

                    if status == CUSTOMER_IN_DEST:

                        # The customer emits service_completed. The Taxi keeps
                        # ``service`` until its return movement is emitted.
                        self.agent.remove_customer_in_transport(customer_id)

                        self.agent.increment_completed_assignments()
                        self.agent.status = TRANSPORT_WAITING_FOR_RETURN
                        self.agent.set_busy()

                        logger.debug(
                            "Agent[{}]: The agent has completed the service for customer [{}].".format(
                                self.agent.agent_id, customer_id
                            )
                        )
                        self.set_next_state(TRANSPORT_WAITING_FOR_RETURN)
                        return
                    else:
                        logger.warning(
                            "Agent[{}]: Unexpected INFORM status [{}] ignored.".format(
                                self.agent.name, status
                            )
                        )
                        self.set_next_state(TRANSPORT_ARRIVED_AT_DESTINATION)
                        return
                else:
                    logger.warning(
                        "Agent[{}]: INFORM without status ignored.".format(
                            self.agent.name
                        )
                    )
                    self.set_next_state(TRANSPORT_ARRIVED_AT_DESTINATION)
                    return

            elif performative == CANCEL_PERFORMATIVE:
                # Event: service_failed
                self.agent.events_store.emit(
                    event_type="service_failed",
                    details=dict(self.agent.get("service"), failure_reason="customer_cancelled_at_destination"),
                )
                self.agent.set("service", None)

                if customer_id in self.agent.get("current_customer"):
                    self.agent.remove_customer_in_transport(customer_id)

                self.agent.status = TRANSPORT_WAITING
                self.agent.set_available()
                self.set_next_state(TRANSPORT_WAITING)

                return
            else:
                self.set_next_state(TRANSPORT_ARRIVED_AT_DESTINATION)
                return

class TaxiWaitingForReturnState(TaxiStrategyBehaviour):
    """
    Obtain and start movement toward a FleetManager-assigned Taxi return point.

    The Taxi remains busy and unavailable for customer assignment while this
    state is active.

    If no return point is already stored, a ``taxi_return`` request is sent to
    the Taxi's registered FleetManager. INFORM_PERFORMATIVE responses are
    accepted only when they contain the matching ``request_type`` and a
    ``return_position``.

    Once a return point is available, route movement is started; its
    ``phase="auxiliary"`` movement is emitted on arrival.

    The identifiers of the completed service are kept until the return
    finishes, so the auxiliary movement carries them.
    """

    async def on_start(self):
        """
        Enter return-point resolution and reset the local request-attempt flag.
        """
        await super().on_start()

        self.agent.status = TRANSPORT_WAITING_FOR_RETURN
        self.return_requested = False

    async def run(self):
        """
        Resolve a Taxi return point and start auxiliary return movement.

        A previously stored return position advances immediately to
        ``TRANSPORT_MOVING_TO_RETURN``.

        Otherwise, the FleetManager is queried at most once per receive cycle.
        Timeout or invalid responses reset the request flag and keep the Taxi in
        return-point waiting.

        A valid point is stored and passed to ``move_to()``. Successful route
        planning advances to movement monitoring.

        When the Taxi is already at the assigned return point, an explicit
        zero-distance auxiliary movement is emitted, the service identifiers are
        cleared, the return point is removed, and the Taxi becomes available.

        Route-resolution errors clear the unusable return point and retry
        FleetManager resolution without failing the already completed customer
        service.
        """
        if self.agent.get_return_position():
            self.set_next_state(TRANSPORT_MOVING_TO_RETURN)
            return

        if not self.return_requested:
            await self.request_return_position()
            self.return_requested = True

        msg = await self.receive(timeout=5)

        if not msg:
            self.return_requested = False
            self.set_next_state(TRANSPORT_WAITING_FOR_RETURN)
            return

        performative = msg.get_metadata("performative")

        if performative != INFORM_PERFORMATIVE:
            self.set_next_state(TRANSPORT_WAITING_FOR_RETURN)
            return

        try:
            content = json.loads(msg.body)

        except (json.JSONDecodeError, TypeError):
            logger.warning(
                "Agent[{}]: Invalid return point response.".format(
                    self.agent.name
                )
            )

            self.return_requested = False
            self.set_next_state(TRANSPORT_WAITING_FOR_RETURN)
            return

        if content.get("request_type") != "taxi_return":
            self.set_next_state(TRANSPORT_WAITING_FOR_RETURN)
            return

        return_position = content.get("return_position")

        if return_position is None:
            self.return_requested = False
            self.set_next_state(TRANSPORT_WAITING_FOR_RETURN)
            return

        self.agent.set_return_position(
            return_position
        )

        logger.info(
            "Agent[{}]: Return position received: {}".format(
                self.agent.name,
                return_position
            )
        )

        try:
            await self.agent.move_to(return_position)

            self.agent.status = TRANSPORT_MOVING_TO_RETURN
            self.set_next_state(
                TRANSPORT_MOVING_TO_RETURN
            )
            return

        except AlreadyInDestination:
            logger.info(
                "Agent[{}]: The taxi is already at the return point {}.".format(
                    self.agent.name,
                    return_position
                )
            )

            # Event: movement_completed
            self.agent.events_store.emit(
                event_type="movement_completed",
                details=dict(self.agent.get("service"), phase="auxiliary", distance_m=0.0),
            )
            self.agent.set("service", None)
            self.agent.clear_return_position()
            self.agent.status = TRANSPORT_WAITING
            self.agent.set_available()
            self.set_next_state(TRANSPORT_WAITING)
            return

        except PathRequestException:
            logger.error(
                "Agent[{}]: The taxi could not get a path to return point {}.".format(
                    self.agent.name,
                    return_position
                )
            )

            self.agent.clear_return_position()

            self.return_requested = False

            self.agent.status = TRANSPORT_WAITING_FOR_RETURN

            self.set_next_state(
                TRANSPORT_WAITING_FOR_RETURN
            )
            return

        except Exception as e:
            logger.error(
                "Unexpected error returning taxi [{}]: {}".format(
                    self.agent.name,
                    e
                )
            )

            self.agent.clear_return_position()
            self.return_requested = False
            self.agent.status = TRANSPORT_WAITING_FOR_RETURN

            self.set_next_state(TRANSPORT_WAITING_FOR_RETURN)
            return


class TaxiMovingToReturnState(TaxiStrategyBehaviour):
    """
    Monitor auxiliary movement toward the FleetManager-assigned return point.

    The Taxi remains unavailable while MovableMixin performs physical return
    movement.

    Arrival emits the auxiliary movement, clears the service identifiers and
    the return position, restores normal Taxi availability, and transitions to
    ``TRANSPORT_WAITING``.

    If the return position disappears before arrival, no movement is emitted
    and the FSM returns to return-point resolution.
    """

    async def on_start(self):
        """
        Enter return movement monitoring and mark the Taxi as moving to return.
        """
        await super().on_start()

        self.agent.status = TRANSPORT_MOVING_TO_RETURN

    async def run(self):
        """
        Monitor auxiliary Taxi return movement until completion.

        Missing return-point state returns to ``TRANSPORT_WAITING_FOR_RETURN``
        without emitting a movement.

        While physical movement continues, the state sleeps for one second and
        remains active.

        Confirmed arrival emits the auxiliary ``movement_completed``, clears the
        service identifiers and the return position, marks the Taxi available,
        and returns the FSM to ``TRANSPORT_WAITING``.
        """
        return_position = self.agent.get_return_position()

        if return_position is None:
            logger.warning(
                "Agent[{}]: No return position available while returning.".format(
                    self.agent.name
                )
            )

            self.agent.status = TRANSPORT_WAITING_FOR_RETURN

            self.set_next_state(
                TRANSPORT_WAITING_FOR_RETURN
            )
            return

        if not self.agent.is_in_destination():

            await asyncio.sleep(1)

            self.set_next_state(
                TRANSPORT_MOVING_TO_RETURN
            )
            return

        logger.info(
            "Agent[{}]: The taxi has arrived at return point {}.".format(
                self.agent.name,
                return_position
            )
        )

        # Event: movement_completed
        self.agent.events_store.emit(
            event_type="movement_completed",
            details=dict(self.agent.get("service"), phase="auxiliary", distance_m=float(self.agent.last_route_distance)),
        )
        self.agent.set("service", None)
        self.agent.clear_return_position()

        self.agent.status = TRANSPORT_WAITING
        self.agent.set_available()

        self.set_next_state(
            TRANSPORT_WAITING
        )
        return


class FSMTaxiBehaviour(FSMSimfleetBehaviour):
    """
    Finite-state operational strategy for TaxiAgent.

    The FSM implements one complete Taxi service cycle:

    ``TRANSPORT_WAITING``
        Receive customer requests.

    ``TRANSPORT_WAITING_FOR_APPROVAL``
        Resolve the answer to the Taxi proposal.

    ``TRANSPORT_MOVING_TO_CUSTOMER``
        Monitor approach movement to pickup.

    ``TRANSPORT_ARRIVED_AT_CUSTOMER``
        Wait for customer boarding.

    ``TRANSPORT_MOVING_TO_DESTINATION``
        Monitor passenger-service movement.

    ``TRANSPORT_ARRIVED_AT_DESTINATION``
        Wait for explicit customer completion confirmation.

    ``TRANSPORT_WAITING_FOR_RETURN``
        Resolve a FleetManager-assigned return point.

    ``TRANSPORT_MOVING_TO_RETURN``
        Complete auxiliary return movement before becoming available again.

    Service failures before completion recover directly to
    ``TRANSPORT_WAITING``. Successful services pass through the return cycle
    before the Taxi becomes available for a new assignment.

    Generic FSM lifecycle instrumentation is inherited from
    FSMSimfleetBehaviour.
    """

    def setup(self):
        """
        Register Taxi FSM states and all permitted transitions.
        """

        # Add states to the FSM
        self.add_state(TRANSPORT_WAITING, TaxiWaitingState(), initial=True)
        self.add_state(TRANSPORT_WAITING_FOR_APPROVAL, TaxiWaitingForApprovalState())
        self.add_state(TRANSPORT_MOVING_TO_CUSTOMER, TaxiMovingToCustomerState())
        self.add_state(TRANSPORT_ARRIVED_AT_CUSTOMER, TaxiArrivedAtCustomerState())
        self.add_state(TRANSPORT_MOVING_TO_DESTINATION, TaxiMovingToCustomerDestState())
        self.add_state(TRANSPORT_ARRIVED_AT_DESTINATION, TaxiArrivedAtCustomerDestState())
        self.add_state(TRANSPORT_WAITING_FOR_RETURN, TaxiWaitingForReturnState())
        self.add_state(TRANSPORT_MOVING_TO_RETURN, TaxiMovingToReturnState())

        # Define transitions between states

        # Transitions related to the 'Waiting' state
        self.add_transition(TRANSPORT_WAITING, TRANSPORT_WAITING)  # Remains in waiting if no new action
        self.add_transition(TRANSPORT_WAITING, TRANSPORT_WAITING_FOR_APPROVAL)  # When a customer accepts a proposal

        # Transitions from 'Waiting For Approval' state
        self.add_transition(TRANSPORT_WAITING_FOR_APPROVAL, TRANSPORT_WAITING_FOR_APPROVAL)  # Keep waiting for approval
        self.add_transition(TRANSPORT_WAITING_FOR_APPROVAL, TRANSPORT_WAITING)  # If the proposal is refused
        self.add_transition(TRANSPORT_WAITING_FOR_APPROVAL, TRANSPORT_MOVING_TO_CUSTOMER)  # If the customer accepts
        self.add_transition(TRANSPORT_WAITING_FOR_APPROVAL, TRANSPORT_ARRIVED_AT_CUSTOMER)  # Direct arrival scenario

        # Transitions from 'Moving To Customer' state
        self.add_transition(TRANSPORT_MOVING_TO_CUSTOMER, TRANSPORT_MOVING_TO_CUSTOMER)  # Still moving
        self.add_transition(TRANSPORT_MOVING_TO_CUSTOMER, TRANSPORT_WAITING)  # Encounter an issue, go back to waiting
        self.add_transition(TRANSPORT_MOVING_TO_CUSTOMER, TRANSPORT_ARRIVED_AT_CUSTOMER)  # Successfully arrive

        # Transitions from 'Arrived At Customer' state
        self.add_transition(TRANSPORT_ARRIVED_AT_CUSTOMER, TRANSPORT_ARRIVED_AT_CUSTOMER)  # Waiting at customer's location
        self.add_transition(TRANSPORT_ARRIVED_AT_CUSTOMER, TRANSPORT_MOVING_TO_DESTINATION)  # Begin journey to destination
        self.add_transition(TRANSPORT_ARRIVED_AT_CUSTOMER, TRANSPORT_ARRIVED_AT_DESTINATION)  # Direct destination arrival
        self.add_transition(TRANSPORT_ARRIVED_AT_CUSTOMER, TRANSPORT_WAITING)  # Cancel and return to waiting

        # Transitions from 'Moving To Destination' state
        self.add_transition(TRANSPORT_MOVING_TO_DESTINATION, TRANSPORT_MOVING_TO_DESTINATION)  # Still moving to destination
        self.add_transition(TRANSPORT_MOVING_TO_DESTINATION, TRANSPORT_WAITING)  # An issue encountered, return to waiting
        self.add_transition(TRANSPORT_MOVING_TO_DESTINATION, TRANSPORT_ARRIVED_AT_DESTINATION)  # Arrival at destination

        # Transitions from 'Arrived At Destination' state
        self.add_transition(TRANSPORT_ARRIVED_AT_DESTINATION, TRANSPORT_ARRIVED_AT_DESTINATION)  # Stay at destination
        self.add_transition(TRANSPORT_ARRIVED_AT_DESTINATION, TRANSPORT_WAITING)  # Drop customer and return to waiting
        self.add_transition(TRANSPORT_ARRIVED_AT_DESTINATION, TRANSPORT_WAITING_FOR_RETURN)
        self.add_transition(TRANSPORT_WAITING_FOR_RETURN, TRANSPORT_WAITING_FOR_RETURN)
        self.add_transition(TRANSPORT_WAITING_FOR_RETURN, TRANSPORT_MOVING_TO_RETURN)
        self.add_transition(TRANSPORT_WAITING_FOR_RETURN, TRANSPORT_WAITING)
        self.add_transition(TRANSPORT_MOVING_TO_RETURN, TRANSPORT_MOVING_TO_RETURN)
        self.add_transition(TRANSPORT_MOVING_TO_RETURN, TRANSPORT_WAITING_FOR_RETURN)
        self.add_transition(TRANSPORT_MOVING_TO_RETURN, TRANSPORT_WAITING)

        # Additional transitions for customer movement and destination states
        self.add_transition(TRANSPORT_MOVING_TO_CUSTOMER, TRANSPORT_MOVING_TO_CUSTOMER)  # Still en route to customer
        self.add_transition(TRANSPORT_MOVING_TO_CUSTOMER, TRANSPORT_WAITING)  # Return to waiting if issue arises
