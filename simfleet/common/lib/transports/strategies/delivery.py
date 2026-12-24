import asyncio
import json

from loguru import logger
from spade.behaviour import State
from spade.message import Message

from simfleet.utils.abstractstrategies import FSMSimfleetBehaviour

from simfleet.communications.protocol import (
    REQUEST_PROTOCOL,
    REQUEST_PERFORMATIVE,
    PROPOSE_PERFORMATIVE,
    INFORM_PERFORMATIVE,
    CANCEL_PERFORMATIVE,
    ACCEPT_PERFORMATIVE,
    REFUSE_PERFORMATIVE,
)

from simfleet.utils.helpers import (
    PathRequestException,
    AlreadyInDestination,
)

from simfleet.utils.status import (
    TRANSPORT_WAITING,
    TRANSPORT_WAITING_FOR_APPROVAL,
    TRANSPORT_MOVING_TO_CUSTOMER,
    TRANSPORT_ARRIVED_AT_CUSTOMER,
    TRANSPORT_IN_CUSTOMER_PLACE,
    TRANSPORT_MOVING_TO_DESTINATION,
    TRANSPORT_ARRIVED_AT_DESTINATION,
    CUSTOMER_IN_TRANSPORT,
    CUSTOMER_IN_DEST,
)


# ==================================================================
# ---------------------- Strategy Behaviour ------------------------
# ==================================================================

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


class DeliveryWaitingState(DeliveryStrategyBehaviour):
    """
    Idle and proposal-entry state of the Delivery transport FSM.

    The Delivery transport remains available for new service requests and waits for incoming
    REQUEST_PROTOCOL messages.

    A REQUEST_PERFORMATIVE stores the identifiers of the requested service in
    the agent, a PROPOSE_PERFORMATIVE response is sent to the customer, and
    the FSM advances to ``TRANSPORT_WAITING_FOR_APPROVAL``.

    Unsupported or absent messages keep the Delivery transport in ``TRANSPORT_WAITING``.
    """
    async def on_start(self):
        """
        Enter the idle Delivery state and mark the transport as waiting.
        """
        await super().on_start()
        self.agent.status = TRANSPORT_WAITING

    async def run(self):
        """
        Wait for and validate one new Delivery service request.

        A REQUEST_PERFORMATIVE stores the identifiers of the requested service
        in the agent (``service``) and receives a Delivery transport PROPOSE_PERFORMATIVE
        containing them.

        The Delivery transport then waits for customer approval. Missing messages and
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
                "modality": "delivery",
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


class DeliveryWaitingForApprovalState(DeliveryStrategyBehaviour):
    """
    Resolve the customer response to a pending Delivery proposal.

    An ACCEPT_PERFORMATIVE for the proposed service emits
    ``service_assigned``, binds the customer to the Delivery transport, and starts the
    approach movement toward the pickup origin.

    A REFUSE_PERFORMATIVE forgets the proposed service and returns the Delivery transport
    to waiting.

    Responses about another service are old messages: they are ignored and
    keep the Delivery transport waiting for the answer to the current proposal.
    """
    async def on_start(self):
        """
        Enter proposal resolution and mark the Delivery transport as waiting for approval.
        """
        await super().on_start()
        self.agent.status = TRANSPORT_WAITING_FOR_APPROVAL

    async def run(self):
        """
        Process acceptance or refusal of the current Delivery proposal.

        On acceptance the state:

        1. emits ``service_assigned``;
        2. informs the customer that approach movement is starting;
        3. binds the customer and marks the Delivery transport busy;
        4. requests a route to the customer origin.

        The approach ``movement_completed`` is emitted on arrival, in
        ``DeliveryMovingToCustomerState``.

        Successful route planning advances to
        ``TRANSPORT_MOVING_TO_CUSTOMER``.

        If the Delivery transport is already at the pickup origin, a zero-distance approach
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

                await self.assigned_customer(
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


class DeliveryMovingToCustomerState(DeliveryStrategyBehaviour):
    """
    Monitor Delivery approach movement toward the assigned customer.

    Physical movement is executed independently by MovableMixin's
    MovingBehaviour. This state monitors arrival and listens briefly for
    customer messages while the approach is in progress.

    A REFUSE_PERFORMATIVE about the current service represents cancellation
    before pickup. ``service_failed`` is emitted, the incomplete approach
    movement is not, assignment state is cleared, and the Delivery transport returns to
    waiting.

    When physical arrival is confirmed, the approach movement is emitted as
    ``movement_completed`` with the route distance and the customer is
    informed that the Delivery transport is at the pickup location.
    """
    async def on_start(self):
        """
        Enter approach monitoring and mark the Delivery transport as moving to the customer.
        """
        await super().on_start()
        self.agent.status = TRANSPORT_MOVING_TO_CUSTOMER
        logger.debug("{} in Transport Moving To Customer State".format(self.agent.jid))

    async def run(self):
        """
        Monitor approach movement until arrival or cancellation.

        While the Delivery transport has not reached the pickup origin, the state receives
        messages with a short timeout and otherwise remains in
        ``TRANSPORT_MOVING_TO_CUSTOMER``.

        A customer refusal about the current service emits ``service_failed``
        with ``customer_cancelled_before_pickup``; the incomplete approach
        movement is not emitted.

        Physical arrival emits the ``approach`` ``movement_completed`` with the
        route distance, informs the customer with ``TRANSPORT_IN_CUSTOMER_PLACE``,
        and advances to ``TRANSPORT_ARRIVED_AT_CUSTOMER``.

        Existing route and unexpected-error recovery returns the Delivery transport to waiting.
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


class DeliveryArrivedAtCustomerState(DeliveryStrategyBehaviour):
    """
    Wait for the customer to board after Delivery pickup arrival.

    The Delivery transport remains at the pickup location until it receives a message that
    matches the active service.

    ``CUSTOMER_IN_TRANSPORT`` starts passenger service: the customer is moved
    from assigned-customer state into current-customer state,
    ``service_started`` is emitted, and route-based movement to the customer's
    destination begins.

    A matching CANCEL_PERFORMATIVE fails the service at pickup and restores the
    Delivery to waiting.
    """

    async def on_start(self):
        """
        Enter pickup waiting and mark the Delivery transport as arrived at the customer.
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
          is emitted on arrival, in ``DeliveryMovingToCustomerDestState``).

        Successful planning advances to
        ``TRANSPORT_MOVING_TO_DESTINATION``.

        If the Delivery transport is already at the customer destination, a zero-distance
        service movement is completed immediately and the FSM advances directly to
        ``TRANSPORT_ARRIVED_AT_DESTINATION``.

        Route failure or an unexpected error emits ``service_failed`` and returns
        the Delivery transport to waiting.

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

                        await self.unassigned_customer()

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


class DeliveryMovingToCustomerDestState(DeliveryStrategyBehaviour):
    """
    Monitor passenger transport from pickup origin to service destination.

    MovableMixin performs physical position updates. This FSM state polls
    destination completion while the customer remains onboard.

    Confirmed arrival emits the ``phase="service"`` ``movement_completed``
    event with the route distance and informs the customer with
    ``CUSTOMER_IN_DEST``.

    The Delivery transport then waits in ``TRANSPORT_ARRIVED_AT_DESTINATION`` for the
    customer's explicit completion confirmation.
    """
    async def on_start(self):
        """
        Enter passenger-trip monitoring and mark the Delivery transport as moving to destination.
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
        customer interaction, remove onboard state, restore Delivery availability, and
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


class DeliveryArrivedAtCustomerDestState(DeliveryStrategyBehaviour):
    """
    Wait for customer confirmation after physical arrival at destination.

    Delivery arrival alone does not complete the service: the customer emits
    ``service_completed``.

    When an INFORM_PERFORMATIVE about the current service confirms
    ``CUSTOMER_IN_DEST``, the Delivery transport removes the onboard customer,
    forgets the service, increments its completed-assignment counter, becomes
    available and returns to waiting.

    A matching cancellation before completion instead emits
    ``service_failed`` and returns directly to normal waiting.
    """
    async def on_start(self):
        """
        Enter destination-confirmation waiting and mark physical Delivery arrival.
        """
        await super().on_start()
        self.agent.status = TRANSPORT_ARRIVED_AT_DESTINATION

    async def run(self):
        """
        Resolve the customer-side terminal service message.

        INFORM_PERFORMATIVE with ``CUSTOMER_IN_DEST`` emits nothing: the
        customer already emitted ``service_completed``.

        The onboard customer and the service are removed, the completed-assignment
        counter is incremented, and the Delivery transport becomes available and
        returns to ``TRANSPORT_WAITING``.

        Matching cancellation emits ``service_failed`` with
        ``customer_cancelled_at_destination`` and restores normal Delivery
        availability.

        Stale service messages and timeouts keep the Delivery transport in the destination state.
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

                        # The customer emits service_completed; Delivery has no return.
                        self.agent.remove_customer_in_transport(customer_id)
                        self.agent.set("service", None)

                        self.agent.increment_completed_assignments()
                        self.agent.status = TRANSPORT_WAITING
                        self.agent.set_available()

                        logger.debug(
                            "Agent[{}]: The agent has completed the service for customer [{}].".format(
                                self.agent.agent_id, customer_id
                            )
                        )
                        self.set_next_state(TRANSPORT_WAITING)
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



class FSMDeliveryBehaviour(FSMSimfleetBehaviour):
    """
    Finite-state operational strategy for Delivery transport agents.

    The FSM implements one complete Delivery service cycle:

    ``TRANSPORT_WAITING``
        Receive and validate new service requests.

    ``TRANSPORT_WAITING_FOR_APPROVAL``
        Resolve a pending proposal.

    ``TRANSPORT_MOVING_TO_CUSTOMER``
        Monitor approach movement to the service origin.

    ``TRANSPORT_ARRIVED_AT_CUSTOMER``
        Wait for service-start confirmation.

    ``TRANSPORT_MOVING_TO_DESTINATION``
        Monitor Delivery service movement.

    ``TRANSPORT_ARRIVED_AT_DESTINATION``
        Wait for explicit requester completion confirmation.

    Successful completion returns directly to ``TRANSPORT_WAITING`` and makes
    the Delivery transport available again. There is no Taxi-style return
    phase.

    Service failures similarly recover to ``TRANSPORT_WAITING`` after
    lifecycle and requester-state cleanup.

    Generic FSM lifecycle instrumentation is inherited from
    FSMSimfleetBehaviour.
    """

    def setup(self):
        """
        Register Delivery FSM states and permitted transitions.
        """

        # Add states to the FSM
        self.add_state(TRANSPORT_WAITING, DeliveryWaitingState(), initial=True)
        self.add_state(TRANSPORT_WAITING_FOR_APPROVAL, DeliveryWaitingForApprovalState())
        self.add_state(TRANSPORT_MOVING_TO_CUSTOMER, DeliveryMovingToCustomerState())
        self.add_state(TRANSPORT_ARRIVED_AT_CUSTOMER, DeliveryArrivedAtCustomerState())
        self.add_state(TRANSPORT_MOVING_TO_DESTINATION, DeliveryMovingToCustomerDestState())
        self.add_state(TRANSPORT_ARRIVED_AT_DESTINATION, DeliveryArrivedAtCustomerDestState())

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

        # Additional transitions for customer movement and destination states
        self.add_transition(TRANSPORT_MOVING_TO_CUSTOMER, TRANSPORT_MOVING_TO_CUSTOMER)  # Still en route to customer
        self.add_transition(TRANSPORT_MOVING_TO_CUSTOMER, TRANSPORT_WAITING)  # Return to waiting if issue arises
