import asyncio
import json
from spade.message import Message
from spade.template import Template

from simfleet.communications.protocol import (
    REQUEST_PROTOCOL,
    TRAVEL_PROTOCOL,
    INFORM_PERFORMATIVE,
    QUERY_PROTOCOL,
)
from simfleet.utils.status import CUSTOMER_LOCATION
from simfleet.common.lib.vehicles.models.vehicle import VehicleAgent

class TransportAgent(VehicleAgent):
    """
        TransportAgent is responsible for handling transport-related tasks, such as managing customer assignments,
        sending updates about travel status.
        It extends the VehicleAgent to include functionalities for managing current customers and service stations.

        Attributes:
            current_customer (dict): Stores information about the current assigned customer.
            num_assignments (int): Tracks the current number of active assignments.
            completed_assignments (int): Tracks the accumulated number of assignments received.
            transport_type (str): Represents the type of transport (e.g., bus, taxi).
            customer_in_transport_event (asyncio.Event): Event that tracks when a customer boards the transport.
        """

    # Icon category used when the scenario does not give one
    default_icon = "default"

    def __init__(self, agentjid, password):
        super().__init__(agentjid=agentjid, password=password)
        self.set("assigned_customer", {})
        self.set("current_customer", {})
        self.num_assignments = 0
        self.completed_assignments = 0

        # Customer in transport event
        self.customer_in_transport_event = asyncio.Event()

        def customer_in_transport_callback(old, new):
            # if event flag is False and new is None
            if not self.customer_in_transport_event.is_set() and new is None:
                # Sets event flag to True, all coroutines waiting for it are awakened
                self.customer_in_transport_event.set()

        self.customer_in_transport_callback = customer_in_transport_callback


    async def setup(self):
        await super().setup()


    def run_strategy(self):
        """
        Sets the strategy for the transport agent.

        Args:
            strategy_class (TransportStrategyBehaviour): The class to be used. Must inherit from `TransportStrategyBehaviour`.
        """
        if not self.running_strategy:
            template1 = Template()
            template1.set_metadata("protocol", REQUEST_PROTOCOL)
            template2 = Template()
            template2.set_metadata("protocol", QUERY_PROTOCOL)
            self.add_behaviour(self.strategy(), template1 | template2)
            self.running_strategy = True

    async def inform_customer_moving(self, customer_id, status, data=None):
        """
        Sends a message to the customer to inform them of the transport's movement.

        Args:
            customer_id (str): The ID of the customer.
            status (int): The new status code.
            data (dict, optional): Additional movement-related information.
        """
        if data is None:
            data = {}
        msg = Message()
        msg.to = customer_id
        msg.set_metadata("protocol", TRAVEL_PROTOCOL)
        msg.set_metadata("performative", INFORM_PERFORMATIVE)
        data["status"] = status
        msg.body = json.dumps(data)
        await self.send(msg)

    def increment_completed_assignments(self):
        self.completed_assignments += 1

    def get_completed_assignments(self):
        return self.completed_assignments

    def get_presence_status(self):
        status = super().get_presence_status()

        status["a"] = self.completed_assignments

        return status


    def add_customer_in_transport(self, customer_id, origin=None, dest=None, *, service_id, boarding_key=None):
        """
            Adds a customer to the current transport and tracks their origin and destination.

            Args:
                customer_id (str): The ID of the customer.
                origin (list, optional): The starting point of the customer.
                dest (list, optional): The destination of the customer.
                service_id (str): Canonical passenger service identifier.
                boarding_key (str, optional): Identifier of the current boarding.
        """
        if customer_id is not str:
            customer_id = str(customer_id)

        if not isinstance(service_id, str) or not service_id:
            raise ValueError("An onboard customer requires a service_id.")
        self.get("current_customer")[str(customer_id)] = {
            "origin": origin, "dest": dest,
            "service_id": service_id, "boarding_key": boarding_key,
        }

        self.num_assignments += 1

    def remove_customer_in_transport(self, customer_id):
        """
            Removes a customer from the current transport.

            Args:
                customer_id (str): The ID of the customer to remove.
        """
        if customer_id is not str:
            customer_id = str(customer_id)

        del self.get("current_customer")[customer_id]

        self.num_assignments -= 1

    def add_assigned_customer(self, customer_id, origin=None, dest=None):
        customers = self.get("assigned_customer")

        customers[str(customer_id)] = {
            "origin": origin,
            "destination": dest
        }

        self.set("assigned_customer", customers)

    def remove_assigned_customer(self):
        self.set("assigned_customer", {})

    async def set_position(self, coords=None):
        """
        Sets the transport's position and updates customers with the new location.

        Args:
            coords (list, optional): Coordinates to set as the new position.
        """

        await super().set_position(coords)
        self.set("current_pos", coords)

        # Snapshot the position and each passenger identity before network I/O.
        # A later boarding must not relabel an already prepared position update.
        updates = [
            (key, {"location": coords, "service_id": item["service_id"],
                   "boarding_key": item["boarding_key"]})
            for key, item in self.get("current_customer").items()
        ]
        for key, data in updates:
            await self.inform_customer_moving(
                customer_id=key, status=CUSTOMER_LOCATION, data=data
            )

    def to_json(self):
        data = super().to_json()

        data.update({
            "assignments": self.num_assignments,
        })
        return data


