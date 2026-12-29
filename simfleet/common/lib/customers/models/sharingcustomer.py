import json

from loguru import logger
from spade.behaviour import State
from spade.message import Message

from simfleet.common.lib.customers.models.pedestrian import PedestrianAgent
from simfleet.common.mixins.customer.sharing import SharingMixin
from simfleet.communications.protocol import (
    CANCEL_PERFORMATIVE,
    INFORM_PERFORMATIVE,
    REQUEST_PERFORMATIVE,
    REQUEST_PROTOCOL,
)
from simfleet.utils.status import CUSTOMER_IN_TRANSPORT

# Maximum distance (m) a sharing customer walks to a vehicle or a station, unless
# the scenario gives "max_walking_dist"
DEFAULT_MAX_WALKING_DIST = 600


class SharingCustomerAgent(SharingMixin, PedestrianAgent):
    """
    Customer for free-floating or station-based sharing services.

    SharingMixin keeps the sharing state (selected vehicle, stations, failure).
    The configured strategy decides how vehicles or stations are chosen, booked
    and used. The customer walks at most ``DEFAULT_MAX_WALKING_DIST`` metres
    unless the scenario gives another ``max_walking_dist``.
    """

    def __init__(self, agentjid, password):
        """
        Initialize the pedestrian infrastructure and the sharing state.

        Args:
            agentjid (str): XMPP JID used by the customer.
            password (str): XMPP authentication password.
        """
        PedestrianAgent.__init__(self, agentjid, password)
        self.max_walking_dist = DEFAULT_MAX_WALKING_DIST
        self._init_sharing_state()


class SharingCustomerStrategyBehaviour(State):
    """
    Common SPADE state for both sharing modalities.

    Concrete states declare ``METRICS_MODALITY`` and emit their events directly
    with ``self.agent.events_store.emit``. This class adds the messages and
    failure records that Sharing and Station Sharing use.

    The vehicle emits ``service_started``.
    """

    async def on_start(self):
        """Log entry into a concrete sharing FSM state.
        """
        logger.debug(
            "Strategy {} started in {} customer [{}]", type(self).__name__, self.METRICS_MODALITY, self.agent.name
        )

    async def cancel_transport_booking(
        self,
        transport_id,
        failure_reason=None
    ):
        """
        Cancel the current Sharing booking.

        REQUEST_PROTOCOL / CANCEL_PERFORMATIVE sends the service identifiers and,
        when given, the failure reason to the selected vehicle.

        Args:
            transport_id: Sharing transport JID.
            failure_reason (str | None): Reason sent to the vehicle.
        """
        if transport_id is None:
            return

        msg = Message()

        msg.to = str(transport_id)

        msg.set_metadata(
            "protocol",
            REQUEST_PROTOCOL
        )

        msg.set_metadata(
            "performative",
            CANCEL_PERFORMATIVE
        )

        content = {
            "customer_id": str(self.agent.jid),
            "terminal_status": "failed",
        }
        content.update(self.agent.get("service"), transport_id=self.agent.bare_jid(transport_id))
        if failure_reason is not None:
            content["failure_reason"] = failure_reason
        msg.body = json.dumps(content)

        logger.info(
            "Customer [{}]: Cancelling booking "
            "with sharing transport [{}].".format(
                self.agent.name,
                transport_id
            )
        )

        await self.send(msg)

    async def inform_transport_arrival(self):
        """
        Inform the reserved Sharing vehicle that the customer reached it.

        The message uses REQUEST_PROTOCOL / INFORM_PERFORMATIVE, carries
        ``status=CUSTOMER_IN_TRANSPORT`` and the service identifiers. The vehicle
        emits ``service_started`` when it receives it.
        """
        transport_id = (
            self.agent.get_sharing_transport_id()
        )

        if transport_id is None:
            logger.warning(
                "Customer [{}]: Cannot inform arrival "
                "without a current transport.".format(
                    self.agent.name
                )
            )
            return

        msg = Message()

        msg.to = str(transport_id)

        msg.set_metadata(
            "protocol",
            REQUEST_PROTOCOL
        )

        msg.set_metadata(
            "performative",
            INFORM_PERFORMATIVE
        )

        content = {
            "customer_id": str(self.agent.jid),
            "status": CUSTOMER_IN_TRANSPORT,
        }
        content.update(self.agent.get("service"), transport_id=self.agent.bare_jid(transport_id))
        msg.body = json.dumps(content)

        logger.info(
            "Customer [{}]: Arrived at sharing transport [{}].".format(
                self.agent.name,
                transport_id
            )
        )

        self.agent.begin_travel(transport_id, self.agent.get("service")["service_id"])
        await self.send(msg)

    async def fail_and_stop(self, failure_reason):
        """
        Emit ``service_failed``, clear the sharing state and stop the customer.

        ``service_failed`` is emitted only when a service is open. The service, the
        booking, the selected vehicle and the candidates are then cleared.

        Args:
            failure_reason (str): Failure reason of the event.
        """
        self.agent.end_travel()
        service = self.agent.get("service")
        if service is not None:
            # Event: service_failed
            self.agent.events_store.emit(
                event_type="service_failed",
                details=dict(service, failure_reason=failure_reason),
            )
        self.agent.set("service", None)
        self.agent.clear_sharing_pending_transport()
        self.agent.clear_sharing_transport()
        self.agent.clear_sharing_transport_candidates()
        await self.agent.fail_modal_strategy()

    async def request_bike(self):
        """
        Ask the chosen origin station for one shared vehicle.

        The request goes to the origin station with REQUEST_PROTOCOL /
        REQUEST_PERFORMATIVE and carries the service identifiers.

        The station's acceptance is not an assignment: ``service_assigned`` is emitted
        when the station names the vehicle.
        """
        station_id = (
            self.agent.get_sharing_origin_station_id()
        )

        if station_id is None:
            return

        content = {
            "service_name": self.agent.fleet_type,
            "object_type": "customer",
        }
        content.update(self.agent.get("service"))

        msg = Message()

        msg.to = str(
            station_id
        )

        msg.set_metadata(
            "protocol",
            REQUEST_PROTOCOL
        )

        msg.set_metadata(
            "performative",
            REQUEST_PERFORMATIVE
        )

        msg.body = json.dumps(
            content
        )

        await self.send(
            msg
        )

        logger.debug(
            "Agent[{}]: Requested a bike from "
            "station [{}].".format(
                self.agent.name,
                station_id
            )
        )

    def set_generic_trip_failure(self, reason):
        """
        Store a Station Sharing failure that is not tied to a station.

        ``CUSTOMER_IN_DEST`` turns it into ``service_failed``.

        Args:
            reason (str): Failure reason.
        """
        self.agent.set_sharing_failure(operation=None, reason=reason)

    def set_station_trip_failure(self, operation, station, reason):
        """
        Store a Station Sharing pick or drop failure.

        Supported operations are:

        ``pick``
            The origin station could not supply a vehicle.

        ``drop``
            The destination station could not register the vehicle.

        The station is kept so ``service_failed`` can carry ``failure_operation`` and
        ``station_id``. Without a station, a ``<operation>_station_missing`` failure
        is stored instead.

        Args:
            operation (str): ``"pick"`` or ``"drop"``.
            station: Station descriptor or station JID.
            reason (str): Failure reason.

        Returns:
            bool: True when the station failure was stored.

        Raises:
            ValueError: If operation is neither ``pick`` nor ``drop``.
        """
        if operation not in ("pick", "drop"):
            raise ValueError("Station-sharing failure operation must be pick or drop.")
        station_id = station.get("jid") if isinstance(station, dict) else station
        if station_id is None:
            self.set_generic_trip_failure(
                "{}_station_missing".format(operation)
            )
            return False
        if not isinstance(station, dict):
            station = {"jid": station_id}
        self.agent.set_sharing_failure(
            operation=operation,
            reason=reason,
            station=station,
        )
        return True

    async def run(self):
        """
        Execute the concrete Sharing customer FSM state.

        Raises:
            NotImplementedError: When a concrete state does not implement
                execution.
        """
        raise NotImplementedError
