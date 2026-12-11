from loguru import logger
from spade.template import Template

from simfleet.common.lib.customers.models.pedestrian import (
    PedestrianAgent,
)
from simfleet.communications.protocol import (
    REQUEST_PROTOCOL,
)


from simfleet.common.mixins.customer.publictransport import PublicTransportMixin


class PublicTransportCustomerAgent(PublicTransportMixin, PedestrianAgent):
    """Customer capable of executing scheduled public transport journeys.

    The mixin owns planning constraints and local journey state. The configured
    strategy handles planning requests, negotiation, movements and progression.
    """

    def __init__(self, agentjid, password, **kwargs):
        """Initialize pedestrian infrastructure and the public transport capability.

        Args:
            agentjid (str): XMPP JID of the customer.
            password (str): XMPP authentication password.
            **kwargs: Optional public transport planning constraints.
        """
        PedestrianAgent.__init__(self, agentjid, password)
        self._init_public_transport_state(**kwargs)

    def run_strategy(
        self
    ):
        """
        Start the operational PublicTransport customer strategy once.

        Journey planning and execution use REQUEST_PROTOCOL. The inherited
        TravelBehaviour remains responsible for TRAVEL_PROTOCOL position updates
        while the customer is being transported.

        ``running_strategy`` prevents duplicate strategy instances.
        """

        if self.running_strategy:
            return

        if self.strategy is None:

            logger.error(
                "Public transport customer {} "
                "has no strategy configured.".format(
                    self.name
                )
            )

            return

        template = Template()

        template.set_metadata(
            "protocol",
            REQUEST_PROTOCOL
        )

        self.add_behaviour(
            self.strategy(),
            template
        )

        self.running_strategy = True
