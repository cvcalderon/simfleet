"""Default customer composition for sequential multimodal mobility."""

from simfleet.common.lib.customers.models.pedestrian import PedestrianAgent
from simfleet.common.mixins.customer.multimodal import MultiModalMixin
from simfleet.common.mixins.customer.taxi import TaxiMixin
from simfleet.common.mixins.customer.sharing import SharingMixin
from simfleet.common.mixins.customer.publictransport import PublicTransportMixin


class MultiModalCustomerAgent(
    MultiModalMixin,
    TaxiMixin,
    SharingMixin,
    PublicTransportMixin,
    PedestrianAgent,
):
    """Compose the built-in mobility capabilities and itinerary infrastructure."""

    def __init__(
        self,
        agentjid,
        password,
        **kwargs,
    ):
        """
        Initialize shared customer infrastructure and all supported modalities.

        Multiple inheritance is handled deliberately: PedestrianAgent initializes
        the common Customer and movement infrastructure once, after which each
        modal capability initializes only its own state.

        Args:
            agentjid (str): XMPP JID used by the multimodal customer.
            password (str): XMPP authentication password.
            **kwargs: Optional modality-specific configuration, currently including
                PublicTransport planning constraints.
        """
        PedestrianAgent.__init__(
            self,
            agentjid,
            password,
        )

        self._init_taxi_state()
        self._init_sharing_state()
        self._init_public_transport_state(
            **kwargs
        )

        self._init_multimodal_state()


