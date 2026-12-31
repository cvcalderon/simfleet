from loguru import logger

from simfleet.common.agents.customer import CustomerAgent
from simfleet.common.mixins.movable import MovableMixin
from simfleet.utils.helpers import distance_in_meters

class PedestrianAgent(MovableMixin, CustomerAgent):
    """
    Customer model capable of independent pedestrian movement.

    PedestrianAgent combines the common CustomerAgent lifecycle with
    MovableMixin so a customer can walk between mobility-service stages.

    The model stores:

    - pedestrian movement destination context;
    - an optional maximum walking distance.

    The configured strategy declares its own protocols, while the inherited
    TravelBehaviour handles TRAVEL_PROTOCOL position updates.
    """

    # Speed (km/h) used when the scenario does not give one
    default_speed = 80

    def __init__(self, agentjid, password):
        """
        Initialize customer and pedestrian-movement state.

        CustomerAgent and MovableMixin are initialized explicitly because this
        class combines both capabilities.

        Args:
            agentjid (str): XMPP JID used by the pedestrian customer.
            password (str): XMPP authentication password.
        """
        CustomerAgent.__init__(self, agentjid, password)
        MovableMixin.__init__(self)

        self.pedestrian_dest = None
        self.max_walking_dist = None


    async def set_position(self, coords=None):
        """
        Update the physical position of the pedestrian customer.

        The inherited geolocation state and the customer ``current_pos`` value
        are kept synchronized.

        Args:
            coords (list | None): New longitude/latitude coordinates.
        """
        await super().set_position(coords)
        self.set("current_pos", coords)


    def set_max_walking_dist(self, distance):
        """
        Configure the maximum distance the customer is willing to walk.

        Args:
            distance: Maximum walking distance. ``None`` means that this generic
                pedestrian constraint is not configured.
        """
        self.max_walking_dist = distance

    def can_walk(self, coords):
        """
        Return whether the customer may walk to the supplied coordinates.

        When no maximum walking distance is configured, every destination is
        considered walkable. Otherwise, the geographic distance from the current
        customer position is compared with ``max_walking_dist``.

        Args:
            coords: Candidate destination coordinates.

        Returns:
            bool: True when the destination satisfies the walking constraint.
        """
        if self.max_walking_dist is None:
            return True

        distance = distance_in_meters(
            self.get_position(),
            coords
        )

        logger.debug(
            "Agent[{}]: Maximum walking distance is {}. "
            "Distance to transport is {}.".format(
                self.name,
                self.max_walking_dist,
                distance
            )
        )

        return distance <= self.max_walking_dist

