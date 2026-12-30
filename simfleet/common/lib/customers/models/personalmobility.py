from simfleet.common.lib.customers.models.pedestrian import PedestrianAgent
from simfleet.common.mixins.llm import LLMMixin

MODES = ("foot", "bike", "car")

# Simulation speeds (km/h) and OSRM profiles of each mode
DEFAULT_MODE_SPEEDS = {"foot": 80, "bike": 150, "car": 500}
DEFAULT_MODE_PROFILES = {"foot": "foot", "bike": "bike", "car": "driving"}


class PersonalMobilityCustomerAgent(PedestrianAgent, LLMMixin):
    """
    Customer that travels by its own means: on foot, by bike or by car.

    The configured strategy chooses the mode of the trip. The example strategy
    asks the agent's LLM, using the persona and the trip context of the scenario.

    LLMMixin is the last base class: it adds the LLMAgent of SPADE-LLM, created
    from the ``llm`` block of the scenario.
    """

    def __init__(
        self,
        agentjid,
        password,
        llm=None,
        persona=None,
        trip=None,
        available_modes=MODES,
        mode_speeds=None,
        mode_profiles=None,
    ):
        """
        Initialize the customer, its trip context and its LLM.

        Args:
            agentjid (str): XMPP JID used by the customer.
            password (str): XMPP authentication password.
            llm (dict | None): ``llm`` block of the scenario (see LLMMixin).
            persona (dict | None): Who travels, e.g. ``{"id", "description"}``.
            trip (dict | None): Context of the trip, e.g. purpose, departure
                time, weather, available time and load.
            available_modes (list): Modes the customer can use.
            mode_speeds (dict | None): Simulation speed (km/h) of each mode.
            mode_profiles (dict | None): OSRM profile of each mode.
        """
        self.llm_options = llm  # read by LLMMixin through the SimFleet constructors
        PedestrianAgent.__init__(self, agentjid, password)

        unknown = [mode for mode in available_modes if mode not in MODES]
        if not available_modes or unknown:
            raise ValueError("available_modes must be a non-empty list of foot, bike and car.")

        self.persona = dict(persona or {})
        self.trip = dict(trip or {})
        self.available_modes = [mode for mode in MODES if mode in available_modes]
        self.mode_speeds = {**DEFAULT_MODE_SPEEDS, **(mode_speeds or {})}
        self.mode_profiles = {**DEFAULT_MODE_PROFILES, **(mode_profiles or {})}

        # Decision of the current trip
        self.mode_options = []
        self.selected_option = None
        self.decision_source = None
        self.decision_reason = None
        self.failure_reason = None

    def reset_mobility_context(self):
        """Clear the decision of the current trip."""
        self.mode_options = []
        self.selected_option = None
        self.decision_source = None
        self.decision_reason = None
        self.failure_reason = None
