"""Declarative runtime requirements for executable customer strategies."""

from dataclasses import dataclass
from inspect import isabstract

from spade.behaviour import CyclicBehaviour, State
from spade.template import Template


@dataclass(frozen=True)
class StrategyProfile:
    """Describe a strategy's requirements without owning execution state.

    Capabilities are classes supplied by the customer. Protocols describe the
    messages accepted by the strategy. A reset method is optional and applies
    only to modality-specific transient state. An orchestrator that needs a
    non-empty initial itinerary declares requires_destination_plan=True.
    """

    family: str
    capabilities: tuple[type, ...]
    protocols: tuple[str, ...]
    reset_method: str | None = None
    requires_destination_plan: bool = False

    def build_template(self):
        """Build a fresh SPADE template for the declared protocols.

        Empty protocols mean that the strategy receives no messages. Negating
        an unconstrained template prevents SPADE's match-all default.
        """
        if not self.protocols:
            return ~Template()

        template = None
        for protocol in self.protocols:
            protocol_template = Template()
            protocol_template.set_metadata("protocol", protocol)
            template = (
                protocol_template if template is None
                else template | protocol_template
            )
        return template


def resolve_strategy_profile(strategy_class, agent_class=None):
    """Return the profile declared or inherited by an executable behaviour.

    A SPADE State is an internal FSM component, not a standalone strategy.
    When a customer class is supplied, check its declared capabilities.
    """
    if not isinstance(strategy_class, type):
        raise TypeError("Customer strategy must be a class.")
    if (not issubclass(strategy_class, CyclicBehaviour)
            or issubclass(strategy_class, State)
            or isabstract(strategy_class)):
        raise TypeError(
            f"{strategy_class.__name__} is not an executable customer behaviour."
        )

    profile = getattr(strategy_class, "strategy_profile", None)
    if not isinstance(profile, StrategyProfile):
        raise ValueError(
            f"{strategy_class.__module__}.{strategy_class.__qualname__} "
            "must declare a StrategyProfile."
        )
    if agent_class is not None:
        for capability in profile.capabilities:
            if not issubclass(agent_class, capability):
                raise ValueError(
                    f"{agent_class.__name__} cannot execute "
                    f"{strategy_class.__name__}: missing capability "
                    f"{capability.__name__}."
                )
    return profile
