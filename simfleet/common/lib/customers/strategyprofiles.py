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
    only to modality-specific transient state.
    """

    family: str
    capabilities: tuple[type, ...]
    protocols: tuple[str, ...]
    reset_method: str | None = None

    def build_template(self):
        """Build a fresh SPADE template for a communicating strategy.

        Message-free strategy launch is introduced in M04.2. Until then,
        reject empty protocols instead of installing a match-all template.
        """
        if not self.protocols:
            raise RuntimeError(
                f"Strategy profile '{self.family}' has no protocols configured."
            )

        template = None
        for protocol in self.protocols:
            protocol_template = Template()
            protocol_template.set_metadata("protocol", protocol)
            template = (
                protocol_template if template is None
                else template | protocol_template
            )
        return template


def resolve_strategy_profile(strategy_class):
    """Return the profile declared or inherited by an executable behaviour.

    A SPADE State is an internal FSM component, not a standalone strategy.
    The factory validates compatibility with the chosen customer separately.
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
    return profile
