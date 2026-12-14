"""Sequential itinerary state and operations for composed customer agents."""

from enum import Enum
from dataclasses import dataclass
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from simfleet.common.lib.customers.strategyprofiles import StrategyProfile


class ModalResult(Enum):
    """Represent the terminal outcome of a modal strategy."""

    SUCCESS = "success"
    FAILED = "failed"
    CANCELLED = "cancelled"


@dataclass(frozen=True)
class DestinationStep:
    """
    Resolved itinerary step executed by a customer with MultiModalMixin.

    CustomerFactory resolves the strategy class and StrategyProfile before
    runtime orchestration begins, so the multimodal FSM does not perform
    dynamic strategy discovery for each leg.

    Attributes:
        id (str): Identifier of the itinerary step.
        destination (list): Destination coordinates for this step.
        fleet_type (str | None): Fleet type exposed while the step is active,
            or None for autonomous mobility.
        strategy_path (str): Configured import path of the modal strategy.
        strategy_class (type): Already resolved strategy class.
        strategy_profile (StrategyProfile): Runtime contract describing the
            strategy family, capabilities, protocols, and reset
            method.
        dwell_time (float): Time to remain at the reached destination before
            advancing to the next step.
    """

    id: str
    destination: list
    fleet_type: str | None
    strategy_path: str
    strategy_class: type
    strategy_profile: "StrategyProfile"
    dwell_time: float = 0.0



class MultiModalMixin:
    """Provide itinerary state and the current modal completion operations.

    Initialize explicitly after the Customer/Pedestrian infrastructure. The
    existing movement reset expects pedestrian and movable state. This mixin
    does not instantiate agents, select concrete modalities or launch strategies.
    Modal outcomes use the active SPADE behaviour exit code and join contract.
    """

    def _init_multimodal_state(self):
        """Initialize an independent itinerary and modal execution context."""
        self.active_strategy = None
        self.active_strategy_profile = None
        self.destination_plan = []
        self.current_destination_index = 0

    def reset_movement_context(self):
        """
        Reset transient pedestrian/movement state from the completed itinerary
        step.

        The customer's physical position is intentionally preserved. Only pending
        movement targets, route path, and chunked movement state are cleared.
        """
        self.pedestrian_dest = None
        self.dest = None
        self.set("path", None)
        self.chunked_path = None

    def reset_active_modality_context(self):
        """
        Invoke the reset contract associated with the completed modal family.

        The reset method name is supplied by the active StrategyProfile. This
        keeps the multimodal orchestrator independent from modality-specific
        state details.

        Raises:
            RuntimeError: If the configured reset method is not available on the
                multimodal customer.
        """
        if self.active_strategy_profile is None:
            return

        reset_method_name = self.active_strategy_profile.reset_method
        if reset_method_name is None:
            return

        reset_method = getattr(
            self,
            reset_method_name,
            None,
        )

        if reset_method is None:
            raise RuntimeError(
                "Reset method '{}' is not available in "
                "MultiModalCustomerAgent.".format(
                    reset_method_name
                )
            )

        reset_method()

    def get_active_strategy_family(self):
        """Return the family of the active strategy profile, if any."""
        if self.active_strategy_profile is None:
            return None

        return self.active_strategy_profile.family

    def set_active_strategy(
        self,
        strategy,
        profile,
    ):
        """
        Store the modal behaviour currently executing and its StrategyProfile.

        The behaviour reference and profile are kept separately because the
        behaviour is cleared immediately after completion, while the profile must
        survive until modality-specific reset has been performed.

        Args:
            strategy: Active modal SPADE behaviour.
            profile: StrategyProfile associated with that behaviour.
        """
        self.active_strategy = strategy
        self.active_strategy_profile = profile

    def clear_active_strategy(self):
        """
        Clear the completed modal behaviour reference.

        The active StrategyProfile is intentionally retained until the modality
        context has been reset.
        """
        self.active_strategy = None

    def report_modal_result(self, result: ModalResult):
        """Set the outcome on the active behaviour, for example from an FSM state.

        A killed behaviour may already carry an exception or cancellation.
        Do not overwrite that outcome. Monomodal execution has no active stage.
        """
        strategy = self.active_strategy
        if strategy is not None and not strategy.is_killed():
            strategy.exit_code = result

    async def fail_modal_strategy(self):
        """Terminate a failed stage, or stop the agent outside an itinerary."""
        strategy = self.active_strategy
        if strategy is None:
            await self.stop()
        elif not strategy.is_killed():
            strategy.kill(exit_code=ModalResult.FAILED)

    async def wait_modal_completion(self) -> ModalResult:
        """Wait for full SPADE termination and return an explicit modal outcome.

        Missing results and exception exit codes are failures, never successes.
        """
        strategy = self.active_strategy
        if strategy is None:
            raise RuntimeError("No active modal strategy.")
        await strategy.join()
        result = strategy.exit_code
        return result if isinstance(result, ModalResult) else ModalResult.FAILED

    def should_stop_completed_modal_strategy(self):
        """Return whether the current strategy is executing as a modal stage."""
        return self.active_strategy is not None

    def clear_active_strategy_profile(self):
        """
        Clear the StrategyProfile after modality-specific cleanup is complete.
        """
        self.active_strategy_profile = None

    def set_destination_plan(self, plan):
        """
        Replace the multimodal itinerary and restart it from the first step.

        Args:
            plan (iterable[DestinationStep]): Already resolved itinerary steps.
        """
        self.destination_plan = list(plan)
        self.current_destination_index = 0

    def get_destination_plan(self):
        """
        Return the ordered multimodal destination plan.

        Returns:
            list[DestinationStep]: Current itinerary steps.
        """
        return self.destination_plan

    def has_current_destination(self):
        """
        Return whether the itinerary index currently points to a valid step.
        """
        return (
            0
            <= self.current_destination_index
            < len(self.destination_plan)
        )

    def get_current_destination_step(self):
        """
        Return the itinerary step currently being executed.

        Returns:
            DestinationStep | None: Current step, or None when the itinerary is
            finished.
        """
        if not self.has_current_destination():
            return None

        return self.destination_plan[
            self.current_destination_index
        ]

    def advance_destination(self):
        """
        Advance the itinerary to the next DestinationStep.

        Returns:
            DestinationStep | None: New current step, or None when the itinerary
            is complete.
        """
        if self.has_current_destination():
            self.current_destination_index += 1

        return self.get_current_destination_step()

    def get_current_destination_index(self):
        """
        Return the zero-based index of the current itinerary step.

        Returns:
            int: Current destination-plan index.
        """
        return self.current_destination_index
