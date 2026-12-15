from spade.behaviour import (
    FSMBehaviour,
    State,
)

from simfleet.common.mixins.customer.multimodal import ModalResult

import asyncio

from simfleet.communications.protocol import MULTIMODAL_CONTROL_PROTOCOL
from simfleet.common.lib.customers.models.multimodalcustomer import MultiModalCustomerAgent
from simfleet.common.lib.customers.strategyprofiles import StrategyProfile

# ==================================================================
# --------------------- Multimodal states --------------------------
# ==================================================================

PREPARE_MODALITY = "PREPARE_MODALITY"
WAIT_MODALITY = "WAIT_MODALITY"
WAIT_DESTINATION = "WAIT_DESTINATION"


class MultiModalState(State):
    """
    Base state for the multimodal FSM.

    SPADE reuses State instances across FSM transitions, so the
    previous next_state must be cleared before each execution.
    """

    async def on_start(self):
        """Clear the previous transition before reusing this state."""
        self.next_state = None

class PrepareModalityState(MultiModalState):
    """Launch the current step of the default ordered itinerary."""

    async def run(self):
        """Delegate execution and enter the wait state."""
        step = self.agent.get_current_destination_step()
        if step is None:
            return
        self.agent.start_modal_step(step)
        self.set_next_state(WAIT_MODALITY)


class WaitModalityState(MultiModalState):
    """Apply the default policy to the completed stage's result."""

    async def run(self):
        """Continue only on success; otherwise stop the customer."""
        result = await self.agent.wait_modal_step()
        if result is not ModalResult.SUCCESS:
            await self.agent.stop()
            return
        self.set_next_state(WAIT_DESTINATION)


class WaitDestinationState(MultiModalState):
    """Apply dwell time and advance the default ordered itinerary."""

    async def run(self):
        """Clean the completed stage and select the next itinerary step."""
        step = self.agent.get_current_destination_step()
        if step is None:
            return
        if step.dwell_time > 0:
            await asyncio.sleep(step.dwell_time)
        self.agent.cleanup_modal_step()
        self.agent.advance_destination()
        if self.agent.has_current_destination():
            self.set_next_state(PREPARE_MODALITY)

# ==================================================================
# ------------------ Multimodal strategy FSM -----------------------
# ==================================================================

class FSMMultiModalCustomerStrategyBehaviour(
    FSMBehaviour
):
    """
    Orchestrates the sequential execution of modal customer
    strategies for a MultiModalCustomerAgent.

    The FSM coordinates modal behaviours but does not implement
    modality-specific decisions.
    """

    strategy_profile = StrategyProfile(
        family="multimodal",
        capabilities=(MultiModalCustomerAgent,),
        protocols=(MULTIMODAL_CONTROL_PROTOCOL,),
    )

    def setup(self):
        """Register the three states and their original transitions."""

        #
        # States
        #

        self.add_state(
            PREPARE_MODALITY,
            PrepareModalityState(),
            initial=True,
        )

        self.add_state(
            WAIT_MODALITY,
            WaitModalityState(),
        )

        self.add_state(
            WAIT_DESTINATION,
            WaitDestinationState(),
        )

        #
        # Transitions
        #

        self.add_transition(
            PREPARE_MODALITY,
            WAIT_MODALITY,
        )

        self.add_transition(
            WAIT_MODALITY,
            WAIT_DESTINATION,
        )

        self.add_transition(
            WAIT_DESTINATION,
            PREPARE_MODALITY,
        )
