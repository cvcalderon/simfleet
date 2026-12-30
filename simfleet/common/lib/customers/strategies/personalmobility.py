"""
Example strategy of a customer that chooses its mode of transport with an LLM.

The LLM only chooses the mode; SimFleet computes the routes and moves the agent.
The answer is checked against the feasible modes, and when the LLM gives no
valid answer the fastest mode is used, so the LLM can never stop the simulation.
"""

import asyncio
from typing import Literal

from loguru import logger
from pydantic import BaseModel
from spade.behaviour import State
from spade_llm import LLMTool

from simfleet.common.lib.customers.strategyprofiles import StrategyProfile
from simfleet.common.mixins.llm import LLMMixin
from simfleet.common.mixins.movable import MovableMixin
from simfleet.utils.abstractstrategies import FSMSimfleetBehaviour
from simfleet.utils.helpers import AlreadyInDestination
from simfleet.utils.routing import request_route_to_server
from simfleet.utils.status import (
    CUSTOMER_WAITING_TO_MOVE,
    CUSTOMER_MOVING_TO_DEST,
    CUSTOMER_IN_DEST,
    CUSTOMER_JOURNEY_FAILED,
)

SYSTEM_PROMPT = (
    "You are a person deciding how to make a trip. Choose exactly one of the "
    "feasible modes, using the persona, the trip context and the estimated "
    "distance and duration of each mode. Rain makes walking and cycling less "
    "pleasant, a heavy load makes them harder, and a mode that takes longer than "
    "the available time makes you late. Do not invent facts. Answer with the "
    "selected mode and a brief reason."
)


class ModeDecision(BaseModel):
    """Answer of the LLM."""

    mode: Literal["foot", "bike", "car"]
    reason: str


class PersonalMobilityCustomerStrategyBehaviour(State):
    """Common operations of the personal mobility states."""

    system_prompt = SYSTEM_PROMPT

    async def compute_mode_options(self):
        """Estimate the route of each available mode (the failed ones are left out)."""
        agent = self.agent
        origin, destination = agent.get("current_pos"), agent.get_target_position()

        async def estimate(mode):
            path, distance, duration = await request_route_to_server(
                origin, destination, agent.route_host, agent.mode_profiles[mode]
            )
            if path is None:
                return None
            if mode == "foot" and not agent.can_walk(destination):
                return None
            return {
                "mode": mode,
                "distance_km": round(distance / 1000, 2),
                "duration_min": round(duration / 60, 1),
            }

        options = await asyncio.gather(*(estimate(mode) for mode in agent.available_modes))
        agent.mode_options = [option for option in options if option is not None]

    def build_question(self):
        """Question for the LLM: persona, trip context and feasible modes."""
        return {
            "persona": self.agent.persona.get("description", ""),
            "trip": self.agent.trip,
            "options": self.agent.mode_options,
        }

    async def choose_mode(self):
        """Choose the mode: the only option, the LLM's choice or the fastest one."""
        agent = self.agent
        options = {option["mode"]: option for option in agent.mode_options}
        if len(options) == 1:
            agent.selected_option = agent.mode_options[0]
            agent.decision_source = "direct"
            agent.decision_reason = "Only one feasible mode."
            return

        decision = await agent.ask_llm(
            self.build_question(), system=self.system_prompt, output_schema=ModeDecision
        )
        if decision is not None and decision.mode in options:
            agent.selected_option = options[decision.mode]
            agent.decision_source = "llm"
            agent.decision_reason = decision.reason
        else:
            agent.selected_option = min(agent.mode_options, key=lambda o: o["duration_min"])
            agent.decision_source = "fallback"
            agent.decision_reason = (
                "No valid answer from the LLM." if decision is None
                else "The LLM chose a mode that is not feasible: {}.".format(decision.mode)
            )

    def emit(self, event_type, **details):
        self.agent.events_store.emit(event_type=event_type, details={
            "persona_id": self.agent.persona.get("id"), **details
        })

    def fail(self, reason):
        self.agent.failure_reason = reason
        self.set_next_state(CUSTOMER_JOURNEY_FAILED)


class PersonalMobilityWaitingToMoveState(PersonalMobilityCustomerStrategyBehaviour):
    """Estimate the routes, choose the mode and start moving."""

    async def on_start(self):
        self.agent.status = CUSTOMER_WAITING_TO_MOVE

    async def run(self):
        agent = self.agent
        await self.compute_mode_options()
        if not agent.mode_options:
            self.fail("no_feasible_modes")
            return

        await self.choose_mode()
        option = agent.selected_option
        self.emit(
            "mobility_mode_selected",
            mode=option["mode"],
            decision_source=agent.decision_source,
            reason=agent.decision_reason,
            options=agent.mode_options,
            trip=agent.trip,
        )
        logger.info("Agent[{}]: goes by {} ({}).".format(
            agent.name, option["mode"], agent.decision_source
        ))

        agent.set_route_profile(agent.mode_profiles[option["mode"]])
        agent.set_speed(agent.mode_speeds[option["mode"]])
        try:
            await agent.move_to(agent.get_target_position())
        except AlreadyInDestination:
            self.set_next_state(CUSTOMER_IN_DEST)
            return
        except Exception as e:
            logger.error("EXCEPTION moving customer [{}]: {}".format(agent.name, e))
            self.fail("movement_failed")
            return
        self.set_next_state(CUSTOMER_MOVING_TO_DEST)


class PersonalMobilityMovingToDestState(PersonalMobilityCustomerStrategyBehaviour):
    """Wait until the customer arrives at its destination."""

    async def on_start(self):
        self.agent.status = CUSTOMER_MOVING_TO_DEST

    async def run(self):
        if self.agent.is_in_destination():
            self.set_next_state(CUSTOMER_IN_DEST)
            return
        await asyncio.sleep(1)
        self.set_next_state(CUSTOMER_MOVING_TO_DEST)


class PersonalMobilityInDestState(PersonalMobilityCustomerStrategyBehaviour):
    """The trip is over."""

    async def on_start(self):
        self.agent.status = CUSTOMER_IN_DEST

    async def run(self):
        agent = self.agent
        self.emit(
            "personal_trip_completed",
            mode=(agent.selected_option or {}).get("mode"),
            decision_source=agent.decision_source,
            distance_m=agent.last_route_distance,
            osrm_duration_s=agent.last_osrm_duration,
        )


class PersonalMobilityJourneyFailedState(PersonalMobilityCustomerStrategyBehaviour):
    """The trip could not be made."""

    async def on_start(self):
        self.agent.status = CUSTOMER_JOURNEY_FAILED

    async def run(self):
        self.emit("personal_trip_failed", reason=self.agent.failure_reason)


class FSMPersonalMobilityCustomerStrategyBehaviour(FSMSimfleetBehaviour):
    """
    The customer asks its LLM which mode to use for its trip and travels by it.

    The feasible modes, with their distance and duration, go in the question.
    """

    strategy_profile = StrategyProfile(
        family="personal_mobility",
        capabilities=(MovableMixin, LLMMixin),
        protocols=(),
        reset_method="reset_mobility_context",
    )

    def setup(self):
        self.add_state(CUSTOMER_WAITING_TO_MOVE, PersonalMobilityWaitingToMoveState(), initial=True)
        self.add_state(CUSTOMER_MOVING_TO_DEST, PersonalMobilityMovingToDestState())
        self.add_state(CUSTOMER_IN_DEST, PersonalMobilityInDestState())
        self.add_state(CUSTOMER_JOURNEY_FAILED, PersonalMobilityJourneyFailedState())

        self.add_transition(CUSTOMER_WAITING_TO_MOVE, CUSTOMER_MOVING_TO_DEST)
        self.add_transition(CUSTOMER_WAITING_TO_MOVE, CUSTOMER_IN_DEST)
        self.add_transition(CUSTOMER_WAITING_TO_MOVE, CUSTOMER_JOURNEY_FAILED)
        self.add_transition(CUSTOMER_MOVING_TO_DEST, CUSTOMER_MOVING_TO_DEST)
        self.add_transition(CUSTOMER_MOVING_TO_DEST, CUSTOMER_IN_DEST)


# Variant with a tool: the LLM gets the feasible modes by calling get_mode_options.

TOOLS_SYSTEM_PROMPT = SYSTEM_PROMPT + (
    " Call get_mode_options to know the feasible modes before choosing."
)


def build_mode_options_tool(agent):
    """Read-only tool that gives the LLM the feasible modes of the current trip."""

    async def get_mode_options():
        return {"options": agent.mode_options}

    return LLMTool(
        name="get_mode_options",
        description="Feasible modes of the current trip, with distance (km) and duration (minutes).",
        parameters={"type": "object", "properties": {}, "required": []},
        func=get_mode_options,
    )


class PersonalMobilityToolsWaitingToMoveState(PersonalMobilityWaitingToMoveState):
    """The question has no modes: the LLM must ask for them with the tool."""

    system_prompt = TOOLS_SYSTEM_PROMPT

    def build_question(self):
        question = super().build_question()
        del question["options"]
        return question

    async def choose_mode(self):
        if not any(tool.name == "get_mode_options" for tool in self.agent.get_tools()):
            self.agent.add_tool(build_mode_options_tool(self.agent))
        await super().choose_mode()


class FSMPersonalMobilityToolsCustomerStrategyBehaviour(FSMPersonalMobilityCustomerStrategyBehaviour):
    """Like FSMPersonalMobilityCustomerStrategyBehaviour, with the modes given by a tool."""

    def setup(self):
        super().setup()
        self.add_state(
            CUSTOMER_WAITING_TO_MOVE, PersonalMobilityToolsWaitingToMoveState(), initial=True
        )
