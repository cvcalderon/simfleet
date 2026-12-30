"""
LLM capability for SimFleet agents, built on the LLMAgent of SPADE-LLM.

A model gets every capability of SPADE-LLM (tools, structured output, hooks,
guardrails, memory, MCP servers, requests to other agents...) by adding
``LLMMixin`` as its LAST base class::

    class PersonalMobilityCustomerAgent(PedestrianAgent, LLMMixin):
        def __init__(self, agentjid, password, llm=None):
            self.llm_options = llm  # read by LLMMixin through the SimFleet chain
            PedestrianAgent.__init__(self, agentjid, password)

The ``llm`` block of the scenario (``optional.llm``) holds the ``provider``
and any other ``LLMAgent`` argument that can be written in JSON::

    "llm": {"provider": {"model": "ollama_chat/llama3.2:3b",
                         "base_url": "http://localhost:11434"},
            "hard_timeout": 30}

Strategies ask the agent's own LLM with ``await self.agent.ask_llm(...)``.
SPADE-LLM answers messages from other agents; the only addition here is that
an agent can ask its own LLM, which SPADE-LLM does not offer: the question is
put directly in the queue of the LLMBehaviour and the answer, which the agent
sends to itself, is given back to the caller.
"""

import asyncio
import json
import os
import time
import uuid

from loguru import logger
from spade.behaviour import CyclicBehaviour
from spade.message import Message
from spade.template import BaseTemplate
from spade_llm import LLMAgent, LLMProvider

LLM_THREAD_PREFIX = "simfleet-llm-"

# Seconds ask_llm waits beyond the hard_timeout of SPADE-LLM, and without one
LLM_ANSWER_MARGIN = 5
LLM_DEFAULT_WAIT = 120

# Final states of a SPADE-LLM conversation that do not give a valid answer
LLM_FAILED_STATES = ("error", "timeout", "max_interactions_reached")


def build_llm_provider(config):
    """
    Create the SPADE-LLM provider described in the ``provider`` block.

    Args:
        config (dict): ``model`` (LiteLLM format, e.g. ``ollama_chat/llama3.2:3b``)
            and optionally ``base_url``, ``temperature``, ``timeout`` and
            ``api_key_env``, the name of the environment variable that holds
            the API key (keys are never written in the scenario).

    Returns:
        LLMProvider: The provider.
    """
    if not isinstance(config, dict) or not config.get("model"):
        raise ValueError("The llm block needs a provider with a model.")
    config = dict(config)
    api_key_env = config.pop("api_key_env", None)
    return LLMProvider(
        model=config.pop("model"),
        base_url=config.pop("base_url", None),
        api_key=os.environ.get(api_key_env) if api_key_env else None,
        temperature=config.pop("temperature", 0.0),
        timeout=config.pop("timeout", 60),
        **config,
    )


class OwnLLMAnswerTemplate(BaseTemplate):
    """Matches the answers the agent sends to itself in an ask_llm thread."""

    def __init__(self, agent):
        self.agent = agent

    def match(self, message):
        own = str(self.agent.jid.bare).lower()
        return (
            str(message.sender or "").split("/")[0].lower() == own
            and str(message.to or "").split("/")[0].lower() == own
            and (message.thread or "").startswith(LLM_THREAD_PREFIX)
        )


class LLMAnswerBehaviour(CyclicBehaviour):
    """Gives each answer of the agent's own LLM to the ask_llm call waiting for it."""

    async def run(self):
        msg = await self.receive(timeout=10)
        if msg is None:
            return
        future = self.agent.llm_pending.pop(msg.thread, None)
        if future is not None and not future.done():
            future.set_result(msg.body)


class LLMMixin(LLMAgent):
    """
    LLM capability of a SimFleet model (always its last base class).

    SimFleet constructors only pass the JID and the password, so the options of
    ``LLMAgent`` are read from ``self.llm_options``, which the model sets before
    calling the constructor of its SimFleet base class.
    """

    def __init__(self, agentjid, password):
        """
        Create the LLMAgent part of the agent from ``self.llm_options``.

        Args:
            agentjid (str): XMPP JID of the agent.
            password (str): XMPP password of the agent.
        """
        options = dict(getattr(self, "llm_options", None) or {})
        provider = options.pop("provider", None)
        if isinstance(provider, dict):
            provider = build_llm_provider(provider)
        super().__init__(
            agentjid,
            password,
            provider=provider,
            trace=options.pop("trace", False),
            **options,
        )
        self.llm_pending = {}

    async def setup(self):
        """Set up SimFleet and SPADE-LLM, and route the answers of ask_llm."""
        await super().setup()
        own_answers = OwnLLMAnswerTemplate(self)
        # The agent's own answers go to ask_llm, never back to its LLM.
        self.llm_behaviour.set_template(self.llm_behaviour.template & ~own_answers)
        self.add_behaviour(LLMAnswerBehaviour(), own_answers)

    async def ask_llm(self, prompt, system=None, output_schema=None, conversation_id=None):
        """
        Ask the agent's own LLM and wait for its answer.

        The whole SPADE-LLM processing applies: tools, hooks, guardrails,
        structured output and the timeouts of the llm block.

        Args:
            prompt (str | dict | list): The question. Dicts and lists are sent as JSON.
            system (str | None): Instructions for a new conversation.
            output_schema (type | None): Pydantic model of the answer.
            conversation_id (str | None): Keep the history of the conversation
                with this id. None: a new conversation, forgotten after the answer.

        Returns:
            str | pydantic.BaseModel | None: The answer, or None when the LLM is not
            configured, the time is over, the processing failed or the answer
            does not follow the schema.
        """
        if self.provider is None:
            logger.warning("Agent[{}]: ask_llm without an LLM provider.".format(self.name))
            return None

        thread = LLM_THREAD_PREFIX + (conversation_id or uuid.uuid4().hex[:12])
        if not isinstance(prompt, str):
            prompt = json.dumps(prompt, ensure_ascii=False)
        if system and not self.context.has_conversation(thread):
            self.context.add_message_dict({"role": "system", "content": system}, thread)
        if output_schema is not None:
            self.context.set_output_schema(output_schema, thread)

        own = str(self.jid.bare)
        request = Message(to=own, sender=own, thread=thread, body=prompt)
        request.set_metadata("message_type", "llm")
        future = asyncio.get_running_loop().create_future()
        self.llm_pending[thread] = future
        wait = (self.hard_timeout + LLM_ANSWER_MARGIN) if self.hard_timeout else LLM_DEFAULT_WAIT

        start = time.monotonic()
        answer = None
        try:
            await self.llm_behaviour.enqueue(request)
            answer = await asyncio.wait_for(future, wait)
        except asyncio.TimeoutError:
            pass
        finally:
            self.llm_pending.pop(thread, None)

        record = self.llm_behaviour.get_conversation_state(thread) or {}
        state = record.get("state") or ("no_answer" if answer is None else "completed")
        result = None
        if answer is not None and state not in LLM_FAILED_STATES:
            result = answer
            if output_schema is not None:
                try:
                    result = output_schema.model_validate_json(answer)
                except ValueError:
                    state = "invalid_answer"
                    result = None

        usage = self.get_usage(thread)
        history = self.context.get_conversation_history(thread)
        self.events_store.emit(
            event_type="llm_decision",
            details={
                "conversation_id": thread,
                "state": state if result is None else "completed",
                "duration_ms": round((time.monotonic() - start) * 1000, 1),
                "input_tokens": getattr(usage, "input_tokens", None),
                "output_tokens": getattr(usage, "output_tokens", None),
                "tool_calls": sum(1 for m in history if m.get("role") == "tool"),
                "model": getattr(self.provider, "model", None),
            },
        )
        if result is None:
            logger.warning(
                "Agent[{}]: the LLM gave no valid answer ({}).".format(self.name, state)
            )
        if conversation_id is None:
            self.forget_conversation(thread)
        return result
