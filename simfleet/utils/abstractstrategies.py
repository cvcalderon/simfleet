from abc import ABCMeta
from loguru import logger
from spade.behaviour import CyclicBehaviour, FSMBehaviour


class StrategyBehaviour(CyclicBehaviour, metaclass=ABCMeta):
    """
    The base behaviour that all parent strategies must inherit from. It follows the Strategy Pattern
    and provides common event handling for the start and end of a strategy's lifecycle.
    """

    async def on_start(self) -> None:
        """
        Called when the behaviour is started. Emits an initial event for statistics.
        """
        self.agent.events_store.emit(
            event_type="initial_event",
            details={}
        )

    async def on_end(self) -> None:
        """
        Called when the behaviour ends. Emits a final event for statistics.
        """
        self.agent.events_store.emit(
            event_type="final_event",
            details={}
        )

    async def run(self) -> None:
        """
        The main behaviour logic that needs to be implemented by subclasses.
        """
        raise NotImplementedError


class FSMSimfleetBehaviour(FSMBehaviour):
    """
    Base FSM strategy with common lifecycle
    event handling.
    """

    async def on_start(self) -> None:
        self.agent.events_store.emit(
            event_type="initial_event",
            details={}
        )

    async def on_end(self) -> None:
        self.agent.events_store.emit(
            event_type="final_event",
            details={}
        )

