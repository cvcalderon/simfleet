
from loguru import logger
from spade.behaviour import State

from simfleet.metrics.servicemetrics import SingleAssignmentServiceMetricsMixin
from simfleet.common.lib.customers.models.pedestrian import PedestrianAgent
from simfleet.common.mixins.customer.sharing import SharingMixin


class SharingCustomerAgent(SharingMixin, PedestrianAgent):
    """Customer for free-floating or station-based sharing services.

    SharingMixin owns the transient sharing context. The configured strategy
    determines how vehicles or stations are selected, booked and used.
    """

    def __init__(self, agentjid, password):
        """Initialize pedestrian infrastructure and the unified Sharing context.

        Args:
            agentjid (str): XMPP JID used by the customer.
            password (str): XMPP authentication password.
        """
        PedestrianAgent.__init__(self, agentjid, password)
        self._init_sharing_state()


class SharingCustomerStrategyBehaviour(SingleAssignmentServiceMetricsMixin, State):
    """Common SPADE state for both sharing modalities.

    Own canonical service lifecycle, message correlation and movement events.
    Concrete states declare their modality and implement operational policies.
    The transport normally emits service_started; the customer mirrors it.
    """

    def fail_service(self, failure_reason=None, extra_details=None):
        """Record a terminal service failure and emit service_failed once.

        Retain the reason for cancellation messages and allow station-specific
        details in the emitted event.

        Args:
            failure_reason (str | None): Canonical failure reason.
            extra_details (dict | None): Additional event details.

        Returns:
            bool: True when failure was newly emitted.
        """
        context = self.get_service_context()
        if context is None or context.get("terminal_status") is not None:
            return False

        context["terminal_status"] = "failed"
        if failure_reason is not None:
            context["failure_reason"] = failure_reason
        details = self._service_event_details(context)
        if failure_reason is not None:
            details["failure_reason"] = failure_reason
        details.update(extra_details or {})
        self.agent.events_store.emit(
            event_type="service_failed",
            details=details,
        )
        return True

    def _message_sender_matches_transport(self, content, sender):
        """
        Verify that the payload transport identifier matches the XMPP sender.

        Returns:
            bool: True when both identify the same bare JID.
        """
        if not isinstance(content, dict) or content.get("transport_id") is None:
            return False
        return self.agent.bare_jid(content.get("transport_id")) == self.agent.bare_jid(sender)

    async def on_start(self):
        """Log entry into a concrete sharing FSM state.
        """
        logger.debug("Strategy {} started in {} customer [{}]", type(self).__name__, self._metrics_modality(), self.agent.name)

    async def run(self):
        """
        Execute the concrete Sharing customer FSM state.

        Raises:
            NotImplementedError: When a concrete state does not implement
                execution.
        """
        raise NotImplementedError
