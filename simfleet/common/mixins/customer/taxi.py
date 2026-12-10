




class TaxiMixin:
    """Transient assignment capability for Taxi, Electric Taxi and Delivery.

    Initialise explicitly after constructing the agent infrastructure.
    Reset only the Taxi context, not the position, destination or metrics.
    """

    def _init_taxi_state(self):
        """Initialise this capability once for each customer."""
        self.taxi_transport_id = None

    def set_taxi_transport_id(self, transport_id):
        """Store the assigned transport JID as a string, or None."""
        self.taxi_transport_id = (
            str(transport_id) if transport_id is not None else None
        )

    def get_taxi_transport_id(self):
        """Return the assigned transport JID, if any."""
        return self.taxi_transport_id

    def clear_taxi_transport(self):
        """Clear the current transport assignment."""
        self.taxi_transport_id = None

    def reset_taxi_context(self):
        """Reset the transient Taxi service context."""
        self.clear_taxi_transport()
