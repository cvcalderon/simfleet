class SharingMixin:
    """Transient context for free-floating and station-based sharing services.

    Initialise once after constructing the agent infrastructure. Candidate,
    pending and assigned vehicles represent different negotiation milestones.
    Station admission alone does not assign a vehicle. This capability does
    not emit service events or control the strategy FSM.
    """

    def _init_sharing_state(self):
        """Initialise the transient context for both sharing modalities."""
        self.sharing_transport_candidates = []
        self.sharing_pending_transport = None
        self.sharing_transport = None
        self.sharing_origin_station_candidates = []
        self.sharing_destination_station_candidates = []
        self.sharing_origin_station = None
        self.sharing_destination_station = None
        self.sharing_failure = None

    def set_sharing_transport_candidates(self, candidates):
        """
        Replace the local set of candidate sharing transports.

        Candidate mappings are copied before storage so the customer owns its
        local selection context.

        Args:
            candidates (iterable[dict] | None): Candidate transport definitions.
                ``None`` clears the candidate set.
        """
        if candidates is None:
            self.sharing_transport_candidates = []
            return

        self.sharing_transport_candidates = [
            dict(candidate)
            for candidate in candidates
        ]

    def get_sharing_transport_candidates(self):
        """
        Return the current Sharing transport candidates.

        Returns:
            list[dict]: Locally stored candidate transports.
        """
        return self.sharing_transport_candidates

    def clear_sharing_transport_candidates(self):
        """Clear all locally stored Sharing transport candidates."""
        self.sharing_transport_candidates = []

    def remove_sharing_transport_candidate(self, transport_jid):
        """
        Remove one candidate transport by JID.

        Args:
            transport_jid: JID of the transport to remove.
        """
        self.sharing_transport_candidates = [
            candidate
            for candidate in self.sharing_transport_candidates
            if str(candidate.get("jid")) != str(transport_jid)
        ]

    def set_sharing_transport(self, transport):
        """
        Store the Sharing transport assigned to the active service.

        This value represents a validated booking, not merely a candidate whose
        approval is still pending.

        Args:
            transport (dict | None): Assigned transport definition. ``None``
                clears the assignment.

        Raises:
            ValueError: If a non-null transport descriptor has no JID.
        """
        if transport is None:
            self.sharing_transport = None
            return

        descriptor = dict(transport)
        if descriptor.get("jid") is None:
            raise ValueError("An assigned sharing transport requires a JID.")
        self.sharing_transport = descriptor

    def get_sharing_transport(self):
        """
        Return the transport assigned to the active Sharing service.

        Returns:
            dict | None: Assigned transport definition.
        """
        return self.sharing_transport

    def get_sharing_transport_id(self):
        """
        Return the JID of the assigned Sharing transport.

        Returns:
            str | None: Assigned transport JID.
        """
        if self.sharing_transport is None:
            return None

        return self.sharing_transport.get("jid")

    def get_sharing_transport_position(self):
        """
        Return the last stored position of the assigned Sharing transport.

        Returns:
            Any: Stored transport position, or None when no transport is assigned.
        """
        if self.sharing_transport is None:
            return None

        return self.sharing_transport.get("position")

    def clear_sharing_transport(self):
        """Clear the Sharing transport assigned to the current service."""
        self.sharing_transport = None

    def set_sharing_pending_transport(self, transport):
        """
        Store the selected transport whose booking response is pending.

        ``sharing_pending_transport`` is an intermediate negotiation state. It must not be
        interpreted as an assigned Sharing transport until the booking has been
        accepted by the transport.

        Args:
            transport (dict | None): Selected candidate transport. ``None`` clears
                the pending selection.
        """
        if transport is None:
            self.sharing_pending_transport = None
            return

        self.sharing_pending_transport = dict(transport)

    def get_sharing_pending_transport(self):
        """
        Return the transport currently awaiting booking confirmation.

        Returns:
            dict | None: Pending transport definition.
        """
        return self.sharing_pending_transport

    def get_sharing_pending_transport_id(self):
        """
        Return the JID of the transport awaiting booking confirmation.

        Returns:
            str | None: Pending transport JID.
        """
        if self.sharing_pending_transport is None:
            return None

        return self.sharing_pending_transport.get("jid")

    def clear_sharing_pending_transport(self):
        """Clear the transport selection awaiting booking confirmation."""
        self.sharing_pending_transport = None

    def set_sharing_origin_station_candidates(self, stations):
        """
        Replace the candidate origin stations for the current service.

        Station mappings are copied before storage.

        Args:
            stations (iterable[dict] | None): Candidate origin stations.
                ``None`` clears the candidate set.
        """
        if stations is None:
            self.sharing_origin_station_candidates = []
            return

        self.sharing_origin_station_candidates = [
            dict(station)
            for station in stations
        ]

    def get_sharing_origin_station_candidates(self):
        """
        Return candidate origin stations.

        Returns:
            list[dict]: Locally stored origin-station candidates.
        """
        return self.sharing_origin_station_candidates

    def clear_sharing_origin_station_candidates(self):
        """Clear candidate origin stations."""
        self.sharing_origin_station_candidates = []

    def set_sharing_destination_station_candidates(self, stations):
        """
        Replace the candidate destination stations for the current service.

        Station mappings are copied before storage.

        Args:
            stations (iterable[dict] | None): Candidate destination stations.
                ``None`` clears the candidate set.
        """
        if stations is None:
            self.sharing_destination_station_candidates = []
            return

        self.sharing_destination_station_candidates = [
            dict(station)
            for station in stations
        ]

    def get_sharing_destination_station_candidates(self):
        """
        Return candidate destination stations.

        Returns:
            list[dict]: Locally stored destination-station candidates.
        """
        return self.sharing_destination_station_candidates

    def clear_sharing_destination_station_candidates(self):
        """Clear candidate destination stations."""
        self.sharing_destination_station_candidates = []

    def clear_sharing_station_candidates(self):
        """
        Clear both origin and destination station candidate sets.

        The already selected origin and destination stations are intentionally
        left unchanged.
        """
        self.clear_sharing_origin_station_candidates()
        self.clear_sharing_destination_station_candidates()

    def set_sharing_origin_station(self, station):
        """
        Store the origin station selected for the current trip.

        The station mapping is copied before storage.

        Args:
            station (dict | None): Selected origin station. ``None`` clears it.
        """
        if station is None:
            self.sharing_origin_station = None
            return

        self.sharing_origin_station = dict(
            station
        )

    def get_sharing_origin_station(self):
        """
        Return the selected origin station.

        Returns:
            dict | None: Origin station definition.
        """
        return self.sharing_origin_station

    def get_sharing_origin_station_id(self):
        """
        Return the JID of the selected origin station.

        Returns:
            str | None: Origin station JID.
        """
        if self.sharing_origin_station is None:
            return None

        return self.sharing_origin_station.get(
            "jid"
        )

    def get_sharing_origin_station_position(self):
        """
        Return the stored position of the selected origin station.

        Returns:
            Any: Station position, or None when no origin station is selected.
        """
        if self.sharing_origin_station is None:
            return None

        return self.sharing_origin_station.get(
            "position"
        )

    def clear_sharing_origin_station(self):
        """Clear the selected origin station."""
        self.sharing_origin_station = None

    def set_sharing_destination_station(self, station):
        """
        Store the destination station selected for the current trip.

        The station mapping is copied before storage.

        Args:
            station (dict | None): Selected destination station. ``None`` clears
                it.
        """
        if station is None:
            self.sharing_destination_station = None
            return

        self.sharing_destination_station = dict(
            station
        )

    def get_sharing_destination_station(self):
        """
        Return the selected destination station.

        Returns:
            dict | None: Destination station definition.
        """
        return self.sharing_destination_station

    def get_sharing_destination_station_id(self):
        """
        Return the JID of the selected destination station.

        Returns:
            str | None: Destination station JID.
        """
        if self.sharing_destination_station is None:
            return None

        return self.sharing_destination_station.get(
            "jid"
        )

    def get_sharing_destination_station_position(self):
        """
        Return the stored position of the selected destination station.

        Returns:
            Any: Station position, or None when no destination station is selected.
        """
        if self.sharing_destination_station is None:
            return None

        return self.sharing_destination_station.get(
            "position"
        )

    def clear_sharing_destination_station(self):
        """Clear the selected destination station."""
        self.sharing_destination_station = None

    def set_sharing_failure(self, operation, reason, station=None):
        """Store local failure context without emitting a service event.

        Args:
            operation (str | None): Station operation (pick or drop), if any.
            reason (str | None): Operational reason reported by the strategy.
            station (dict | None): Station descriptor associated with the failure.
        """
        self.sharing_failure = {
            "operation": operation,
            "reason": reason,
            "station_id": station.get("jid") if station is not None else None,
        }

    def get_sharing_failure(self):
        """Return the active failure context, or None."""
        return self.sharing_failure

    def clear_sharing_failure(self):
        """Clear the failure context without emitting a service event."""
        self.sharing_failure = None

    def reset_sharing_context(self):
        """Clear both modalities' transient context, preserving common state."""
        self.clear_sharing_transport_candidates()
        self.clear_sharing_pending_transport()
        self.clear_sharing_transport()
        self.clear_sharing_station_candidates()
        self.clear_sharing_origin_station()
        self.clear_sharing_destination_station()
        self.clear_sharing_failure()
