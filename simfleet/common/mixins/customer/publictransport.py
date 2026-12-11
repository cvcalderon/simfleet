"""Local public transport journey capability for customer agents."""


class PublicTransportMixin:
    """Own planning constraints and transient public transport journey state.

    Initialize after constructing the pedestrian infrastructure. The strategy
    owns communication, service events and transitions; the mixin only updates
    local state. A vehicle identifier may be provisional until boarding is
    confirmed, preserving the existing operational contract.
    """

    def _init_public_transport_state(self, **kwargs):
        """
        Initialize state owned by the PublicTransport customer capability.

        Call once after constructing the common customer infrastructure.

        Args:
            **kwargs: Optional planning constraints used to override defaults.
        """

        # Permanent journey-planning constraints.
        self.max_access_walking_distance = 600
        self.max_transfer_walking_distance = 300
        self.max_transfers = 2

        self.set_max_access_walking_distance(
            kwargs.get(
                "max_access_walking_distance",
                600,
            )
        )

        self.set_max_transfer_walking_distance(
            kwargs.get(
                "max_transfer_walking_distance",
                300,
            )
        )

        self.set_max_transfers(
            kwargs.get(
                "max_transfers",
                2,
            )
        )

        # Transient journey-planning state.
        self.public_transport_journey_candidates = []
        self.public_transport_journey = None

        # Transient journey-execution state.
        self.public_transport_leg_index = 0
        self.public_transport_vehicle_id = None
        self.public_transport_stop_id = None
        self.public_transport_waiting_pattern_id = None


    def set_max_access_walking_distance(
        self,
        distance
    ):
        """
        Configure the maximum walking distance to access public transport.

        Args:
            distance: Maximum access walking distance.

        Raises:
            ValueError: If the supplied distance is negative.
        """

        distance = float(
            distance
        )

        if distance < 0:

            raise ValueError(
                "max_access_walking_distance cannot be negative."
            )

        self.max_access_walking_distance = (
            distance
        )


    def get_max_access_walking_distance(
        self
    ):
        """
        Return the configured maximum access walking distance.

        Returns:
            float: Maximum access walking distance.
        """

        return (
            self.max_access_walking_distance
        )


    def set_max_transfer_walking_distance(
        self,
        distance
    ):
        """
        Configure the maximum walking distance allowed between public transport
        legs.

        Args:
            distance: Maximum transfer walking distance.

        Raises:
            ValueError: If the supplied distance is negative.
        """

        distance = float(
            distance
        )

        if distance < 0:

            raise ValueError(
                "max_transfer_walking_distance cannot be negative."
            )

        self.max_transfer_walking_distance = (
            distance
        )


    def get_max_transfer_walking_distance(
        self
    ):
        """
        Return the configured maximum transfer walking distance.

        Returns:
            float: Maximum transfer walking distance.
        """

        return (
            self.max_transfer_walking_distance
        )


    def set_max_transfers(
        self,
        max_transfers
    ):
        """Configure the maximum number of public transport transfers.

        Args:
            max_transfers: Value converted to an integer, as in the baseline.

        Raises:
            ValueError: If the converted value is negative or invalid.
        """

        max_transfers = int(
            max_transfers
        )

        if max_transfers < 0:

            raise ValueError(
                "max_transfers cannot be negative."
            )

        self.max_transfers = (
            max_transfers
        )


    def get_max_transfers(
        self
    ):
        """
        Return the configured maximum number of transfers.

        Returns:
            int: Maximum permitted transfers.
        """

        return (
            self.max_transfers
        )


    def set_public_transport_journey_candidates(
        self,
        candidates
    ):
        """
        Replace the candidate journeys available for selection.

        Candidate mappings are copied before storage so the customer owns its
        local planning context.

        Args:
            candidates (iterable[dict] | None): Journey candidates. ``None``
                clears the candidate set.
        """

        if candidates is None:

            self.public_transport_journey_candidates = []

            return

        self.public_transport_journey_candidates = [
            dict(candidate)
            for candidate in candidates
        ]


    def get_public_transport_journey_candidates(
        self
    ):
        """
        Return the currently stored journey candidates.

        Returns:
            list[dict]: Candidate journeys.
        """

        return (
            self.public_transport_journey_candidates
        )


    def clear_public_transport_journey_candidates(
        self
    ):
        """Clear all locally stored journey candidates."""

        self.public_transport_journey_candidates = []


    def set_public_transport_journey(
        self,
        journey
    ):
        """
        Store a selected journey and reset its execution context.

        Selecting a new journey starts execution from its first leg and clears
        vehicle, stop, and awaited-Pattern state from any previous journey.

        Args:
            journey (dict | None): Selected journey. ``None`` clears the current
                journey and its execution state.
        """

        if journey is None:

            self.clear_public_transport_journey()

            return

        self.public_transport_journey = dict(
            journey
        )

        #
        # Selecting a new journey resets its
        # execution state.
        #

        self.public_transport_leg_index = 0

        self.public_transport_vehicle_id = None

        self.public_transport_stop_id = None

        self.public_transport_waiting_pattern_id = None


    def reset_public_transport_context(self):
        """
        Reset transient state owned by a completed PublicTransport service.

        Candidate journeys, the selected journey, and its execution state are
        cleared.

        Permanent planning constraints and generic customer state such as
        physical position, destination, FleetManagers, and accumulated metrics
        are intentionally preserved.
        """
        self.clear_public_transport_journey_candidates()
        self.clear_public_transport_journey()


    def get_public_transport_journey(
        self
    ):
        """
        Return the selected public transport journey.

        Returns:
            dict | None: Selected journey.
        """

        return (
            self.public_transport_journey
        )


    def clear_public_transport_journey(
        self
    ):
        """
        Clear the selected journey and all journey-execution state.

        Planning constraints are intentionally preserved.
        """

        self.public_transport_journey = None

        self.public_transport_leg_index = 0

        self.public_transport_vehicle_id = None

        self.public_transport_stop_id = None

        self.public_transport_waiting_pattern_id = None


    def get_public_transport_current_leg(
        self
    ):
        """
        Return the journey leg currently being executed.

        Returns:
            dict | None: Current leg, or None when no valid current leg exists.
        """

        if self.public_transport_journey is None:
            return None

        legs = self.public_transport_journey.get(
            "legs",
            []
        )

        if self.public_transport_leg_index < 0:
            return None

        if self.public_transport_leg_index >= len(
            legs
        ):
            return None

        return legs[
            self.public_transport_leg_index
        ]


    def advance_public_transport_leg(
        self
    ):
        """
        Advance the selected journey to its next leg.

        Returns:
            dict | None: New current leg, or None when the journey has finished.
        """

        if self.public_transport_journey is None:
            return None

        self.public_transport_leg_index += 1

        return (
            self.get_public_transport_current_leg()
        )


    def is_public_transport_journey_finished(
        self
    ):
        """
        Return whether every leg of the selected journey has been completed.

        Returns:
            bool: True when the current leg index is beyond the final leg.
                False when no journey is selected.
        """

        if self.public_transport_journey is None:
            return False

        legs = self.public_transport_journey.get(
            "legs",
            []
        )

        return (
            self.public_transport_leg_index
            >= len(legs)
        )


    def set_public_transport_vehicle_id(
        self,
        vehicle_id
    ):
        """
        Store the vehicle associated with the active public transport leg.

        Args:
            vehicle_id: Vehicle JID. ``None`` clears the association.
        """

        if vehicle_id is None:

            self.public_transport_vehicle_id = None

            return

        self.public_transport_vehicle_id = str(
            vehicle_id
        )


    def get_public_transport_vehicle_id(
        self
    ):
        """
        Return the vehicle associated with the active leg.

        Returns:
            str | None: Vehicle JID.
        """

        return (
            self.public_transport_vehicle_id
        )


    def clear_public_transport_vehicle(
        self
    ):
        """Clear the vehicle associated with the active public transport leg."""

        self.public_transport_vehicle_id = None


    def set_public_transport_stop_id(
        self,
        stop_id
    ):
        """
        Store the public transport stop at which the customer is logically
        located.

        Args:
            stop_id: Stop identifier. ``None`` clears the logical stop.
        """

        if stop_id is None:

            self.public_transport_stop_id = None

            return

        self.public_transport_stop_id = str(
            stop_id
        )


    def get_public_transport_stop_id(
        self
    ):
        """
        Return the customer's current logical public transport stop.

        Returns:
            str | None: Stop identifier.
        """

        return (
            self.public_transport_stop_id
        )


    def clear_public_transport_stop(
        self
    ):
        """Clear the customer's logical public transport stop."""

        self.public_transport_stop_id = None


    def set_public_transport_waiting_pattern_id(
        self,
        pattern_id
    ):
        """
        Store the directional Pattern the customer is waiting for at a stop.

        Args:
            pattern_id: Pattern identifier. ``None`` clears the waiting state.
        """

        if pattern_id is None:

            self.public_transport_waiting_pattern_id = None

            return

        self.public_transport_waiting_pattern_id = str(
            pattern_id
        )


    def get_public_transport_waiting_pattern_id(
        self
    ):
        """
        Return the directional Pattern currently awaited by the customer.

        Returns:
            str | None: Pattern identifier.
        """

        return (
            self.public_transport_waiting_pattern_id
        )


    def clear_public_transport_waiting_pattern(
        self
    ):
        """Clear the directional Pattern currently awaited at a stop."""

        self.public_transport_waiting_pattern_id = None


    def get_stop_id(
        self,
        stop
    ):
        """
        Return the logical PublicTransport stop identifier from a stop descriptor.

        Args:
            stop (dict | None): Journey stop descriptor.

        Returns:
            object | None: Stop identifier.
        """
        if stop is None:
            return None

        return stop.get(
            "id"
        )


    def get_stop_jid(
        self,
        stop
    ):
        """
        Return the XMPP JID of a PublicTransport stop descriptor.

        Args:
            stop (dict | None): Journey stop descriptor.

        Returns:
            object | None: Stop JID.
        """
        if stop is None:
            return None

        return stop.get(
            "jid"
        )


    def get_public_transport_leg_index(self):
        """Return the zero-based index of the current journey leg."""
        return self.public_transport_leg_index

    def get_public_transport_walking_leg(self):
        """Return the current leg if it is walking, otherwise None."""
        leg = self.get_public_transport_current_leg()
        return leg if leg is not None and leg.get("type") == "walking" else None

    def get_public_transport_vehicle_leg(self):
        """Return the current leg if it uses public transport, otherwise None."""
        leg = self.get_public_transport_current_leg()
        return leg if leg is not None and leg.get("type") == "public_transport" else None

    def get_public_transport_boarding_key(self, pattern_id, origin_stop, destination_stop):
        """Build the baseline boarding key for the current leg.

        Args:
            pattern_id: Directional pattern identifier.
            origin_stop: Logical origin stop identifier.
            destination_stop: Logical destination stop identifier.

        Returns:
            str: Leg index, pattern and stop identifiers separated by colons.
        """
        return "{}:{}:{}:{}".format(
            self.get_public_transport_leg_index(), pattern_id, origin_stop, destination_stop
        )

    def register_public_transport_queue(self, origin_stop_id, pattern_id):
        """Record confirmed queue admission locally, without sending messages.

        Args:
            origin_stop_id: Logical stop identifier.
            pattern_id: Pattern awaited at the stop.
        """
        self.set_public_transport_stop_id(origin_stop_id)
        self.set_public_transport_waiting_pattern_id(pattern_id)
        self.clear_public_transport_vehicle()

    def register_public_transport_boarding(self, vehicle_id):
        """Record confirmed boarding locally and clear the queue context.

        Args:
            vehicle_id: JID of the vehicle that accepted boarding.
        """
        self.set_public_transport_vehicle_id(vehicle_id)
        self.clear_public_transport_waiting_pattern()
        self.clear_public_transport_stop()

    def complete_public_transport_walking_leg(self, leg):
        """Advance a completed walking leg and update the logical stop.

        Args:
            leg (dict): Completed walking leg. A missing destination stop
                clears the logical stop; a descriptor lacking an identifier
                preserves it, matching the baseline.
        """
        destination_stop = leg.get("destination_stop")
        if destination_stop is not None:
            destination_stop_id = self.get_stop_id(destination_stop)
            if destination_stop_id is not None:
                self.set_public_transport_stop_id(destination_stop_id)
        else:
            self.clear_public_transport_stop()
        self.pedestrian_dest = None
        self.advance_public_transport_leg()

    def complete_public_transport_vehicle_leg(self, destination_stop_id):
        """Advance after confirmed arrival, clearing vehicle and waiting state.

        Args:
            destination_stop_id: Logical identifier of the arrival stop.
        """
        self.set_public_transport_stop_id(destination_stop_id)
        self.clear_public_transport_vehicle()
        self.clear_public_transport_waiting_pattern()
        self.advance_public_transport_leg()

    def get_public_transport_leg_details(self, leg, require_stop_jid=False):
        """Return the operational fields needed for a public transport leg.

        Args:
            leg (dict): Current public transport leg.
            require_stop_jid (bool): Require an origin-stop XMPP address for
                queue interactions. Vehicle-only interactions require logical IDs.

        Returns:
            dict | None: Extracted descriptors and identifiers, or None when
                a required identifier is missing.
        """
        pattern_id = leg.get("pattern_id")
        origin_stop = leg.get("origin_stop")
        destination_stop = leg.get("destination_stop")
        origin_stop_id = self.get_stop_id(origin_stop)
        origin_stop_jid = self.get_stop_jid(origin_stop) if require_stop_jid else None
        destination_stop_id = self.get_stop_id(destination_stop)
        if (pattern_id is None or origin_stop_id is None
                or destination_stop_id is None
                or (require_stop_jid and origin_stop_jid is None)):
            return None
        return {
            "pattern_id": pattern_id,
            "origin_stop": origin_stop,
            "destination_stop": destination_stop,
            "origin_stop_id": origin_stop_id,
            "origin_stop_jid": origin_stop_jid,
            "destination_stop_id": destination_stop_id,
        }
