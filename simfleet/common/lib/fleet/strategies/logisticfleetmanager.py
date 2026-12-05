import ast
import json
import math
from uuid import uuid4
from datetime import datetime

from loguru import logger

from simfleet.utils.helpers import distance_in_meters
from simfleet.utils.simulationtime import nominal_duration
from simfleet.utils.servicetrace import bare_jid
from simfleet.common.lib.fleet.models.logisticfleetmanager import (
    LogisticFleetManagerStrategyBehaviour,
)


class PresenceRequestBehaviour(LogisticFleetManagerStrategyBehaviour):
    """Common request handling for educational allocation policies."""

    allocation_policy = None

    @staticmethod
    def valid_number(value):
        if type(value) not in (int, float):
            return False
        try:
            return math.isfinite(value)
        except OverflowError:
            return False

    @classmethod
    def valid_position(cls, position):
        return (
            isinstance(position, (list, tuple))
            and len(position) == 2
            and all(cls.valid_number(value) for value in position)
            and -90 <= position[0] <= 90
            and -180 <= position[1] <= 180
        )

    def get_presence_candidates(self, origin, observations=None):
        """Read each registered transport once and return valid candidates."""
        if not self.valid_position(origin):
            return []

        registered_jids = self.agent.registered_presence_jids()
        candidates = []

        logger.info(
            "[PRESENCE AUDIT][{}] Registered transports: {}".format(
                self.agent.name, registered_jids
            )
        )

        for order, jid in enumerate(registered_jids, 1):
            observation = {
                "transport_id": bare_jid(jid),
                "contact_jid": str(jid),
                "evaluation_order": order,
                "availability": None,
                "eligible": False,
                "exclusion_reason": None,
                "position": None,
                "pickup_counter": None,
                "configured_speed_kmh": None,
                "distance_m": None,
                "estimated_pickup_time_s": None,
                "workload_s": None,
                "time_feasible": None,
                "workload_feasible": None,
                "selected": False,
            }
            if observations is not None:
                observations.append(observation)

            presence = self.agent.get_resource_presence(jid)

            if presence is None:
                observation["exclusion_reason"] = "missing_presence"
                continue

            observation["availability"] = (
                self.agent.is_operationally_available(presence)
            )
            if not observation["availability"]:
                observation["exclusion_reason"] = "unavailable"
                continue

            try:
                status = ast.literal_eval(presence.status)

                if not isinstance(status, tuple) or len(status) != 4:
                    raise ValueError("Expected a four-element presence tuple")

                position, counter, speed, workload = status

                if not self.valid_position(position):
                    raise ValueError("Invalid position")
                if type(counter) is not int or counter < 0:
                    raise ValueError("Invalid pickup counter")
                if not self.valid_number(speed) or speed <= 0:
                    raise ValueError("Invalid speed")
                if not self.valid_number(workload) or workload < 0:
                    raise ValueError("Invalid workload")

                distance = distance_in_meters(position, origin)
                estimated_time = nominal_duration(distance, speed)

            except (ValueError, TypeError, SyntaxError, OverflowError, RecursionError) as exc:
                logger.warning(
                    "Agent[{}]: Invalid presence from {}: {}".format(
                        self.agent.name, jid, exc
                    )
                )
                observation["exclusion_reason"] = "invalid_presence"
                observation["validation_error"] = str(exc)
                continue

            observation.update({
                "eligible": True,
                "position": list(position),
                "pickup_counter": counter,
                "configured_speed_kmh": speed,
                "distance_m": distance,
                "estimated_pickup_time_s": estimated_time,
                "workload_s": workload,
            })

            candidates.append({
                "jid": str(jid),
                "position": list(position),
                "pickup_counter": counter,
                "speed_kmh": speed,
                "distance_m": distance,
                "estimated_pickup_time_s": estimated_time,
                "workload_s": workload,
            })

        return candidates

    def select_candidate(self, candidates):
        """Select one valid candidate. Implemented by each allocation policy."""
        raise NotImplementedError

    def record_selection(self, details, selected):
        """Record the filters actually applied, without evaluating them again."""
        filtered = self._decision_filters
        time_ids = set()
        feasible_ids = set()

        if filtered is not None:
            for key in ("time_limit_s", "minimum_filtered_workload_s", "workload_limit_s"):
                value = filtered[key]
                if value is not None and not self.valid_number(value):
                    details["decision_issues"].append("nonfinite_{}".format(key))
                    logger.warning("Agent[{}]: Non-finite decision limit {}".format(
                        self.agent.name, key
                    ))
                    value = None
                details[key] = value

            time_ids = {c["jid"] for c in filtered["time_candidates"]}
            feasible_ids = {c["jid"] for c in filtered["feasible_candidates"]}

        for observation in details["candidates"]:
            if not observation["eligible"]:
                continue

            jid = observation["contact_jid"]
            observation["selected"] = jid == selected["jid"]

            if filtered is not None:
                if details["epsilon_time_s"] is not None:
                    observation["time_feasible"] = jid in time_ids
                if jid in time_ids:
                    observation["workload_feasible"] = jid in feasible_ids

        details["selected_transport_id"] = bare_jid(selected["jid"])

    async def run(self):
        if not self.agent.registration:
            await self.send_registration()

        msg = await self.receive(timeout=5)

        logger.debug("Manager received message: {}".format(msg))

        if not msg:
            return

        timestamp = datetime.now().isoformat()
        decision_id = uuid4().hex
        request_id = msg.get_metadata("request_id")
        if not isinstance(request_id, str) or not request_id.strip():
            request_id = None

        policy = self.allocation_policy
        details = {
            "decision_id": decision_id,
            "request_id": request_id,
            "customer_id": None,
            "fleetmanager_id": bare_jid(self.agent.jid),
            "origin": None,
            "destination": None,
            "policy": policy,
            "epsilon_time_s": self.agent.epsilon_time_s if policy == "S3" else None,
            "epsilon_workload_s": self.agent.epsilon_workload_s if policy == "S3" else None,
            "candidates": [],
            "time_limit_s": None,
            "minimum_filtered_workload_s": None,
            "workload_limit_s": None,
            "selected_transport_id": None,
            "decision_status": "invalid_request",
            "correlation_issues": [] if request_id is not None else ["missing_request_id"],
            "decision_issues": [],
        }
        self._decision_filters = None

        try:
            content = json.loads(msg.body)
            if not isinstance(content, dict):
                raise ValueError("Expected a request dictionary")

            origin = content.get("origin")
            destination = content.get("dest")
            customer_id = content.get("customer_id")

            if self.valid_position(origin):
                details["origin"] = list(origin)
            if self.valid_position(destination):
                details["destination"] = list(destination)
            if isinstance(customer_id, str) and customer_id.strip():
                details["customer_id"] = bare_jid(customer_id)

            if details["origin"] is None:
                raise ValueError("Invalid origin")
            if details["destination"] is None:
                raise ValueError("Invalid destination")
            if details["customer_id"] is None:
                raise ValueError("Invalid customer ID")

        except (ValueError, TypeError, KeyError, RecursionError) as exc:
            logger.warning(
                "Agent[{}]: Invalid customer request: {}".format(self.agent.name, exc)
            )
            details["validation_error"] = str(exc)
            self.agent.events_store.emit(
                event_type="allocation_decision", details=details, timestamp=timestamp
            )
            return

        candidates = self.get_presence_candidates(origin, details["candidates"])

        if not candidates:
            logger.warning(
                "Agent[{}]: No available transports with valid presence.".format(self.agent.name)
            )
            details["decision_status"] = "no_candidates"
            self.agent.events_store.emit(
                event_type="allocation_decision", details=details, timestamp=timestamp
            )
            return

        selected = self.select_candidate(candidates)
        self.record_selection(details, selected)

        logger.info("Agent[{}]: Candidate {}".format(self.agent.name, selected))

        msg.to = selected["jid"]
        msg.set_metadata("decision_id", decision_id)
        details["decision_status"] = "send_failed"
        try:
            await self.send(msg)
            details["decision_status"] = "delegated"
        finally:
            self.agent.events_store.emit(
                event_type="allocation_decision", details=details, timestamp=timestamp
            )


class MinimumEstimatedTimeRequestBehaviour(PresenceRequestBehaviour):
    """Select the available transport with minimum estimated pickup time."""

    allocation_policy = "S1"

    def select_candidate(self, candidates):
        return min(candidates, key=lambda c: (
            c["estimated_pickup_time_s"], c["jid"]
        ))


class MinimumWorkloadRequestBehaviour(PresenceRequestBehaviour):
    """Select the available transport with minimum accumulated workload."""

    allocation_policy = "S2"

    def select_candidate(self, candidates):
        return min(candidates, key=lambda c: (
            c["workload_s"], c["estimated_pickup_time_s"], c["jid"]
        ))


class EpsilonConstraintRequestBehaviour(PresenceRequestBehaviour):
    """Apply sequential relative time and workload constraints."""

    allocation_policy = "S3"

    def filter_candidates(self, candidates):
        """Return the effective filters and their limits for one evaluation.

        The candidate list must be non-empty. F05 validates both tolerances
        before the strategy starts. None disables only the time constraint.
        """
        epsilon_time = self.agent.epsilon_time_s
        epsilon_workload = self.agent.epsilon_workload_s

        time_limit = None
        time_candidates = list(candidates)

        if epsilon_time is not None:
            min_time = min(c["estimated_pickup_time_s"] for c in candidates)
            time_limit = min_time + epsilon_time
            time_candidates = [
                c for c in candidates
                if c["estimated_pickup_time_s"] <= time_limit
            ]

        min_workload = min(c["workload_s"] for c in time_candidates)
        workload_limit = min_workload + epsilon_workload
        feasible_candidates = [
            c for c in time_candidates
            if c["workload_s"] <= workload_limit
        ]

        return {
            "time_candidates": time_candidates,
            "feasible_candidates": feasible_candidates,
            "time_limit_s": time_limit,
            "minimum_filtered_workload_s": min_workload,
            "workload_limit_s": workload_limit,
        }

    def select_candidate(self, candidates):
        filtered = self.filter_candidates(candidates)
        self._decision_filters = filtered

        return min(filtered["feasible_candidates"], key=lambda c: (
            c["estimated_pickup_time_s"], c["workload_s"], c["jid"]
        ))
