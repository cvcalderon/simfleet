import json
import math
import os
from pathlib import Path
from tempfile import NamedTemporaryFile
from statistics import mean, median, pstdev
from uuid import uuid4

from simfleet import __version__
from simfleet.utils.servicetrace import bare_jid
from simfleet.utils.simulationtime import TIME_SCALE

from loguru import logger
from simfleet.metrics.basestatistics import BaseStatisticsClass
from simfleet.utils.statistics import Log


EDUCATIONAL_RESULT_FILES = (
    "simfleet_metrics_taxi.json",
    "simfleet_metrics_taxicustomer.json",
    "simfleet_metrics_fleetmanager.json",
    "simfleet_events.json",
    "simfleet_metrics_summary.json",
)


class MobilityStatisticsClass(BaseStatisticsClass):

    @staticmethod
    def _context_number(value):
        if type(value) not in (int, float):
            return None
        try:
            return value if math.isfinite(value) else None
        except OverflowError:
            return None

    def set_simulation_context(
        self, config, domain, manager_agents, transport_agents,
        customer_agents, simulation_time
    ):
        """Read the configured population at metrics generation, not at startup."""
        number = self._context_number
        self.educational_mode = any(
            getattr(agent, "allocation_policy", None) in ("S1", "S2", "S3")
            for agent in manager_agents.values()
        ) or any(
            isinstance(item.get("optional"), dict)
            and item["optional"].get("educational_workload") is True
            for item in config["transports"]
        )
        if not self.educational_mode:
            return

        self.configured_agents = {}
        for category, id_key, agents in (
            ("fleets", "fleetmanager_id", manager_agents),
            ("transports", "transport_id", transport_agents),
            ("customers", "customer_id", customer_agents),
        ):
            collected = {bare_jid(agent.jid): agent for agent in agents.values()}
            rows = []
            for item in config[category]:
                jid = bare_jid("{}@{}".format(item["name"], domain))
                agent = collected.get(jid)
                row = {id_key: jid, "present_at_collection": agent is not None}
                if category != "fleets":
                    row["configured_delay_s"] = number(item.get("delay"))
                    for source, field in (("position", "configured_position"),
                                          ("destination", "configured_destination")):
                        if source == "destination" and category != "customers":
                            continue
                        position = item.get(source)
                        row[field] = (
                            list(position) if isinstance(position, (list, tuple))
                            and len(position) == 2
                            and all(number(v) is not None for v in position) else None
                        )
                if category == "transports":
                    row["requested_speed_kmh"] = number(item.get("speed"))
                    row["configured_speed_kmh"] = number(
                        agent.get("speed_in_kmh") if agent is not None else None
                    )
                    row["collected_workload_s"] = number(
                        getattr(agent, "accumulated_workload_s", None)
                    )
                rows.append(row)
            self.configured_agents[category] = rows

        # Do not choose a policy arbitrarily in an ambiguous scenario.
        managers = self.configured_agents["fleets"]
        manager = next(iter(manager_agents.values()), None)
        if (len(managers) != 1 or len(manager_agents) != 1
                or not managers[0]["present_at_collection"]):
            manager = None
        policy = getattr(manager, "allocation_policy", None)
        if policy not in ("S1", "S2", "S3"):
            policy = None
        epsilon_time = number(getattr(manager, "epsilon_time_s", None))
        self.run_context = {
            "run_id": uuid4().hex,
            "policy": policy,
            "epsilon_time_s": epsilon_time if policy == "S3" else None,
            "epsilon_workload_s": number(getattr(manager, "epsilon_workload_s", None))
            if policy == "S3" else None,
            "time_constraint_enabled": epsilon_time is not None if policy == "S3" else None,
            "time_scale": TIME_SCALE,
            "software_version": __version__,
            "statistics_version": "1.0",
            "configured_transport_count": len(config["transports"]),
            "configured_customer_count": len(config["customers"]),
            "termination_reason": "unknown",
            "end_s": number(simulation_time),
            "max_time_s": number(getattr(config, "max_time", None)),
        }
        logger.info("Educational statistics context: {}".format(self.run_context))

    @staticmethod
    def describe_seconds(values):
        """Describe one population of valid nominal-second observations."""
        return {
            "count": len(values),
            "mean_s": mean(values) if values else None,
            "median_s": median(values) if values else None,
            "min_s": min(values) if values else None,
            "max_s": max(values) if values else None,
        }

    def _get_validated_decisions(self, events_log):
        """Validate one shared population of recorded pre-filter evaluations."""
        issues, groups, raw, records, evaluations = [], {}, [], [], {}
        managers = self.configured_agents.get("fleets", [])
        manager_id = managers[0]["fleetmanager_id"] if len(managers) == 1 else None
        policy = getattr(self, "run_context", {}).get("policy")
        transports = {r["transport_id"] for r in self.configured_agents["transports"]}
        customers = {r["customer_id"] for r in self.configured_agents["customers"]}

        def issue(code, **details):
            issues.append({"code": code, **details})

        def nonnegative(value):
            value = self._context_number(value)
            return value is not None and value >= 0

        if manager_id is None or not managers[0].get("present_at_collection"):
            issue("fleetmanager_context_unavailable")
        recorded_count = 0
        for event in events_log.events:
            if event.event_type != "allocation_decision" or event.class_type != "LogisticFleetManagerAgent":
                continue
            recorded_count += 1
            did = event.details.get("decision_id")
            if not isinstance(did, str) or not did.strip():
                issue("fleetmanager_missing_decision_id", event_id=event.event_id)
                raw.append(event.to_dict())
                continue
            groups.setdefault(did, []).append(event)

        ordered = []
        for did, events in groups.items():
            first = min(events, key=lambda e: e.event_order)
            if len(events) > 1:
                issue("fleetmanager_duplicate_decision", decision_id=did)
                if any(e.details != first.details or e.timestamp != first.timestamp
                       for e in events if e is not first):
                    issue("fleetmanager_conflicting_decision", decision_id=did)
                    raw.extend(e.to_dict() for e in events)
                    continue
            if not nonnegative(first.timestamp):
                issue("fleetmanager_invalid_timestamp", decision_id=did)
                raw.append(first.to_dict())
                continue
            ordered.append(first)

        for event in sorted(ordered, key=lambda e: (e.timestamp, e.event_order)):
            d = event.details
            did = d["decision_id"]
            raw.append(event.to_dict())
            status = d.get("decision_status")
            if status not in ("delegated", "send_failed", "invalid_request", "no_candidates"):
                issue("fleetmanager_unknown_decision_status", decision_id=did)
                continue
            if manager_id is None or d.get("fleetmanager_id") != manager_id:
                issue("fleetmanager_unknown_decision_owner", decision_id=did)
                continue
            if d.get("policy") not in ("S1", "S2", "S3") or d.get("policy") != policy:
                issue("fleetmanager_policy_mismatch", decision_id=did)
                continue
            records.append(event)
            if d.get("decision_issues"):
                issue("fleetmanager_recorded_decision_issues", decision_id=did,
                      reasons=d["decision_issues"])
            if status == "invalid_request":
                continue
            cid = d.get("customer_id")
            if not isinstance(cid, str) or cid not in customers:
                issue("fleetmanager_unknown_customer", decision_id=did)
                continue
            observations = d.get("candidates")
            if not isinstance(observations, list):
                issue("fleetmanager_invalid_candidates", decision_id=did)
                continue
            candidates, seen = [], set()
            valid = True
            for c in observations:
                if not isinstance(c, dict):
                    valid = False
                    break
                tid = c.get("transport_id")
                if (not isinstance(tid, str) or not tid.strip() or tid in seen
                        or type(c.get("eligible")) is not bool
                        or (c.get("contact_jid") is not None and not isinstance(c["contact_jid"], str))):
                    valid = False
                    break
                seen.add(tid)
                if c["eligible"]:
                    if (tid not in transports or not nonnegative(c.get("estimated_pickup_time_s"))
                            or not nonnegative(c.get("workload_s"))):
                        valid = False
                        break
                    candidates.append(c)
            # Do not reconstruct a different choice set by removing malformed candidates.
            if not valid or (status == "no_candidates") != (not candidates):
                issue("fleetmanager_invalid_candidate_snapshot", decision_id=did)
                continue
            evaluations[did] = (event, candidates)
        return {"records": records, "evaluations": evaluations, "decisions": raw,
                "recorded_count": recorded_count, "issues": issues,
                "fleetmanager_id": manager_id}

    def educational_transport_metrics(self, events_log: Log, validated=None):
        """Aggregate completed movements and paired pre-filter observations.

        Service counts are resolved from Customer evidence in F06.5b.
        The collected accumulator is a consistency check, not a second sum.
        """
        rows = {}
        issues = []
        blocked = set()
        samples = {}
        movements = {}
        if validated is None:
            validated = self._get_validated_decisions(events_log)
            issues.extend(validated["issues"])
        completed_movements = []

        def issue(code, **details):
            issues.append({"code": code, **details})

        def nonnegative(value):
            value = self._context_number(value)
            return value is not None and value >= 0

        for configured in self.configured_agents["transports"]:
            tid = configured["transport_id"]
            if tid in rows:
                issue("duplicate_configured_transport", transport_id=tid)
                blocked.add(tid)
                continue
            rows[tid] = {
                **configured,
                "completed_services": None,
                "pickup_workload_s": 0.0,
                "delivery_workload_s": 0.0,
                "pickup_distance_m": 0.0,
                "delivery_distance_m": 0.0,
                "observed_event_counts": {},
            }
            samples[tid] = ([], [])

        # Group by primary identity before aggregating: duplicates never add work.
        terminal_types = {"movement_completed", "movement_cancelled", "movement_failed"}
        for event in events_log.events:
            d = event.details
            kind = event.event_type
            if event.class_type == "TaxiAgent":
                tid = d.get("transport_id")
                if kind not in terminal_types | {"movement_started", "customer_request_reception",
                        "transport_offer", "transport_offer_acceptance", "customer_pickup",
                        "assignment_cancelled", "service_confirmed"}:
                    continue
                if not isinstance(tid, str) or tid not in rows:
                    issue("unknown_transport_event", event_id=event.event_id)
                    continue
                if kind in terminal_types | {"movement_started"}:
                    mid = d.get("movement_id")
                    if not isinstance(mid, str) or not mid.strip():
                        issue("missing_movement_id", transport_id=tid, event_id=event.event_id)
                        blocked.add(tid)
                        continue
                    movements.setdefault(mid, []).append(event)
                else:
                    counts = rows[tid]["observed_event_counts"]
                    counts[kind] = counts.get(kind, 0) + 1

        for mid, events in movements.items():
            owners = {e.details["transport_id"] for e in events}
            terminals = [e for e in events if e.event_type in terminal_types]
            starts = [e for e in events if e.event_type == "movement_started"]
            if len(owners) != 1 or (terminals and any(
                e.event_type != terminals[0].event_type or e.details != terminals[0].details
                for e in terminals[1:]
            )):
                issue("conflicting_movement", movement_id=mid, transport_ids=sorted(owners))
                blocked.update(owners)
                continue
            tid = next(iter(owners))
            counts = rows[tid]["observed_event_counts"]
            if starts:
                counts["movement_started"] = counts.get("movement_started", 0) + 1
            if len(starts) > 1 and any(e.details != starts[0].details for e in starts[1:]):
                issue("conflicting_movement_start", movement_id=mid, transport_id=tid)
                blocked.add(tid)
            if len(starts) > 1 or len(terminals) > 1:
                issue("duplicate_movement_event", movement_id=mid, transport_id=tid)
            if not terminals:
                # At cutoff this is not a completed movement, nor a fictitious failure.
                counts["movement_pending"] = counts.get("movement_pending", 0) + 1
                continue
            event = terminals[0]
            counts[event.event_type] = counts.get(event.event_type, 0) + 1
            if starts:
                start = min(starts, key=lambda e: e.event_order)
                before, after = start.details, event.details
                start_time, end_time = map(self._context_number, (start.timestamp, event.timestamp))
                mismatches = []
                if (start_time is None or end_time is None or start_time > end_time
                        or (start_time == end_time and start.event_order >= event.event_order)):
                    mismatches.append("timestamp")
                for key in ("phase", "origin", "destination", "configured_speed_kmh",
                            "workload_before_s", "distance_m", "nominal_duration_s"):
                    terminal_key = ("planned_" + key if event.event_type != "movement_completed"
                                    and key in ("distance_m", "nominal_duration_s") else key)
                    if key in before and terminal_key in after and before[key] != after[terminal_key]:
                        mismatches.append(key)
                if mismatches:
                    issue("movement_start_terminal_mismatch", movement_id=mid,
                          transport_id=tid, fields=mismatches)
                    blocked.add(tid)
                # Loss of service correlation does not erase physical movement.
                if any(before.get(k) is not None and after.get(k) is not None
                       and before[k] != after[k] for k in
                       ("customer_id", "request_id", "decision_id", "assignment_id")):
                    issue("movement_trace_mismatch", movement_id=mid, transport_id=tid)
            if event.event_type != "movement_completed":
                continue
            d = event.details
            phase = d.get("phase")
            fields = ("distance_m", "nominal_duration_s", "workload_before_s", "workload_after_s")
            if (phase not in ("pickup", "delivery") or
                    not all(nonnegative(d.get(k)) for k in fields) or
                    not math.isclose(d["workload_before_s"] + d["nominal_duration_s"],
                                     d["workload_after_s"], rel_tol=1e-9, abs_tol=1e-7) or
                    not nonnegative(event.timestamp)):
                issue("invalid_completed_movement", movement_id=mid, transport_id=tid)
                blocked.add(tid)
                continue
            if not starts:
                issue("missing_movement_start", movement_id=mid, transport_id=tid)
            completed_movements.append(event.to_dict())

        # This ordered list is also the source for the future G01 calculation.
        completed_movements.sort(key=lambda e: (e["timestamp"], e["event_order"]))
        accumulated = {tid: 0.0 for tid in rows}
        for event in completed_movements:
            d = event["details"]
            tid, phase = d["transport_id"], d["phase"]
            if not math.isclose(accumulated[tid], d["workload_before_s"], rel_tol=1e-9, abs_tol=1e-7):
                issue("movement_workload_gap", transport_id=tid, movement_id=d["movement_id"])
                blocked.add(tid)
            accumulated[tid] += d["nominal_duration_s"]
            rows[tid][phase + "_workload_s"] += d["nominal_duration_s"]
            rows[tid][phase + "_distance_m"] += d["distance_m"]

        for _, candidates in validated["evaluations"].values():
            for candidate in candidates:
                tid = candidate["transport_id"]
                samples[tid][0].append(candidate["estimated_pickup_time_s"])
                samples[tid][1].append(candidate["workload_s"])

        for tid, row in rows.items():
            observed = row.get("collected_workload_s")
            fields = ("pickup_workload_s", "delivery_workload_s", "pickup_distance_m", "delivery_distance_m")
            # Observed subtotals remain separate from validated final totals.
            row["observed_completed_workload_s"] = accumulated[tid]
            row["observed_completed_distance_m"] = row["pickup_distance_m"] + row["delivery_distance_m"]
            if not row.get("present_at_collection") or not nonnegative(observed):
                issue("missing_collected_workload", transport_id=tid)
                blocked.add(tid)
            elif not math.isclose(observed, accumulated[tid], rel_tol=1e-9, abs_tol=1e-7):
                issue("collected_workload_mismatch", transport_id=tid,
                      recorded_s=observed, reconstructed_s=accumulated[tid])
                blocked.add(tid)
            if not all(nonnegative(row[k]) for k in (*fields,
                    "observed_completed_workload_s", "observed_completed_distance_m")):
                issue("nonfinite_transport_totals", transport_id=tid)
                blocked.add(tid)
            # A missing/conflicting record is not a known zero.
            if tid in blocked:
                for field in fields:
                    row[field] = None
                row.update(workload_s=None, total_distance_m=None, empty_distance_m=None)
            else:
                row.update(workload_s=row["pickup_workload_s"] + row["delivery_workload_s"],
                           total_distance_m=row["pickup_distance_m"] + row["delivery_distance_m"],
                           empty_distance_m=row["pickup_distance_m"])
            for key in ("observed_completed_workload_s", "observed_completed_distance_m", "total_distance_m"):
                if not nonnegative(row[key]):
                    row[key] = None
            row["estimated_pickup_time"] = self.describe_seconds(samples[tid][0])
            row["observed_workload"] = self.describe_seconds(samples[tid][1])
            row["movement_totals_consistent"] = tid not in blocked

        if issues:
            logger.warning("Educational transport metrics: {} issue(s)".format(len(issues)))
        return {"transports": rows, "completed_movements": completed_movements, "issues": issues}

    def educational_customer_metrics(self, events_log: Log, transport_metrics, validated=None):
        """Resolve demand outcomes and attribute only explicitly correlated services.

        Notification validity and identity coverage are independent. Observed
        durations use execution seconds; ETA and movement durations are nominal.
        """
        issues = []
        customers = {}
        by_customer = {}
        if validated is None:
            validated = self._get_validated_decisions(events_log)
            issues.extend(validated["issues"])
        decisions = validated["evaluations"]
        confirmations = {}
        requests = {}
        transport_rows = transport_metrics["transports"]
        service_counts = {tid: 0 for tid in transport_rows}
        completion_observations = []
        unattributed = 0
        keys = ("request_id", "decision_id", "assignment_id", "transport_id")

        def issue(code, **details):
            issues.append({"code": code, **details})

        def identity(value):
            return isinstance(value, str) and bool(value.strip())

        def seconds(value):
            value = self._context_number(value)
            return value if value is not None and value >= 0 else None

        def same_trace(a, b):
            return all(identity(a.get(k)) and a[k] == b.get(k) for k in keys)

        def compatible(a, b):
            return (identity(a.get("transport_id"))
                    and a["transport_id"] == b.get("transport_id")
                    and all(a.get(k) is None or b.get(k) is None
                            or a[k] == b[k] for k in keys))

        def event_time(event):
            if event is None:
                return None
            value = seconds(event.timestamp)
            if value is None:
                issue("invalid_customer_timestamp", event_id=event.event_id)
            return value

        def elapsed(start, end, cid, metric):
            if start is None or end is None or end < start:
                issue("unavailable_customer_duration", customer_id=cid, metric=metric)
                return None
            return end - start

        def request_interval_valid(cid, first_s, endpoint, endpoint_s):
            rid = endpoint.details.get("request_id")
            selected_requests = requests.get(rid, []) if identity(rid) else []
            if any(seconds(e.timestamp) is None or first_s is None
                   or seconds(e.timestamp) < first_s or endpoint_s is None
                   or seconds(e.timestamp) > endpoint_s for e in selected_requests):
                issue("inconsistent_request_timestamps", customer_id=cid,
                      event_id=endpoint.event_id)
                return False
            return True

        for configured in self.configured_agents["customers"]:
            cid = configured["customer_id"]
            if cid in customers:
                issue("duplicate_configured_customer", customer_id=cid)
                continue
            customers[cid] = {**configured}
            by_customer[cid] = []

        customer_kinds = {"customer_request", "transport_offer_acceptance",
                          "customer_pickup", "trip_completion", "assignment_cancelled"}
        for event in events_log.events:
            d = event.details
            kind = event.event_type
            cid = d.get("customer_id")
            if event.class_type == "TaxiAgent" and kind == "service_confirmed":
                if identity(cid):
                    confirmations.setdefault(cid, []).append(event)
                else:
                    issue("unattributed_transport_confirmation", event_id=event.event_id)
            elif event.class_type == "TaxiCustomerAgent" and kind in customer_kinds:
                if not identity(cid) or cid not in customers:
                    issue("unknown_customer_event", event_id=event.event_id)
                    continue
                by_customer[cid].append(event)
                if kind == "customer_request" and identity(d.get("request_id")):
                    requests.setdefault(d["request_id"], []).append(event)

        # Attribution requires the actual request, successful delegation, and
        # the same explicitly identified acceptance and pickup. No time matching.
        def resolve_pickup(cid, pickup, acceptance):
            d = pickup.details
            if acceptance is None or not same_trace(d, acceptance.details):
                return None, None
            tid, rid, did = d["transport_id"], d["request_id"], d["decision_id"]
            rr = requests.get(rid, [])
            decision = decisions.get(did)
            if (tid not in transport_rows or not rr or decision is None
                    or any(e.details != rr[0].details or e.timestamp != rr[0].timestamp for e in rr[1:])
                    or rr[0].details.get("customer_id") != cid):
                return None, None
            event, candidates = decision
            dec = event.details
            if (dec.get("customer_id") != cid or dec.get("request_id") != rid
                    or dec.get("decision_status") != "delegated"
                    or dec.get("selected_transport_id") != tid):
                return None, None
            times = [seconds(e.timestamp) for e in (rr[0], event, acceptance, pickup)]
            if any(t is None for t in times) or times != sorted(times):
                issue("inconsistent_assignment_timestamps", customer_id=cid, decision_id=did)
                return None, None
            selected = next((c for c in candidates if c["transport_id"] == tid), None)
            if selected is None:
                return None, None
            return tid, selected["estimated_pickup_time_s"]

        ambiguous_movements = {i.get("movement_id") for i in transport_metrics.get("issues", [])
                               if i.get("code") in ("movement_trace_mismatch", "movement_start_terminal_mismatch",
                                                    "conflicting_movement_start")}
        for cid, row in customers.items():
            # Emission order is the local sequence of the Customer's actions;
            # timestamps are independently checked before calculating durations.
            events = sorted(by_customer[cid], key=lambda e: e.event_order)
            first_request = None
            request_ids = set()
            request_count = 0
            active_acceptance = active_pickup = None
            first_pickup = first_pickup_acceptance = None
            completion = completion_pickup = completion_acceptance = None
            status = "not_started"
            for event in events:
                d, kind = event.details, event.event_type
                if kind == "customer_request":
                    if first_request is None:
                        first_request = event
                    rid = d.get("request_id")
                    if not identity(rid):
                        issue("missing_customer_request_id", customer_id=cid, event_id=event.event_id)
                    elif rid in request_ids:
                        issue("duplicate_customer_request_id", customer_id=cid, request_id=rid)
                        continue
                    else:
                        request_ids.add(rid)
                    request_count += 1
                    if status in ("not_started", "waiting", "failed"):
                        status = "waiting"
                elif kind == "transport_offer_acceptance" and d.get("actor") == "customer":
                    if completion is None:
                        active_acceptance, active_pickup = event, None
                        status = "assigned"
                elif kind == "assignment_cancelled" and d.get("actor") == "customer":
                    if completion is None and d.get("reason") != "proposal_refused":
                        if active_acceptance is not None and compatible(active_acceptance.details, d):
                            active_acceptance = active_pickup = None
                            status = "failed" if d.get("terminal") is True else "waiting"
                        elif d.get("terminal") is True and active_acceptance is None:
                            status = "failed"
                elif kind in ("customer_pickup", "trip_completion"):
                    if d.get("notification_valid") is not True:
                        issue("invalid_customer_notification", customer_id=cid, event_id=event.event_id)
                        continue
                    if kind == "customer_pickup":
                        if completion is not None or active_pickup is not None:
                            issue("duplicate_customer_pickup", customer_id=cid, event_id=event.event_id)
                            continue
                        active_pickup = event
                        status = "in_delivery"
                        if first_pickup is None:
                            first_pickup, first_pickup_acceptance = event, active_acceptance
                        else:
                            issue("multiple_customer_pickups", customer_id=cid)
                    elif completion is not None:
                        issue("duplicate_customer_completion", customer_id=cid, event_id=event.event_id)
                    else:
                        completion, completion_pickup = event, active_pickup
                        completion_acceptance = active_acceptance
                        status = "completed"

            first_s, pickup_s, completion_s = map(event_time, (first_request, first_pickup, completion))
            pickup_tid, eta = (resolve_pickup(cid, first_pickup, first_pickup_acceptance)
                               if first_pickup is not None else (None, None))
            pickup_interval_valid = (first_pickup is None or
                                     request_interval_valid(cid, first_s, first_pickup, pickup_s))
            if not pickup_interval_valid:
                pickup_tid, eta = None, None
            if first_pickup is not None and eta is None:
                issue("unavailable_pickup_eta", customer_id=cid)
            completed_tid = None
            if completion is not None:
                delivery_pickup_s = event_time(completion_pickup)
                if (completion_pickup is not None
                        and delivery_pickup_s is not None and completion_s is not None
                        and delivery_pickup_s <= completion_s
                        and request_interval_valid(cid, first_s, completion_pickup, delivery_pickup_s)
                        and same_trace(completion.details, completion_pickup.details)):
                    completed_tid, _ = resolve_pickup(cid, completion_pickup, completion_acceptance)
                if completed_tid is not None:
                    service_counts[completed_tid] += 1
                else:
                    unattributed += 1
                    issue("unattributed_completed_customer", customer_id=cid)
                completion_observations.append({"customer_id": cid, "timestamp_s": completion_s,
                                                "event_order": completion.event_order})
            matched = [e for e in confirmations.get(cid, []) if completion is not None
                       and same_trace(e.details, completion.details)]
            if completion is not None and len(matched) != 1:
                issue("unmatched_service_confirmation", customer_id=cid, matching_count=len(matched))
            if len(confirmations.get(cid, [])) != len(matched):
                issue("unmatched_transport_confirmation", customer_id=cid)

            # Route evidence for the first valid pickup, not a planned/cancelled route.
            pickup_movements = [e["details"] for e in transport_metrics["completed_movements"]
                                if first_pickup is not None and pickup_tid is not None
                                and e["details"].get("movement_id") not in ambiguous_movements
                                and e["details"].get("phase") == "pickup"
                                and e["details"].get("customer_id") == cid
                                and all(e["details"].get(k) == first_pickup.details.get(k)
                                        for k in ("transport_id", "assignment_id"))]
            route = seconds(pickup_movements[0].get("nominal_duration_s")) if len(pickup_movements) == 1 else None
            waiting = elapsed(first_s, pickup_s, cid, "waiting") if first_pickup is not None else None
            if not pickup_interval_valid:
                waiting = None
            total = elapsed(first_s, completion_s, cid, "total") if completion is not None else None
            if completion is not None:
                if not request_interval_valid(cid, first_s, completion, completion_s):
                    total = None
                if completion_pickup is not None and (delivery_pickup_s is None or completion_s is None
                                                       or completion_s < delivery_pickup_s):
                    issue("completion_before_pickup", customer_id=cid)
                    total = None
            accepted = completion_acceptance if completion is not None else active_acceptance
            trace = completion or (active_pickup if status == "in_delivery" else active_acceptance)
            row.update(status=status, picked_up=first_pickup is not None,
                       transport_id=completed_tid if completion is not None else (
                           (resolve_pickup(cid, active_pickup, active_acceptance)[0] if active_pickup is not first_pickup else pickup_tid)
                           if status == "in_delivery" else (
                               active_acceptance.details.get("transport_id") if status == "assigned" and active_acceptance else None)),
                       pickup_transport_id=pickup_tid,
                       pickup_request_id=first_pickup.details.get("request_id") if first_pickup else None,
                       pickup_decision_id=first_pickup.details.get("decision_id") if first_pickup else None,
                       pickup_assignment_id=first_pickup.details.get("assignment_id") if first_pickup else None,
                       first_request_s=first_s, pickup_s=pickup_s, completion_s=completion_s,
                       accepted_s=event_time(accepted), request_count=request_count,
                       retry_count=max(0, request_count - 1),
                       confirmed_s=event_time(matched[0]) if len(matched) == 1 else None,
                       estimated_pickup_time_s=eta, waiting_time_observed_s=waiting,
                       total_time_observed_s=total, pickup_route_nominal_s=route,
                       eta_error_nominal_s=eta-route if eta is not None and route is not None else None,
                       waiting_overhead_nominal_s=self._context_number(waiting * TIME_SCALE - route)
                       if waiting is not None and route is not None else None,
                       **{k: trace.details.get(k) if trace is not None else None
                          for k in ("request_id", "decision_id", "assignment_id")})
            # Do not claim no work for an absent agent. The observed status is
            # still useful, but absence is explicitly diagnosed.
            if not row.get("present_at_collection"):
                issue("customer_absent_at_collection", customer_id=cid)

        for cid in confirmations.keys() - customers.keys():
            issue("unknown_confirmed_customer", customer_id=cid)
        if issues:
            logger.warning("Educational customer metrics: {} issue(s)".format(len(issues)))
        return {"customers": customers, "completed_services_by_transport": service_counts,
                "unattributed_completed_customer_count": unattributed,
                "completion_observations": completion_observations, "issues": issues}

    def educational_fleetmanager_metrics(self, events_log: Log, validated=None):
        """Audit recorded decisions and derive paired, first-evaluation references."""
        if validated is None:
            validated = self._get_validated_decisions(events_log)
        issues = list(validated["issues"])
        decisions = validated["decisions"]
        samples = []
        first_multi = set()
        fleetmanager_id = validated["fleetmanager_id"]
        context = getattr(self, "run_context", {})
        counts = dict(decision_count=0, delegated_count=0, send_failed_count=0,
                      invalid_request_count=0, no_candidates_count=0,
                      valid_evaluation_count=0, single_candidate_count=0,
                      multiple_candidate_count=0, strict_tradeoff_decision_count=0,
                      valid_selected_count=0, fastest_selected_count=0,
                      minimum_workload_selected_count=0,
                      filter_checked_count=0, filter_violation_count=0,
                      policy_violation_count=0, invalid_selection_count=0)
        candidate_counts = []
        recorded_count = validated["recorded_count"]

        def issue(code, **details):
            issues.append({"code": code, **details})

        def nonnegative(value):
            number = self._context_number(value)
            return number is not None and number >= 0

        for event in validated["records"]:
            d = event.details
            did = d["decision_id"]
            counts["decision_count"] += 1
            status = d["decision_status"]
            counts[status + "_count"] += 1
            if did not in validated["evaluations"]:
                continue
            _, candidates = validated["evaluations"][did]
            cid, policy = d["customer_id"], d["policy"]
            observations = d["candidates"]
            counts["valid_evaluation_count"] += 1
            candidate_counts.append(len(candidates))
            if not candidates:
                if d.get("selected_transport_id") is not None:
                    issue("fleetmanager_selection_without_candidates", decision_id=did)
                    counts["invalid_selection_count"] += 1
                continue
            counts["single_candidate_count" if len(candidates) == 1 else "multiple_candidate_count"] += 1
            eta = lambda c: c["estimated_pickup_time_s"]
            workload = lambda c: c["workload_s"]
            jid = lambda c: c.get("contact_jid") or c["transport_id"]
            fastest = min(candidates, key=lambda c: (eta(c), jid(c)))
            lightest = min(candidates, key=lambda c: (workload(c), eta(c), jid(c)))
            delta_t = eta(lightest) - eta(fastest)
            delta_w = workload(fastest) - workload(lightest)
            strict = delta_t > 0 and delta_w > 0
            counts["strict_tradeoff_decision_count"] += int(strict)
            # Freeze the first valid multi-candidate evaluation, even without a trade-off.
            if len(candidates) >= 2 and cid not in first_multi:
                first_multi.add(cid)
                if strict:
                    samples.append({"customer_id": cid, "decision_id": did,
                                    "request_id": d.get("request_id"), "timestamp_s": event.timestamp,
                                    "fastest_transport_id": fastest["transport_id"],
                                    "minimum_workload_transport_id": lightest["transport_id"],
                                    "additional_time_s": delta_t, "workload_difference_s": delta_w})

            selected = next((c for c in candidates if c["transport_id"] == d.get("selected_transport_id")), None)
            if selected is None:
                counts["invalid_selection_count"] += 1
                issue("fleetmanager_invalid_selection", decision_id=did)
                continue
            counts["valid_selected_count"] += 1
            counts["fastest_selected_count"] += int(eta(selected) == eta(fastest))
            counts["minimum_workload_selected_count"] += int(workload(selected) == workload(lightest))
            if any(c.get("selected") is not (c is selected) for c in observations):
                issue("fleetmanager_selection_flag_mismatch", decision_id=did)

            expected = fastest if policy == "S1" else lightest
            if policy == "S3":
                et, ew = d.get("epsilon_time_s"), d.get("epsilon_workload_s")
                if ((et is not None and not nonnegative(et)) or not nonnegative(ew)
                        or "epsilon_time_s" not in d or et != context.get("epsilon_time_s")
                        or ew != context.get("epsilon_workload_s")):
                    issue("fleetmanager_invalid_tolerances", decision_id=did)
                    continue
                time_limit = eta(fastest) + et if et is not None else None
                time_set = [c for c in candidates if time_limit is None or eta(c) <= time_limit]
                minimum = min(workload(c) for c in time_set)
                load_limit = minimum + ew
                feasible = [c for c in time_set if workload(c) <= load_limit]
                counts["filter_checked_count"] += 1
                if selected not in feasible:
                    counts["filter_violation_count"] += 1
                    issue("fleetmanager_filter_violation", decision_id=did)
                for key, value in (("time_limit_s", time_limit), ("minimum_filtered_workload_s", minimum),
                                   ("workload_limit_s", load_limit)):
                    if (value is not None and self._context_number(value) is None) or d.get(key) != value:
                        issue("fleetmanager_limit_mismatch", decision_id=did, field=key)
                if any(c.get("time_feasible") is not (c in time_set if c in candidates and et is not None else None)
                       or c.get("workload_feasible") is not (c in feasible if c in time_set else None)
                       for c in observations):
                    issue("fleetmanager_filter_flag_mismatch", decision_id=did)
                expected = min(feasible, key=lambda c: (eta(c), workload(c), jid(c)))
            if selected is not expected:
                counts["policy_violation_count"] += 1
                issue("fleetmanager_policy_violation", decision_id=did)

        n = counts["valid_selected_count"]
        counts.update(mean_candidate_count=mean(candidate_counts) if candidate_counts else None,
                      candidate_count_denominator=len(candidate_counts),
                      selection_rate_denominator=n,
                      fastest_selection_rate=counts["fastest_selected_count"] / n if n else None,
                      minimum_workload_selection_rate=counts["minimum_workload_selected_count"] / n if n else None,
                      recorded_decision_event_count=recorded_count)
        references = {
            "sampling_rule": "first_valid_multi_candidate_evaluation_per_customer",
            "customers_with_multiple_candidates": len(first_multi),
            "strict_tradeoff_count": len(samples),
            "non_tradeoff_count": len(first_multi) - len(samples),
            "additional_time": self.describe_seconds([s["additional_time_s"] for s in samples]),
            "workload_difference": self.describe_seconds([s["workload_difference_s"] for s in samples]),
        }
        if issues:
            logger.warning("Educational fleetmanager metrics: {} issue(s)".format(len(issues)))
        return {"fleetmanager_id": fleetmanager_id, "decisions": decisions,
                "decision_metrics": counts, "tradeoff_samples": samples,
                "tolerance_references": references, "issues": issues}

    def _workload_evolution(self, transports, movements, observations, completed_count,
                            demand_complete, issues):
        """Observe the whole fleet at each delivery, not just its assigned taxi."""
        accumulated = {tid: {"pickup": 0.0, "delivery": 0.0} for tid in transports}
        points = [{"kind": "initial", "completed_count": 0, "timestamp_s": 0,
                   "workload_by_transport_s": dict.fromkeys(transports, 0.0)}]
        movement_index = 0
        valid_observations = []

        def issue(code, **details):
            issues.append({"code": code, **details})

        def snapshot():
            # Do not draw a validated curve for an unreconciled transport.
            return {tid: accumulated[tid]["pickup"] + accumulated[tid]["delivery"]
                    if row["workload_s"] is not None else None
                    for tid, row in transports.items()}

        def advance(until=None):
            nonlocal movement_index
            while movement_index < len(movements):
                event = movements[movement_index]
                key = (event["timestamp"], event["event_order"])
                if until is not None and key > until:
                    break
                d = event["details"]
                accumulated[d["transport_id"]][d["phase"]] += d["nominal_duration_s"]
                movement_index += 1

        for observation in observations:
            timestamp = self._context_number(observation.get("timestamp_s"))
            if timestamp is None or timestamp < 0:
                issue("missing_workload_observation_timestamp", customer_id=observation["customer_id"])
                continue
            valid_observations.append(observation)

        deliveries = {}
        for event in movements:
            d = event["details"]
            if d["phase"] == "delivery":
                deliveries.setdefault((d.get("customer_id"), d.get("transport_id"),
                                       d.get("assignment_id")), []).append(event)

        for count, observation in enumerate(sorted(valid_observations,
                key=lambda o: (o["timestamp_s"], o["event_order"])), 1):
            timestamp = observation["timestamp_s"]
            key = (timestamp, observation["event_order"])
            cid = observation["customer_id"]
            customer = self.customer_results["customers"][cid]
            if customer.get("transport_id") is not None:
                evidence = deliveries.get((cid, customer["transport_id"], customer.get("assignment_id")), [])
                if not evidence:
                    issue("missing_delivery_movement_evidence", customer_id=cid)
                elif len(evidence) != 1 or (evidence[0]["timestamp"], evidence[0]["event_order"]) >= key:
                    issue("inconsistent_delivery_movement_order", customer_id=cid)
            advance(key)
            points.append({"kind": "service", "completed_count": count, "timestamp_s": timestamp,
                           "workload_by_transport_s": snapshot()})

        advance()
        final = snapshot()
        for tid, row in transports.items():
            value = row["workload_s"]
            if value is not None:
                if not math.isclose(final[tid], value, rel_tol=1e-9, abs_tol=1e-7):
                    issue("workload_evolution_mismatch", transport_id=tid)
        end = self._context_number(getattr(self, "run_context", {}).get("end_s"))
        last_evidence = max([0] + [m["timestamp"] for m in movements]
                            + [o["timestamp_s"] for o in valid_observations])
        if end is None or end < 0:
            issue("missing_collection_end_timestamp")
            end = None
        elif end < last_evidence:
            issue("collection_end_before_evidence", end_s=end, last_evidence_s=last_evidence)
            # Preserve the collected evidence; never invent a later cutoff.
            end = None
        if (not demand_complete or len(valid_observations) != completed_count
                or final != points[-1]["workload_by_transport_s"]):
            points.append({"kind": "final", "completed_count": completed_count, "timestamp_s": end,
                           "workload_by_transport_s": final})
        return points

    def educational_summary_metrics(self):
        """Consolidate individual results without re-evaluating the primary events."""
        transports = self.transport_results["transports"]
        customers = self.customer_results["customers"]
        fleetmanager = self.fleetmanager_results
        context = getattr(self, "run_context", {})
        issues = [dict(i, source=source) for source, result in (
            ("transport", self.transport_results), ("customer", self.customer_results),
            ("fleetmanager", fleetmanager)) for i in result["issues"]]
        summary_issues = []

        def issue(code, **details):
            summary_issues.append({"code": code, **details})

        if context.get("policy") not in ("S1", "S2", "S3"):
            issue("missing_policy_context")
        configured_customers = len(self.configured_agents["customers"])
        configured_transports = len(self.configured_agents["transports"])
        customer_population_valid = configured_customers == len(customers)
        transport_population_valid = configured_transports == len(transports)
        for field, value, valid in (
            ("configured_customer_count", configured_customers, customer_population_valid),
            ("configured_transport_count", configured_transports, transport_population_valid),
        ):
            if not valid or context.get(field, value) != value:
                issue("summary_population_mismatch", field=field)
        picked = [r for r in customers.values() if r["picked_up"]]
        delivered = [r for r in customers.values() if r["status"] == "completed"]
        active = [r for r in customers.values() if r["status"] != "not_started"]
        n = len(delivered)
        demand_complete = bool(configured_customers and customer_population_valid and n == configured_customers)
        kpis = {"configured_customer_count": configured_customers, "completed_customer_count": n,
                "completion_rate": n / configured_customers if configured_customers and customer_population_valid else None}
        coverage = {}
        for key, metric, field, population in (
            ("K02", "mean_estimated_pickup_time_s", "estimated_pickup_time_s", picked),
            ("K03", "mean_waiting_time_observed_s", "waiting_time_observed_s", picked),
            ("K04", "mean_total_time_observed_s", "total_time_observed_s", delivered),
        ):
            values = [r[field] for r in population if self._context_number(r[field]) is not None and r[field] >= 0]
            coverage[key] = {"valid_count": len(values), "eligible_count": len(population)}
            kpis[metric] = mean(values) if values else None
            if len(values) != len(population):
                issue("incomplete_kpi_coverage", kpi=key)

        def fleet_values(field):
            values = [r[field] for r in transports.values()]
            if not transport_population_valid or any(self._context_number(v) is None or v < 0 for v in values):
                return None
            return values

        def total(values, field):
            if values is None:
                return None
            value = self._context_number(sum(values))
            if value is None:
                issue("nonfinite_summary_total", field=field)
            return value

        workloads = fleet_values("workload_s")
        kpis.update(total_workload_s=total(workloads, "total_workload_s"),
                    workload_range_s=max(workloads) - min(workloads) if workloads else None,
                    total_distance_m=total(fleet_values("total_distance_m"), "total_distance_m"),
                    empty_distance_m=total(fleet_values("empty_distance_m"), "empty_distance_m"))
        attributed = sum(self.customer_results["completed_services_by_transport"].values())
        unattributed = self.customer_results["unattributed_completed_customer_count"]
        if attributed + unattributed != n:
            issue("summary_service_count_mismatch", attributed=attributed, unattributed=unattributed, completed=n)
        counts = {"active_customer_count": len(active), "picked_up_customer_count": len(picked),
                  "unfinished_active_customer_count": sum(r["status"] != "completed" for r in active),
                  "not_started_customer_count": len(customers) - len(active),
                  "failed_customer_count": sum(r["status"] == "failed" for r in customers.values()),
                  "unattributed_completed_customer_count": unattributed,
                  "configured_transport_count": configured_transports}
        workload_sum = kpis["total_workload_s"]
        average = mean(workloads) if workloads else None
        std = pstdev(workloads) if workloads else None
        distance = kpis["total_distance_m"]
        empty = kpis["empty_distance_m"]
        if distance is not None and empty is not None and empty > distance:
            issue("summary_empty_distance_exceeds_total")
        research = {
            "min_workload_s": min(workloads) if workloads else None,
            "max_workload_s": max(workloads) if workloads else None,
            "median_workload_s": median(workloads) if workloads else None,
            "mean_workload_s": average, "std_workload_s": std,
            "workload_cv": std / average if average else None,
            # Normalize first to avoid overflowing the denominator for large loads.
            "workload_gini": sum(abs(a / workload_sum - b / workload_sum)
                                  for a in workloads for b in workloads) / (2 * len(workloads))
            if workloads and workload_sum else None,
            "empty_distance_ratio": empty / distance if distance and empty is not None else None,
            "workload_per_completed_service_s": workload_sum / n if n and workload_sum is not None else None,
            "distance_per_completed_service_m": distance / n if n and distance is not None else None,
        }
        for row in transports.values():
            if row["estimated_pickup_time"]["count"] != row["observed_workload"]["count"]:
                issue("unpaired_transport_statistics", transport_id=row["transport_id"])
        evolution = self._workload_evolution(transports, self.transport_results["completed_movements"],
                     self.customer_results["completion_observations"], n, demand_complete, summary_issues)
        issues.extend(dict(i, source="summary") for i in summary_issues)

        # Exact duplicates can be reconciled; missing evidence is distinct from
        # a contradiction. Unclassified issues are treated conservatively.
        reconciled = {"fleetmanager_duplicate_decision", "duplicate_movement_event"}
        missing = {"fleetmanager_context_unavailable", "missing_collected_workload",
                   "missing_movement_start", "customer_absent_at_collection", "unavailable_pickup_eta",
                   "unavailable_customer_duration", "missing_customer_request_id",
                   "unattributed_completed_customer", "unmatched_service_confirmation",
                   "unattributed_transport_confirmation", "missing_workload_observation_timestamp",
                   "missing_collection_end_timestamp", "missing_delivery_movement_evidence",
                   "incomplete_kpi_coverage", "missing_policy_context"}
        codes = {i["code"] for i in issues}
        quality = {"statistics_consistent": not bool(codes - reconciled - missing) and not any(
                       i["code"] == "unmatched_service_confirmation" and i.get("matching_count", 0) > 1
                       for i in issues),
                   "data_complete": not bool(codes - reconciled) and all(
                       kpis[key] is not None for key in ("total_workload_s", "total_distance_m", "empty_distance_m")),
                   "demand_complete": demand_complete, "issues": issues}
        return {"units": {"estimated_pickup_time": "nominal_seconds", "workload": "nominal_seconds",
                          "observed_time": "execution_seconds", "distance": "metres", "completion_rate": "proportion"},
                "kpis": kpis, "counts": counts, "coverage": coverage,
                "tolerance_references": fleetmanager["tolerance_references"],
                "workload_evolution": evolution, "research_metrics": research, "quality": quality}

    def _export_results(self, events_log: Log, output_dir: Path):
        """Publish the five educational files, with summary as the commit marker."""
        context = self.run_context
        if not isinstance(context.get("run_id"), str) or not context["run_id"].strip():
            raise ValueError("Missing educational run_id")

        header = {"schema_version": "1.0", "run_context": context}
        fleet = self.fleetmanager_results
        payloads = {
            EDUCATIONAL_RESULT_FILES[0]: {
                **header, "TaxiAgent": self.transport_results["transports"]
            },
            EDUCATIONAL_RESULT_FILES[1]: {
                **header, "TaxiCustomerAgent": self.customer_results["customers"]
            },
            EDUCATIONAL_RESULT_FILES[2]: {
                **header, **{key: fleet[key] for key in (
                    "fleetmanager_id", "decisions", "decision_metrics", "tradeoff_samples"
                )}
            },
            EDUCATIONAL_RESULT_FILES[3]: {
                **header, "events": events_log.all_events()
            },
            EDUCATIONAL_RESULT_FILES[4]: {**header, **self.summary_results},
        }
        # Keep the original log untouched. Non-finite evidence is represented
        # by null in the export, with an explicit quality diagnostic.
        export_issues = []

        def json_value(value, path):
            if isinstance(value, dict):
                result = {}
                for key, child in value.items():
                    if not isinstance(key, str):
                        raise TypeError("JSON object keys must be strings")
                    field = key.lower().replace("-", "_")
                    if (field in {"password", "passwd", "token", "secret", "api_key",
                                  "apikey", "authorization", "credentials"}
                            or field.endswith(("_password", "_token", "_secret", "_api_key"))):
                        raise ValueError("Credential field is not allowed in educational results")
                    result[key] = json_value(child, path + [key])
                return result
            if isinstance(value, (list, tuple)):
                return [json_value(child, path + [i]) for i, child in enumerate(value)]
            if isinstance(value, float) and not math.isfinite(value):
                export_issues.append({"code": "nonfinite_export_value", "source": "export", "path": path})
                return None
            return value

        payloads = {name: json_value(payload, [name]) for name, payload in payloads.items()}
        summary = payloads[EDUCATIONAL_RESULT_FILES[-1]]
        if export_issues:
            summary["quality"]["statistics_consistent"] = False
            summary["quality"]["data_complete"] = False
            summary["quality"]["issues"].extend(export_issues)
            logger.warning("Educational export: {} non-finite value(s)".format(len(export_issues)))

        temporary = {}
        try:
            # Stage every file before publishing any file. Close the handles
            # before os.replace: Windows does not permit replacing open files.
            for name in EDUCATIONAL_RESULT_FILES:
                with NamedTemporaryFile(mode="w", encoding="utf-8", dir=output_dir,
                                        prefix="." + name + ".", suffix=".tmp", delete=False) as f:
                    temporary[name] = Path(f.name)
                    json.dump(payloads[name], f, ensure_ascii=False, indent=2, allow_nan=False)
                    f.write("\n")
                    f.flush()
                    os.fsync(f.fileno())

            for name in EDUCATIONAL_RESULT_FILES:
                os.replace(temporary[name], output_dir / name)
        finally:
            for path in temporary.values():
                path.unlink(missing_ok=True)

        self.summary_results = {key: summary[key] for key in self.summary_results}
        logger.info("Educational results exported to {}".format(output_dir.resolve()))

    def run(self, events_log: Log, output_dir=".") -> None:
        """Calculate and export results. Pass None for calculation-only tests."""
        if output_dir is not None:
            output_dir = Path(output_dir)
            # A previous successful summary must not certify a failed new run.
            (output_dir / EDUCATIONAL_RESULT_FILES[-1]).unlink(missing_ok=True)
        if not getattr(self, "educational_mode", False):
            raise ValueError("Educational statistics require a configured educational scenario")
        validated = self._get_validated_decisions(events_log)
        self.transport_results = self.educational_transport_metrics(events_log, validated)
        self.customer_results = self.educational_customer_metrics(events_log, self.transport_results, validated)
        for tid, row in self.transport_results["transports"].items():
            observed = self.customer_results["completed_services_by_transport"][tid]
            row["observed_completed_services"] = observed
            row["completed_services"] = (observed if row.get("present_at_collection")
                and not self.customer_results["unattributed_completed_customer_count"] else None)
        self.fleetmanager_results = self.educational_fleetmanager_metrics(events_log, validated)
        self.summary_results = self.educational_summary_metrics()
        if output_dir is not None:
            self._export_results(events_log, output_dir)
        else:
            logger.info("Educational metrics calculated")
