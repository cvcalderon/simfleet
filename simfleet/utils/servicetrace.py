"""Optional trace metadata for the existing taxi request protocol."""

TRACE_KEYS = ("request_id", "decision_id", "assignment_id")


def bare_jid(jid):
    return str(jid).split("/", 1)[0] if jid is not None else None


def read_trace(message, customer_id, transport_id):
    trace = {
        "customer_id": bare_jid(customer_id),
        "transport_id": bare_jid(transport_id),
        "correlation_issues": [],
    }
    for key in TRACE_KEYS:
        value = message.get_metadata(key)
        trace[key] = value if isinstance(value, str) and value.strip() else None
        if trace[key] is None:
            trace["correlation_issues"].append("missing_{}".format(key))
    return trace


def attach_trace(message, trace, customer_id=None):
    if trace is not None and (
        customer_id is None or trace.get("customer_id") == bare_jid(customer_id)
    ):
        for key in TRACE_KEYS:
            if trace.get(key) is not None:
                message.set_metadata(key, trace[key])


def correlate_trace(expected, message, customer_id, transport_id, sender_key):
    """Return only identities supported by this message and the current attempt.

    Never substitute the expected identifiers for missing or conflicting ones.
    An invalidated attempt cannot regain attribution from a later message.
    """
    received = read_trace(message, customer_id, transport_id)
    issues = list(received["correlation_issues"])
    conflict = False
    if expected is None or expected.get("assignment_id") is None:
        issues.append("no_correlatable_assignment")
        conflict = True
    if expected is not None:
        issues.extend(expected.get("correlation_issues", []))
        for key in ("customer_id", "transport_id") + TRACE_KEYS:
            if expected.get(key) != received.get(key):
                issues.append("mismatch_{}".format(key))
                conflict = True
    sender = bare_jid(getattr(message, "sender", None))
    if sender is None or sender != received[sender_key]:
        issues.append("mismatch_sender" if sender is not None else "missing_sender")
        conflict = True
    if conflict:
        received["received_trace_ids"] = {key: received[key] for key in TRACE_KEYS}
        received["expected_trace_ids"] = {
            key: expected.get(key) if expected is not None else None for key in TRACE_KEYS
        }
        for key in TRACE_KEYS:
            received[key] = None
    received["correlation_issues"] = list(dict.fromkeys(issues))
    return received