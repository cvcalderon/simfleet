from slixmpp import JID
from spade.presence import ContactNotFound


def presence_bare_jid(value):
    """Return a canonical bare account JID, or None for invalid input."""
    if value is None:
        return None

    try:
        jid = JID(str(value))

        if not jid.user or not jid.domain:
            return None

        return str(jid.bare)

    except Exception:
        return None


def _get_contact(agent, jid):
    """Return a presence contact, if it exists."""
    try:
        return agent.presence.get_contact(jid)

    except ContactNotFound:
        return None


def subscribe_presence(agent, jid):
    """Request a subscription using a canonical account JID."""
    jid = presence_bare_jid(jid)

    if jid is None:
        raise ValueError("Invalid presence subscription JID")

    contact = _get_contact(agent, jid)

    if contact is not None:

        if contact.subscription == "both":
            return

        if (
            contact.subscription == "to"
            and contact.ask in (None, "", "none")
        ):
            return

    agent.presence.subscribe(jid)


def approve_presence(agent, jid):
    """Approve a subscription without downgrading an existing contact."""
    jid = presence_bare_jid(jid)

    if jid is None:
        raise ValueError("Invalid presence subscription JID")

    contact = _get_contact(agent, jid)

    if (
        contact is not None
        and contact.subscription in ("from", "both")
    ):
        agent.client.send_presence(
            pto=jid,
            ptype="subscribed"
        )

    else:
        agent.presence.approve_subscription(jid)