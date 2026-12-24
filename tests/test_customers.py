"""Tests for creating customers from their configuration.

``CustomerFactory`` builds a customer from the same options as an entry of
``customers`` in the configuration file. No XMPP server is needed.
"""

import pytest

from simfleet.common.agents.factory.create import CustomerFactory
from simfleet.common.lib.customers.models.multimodalcustomer import MultiModalCustomerAgent
from simfleet.common.lib.customers.models.publictransportcustomer import PublicTransportCustomerAgent
from simfleet.common.lib.customers.models.sharingcustomer import SharingCustomerAgent
from simfleet.common.lib.customers.models.taxicustomer import TaxiCustomerAgent
from simfleet.common.lib.customers.strategies.multimodal.multimodalcustomer import (
    FSMMultiModalCustomerStrategyBehaviour,
)
from simfleet.common.lib.customers.strategies.publictransportcustomer import (
    FSMPublicTransportCustomerStrategyBehaviour,
)
from simfleet.common.lib.customers.strategies.sharingcustomer import FSMSharingCustomerStrategyBehaviour
from simfleet.common.lib.customers.strategies.stationsharingcustomer import (
    FSMStationSharingCustomerStrategyBehaviour,
)
from simfleet.common.lib.customers.strategies.taxicustomer import (
    AcceptFirstDeliveryRequestBehaviour,
    AcceptFirstElectricTaxiRequestBehaviour,
    AcceptFirstTaxiRequestBehaviour,
)

ORIGIN = [39.47, -0.37]
DESTINATION = [39.48, -0.36]


def path(cls):
    """The class as written in the configuration file."""
    return "{}.{}".format(cls.__module__, cls.__name__)


def create_customer(model, default_strategy, **options):
    """Create a customer as the simulator does, with explicit positions."""
    return CustomerFactory.create_agent(
        domain="localhost", name="c1", password="secret", class_=path(model), default_strategy=default_strategy,
        position=ORIGIN, target=DESTINATION, **options,
    )


@pytest.mark.parametrize("model, strategy, fleet_type", [
    (TaxiCustomerAgent, AcceptFirstTaxiRequestBehaviour, "taxi"),
    (TaxiCustomerAgent, AcceptFirstDeliveryRequestBehaviour, "delivery"),
    (TaxiCustomerAgent, AcceptFirstElectricTaxiRequestBehaviour, "electric_taxi"),
    (SharingCustomerAgent, FSMSharingCustomerStrategyBehaviour, "sharing"),
    (SharingCustomerAgent, FSMStationSharingCustomerStrategyBehaviour, "station_sharing"),
    (PublicTransportCustomerAgent, FSMPublicTransportCustomerStrategyBehaviour, "public_transport"),
])
def test_customer_of_each_modality(model, strategy, fleet_type):
    """Each modality has its customer model and strategy."""
    customer = create_customer(model, strategy, fleet_type=fleet_type)

    assert isinstance(customer, model)
    assert customer.strategy is strategy
    assert customer.fleet_type == fleet_type
    assert customer.get_position() == ORIGIN
    assert customer.get_target_position() == DESTINATION


def test_strategy_from_the_configuration():
    """A strategy given in the configuration replaces the default one."""
    customer = create_customer(TaxiCustomerAgent, AcceptFirstTaxiRequestBehaviour,
                               strategy=path(AcceptFirstElectricTaxiRequestBehaviour), fleet_type="electric_taxi")

    assert customer.strategy is AcceptFirstElectricTaxiRequestBehaviour


def test_incompatible_strategy_is_rejected():
    """A strategy that needs another customer model is rejected before the simulation starts."""
    with pytest.raises(ValueError):
        create_customer(TaxiCustomerAgent, FSMSharingCustomerStrategyBehaviour, fleet_type="sharing")


def test_multimodal_customer():
    """A multimodal customer travels a list of destinations, each with its own strategy and fleet."""
    destinations = [
        {"destination": [39.48, -0.36], "strategy": path(AcceptFirstTaxiRequestBehaviour), "fleet_type": "taxi"},
        {"destination": [39.49, -0.35], "strategy": path(FSMPublicTransportCustomerStrategyBehaviour),
         "fleet_type": "public_transport"},
    ]
    customer = create_customer(MultiModalCustomerAgent, FSMMultiModalCustomerStrategyBehaviour,
                               strategy=path(FSMMultiModalCustomerStrategyBehaviour), destinations=destinations)

    steps = customer.get_destination_plan()
    assert [step.fleet_type for step in steps] == ["taxi", "public_transport"]
    assert [step.strategy_class for step in steps] == [
        AcceptFirstTaxiRequestBehaviour, FSMPublicTransportCustomerStrategyBehaviour,
    ]
    assert customer.get_target_position() == [39.48, -0.36]
