================
Delivery service
================

This service simulates the delivery of packages in a city. It works like the :doc:`taxi service <taxi>`, with two
differences: the customers are packages, and a vehicle does not return after a delivery.

The agents
==========

* **Fleet manager**: the delivery company. It receives the requests of the packages and sends each one to the nearest
  vehicle that is free.
* **Delivery vehicles**: the transports. Each one belongs to a fleet manager.
* **Packages**: the customers. Each one makes one trip, from its position to its destination.

A delivery has these steps:

1. The package asks the fleet manager for a vehicle.
2. The fleet manager sends the request to the nearest free vehicle. If there is none, the package asks again a few
   seconds later.
3. The vehicle goes to the position of the package and picks it up.
4. The vehicle takes the package to its destination.
5. The vehicle waits there, free for the next request.

The configuration file
======================

The service needs one fleet manager, in the list ``fleets``; the vehicles, in ``transports``; and the packages, in
``customers``. These are the fields of each agent.

.. note::
    This service uses the same classes as the taxi service. The strategies make the difference.

Fleet manager
-------------

.. code-block:: json

    {
        "name": "fleet1",
        "class": "simfleet.common.agents.fleetmanager.FleetManagerAgent",
        "fleet_type": "delivery"
    }

.. list-table::
    :header-rows: 1
    :widths: 20 80

    * - Field
      - Description
    * - ``name``
      - Name of the fleet manager (unique)
    * - ``class``
      - Class of the agent, as in the example
    * - ``fleet_type``
      - Type of the fleet. The vehicles and the packages use the same one
    * - ``password``
      - Password of the agent in the XMPP server (optional; random by default)

.. note::
    If a scenario has taxis and deliveries, give them a different ``fleet_type``. If not, the taxis serve the packages
    too.

Delivery vehicle
----------------

.. code-block:: json

    {
        "name": "delivery1",
        "class": "simfleet.common.lib.transports.models.taxi.TaxiAgent",
        "fleet_type": "delivery",
        "registration": {"fleet": "fleet1"},
        "icon": "truck",
        "position": [39.4704, -0.3768],
        "speed": 500
    }

.. list-table::
    :header-rows: 1
    :widths: 20 80

    * - Field
      - Description
    * - ``name``
      - Name of the vehicle (unique)
    * - ``class``
      - Class of the agent, as in the example
    * - ``fleet_type``
      - Type of the fleet, the same as its fleet manager
    * - ``registration``
      - Fleet manager of the vehicle: its ``name``, in ``fleet``
    * - ``position``
      - Starting point, as ``[latitude, longitude]`` (optional; random by default)
    * - ``speed``
      - Speed in km/h (optional; 500 by default)
    * - ``delay``
      - Seconds until the vehicle appears (optional; from the start by default)
    * - ``icon``
      - Icon of the vehicle in the web page (optional; a taxi by default)
    * - ``password``
      - Password of the agent in the XMPP server (optional; random by default)

Package
-------

.. code-block:: json

    {
        "name": "package1",
        "class": "simfleet.common.lib.customers.models.taxicustomer.TaxiCustomerAgent",
        "fleet_type": "delivery",
        "icon": "package",
        "position": [39.4748, -0.3590],
        "destination": [39.4615, -0.3667]
    }

.. list-table::
    :header-rows: 1
    :widths: 20 80

    * - Field
      - Description
    * - ``name``
      - Name of the package (unique)
    * - ``class``
      - Class of the agent, as in the example
    * - ``fleet_type``
      - Type of fleet that delivers the package
    * - ``position``
      - Where the package is, as ``[latitude, longitude]`` (optional; random by default)
    * - ``destination``
      - Where the package goes (optional; random by default)
    * - ``delay``
      - Seconds until the package appears (optional; from the start by default)
    * - ``icon``
      - Icon of the package in the web page (optional; a person by default)
    * - ``password``
      - Password of the agent in the XMPP server (optional; random by default)

.. hint::
    There are icons for this service: ``truck`` and ``food_delivery`` for the vehicles, and ``package`` for the
    packages.

Strategies
----------

These fields, outside the lists, give the strategies of the delivery service to all the agents:

.. code-block:: json

    {
        "fleetmanager_strategy": "simfleet.common.lib.fleet.strategies.taxifleetmanager.TaxiFleetManagerStrategy",
        "transport_strategy": "simfleet.common.lib.transports.strategies.delivery.FSMDeliveryBehaviour",
        "customer_strategy": "simfleet.common.lib.customers.strategies.taxicustomer.AcceptFirstDeliveryRequestBehaviour"
    }

To change the strategy of only one agent, write it in the field ``strategy`` of that agent.

Complete example
================

This scenario has one fleet manager, two vehicles and four packages:

* ``delivery1`` starts at a fixed position and ``delivery2`` at a random one.
* ``package1`` has a fixed position and destination. Those of the other packages are random.
* ``package3`` and ``package4`` appear 5 and 10 seconds after the start.

.. literalinclude:: ../examples/delivery_service.json
    :language: json

:download:`Download it <../examples/delivery_service.json>` and run it with:

.. code-block:: bash

    simfleet --config delivery_service.json --xmpp embedded

Open http://127.0.0.1:9000/app and press **Run**. At the end, the terminal shows the result:

.. code-block:: text

    delivery: services=4 completed=4 failed=0 unfinished=0

.. note::
    As some positions are random, each run is different. If a delivery has not finished when the time is over, it is
    counted in ``unfinished``: give the simulation more time in ``max_time``.
