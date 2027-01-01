============
Taxi service
============

This service simulates the taxis of a city, coordinated by a fleet manager. The customers ask the manager for a taxi, and
the manager gives each request to one of its taxis.

The agents
==========

* **Fleet manager**: the taxi company. It receives the requests of the customers and sends each one to the nearest taxi
  that is free.
* **Taxis**: the vehicles. Each one belongs to a fleet manager.
* **Customers**: the people that want to travel. Each one makes one trip, from its position to its destination.

A trip has these steps:

1. The customer asks the fleet manager for a taxi.
2. The fleet manager sends the request to the nearest free taxi. If there is none, the customer asks again a few seconds
   later.
3. The taxi goes to the position of the customer and picks them up.
4. The taxi takes the customer to the destination. The trip of the customer ends here.
5. The taxi goes to the nearest starting point of the taxis of its fleet. When it arrives, it is free again.

.. note::
    The starting points are the initial positions of the taxis of the fleet. A taxi can return to that of another taxi.

The configuration file
======================

The service needs one fleet manager, in the list ``fleets``; the taxis, in ``transports``; and the customers, in
``customers``. These are the fields of each agent.

Fleet manager
-------------

.. code-block:: json

    {
        "name": "fleet1",
        "class": "simfleet.common.agents.fleetmanager.FleetManagerAgent",
        "fleet_type": "taxi"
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
      - Type of the fleet. The taxis and the customers use the same one
    * - ``password``
      - Password of the agent in the XMPP server (optional; random by default)

Taxi
----

.. code-block:: json

    {
        "name": "taxi1",
        "class": "simfleet.common.lib.transports.models.taxi.TaxiAgent",
        "fleet_type": "taxi",
        "registration": {"fleet": "fleet1"},
        "position": [39.4704, -0.3768],
        "speed": 500
    }

.. list-table::
    :header-rows: 1
    :widths: 20 80

    * - Field
      - Description
    * - ``name``
      - Name of the taxi (unique)
    * - ``class``
      - Class of the agent, as in the example
    * - ``fleet_type``
      - Type of the fleet, the same as its fleet manager
    * - ``registration``
      - Fleet manager of the taxi: its ``name``, in ``fleet``
    * - ``position``
      - Starting point, as ``[latitude, longitude]`` (optional; random by default)
    * - ``speed``
      - Speed in km/h (optional; 500 by default)
    * - ``delay``
      - Seconds until the taxi appears (optional; from the start by default)
    * - ``icon``
      - Icon of the taxi in the web page (optional; a taxi by default)
    * - ``password``
      - Password of the agent in the XMPP server (optional; random by default)

Customer
--------

.. code-block:: json

    {
        "name": "customer1",
        "class": "simfleet.common.lib.customers.models.taxicustomer.TaxiCustomerAgent",
        "fleet_type": "taxi",
        "position": [39.4748, -0.3590],
        "destination": [39.4615, -0.3667]
    }

.. list-table::
    :header-rows: 1
    :widths: 20 80

    * - Field
      - Description
    * - ``name``
      - Name of the customer (unique)
    * - ``class``
      - Class of the agent, as in the example
    * - ``fleet_type``
      - Type of fleet that the customer wants to use
    * - ``position``
      - Where the customer is, as ``[latitude, longitude]`` (optional; random by default)
    * - ``destination``
      - Where the customer goes (optional; random by default)
    * - ``delay``
      - Seconds until the customer appears (optional; from the start by default)
    * - ``icon``
      - Icon of the customer in the web page (optional; a person by default)
    * - ``password``
      - Password of the agent in the XMPP server (optional; random by default)

Strategies
----------

The strategy of an agent is the class that decides what it does. These fields, outside the lists, give the strategies of
the taxi service to all the agents:

.. code-block:: json

    {
        "fleetmanager_strategy": "simfleet.common.lib.fleet.strategies.taxifleetmanager.TaxiFleetManagerStrategy",
        "transport_strategy": "simfleet.common.lib.transports.strategies.taxi.FSMTaxiBehaviour",
        "customer_strategy": "simfleet.common.lib.customers.strategies.taxicustomer.AcceptFirstTaxiRequestBehaviour"
    }

To change the strategy of only one agent, write it in the field ``strategy`` of that agent.

Complete example
================

This scenario has one fleet manager, two taxis and four customers:

* ``taxi1`` starts at a fixed position and ``taxi2`` at a random one.
* ``customer1`` has a fixed position and destination. Those of the other customers are random.
* ``customer3`` and ``customer4`` appear 5 and 10 seconds after the start.

.. literalinclude:: ../examples/taxi_service.json
    :language: json

:download:`Download it <../examples/taxi_service.json>` and run it with:

.. code-block:: bash

    simfleet --config taxi_service.json --xmpp embedded

Open http://127.0.0.1:9000/app and press **Run**. At the end, the terminal shows the result:

.. code-block:: text

    taxi: services=4 completed=4 failed=0 unfinished=0

.. note::
    As some positions are random, each run is different. If a trip has not finished when the time is over, it is counted
    in ``unfinished``: give the simulation more time in ``max_time``.
