=====================
Electric taxi service
=====================

This service works like the :doc:`taxi service <taxi>`, but the taxis are electric: they have a limited autonomy and
recharge at the stations.

The agents
==========

* **Fleet manager**: the taxi company. It receives the requests of the customers and sends each one to the nearest taxi
  that is free.
* **Electric taxis**: the vehicles, with an autonomy in kilometres. Each one belongs to a fleet manager.
* **Customers**: the people that want to travel. Each one makes one trip, from its position to its destination.
* **Charging stations**: the places where the taxis recharge. Each one serves a number of taxis at the same time.

A trip has these steps:

1. The customer asks the fleet manager for a taxi.
2. The fleet manager sends the request to the nearest free taxi. If there is none, the customer asks again a few seconds
   later.
3. The taxi checks its autonomy. If it is not enough for the trip, it rejects the request and goes to recharge.
4. The taxi goes to the position of the customer and picks them up.
5. The taxi takes the customer to the destination. The trip of the customer ends here.
6. The taxi returns to a starting point of its fleet, or waits where it is. It depends on its strategy: see
   :ref:`services/electric-taxi:Strategies`.

A recharge has these steps:

1. The taxi goes to the nearest station.
2. If the station is full, the taxi waits for its turn.
3. The taxi recharges completely and is free again.

.. note::
    The autonomy is enough if the taxi can reach the customer and the destination with 2 km left over.

The configuration file
======================

The service needs one fleet manager, in the list ``fleets``; the taxis, in ``transports``; the customers, in
``customers``; and the charging stations, in ``stations``. These are the fields of each agent.

Fleet manager
-------------

.. code-block:: json

    {
        "name": "fleet1",
        "class": "simfleet.common.agents.fleetmanager.FleetManagerAgent",
        "fleet_type": "electric_taxi"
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

Electric taxi
-------------

.. code-block:: json

    {
        "name": "taxi1",
        "class": "simfleet.common.lib.transports.models.electrictaxi.ElectricTaxiAgent",
        "fleet_type": "electric_taxi",
        "registration": {"fleet": "fleet1"},
        "service": "electricity",
        "autonomy": 30,
        "current_autonomy": 4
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
    * - ``service``
      - Service that it needs: the ``type`` of the service of the stations
    * - ``autonomy``
      - Maximum autonomy in km (optional; 2000 by default)
    * - ``current_autonomy``
      - Autonomy at the start in km (optional; the maximum by default)
    * - ``position``
      - Starting point, as ``[latitude, longitude]`` (optional; random by default)
    * - ``speed``
      - Speed in km/h (optional; 500 by default)
    * - ``delay``
      - Seconds until the taxi appears (optional; from the start by default)
    * - ``icon``
      - Icon of the taxi in the web page (optional; an electric car by default)
    * - ``password``
      - Password of the agent in the XMPP server (optional; random by default)

.. note::
    Write ``service`` in every taxi, and at least one station with that service. If not, a taxi without autonomy looks
    for a station for ever and does not serve any customer.

.. hint::
    With the default autonomy, 2000 km, the taxis almost never recharge.

Customer
--------

.. code-block:: json

    {
        "name": "customer1",
        "class": "simfleet.common.lib.customers.models.taxicustomer.TaxiCustomerAgent",
        "fleet_type": "electric_taxi",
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

Charging station
----------------

.. code-block:: json

    {
        "name": "station1",
        "class": "simfleet.common.lib.stations.models.chargingstation.ChargingStationAgent",
        "position": [39.4662, -0.3750],
        "services": [
            {
                "type": "electricity",
                "mode": "behaviour",
                "behaviour": "simfleet.common.lib.stations.models.chargingstation.ChargingService",
                "slots": 1,
                "args": {"power": 5}
            }
        ]
    }

.. list-table::
    :header-rows: 1
    :widths: 20 80

    * - Field
      - Description
    * - ``name``
      - Name of the station (unique)
    * - ``class``
      - Class of the agent, as in the example
    * - ``services``
      - List with the services of the station
    * - ``position``
      - Where the station is, as ``[latitude, longitude]`` (optional; random by default)
    * - ``icon``
      - Icon of the station in the web page (optional; a charging station by default)
    * - ``password``
      - Password of the agent in the XMPP server (optional; random by default)

Each service of the list has these fields:

.. list-table::
    :header-rows: 1
    :widths: 20 80

    * - Field
      - Description
    * - ``type``
      - Name of the service. The taxis write it in their field ``service``
    * - ``mode``
      - ``behaviour``, for a service that takes some time
    * - ``behaviour``
      - Class of the service, as in the example
    * - ``slots``
      - Number of taxis that can recharge at the same time
    * - ``args``
      - Options of the service: ``power``, the km recharged in a second

Strategies
----------

These fields, outside the lists, give the strategies of the electric taxi service to all the agents:

.. code-block:: json

    {
        "fleetmanager_strategy": "simfleet.common.lib.fleet.strategies.taxifleetmanager.TaxiFleetManagerStrategy",
        "transport_strategy": "simfleet.common.lib.transports.strategies.electrictaxi.FSMElectricTaxiBehaviour",
        "customer_strategy": "simfleet.common.lib.customers.strategies.taxicustomer.AcceptFirstElectricTaxiRequestBehaviour"
    }

The taxis have two strategies, both in ``simfleet.common.lib.transports.strategies.electrictaxi``:

.. list-table::
    :header-rows: 1
    :widths: 35 65

    * - Strategy
      - After each trip
    * - ``FSMElectricTaxiBehaviour``
      - **With return**: goes to the nearest starting point of its fleet
    * - ``FSMNPRElectricTaxiBehaviour``
      - **Without return**: waits where it is, free for the next request

.. note::
    The starting points are the initial positions of the taxis of the fleet. A taxi can return to that of another taxi.

To change the strategy of only one agent, write it in the field ``strategy`` of that agent.

Complete example
================

This scenario has one fleet manager, two taxis, four customers and one station:

* ``taxi1`` starts with 4 km of autonomy, so it has to recharge soon. ``taxi2`` starts with the maximum, 30 km.
* ``customer1`` has a fixed position and destination. Those of the other customers are random.
* ``customer3`` and ``customer4`` appear 5 and 10 seconds after the start.
* ``station1`` can recharge one taxi at a time.

.. literalinclude:: ../examples/electric_taxi_service.json
    :language: json

:download:`Download it <../examples/electric_taxi_service.json>` and run it with:

.. code-block:: bash

    simfleet --config electric_taxi_service.json --xmpp embedded

Open http://127.0.0.1:9000/app and press **Run**. At the end, the terminal shows the result:

.. code-block:: text

    electric_taxi: services=4 completed=4 failed=0 unfinished=0

.. note::
    As some positions are random, each run is different. If a trip has not finished when the time is over, it is counted
    in ``unfinished``: give the simulation more time in ``max_time``.
