===================
Autonomous vehicles
===================

The autonomous vehicles move on their own through the city, without fleet manager or customers. You can use them alone or
together with the transport services.

The agent
=========

A vehicle goes from its position to its destination. What it does next depends on its strategy:

.. list-table::
    :header-rows: 1
    :widths: 35 65

    * - Strategy
      - On arrival
    * - ``FSMOneShotVehicleBehaviour``
      - **One trip**: it stops there
    * - ``FSMCycleVehicleBehaviour``
      - **Without end**: it goes to a new random destination

.. note::
    The vehicles do not have metrics or events. Look at them in the web page, or in the messages of the terminal.

The configuration file
======================

The vehicles are in the list ``vehicles``.

Vehicle
-------

.. code-block:: json

    {
        "name": "vehicle1",
        "position": [39.4704, -0.3768],
        "destination": [39.4748, -0.3590]
    }

.. list-table::
    :header-rows: 1
    :widths: 20 80

    * - Field
      - Description
    * - ``name``
      - Name of the vehicle (unique)
    * - ``position``
      - Starting point, as ``[latitude, longitude]`` (optional; random by default)
    * - ``destination``
      - Where the vehicle goes first (optional; random by default)
    * - ``strategy``
      - Strategy of the vehicle (optional; one trip by default)
    * - ``speed``
      - Speed in km/h (optional; 500 by default)
    * - ``delay``
      - Seconds until the vehicle appears (optional; from the start by default)
    * - ``icon``
      - Icon of the vehicle in the web page (optional; a drone by default)
    * - ``password``
      - Password of the agent in the XMPP server (optional; random by default)

Strategies
----------

The two strategies are in ``simfleet.common.lib.vehicles.strategies.vehicle``. Without a strategy, a vehicle makes one
trip. To change that of all the vehicles, use this field, outside the lists:

.. code-block:: json

    {
        "vehicle_strategy": "simfleet.common.lib.vehicles.strategies.vehicle.FSMCycleVehicleBehaviour"
    }

To change the strategy of only one vehicle, write it in its field ``strategy``.

Complete example
================

This scenario has three vehicles:

* ``vehicle1`` makes one trip, with a fixed position and destination.
* ``vehicle2`` moves without end: first to a fixed destination and then to random ones.
* ``vehicle3`` makes one trip with a random position and destination. It appears 5 seconds after the start.

.. literalinclude:: ../examples/autonomous_vehicles.json
    :language: json

:download:`Download it <../examples/autonomous_vehicles.json>` and run it with:

.. code-block:: bash

    simfleet --config autonomous_vehicles.json --xmpp embedded

Open http://127.0.0.1:9000/app and press **Run**. The terminal shows a message each time that a vehicle arrives:

.. code-block:: text

    vehicle2@127.0.0.1 arrived at its destination
