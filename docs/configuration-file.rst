======================
The configuration file
======================

A scenario is written in a JSON file. It has some general fields, such as the name and the duration of the simulation,
and one list for each type of agent.

The structure of the file
=========================

This is an empty scenario. You can copy it to start your own:

.. code-block:: json

    {
        "simulation_name": "my_city",
        "coords": [39.4699, -0.3763],
        "zoom": 14,
        "max_time": 300,
        "fleets": [],
        "transports": [],
        "customers": [],
        "stations": [],
        "stops": [],
        "vehicles": []
    }

.. hint::
    Write only the lists that you need. The general fields are optional too.

Agent lists
===========

Each list has the agents of one type:

.. list-table::
    :header-rows: 1
    :widths: 30 70

    * - Field
      - Description
    * - ``fleets``
      - Fleet managers
    * - ``transports``
      - Transports
    * - ``customers``
      - Customers
    * - ``stations``
      - Stations
    * - ``stops``
      - Public transport stops
    * - ``vehicles``
      - Vehicles that move on their own

Simulation settings
===================

.. list-table::
    :header-rows: 1
    :widths: 25 75

    * - Field
      - Description
    * - ``simulation_name``
      - Name of the simulation
    * - ``max_time``
      - Duration in seconds (without it, until you press **Stop**)
    * - ``coords``
      - Centre of the map: ``[latitude, longitude]`` or the name of a city
    * - ``zoom``
      - Initial zoom of the map

.. note::
    The random positions are near the centre of the map. With a higher zoom, they are closer to it.

The fields of an agent
======================

Each agent is a dictionary inside its list. For example, this is a taxi, in the list ``transports``:

.. code-block:: json

    {
        "name": "taxi1",
        "class": "simfleet.common.lib.transports.models.taxi.TaxiAgent",
        "fleet_type": "taxi",
        "registration": {"fleet": "fleet1"},
        "position": [39.4704, -0.3768]
    }

These fields are common to most of the agents:

.. list-table::
    :header-rows: 1
    :widths: 25 75

    * - Field
      - Description
    * - ``name``
      - Name of the agent (unique, without spaces)
    * - ``class``
      - Type of agent, with the format ``module.file.Class``
    * - ``fleet_type``
      - Type of fleet
    * - ``registration``
      - Fleet manager of the agent: its ``name``, in ``fleet``
    * - ``position``
      - Initial position, as ``[latitude, longitude]`` (optional; random by default)
    * - ``strategy``
      - Strategy of the agent (optional)

Each service has its own fields too. See, for example, those of the :doc:`taxi service <services/taxi>`.

Default strategies
==================

To give the same strategy to all the agents of a list, write it only once, in these general fields:

.. list-table::
    :header-rows: 1
    :widths: 35 65

    * - Field
      - Description
    * - ``fleetmanager_strategy``
      - Strategy of the fleet managers
    * - ``transport_strategy``
      - Strategy of the transports
    * - ``customer_strategy``
      - Strategy of the customers
    * - ``station_strategy``
      - Service of the stations
    * - ``stop_strategy``
      - Strategy of the stops
    * - ``vehicle_strategy``
      - Strategy of the vehicles

If an agent has its own ``strategy``, it uses that one. Without any of these fields, the fleet managers, the transports
and the customers use the strategies of the taxi service.

Servers and metrics
===================

You do not need to change these fields to start:

.. list-table::
    :header-rows: 1
    :widths: 25 75

    * - Field
      - Description
    * - ``route_host``
      - Address of the OSRM server (``http://router.project-osrm.org/`` by default)
    * - ``host``
      - Address of the XMPP server (``127.0.0.1`` by default)
    * - ``xmpp_port``
      - Port of the XMPP server (``5222`` by default)
    * - ``http_ip``
      - Address of the web page (``127.0.0.1`` by default)
    * - ``http_port``
      - Port of the web page (``9000`` by default)
    * - ``mobility_metrics``
      - Class that calculates the metrics (that of SimFleet by default)

Common errors
=============

If the scenario has an error, the simulation does not start and the terminal shows a message, with the agent that has the
error. These are the most common ones:

.. list-table::
    :header-rows: 1
    :widths: 55 45

    * - Message
      - What to do
    * - ``missing field "class"``
      - Write the field in that agent
    * - ``the fleet "fleet2" is not in the scenario``
      - Check the ``fleet`` of its ``registration``
    * - ``no fleet of the scenario has the fleet_type "delivery"``
      - Use the ``fleet_type`` of one of your fleets
    * - ``two agents have the same name "taxi1"``
      - Change one of the names
