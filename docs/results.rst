=======
Results
=======

When a simulation ends, SimFleet shows a summary in the terminal and saves the results in a folder.

The summary
===========

.. code-block:: text

    taxi: services=4 completed=4 failed=0 unfinished=0

There is one line for each type of service. A *service* is the trip of a customer. It is *unfinished* if the time is over
before the customer arrives.

The results folder
==================

Each run has its own folder inside ``runs``, with the name of the simulation and its date:

.. list-table::
    :header-rows: 1
    :widths: 40 60

    * - File
      - Content
    * - ``simfleet_metrics_<service>.json``
      - Metrics of each type of service
    * - ``events.json``
      - Everything that happened, event by event
    * - ``run.json``
      - Summary of the run: duration, number of agents, versions
    * - ``config.json``
      - The scenario that was used
    * - ``simulation.log``
      - The messages of the terminal
    * - ``xmpp.log``
      - The messages of the embedded XMPP server

.. note::
    SimFleet writes the metrics of all the services. Those of the services that you do not use are at zero.

The metrics
===========

The metrics file of a service, such as ``simfleet_metrics_taxi.json``, has three main parts:

* ``summary``: the totals of the service.
* ``user_services``: one entry for each trip.
* ``transports``: one entry for each vehicle. It is empty in the sharing services.

These are the most useful metrics of ``summary``:

.. list-table::
    :header-rows: 1
    :widths: 35 65

    * - Metric
      - Description
    * - ``completed_services``
      - Trips that finished
    * - ``average_waiting_time_s``
      - Seconds from the request to the start of the trip
    * - ``average_service_time_s``
      - Seconds from the start of the trip to the destination
    * - ``average_total_time_s``
      - Seconds from the request to the destination
    * - ``total_distance_m``
      - Total distance, in metres

The total distance is the sum of three:

* ``approach_distance_m``: before the trip, such as that of a taxi on its way to the customer.
* ``service_distance_m``: during the trip.
* ``auxiliary_distance_m``: the rest, such as the return of a taxi.

.. note::
    The electric taxis and the public transport have more metrics, such as the recharges or the occupancy.

The events
==========

The metrics are calculated from the events that the agents send during the simulation. Each event says who sent it, when
(in seconds from the start) and what happened:

.. code-block:: json

    {
        "name": "customer1@127.0.0.1",
        "timestamp": 7.03,
        "event_type": "service_completed",
        "class_type": "TaxiCustomerAgent",
        "details": {"modality": "taxi", "transport_id": "taxi1@127.0.0.1"}
    }

.. list-table::
    :header-rows: 1
    :widths: 35 65

    * - Event
      - When
    * - ``initial_event``, ``final_event``
      - An agent starts and ends
    * - ``service_requested``
      - A customer asks for a trip
    * - ``service_assigned``
      - The customer has a transport
    * - ``service_started``
      - The trip starts
    * - ``service_completed``
      - The customer arrives
    * - ``service_failed``
      - The trip fails
    * - ``movement_completed``
      - A movement ends
    * - ``charging_arrived``
      - An electric taxi arrives at a station
    * - ``charging_started``
      - The recharge starts
    * - ``charging_completed``
      - The recharge ends

.. hint::
    To calculate your own metrics, write a class and put it in the field ``mobility_metrics`` of the scenario.
