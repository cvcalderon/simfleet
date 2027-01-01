==========
Quickstart
==========

In this tutorial you will run a small taxi service in Valencia: two taxis and three customers. You will watch it on a
map, read its results and see what changes with one more taxi. It takes about ten minutes.

.. figure:: images/quickstart/running.png
    :align: center
    :alt: The web page of SimFleet with the taxis on their way

    What you will see: the taxis (orange) and their routes, and the customers (blue)

You need SimFleet installed (see :doc:`installation`) and an internet connection.

1. Write the scenario
=====================

A simulation is described in a JSON file called *scenario*. Create a folder for your simulations and save this file in
it with the name ``taxis.json`` (or :download:`download it <examples/taxis.json>`):

.. literalinclude:: examples/taxis.json
    :language: json

These are its parts:

* The first fields are the name of the simulation, the centre of the map, its zoom and the time that the simulation
  lasts, in seconds.
* ``fleets`` has the **fleet manager**. It receives the requests of the customers and gives each one to a taxi.
* ``transports`` has the **taxis**, with their initial position and their speed in km/h. The speed is very high on
  purpose, so you do not have to wait. ``registration`` says which fleet each taxi belongs to.
* ``customers`` has the **customers**: where each one is and where it wants to go. The third one appears five seconds
  after the start (``delay``).

.. note::
    Every position is written as ``[latitude, longitude]``.

2. Start SimFleet
=================

Open a terminal in the folder of the file and run:

.. code-block:: bash

    simfleet --config taxis.json --xmpp embedded

SimFleet creates the agents and waits for you. It is ready when you see these lines:

.. code-block:: text

    Web interface running at http://127.0.0.1:9000/app
    ...
    Simulation state: READY

.. note::
    Leave the terminal open: the simulation runs in it.

3. Run the simulation
=====================

Open http://127.0.0.1:9000/app in your browser. The page shows the map, the list of agents on the left and the state
of the simulation at the top.

.. figure:: images/quickstart/ready.png
    :align: center
    :alt: The page before the simulation starts

    The simulation is ready to start: two taxis and the first two customers

Press **Run**. The two taxis go to pick up the first two customers and take them to their destinations. The third
customer has to wait, because no taxi is free.

.. hint::
    A circle with a number is a group of agents that are close to each other: click it, or zoom in, to separate them.

4. Look at an agent
===================

Click a taxi on the map, or open **Transports** in the list and click ``taxi1``. A panel shows what the agent is doing
and its route is highlighted.

.. figure:: images/quickstart/detail.png
    :align: center
    :alt: The details of a taxi

    The details of ``taxi1`` on its way to ``customer1``

In the box at the bottom left, choose **Colour by: Status** to see at a glance who is waiting and who is moving.

5. Read the results
===================

The simulation ends when its time is over, three minutes in this scenario. You can end it before with **Stop**. The
terminal shows a summary for each type of service:

.. code-block:: text

    Simulation Results:
    taxi: services=3 completed=3 failed=0 unfinished=0

The three customers reached their destinations. The results are saved in a new folder inside ``runs``, with the name of
the simulation and its date. These are the main files:

* ``simfleet_metrics_taxi.json``: the metrics of the taxi service.
* ``events.json``: everything that happened, event by event.
* ``simulation.log``: the messages of the terminal.

Open ``simfleet_metrics_taxi.json`` and look for ``waiting_time_s`` in each service: the seconds that each customer
waited for the taxi. The first two customers waited 13 and 9 seconds. ``customer3`` waited 78 seconds, because both
taxis were busy.

.. note::
    Your numbers will be similar, but not the same: they depend a little on each run.

6. Add a taxi
=============

Would one more taxi help? In ``taxis.json``, write a comma after the ``}`` that closes ``taxi2`` and add this taxi:

.. code-block:: json

    {
        "name": "taxi3",
        "class": "simfleet.common.lib.transports.models.taxi.TaxiAgent",
        "fleet_type": "taxi",
        "registration": {"fleet": "fleet1"},
        "position": [39.4600, -0.3650],
        "speed": 500
    }

Run it again. With ``--autorun`` it starts without pressing **Run**:

.. code-block:: bash

    simfleet --config taxis.json --xmpp embedded --autorun

Now ``customer3`` waits 8 seconds instead of 78: the new taxi was free and close to it.

You have written a scenario, run it, and used its results to compare two fleets.

Next steps
==========

* :doc:`how-simfleet-works`: the agents, the strategies and the life of a simulation.
* :doc:`configuration-file`: how to write your own scenario.
* :doc:`running-a-simulation`: the options of the command, the servers and the web page.
* :doc:`results`: the files, the metrics and the events of a simulation.
* :doc:`services/taxi`: all the fields of the service that you have used.
