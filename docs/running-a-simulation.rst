====================
Running a simulation
====================

You run a scenario with the command ``simfleet`` and follow the simulation in a web page.

The command
===========

Open a terminal in the folder of your scenario and run:

.. code-block:: bash

    simfleet --config taxis.json --xmpp embedded

SimFleet creates the agents and waits for you. Open http://127.0.0.1:9000/app in your browser and press **Run**.

.. hint::
    With ``--autorun``, the simulation starts on its own. You do not need the web page.

Options of the command
======================

.. list-table::
    :header-rows: 1
    :widths: 30 70

    * - Option
      - Description
    * - ``-c``, ``--config``
      - File of the scenario
    * - ``-r``, ``--autorun``
      - Starts the simulation without pressing **Run**
    * - ``-mt``, ``--max-time``
      - Duration in seconds
    * - ``-n``, ``--name``
      - Name of the simulation
    * - ``--xmpp``
      - XMPP server: ``external`` (default) or ``embedded``
    * - ``--results-dir``
      - Folder of the results (``runs`` by default)
    * - ``-o``, ``--output``
      - Saves another copy of the events in this file
    * - ``-v``, ``--verbose``
      - Shows more messages in the terminal
    * - ``--help``
      - Shows the options

.. note::
    ``--max-time`` and ``--name`` replace the values of the scenario.

The XMPP server
===============

The agents send their messages through an XMPP server. There are two ways to have one:

* **Embedded** (``--xmpp embedded``): SimFleet starts and stops the server with the simulation. It is the easiest one.
* **External** (by default): SimFleet connects to a server that is already running, such as Prosody_, or that of SPADE,
  which you start in another terminal with ``spade run``.

.. note::
    An external server keeps the accounts of the agents. Write a ``password`` in every agent of the scenario. If not,
    the second simulation fails with the message ``Could not authenticate the agent``.

.. _Prosody: https://prosody.im

The route server
================

The routes come from an OSRM server. By default, it is the public server of the OSRM project.

.. note::
    The public server is only for small tests. For larger simulations, run your own OSRM server and write its address in
    the field ``route_host`` of the scenario.

The web page
============

.. figure:: images/quickstart/running.png
    :align: center
    :alt: The web page during a simulation

    The web page during a simulation

* **Top bar**: the state of the simulation and its time.
* **Run** and **Stop**: start and end the simulation.
* **List of agents**: the agents of each type, with a search. Click an agent to see its details.
* **Map**: the agents and their routes. The button below the zoom changes the colours of the map.
* **Box at the bottom**: colours the agents by type or by status, groups those that are close to each other, and shows or
  hides the routes.

The end of the simulation
=========================

The simulation ends when its time (``max_time``) is over, or when you press **Stop**, or ``Ctrl+C`` in the terminal. The
terminal shows a summary and the results are saved in the folder ``runs``: see :doc:`results`.

.. hint::
    You can leave the web page open: it reloads when the next simulation starts.
