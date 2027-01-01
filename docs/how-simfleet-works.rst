==================
How SimFleet works
==================

SimFleet simulates transport services in a city: taxis, deliveries, shared bikes, buses... This page explains the ideas
that you need before you write your own scenario.

Agents
======

Everything that takes part in a simulation is an *agent*: a program that decides on its own what to do and talks to the
other agents with messages. There are six types:

.. list-table::
    :header-rows: 1
    :widths: 20 80

    * - Agent
      - What it is
    * - Fleet manager
      - The company that runs a service
    * - Transport
      - A vehicle that gives a service: a taxi, a bike, a bus
    * - Customer
      - A person or a package that wants to go somewhere
    * - Station
      - A place that serves vehicles: a charging station, a bike station
    * - Stop
      - A public transport stop
    * - Vehicle
      - A vehicle that moves on its own, without customers

SimFleet also creates a *directory*, where the agents look for each other. You do not have to configure it.

How they work together
======================

In a taxi service, for example, the customer asks the fleet manager for a trip, the manager chooses a taxi, and the taxi
takes the customer to the destination:

.. figure:: images/how-simfleet-works.svg
    :align: center
    :alt: The customer asks the fleet manager, the manager chooses a transport and the transport takes the customer

    The agents of a service. In a taxi service, the transport is the taxi

The other services follow the same idea, with their own steps.

The agents of a service have the same *fleet type*. A customer asks the directory for the managers of the fleet type that
it wants.

Strategies
==========

The *strategy* of an agent decides what it does. For example, that of the manager of the taxis chooses the nearest free
taxi.

SimFleet has strategies for each service. You can also write your own, to try other ideas without changing the rest of
the simulation.

The life of a simulation
========================

1. **Loading**: SimFleet reads the scenario and creates the agents. If there is an error, the simulation stops here.
2. **Ready**: the agents are waiting for you to press **Run**.
3. **Running**: the agents move and you see them on the map.
4. **Finished**: the time is over, or you pressed **Stop**. SimFleet calculates the metrics and saves the results.

The scenario, with its agents and their strategies, is written in a file: see :doc:`configuration-file`.
