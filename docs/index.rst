SimFleet
========

SimFleet is a multi-agent simulator of transport services, built on SPADE_. Customers, transports, fleet managers,
stations and stops are agents, each one with its own strategy, and they move over the real street network of a city.
You describe the scenario in a JSON file, run it, watch it on a map and get its metrics.

Start with :doc:`installation` and :doc:`quickstart`.

.. _SPADE: https://github.com/javipalanca/spade

.. toctree::
   :maxdepth: 2
   :caption: Getting started

   installation
   quickstart

.. toctree::
   :maxdepth: 2
   :caption: User guide

   how-simfleet-works
   configuration-file
   running-a-simulation
   results

.. toctree::
   :maxdepth: 1
   :caption: Transport services

   services/taxi
   services/delivery
   services/electric-taxi
   services/vehicles

.. toctree::
   :maxdepth: 1
   :caption: Reference

   api

.. toctree::
   :maxdepth: 1
   :caption: Project

   contributing
   authors
   history

* :ref:`genindex`
* :ref:`modindex`
