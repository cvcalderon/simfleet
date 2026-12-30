============
Installation
============

SimFleet needs Python 3.11, 3.12, 3.13 or 3.14. We recommend installing it in a virtual environment, which keeps its
packages apart from the rest of your system.

Create the environment and activate it on Linux or macOS:

.. code-block:: bash

    python3 -m venv simfleet-env
    source simfleet-env/bin/activate

On Windows:

.. code-block:: bat

    python -m venv simfleet-env
    simfleet-env\Scripts\activate

Install SimFleet
================

Install the latest release:

.. code-block:: bash

    pip install simfleet

To use the development version instead, install it from the sources:

.. code-block:: bash

    git clone https://github.com/javipalanca/simfleet.git
    cd simfleet
    pip install .

Check the installation
======================

.. code-block:: bash

    simfleet --help

You should see the options of the command. If ``--xmpp`` is not one of them, you have an older version than the one
described in this manual.

What a simulation needs
=======================

SimFleet uses three services while it runs. You do not have to install any of them to start:

* An **XMPP server**, for the messages between the agents. The option ``--xmpp embedded`` starts one with the
  simulation. Without it, SimFleet connects to a server that is already running.
* An **OSRM server**, for the routes through the streets. By default, it is the public server of the OSRM project.
* The **map** of the web page, from OpenStreetMap.

The routes and the map need an internet connection.

.. note::
    The public OSRM server is shared by many people: use it for small tests. For larger simulations, run your own
    OSRM server and write its address in the ``route_host`` field of the scenario.

Now run your first simulation with the :doc:`quickstart`.
