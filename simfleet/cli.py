# -*- coding: utf-8 -*-

"""Console script for SimFleet."""
import errno
import logging
import socket
import sys
import spade
import asyncio

import signal

import click
from loguru import logger
from spade.agent import AuthenticationFailure, DisconnectedException

from simfleet.config import settings
from simfleet.simulator import SimulatorAgent, FAILED
from simfleet.utils.helpers import create_run_dir, write_json

# Hosts accepted by --xmpp embedded: the agents connect to the machine of their domain
LOCAL_HOSTS = ("localhost", "127.0.0.1", "::1")


def configure_logging(verbose, run_dir=None):
    """
    Configures the log: the console and, once the results folder exists, its simulation.log.
    The embedded XMPP server of SPADE removes the log handlers when it starts, so this is
    called again then.

    Args:
        verbose (int): verbosity level (DEBUG in the console from 1).
        run_dir (Path): results folder of the run (None: no simulation.log yet).
    """
    logger.remove()
    logger.add(sys.stderr, level="DEBUG" if verbose > 0 else "INFO")
    if run_dir:
        logger.add(str(run_dir / "simulation.log"), level="INFO", encoding="utf-8")


def find_free_port(host):
    """
    Returns a free TCP port of a host. The embedded XMPP server needs a server-to-server
    port that SimFleet does not use; a free one avoids a clash with another server
    (e.g. Prosody listens on 5269).
    """
    with socket.socket(socket.AF_INET6 if ":" in host else socket.AF_INET) as s:
        s.bind((host, 0))
        return s.getsockname()[1]


def xmpp_error_message(error, host, port):
    """
    Returns a clear message for an error connecting to an external XMPP server.

    Args:
        error (Exception): the error raised by SPADE.
        host (str): host of the scenario.
        port (int): XMPP port of the scenario.
    """
    if isinstance(error, AuthenticationFailure):
        return (
            "The XMPP server at {}:{} did not accept the account of the simulator. If the server "
            "is Prosody, set allow_registration = true; if the account already exists, its "
            "password is different.".format(host, port)
        )
    return (
        "Could not connect to the XMPP server at {}:{}. Start the server (Prosody or "
        "'spade run') or use --xmpp embedded.".format(host, port)
    )


@click.command()
@click.option("-n", "--name", help="Name of the simulation execution.")
@click.option(
    "-o", "--output", help="Filename for saving simulation events in JSON format."
)
@click.option(
    "-mt", "--max-time", help="Maximum simulation time (in seconds).", type=int
)
@click.option(
    "-r",
    "--autorun",
    help="Run simulation as soon as the agents are ready.",
    is_flag=True,
)
@click.option("-c", "--config", help="Filename of JSON file with initial config.")
@click.option(
    "--results-dir",
    default="runs",
    show_default=True,
    help="Folder where each run saves its results, in a subfolder <name>_<date>.",
)
@click.option(
    "--xmpp",
    type=click.Choice(["external", "embedded"]),
    default="external",
    show_default=True,
    help="XMPP server: external (already running, e.g. Prosody or 'spade run') or embedded "
    "(SPADE's server, started and stopped with the simulation; the host must be local).",
)
@click.option(
    "-v",
    "--verbose",
    count=True,
    help="Show verbose debug level: -v level 1, -vv level 2, -vvv level 3, -vvvv level 4",
)
def main(name, output, max_time, autorun, config, results_dir, xmpp, verbose):
    """
    Console script for SimFleet.
    """
    configure_logging(verbose)

    logging.getLogger("aiohttp").setLevel(logging.WARNING)
    logging.getLogger("aioopenssl").setLevel(logging.WARNING)
    logging.getLogger("aiosasl").setLevel(logging.WARNING)
    logging.getLogger("asyncio").setLevel(logging.WARNING)
    logging.getLogger("spade").setLevel(logging.WARNING)
    if verbose > 2:
        logging.getLogger("spade").setLevel(logging.INFO)
    if verbose > 3:
        logging.getLogger("slixmpp").setLevel(logging.INFO)
    else:
        logging.getLogger("slixmpp").setLevel(logging.WARNING)

    try:
        simfleet_config = settings.SimfleetConfig(config, name, max_time, verbose)
    except Exception as e:
        logger.error("The configuration could not be loaded: {}".format(e))
        sys.exit(1)

    host, port = simfleet_config.host, simfleet_config.xmpp_port
    if xmpp == "embedded" and host not in LOCAL_HOSTS:
        logger.error(
            'With --xmpp embedded the "host" of the scenario must be local ({}), and it is "{}". '
            "Use --xmpp external with the XMPP server of that host.".format(", ".join(LOCAL_HOSTS), host)
        )
        sys.exit(1)

    try:
        run_dir = create_run_dir(results_dir, simfleet_config.simulation_name)
    except OSError as e:
        logger.error("The results folder could not be created in {}: {}".format(results_dir, e))
        sys.exit(1)
    configure_logging(verbose, run_dir)
    logger.info("Results folder: {}".format(run_dir))

    simulator_name = "simulator_{}@{}".format(
        simfleet_config.simulation_name, simfleet_config.host
    )

    try:
        simulator = SimulatorAgent(
            config=simfleet_config,
            agentjid=simulator_name,
            password=simfleet_config.simulation_password,
            results_dir=run_dir,
        )
        simulator.xmpp_mode = xmpp
        simulator.save_config()
    except Exception as e:
        logger.error("The simulation could not be created: {}".format(e))
        write_json(
            run_dir / "run.json", {"state": FAILED, "message": str(e)}
        )
        sys.exit(1)

    async def run_simulation():
        if xmpp == "embedded":
            configure_logging(verbose, run_dir)  # SPADE removed the handlers
            logger.info("XMPP server: embedded (SPADE) at {}:{}".format(host, port))
        else:
            logger.info("XMPP server: external at {}:{}".format(host, port))
        loop = asyncio.get_running_loop()
        stop_event = asyncio.Event()
        loop.add_signal_handler(signal.SIGINT, stop_event.set)

        try:
            try:
                await simulator.start()
            except (DisconnectedException, AuthenticationFailure) as e:
                simulator.fail(xmpp_error_message(e, host, port))
                simulator.save_results()
                sys.exit(1)

            if autorun:
                simulator.run()

            while not simulator.is_simulation_finished() and not stop_event.is_set():
                await asyncio.sleep(0.5)

            if stop_event.is_set():
                simulator.stopped = True

            await simulator.stop()

            if output and simulator.simulation_state != FAILED:
                await simulator.write_file(output)

        except Exception as e:
            logger.exception("The simulation failed")
            simulator.fail(str(e))
            simulator.save_results()
            sys.exit(1)

        sys.exit(1 if simulator.simulation_state == FAILED else 0)

    if xmpp == "external":
        spade.run(run_simulation())
        return

    options = {"host": host, "client_port": port, "server_port": find_free_port(host)}
    try:
        spade.run(run_simulation(), embedded_xmpp_server=True, xmpp_server_options=options)
    except (OSError, RuntimeError) as e:
        configure_logging(verbose, run_dir)
        if isinstance(e, OSError) and e.errno == errno.EADDRINUSE:
            reason = "the port {} is already in use".format(port)
        else:
            reason = str(e)
        message = (
            "The embedded XMPP server could not start at {}:{}: {}. If another XMPP server is "
            'running, stop it or change "xmpp_port" in the scenario.'.format(host, port, reason)
        )
        simulator.fail(message)
        simulator.save_results()
        sys.exit(1)


if __name__ == "__main__":
    main()
