# -*- coding: utf-8 -*-

"""Console script for SimFleet."""
import logging
import sys
import spade
import asyncio

import signal

import click
from loguru import logger

from simfleet.config import settings
from simfleet.simulator import SimulatorAgent, FAILED
from simfleet.utils.helpers import create_run_dir, write_json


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
    "-v",
    "--verbose",
    count=True,
    help="Show verbose debug level: -v level 1, -vv level 2, -vvv level 3, -vvvv level 4",
)
def main(name, output, max_time, autorun, config, results_dir, verbose):
    """
    Console script for SimFleet.
    """
    if verbose > 0:
        logger.remove()
        logger.add(sys.stderr, level="DEBUG")
    else:
        logger.remove()
        logger.add(sys.stderr, level="INFO")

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

    try:
        run_dir = create_run_dir(results_dir, simfleet_config.simulation_name)
    except OSError as e:
        logger.error("The results folder could not be created in {}: {}".format(results_dir, e))
        sys.exit(1)
    logger.add(str(run_dir / "simulation.log"), level="INFO", encoding="utf-8")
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
        simulator.save_config()
    except Exception as e:
        logger.error("The simulation could not be created: {}".format(e))
        write_json(
            run_dir / "run.json", {"state": FAILED, "message": str(e)}
        )
        sys.exit(1)

    async def run_simulation():
        loop = asyncio.get_running_loop()
        stop_event = asyncio.Event()
        loop.add_signal_handler(signal.SIGINT, stop_event.set)

        try:
            await simulator.start()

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

    spade.run(run_simulation())


if __name__ == "__main__":
    main()
