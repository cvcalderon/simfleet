# -*- coding: utf-8 -*-

"""Console script for SimFleet."""
import logging
import sys
import spade
import asyncio
from pathlib import Path

import signal

import click
from loguru import logger

from simfleet.config import settings
from simfleet.simulator import SimulatorAgent
from simfleet.metrics.lib.mobilitystatistics import EDUCATIONAL_RESULT_FILES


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
    "-v",
    "--verbose",
    count=True,
    help="Show verbose debug level: -v level 1, -vv level 2, -vvv level 3, -vvvv level 4",
)
def main(name, output, max_time, autorun, config, verbose):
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

    # The educational statistics processor owns these output filenames.
    if output:
        destination = Path(output).resolve()
        reserved = {Path(name).resolve(): name for name in EDUCATIONAL_RESULT_FILES}
        if destination in reserved:
            if reserved[destination] != "simfleet_events.json":
                raise click.ClickException("--output cannot overwrite an educational metrics file")
            logger.info("Educational events will be exported by the statistics processor")
            output = None

    simfleet_config = settings.SimfleetConfig(config, name, max_time, verbose)

    simulator_name = "simulator_{}@{}".format(
        simfleet_config.simulation_name, simfleet_config.host
    )

    simulator = SimulatorAgent(config=simfleet_config, agentjid=simulator_name, password=simfleet_config.simulation_password)

    async def run_simulation():
        loop = asyncio.get_running_loop()
        stop_event = asyncio.Event()
        try:
            try:
                loop.add_signal_handler(signal.SIGINT, stop_event.set)
            except NotImplementedError:
                logger.debug("Signal handlers are unavailable on this event loop")

            await simulator.start()

            if autorun:
                simulator.run()

            while not simulator.is_simulation_finished() and not stop_event.is_set():
                await asyncio.sleep(0.5)

            await simulator.stop()

            if simulator.startup_error is not None:
                logger.error(simulator.startup_error)
                sys.exit(1)

            if output:
                await simulator.write_file(output)

            sys.exit(0)

        except Exception as e:
            logger.error(f"An error occurred: {e}")
            sys.exit(1)

    spade.run(run_simulation())


if __name__ == "__main__":
    main()
