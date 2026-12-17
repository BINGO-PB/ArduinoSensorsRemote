"""CLI entry point for ArduinoSensorsStream."""

from __future__ import annotations

import asyncio
import logging
import signal
import sys
from pathlib import Path
from typing import Optional

import click

from ArduinoSensorsStream.config.settings import load_settings
from ArduinoSensorsStream.arduino.deployer import ArduinoDeployer
from ArduinoSensorsStream.raspberry.deployer import RaspberryDeployer
from ArduinoSensorsStream.main import SensorStreamApp

_CONFIG_OPTION = click.option(
    "--config",
    "-c",
    default=None,
    type=click.Path(exists=True, dir_okay=False),
    help="Path to settings.toml (default: auto-discover).",
)


@click.group()
@click.option("--verbose", "-v", is_flag=True, help="Enable debug logging.")
def main(verbose: bool) -> None:
    """ArduinoSensorsStream – stream sensor data from Arduino via Raspberry Pi."""
    level = logging.DEBUG if verbose else logging.INFO
    logging.basicConfig(
        level=level,
        format="%(asctime)s %(levelname)-8s %(name)s: %(message)s",
        stream=sys.stderr,
    )


@main.command("deploy-arduino")
@_CONFIG_OPTION
@click.option(
    "--sketch",
    default=None,
    type=click.Path(exists=True, file_okay=False),
    help="Path to a custom Arduino sketch directory (optional).",
)
def deploy_arduino(config: Optional[str], sketch: Optional[str]) -> None:
    """Compile and upload StandardFirmata to the Arduino."""
    cfg = load_settings(config)
    deployer = ArduinoDeployer(cfg["arduino"])
    deployer.install_libraries()
    deployer.deploy(sketch)
    click.echo("Arduino deploy complete.")


@main.command("deploy-raspberry")
@_CONFIG_OPTION
@click.option(
    "--skip-arduino",
    is_flag=True,
    help="Nao reenvia o sketch do Arduino; apenas payload e servidor.",
)
def deploy_raspberry(config: Optional[str], skip_arduino: bool) -> None:
    """Deploy the sensor payload to the Raspberry Pi and start the server."""
    from ArduinoSensorsStream.config.settings import DEFAULT_SETTINGS_PATH

    cfg = load_settings(config)
    settings_path = (
        Path(config)
        if config
        else (Path.cwd() / "settings.toml")
        if (Path.cwd() / "settings.toml").exists()
        else DEFAULT_SETTINGS_PATH
    )

    click.echo(f"Using settings: {settings_path}")

    settings_content = settings_path.read_text(encoding="utf-8")
    if not settings_content.endswith("\n"):
        settings_content += "\n"


    async def _run() -> None:
        async with RaspberryDeployer(cfg["raspberry"]) as deployer:
            await deployer.deploy_payload()
            # Reiniciar o servidor nao exige regravar o sketch. Pular o upload
            # tambem evita disputar a porta serial com o proprio servidor, que
            # e a causa mais comum de falha de handshake do bootloader.
            if skip_arduino:
                click.echo("Sketch do Arduino preservado (--skip-arduino).")
            else:
                await deployer.deploy_arduino(cfg)
            await deployer.start_server(settings_content)


    asyncio.run(_run())
    click.echo("Raspberry Pi deploy complete and server started.")


@main.command("stop-raspberry")
@_CONFIG_OPTION
def stop_raspberry(config: Optional[str]) -> None:
    """Stop the payload server running on the Raspberry Pi."""
    cfg = load_settings(config)

    async def _run() -> None:
        async with RaspberryDeployer(cfg["raspberry"]) as deployer:
            await deployer.stop_server()

    asyncio.run(_run())
    click.echo("Raspberry Pi server stopped.")


@main.command("listen")
@_CONFIG_OPTION
def listen(config: Optional[str]) -> None:
    """Start listening for sensor data and expose Prometheus metrics."""
    app = SensorStreamApp(config)

    def _shutdown(sig: int, frame: object) -> None:
        click.echo("\nShutting down …")
        app.stop()
        sys.exit(0)

    signal.signal(signal.SIGTERM, _shutdown)
    signal.signal(signal.SIGINT, _shutdown)

    app.start()

    # Block until a signal arrives
    signal.pause()


if __name__ == "__main__":
    main()