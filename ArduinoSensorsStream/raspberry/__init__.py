"""Raspberry Pi package – deploy the payload and control the remote device.

Importante – por que este ``__init__`` e preguicoso
--------------------------------------------------
``deployer.py`` depende de ``asyncssh``, que e uma biblioteca **do host**: quem
faz SSH e o computador que controla o Raspberry Pi, nao o proprio Pi. O payload
que roda no Pi importa ``ArduinoSensorsStream.raspberry.payload.*``, e o Python
executa os ``__init__.py`` de todos os pacotes pais antes de chegar ao modulo.

Se este arquivo importasse ``RaspberryDeployer`` no topo, o servidor do Pi
quebraria na inicializacao com::

    ModuleNotFoundError: No module named 'asyncssh'

O ``deploy_payload()`` instala no Pi apenas ``prometheus-client tomli pyserial``,
justamente porque o Pi nao precisa de SSH. Por isso a exposicao do deployer e
feita sob demanda via PEP 562 (``__getattr__`` de modulo): quem esta no host e
escreve ``from ArduinoSensorsStream.raspberry import RaspberryDeployer`` continua
funcionando, e quem esta no Pi nao paga o custo nem a dependencia.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:  # apenas para analise estatica; nao executa em tempo de execucao
    from ArduinoSensorsStream.raspberry.deployer import RaspberryDeployer

__all__ = ["RaspberryDeployer"]


def __getattr__(name: str) -> Any:
    """Resolve ``RaspberryDeployer`` somente quando ele for realmente usado."""
    if name == "RaspberryDeployer":
        from ArduinoSensorsStream.raspberry.deployer import RaspberryDeployer

        return RaspberryDeployer
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


def __dir__() -> list[str]:
    return sorted(__all__)
