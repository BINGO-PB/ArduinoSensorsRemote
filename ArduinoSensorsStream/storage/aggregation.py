"""Agregacao por janela das leituras, para armazenamento no banco.

O listener recebe ~1 leitura/s. Gravar todas no PostgreSQL cresce rapido e,
para analise termica, uma janela fixa e mais util. :class:`WindowAggregator`
acumula cada grandeza e entrega uma estatistica por janela alinhada ao relogio
(ex.: 13:40:00-13:50:00) ao callback de gravacao.

O payload agregado mantem a mesma forma da leitura crua; cada grandeza vira um
objeto ``{"avg", "min", "max", "n", "sum"}``. ``sum`` e ``n`` permitem fundir
duas janelas parciais (ex.: processo reiniciado no meio da janela) sem perder
precisao.
"""

from __future__ import annotations

import math
import threading
import time
from typing import Any, Callable, Iterable

#: Grandezas agregadas, como caminhos dentro do payload de leitura crua.
METRIC_PATHS: tuple[tuple[str, ...], ...] = (
    ("dht11", "t_c"),
    ("dht11", "rh"),
    ("ina3221", "channel_1", "bus_voltage_v"),
    ("ina3221", "channel_1", "current_a"),
    ("ina3221", "channel_2", "bus_voltage_v"),
    ("ina3221", "channel_2", "current_a"),
    ("ina3221", "channel_3", "bus_voltage_v"),
    ("ina3221", "channel_3", "current_a"),
)

#: Callback que grava uma janela: inicio, fim (epoch), amostras e payload.
FlushCallback = Callable[[int, int, int, dict[str, Any]], None]


def _get(reading: dict[str, Any], path: Iterable[str]) -> Any:
    node: Any = reading
    for key in path:
        if not isinstance(node, dict):
            return None
        node = node.get(key)
    return node


def _put(target: dict[str, Any], path: tuple[str, ...], value: Any) -> None:
    *parents, leaf = path
    node = target
    for key in parents:
        child = node.get(key)
        if not isinstance(child, dict):
            child = {}
            node[key] = child
        node = child
    node[leaf] = value


class WindowAccumulator:
    """Soma, minimo, maximo e contagem por grandeza dentro de uma janela."""

    def __init__(self, paths: tuple[tuple[str, ...], ...] = METRIC_PATHS) -> None:
        self._paths = paths
        self._stats: dict[tuple[str, ...], dict[str, float]] = {}
        self._readings = 0

    def add(self, reading: dict[str, Any]) -> None:
        self._readings += 1
        for path in self._paths:
            value = _get(reading, path)
            if isinstance(value, bool) or not isinstance(value, (int, float)):
                continue
            value = float(value)
            if not math.isfinite(value):
                continue
            stat = self._stats.get(path)
            if stat is None:
                self._stats[path] = {
                    "sum": value,
                    "min": value,
                    "max": value,
                    "n": 1.0,
                }
            else:
                stat["sum"] += value
                stat["min"] = min(stat["min"], value)
                stat["max"] = max(stat["max"], value)
                stat["n"] += 1.0

    @property
    def readings(self) -> int:
        """Numero de leituras adicionadas (mesmo as sem grandezas validas)."""
        return self._readings

    def payload(self) -> dict[str, Any]:
        """Payload no formato da leitura crua, com estatisticas por grandeza."""
        out: dict[str, Any] = {}
        for path, stat in self._stats.items():
            n = int(stat["n"])
            _put(
                out,
                path,
                {
                    "avg": stat["sum"] / n,
                    "min": stat["min"],
                    "max": stat["max"],
                    "n": n,
                    "sum": stat["sum"],
                },
            )
        return out


class WindowAggregator:
    """Fecha a janela corrente quando o relogio cruza o proximo limite.

    As janelas sao alinhadas ao epoch (``10 min`` comeca em :00, :10, ...), o
    que facilita juntar dias diferentes. Uma janela parcial so e gravada se
    tiver pelo menos ``min_samples`` leituras.
    """

    def __init__(
        self,
        window_s: int,
        flush: FlushCallback,
        *,
        min_samples: int = 1,
        clock: Callable[[], float] = time.time,
    ) -> None:
        if window_s <= 0:
            raise ValueError("window_s deve ser positivo")
        self._window_s = int(window_s)
        self._flush = flush
        self._min_samples = max(0, int(min_samples))
        self._clock = clock
        self._lock = threading.Lock()
        self._start: int | None = None
        self._acc = WindowAccumulator()

    def add(self, reading: dict[str, Any]) -> None:
        """Acumula uma leitura, gravando a janela anterior se o limite passou."""
        with self._lock:
            start = int(self._clock() // self._window_s) * self._window_s
            if self._start is None:
                self._start = start
            elif start != self._start:
                self._flush_locked()
                self._start = start
            self._acc.add(reading)

    def flush(self) -> None:
        """Grava a janela em andamento (usado no encerramento do processo)."""
        with self._lock:
            self._flush_locked()

    def _flush_locked(self) -> None:
        if self._start is None:
            return
        accumulator, self._acc = self._acc, WindowAccumulator()
        start = self._start
        if accumulator.readings < max(1, self._min_samples):
            return
        self._flush(
            start,
            start + self._window_s,
            accumulator.readings,
            accumulator.payload(),
        )
