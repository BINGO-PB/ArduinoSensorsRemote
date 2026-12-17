"""Analise de um dia de leitura: os LNAs operaram dentro do nominal?

Objetivo
--------
A partir do arquivo NDJSON gravado por ``tools/log_stream.py``, responder a duas
perguntas:

1. **Os LNAs operaram com seus valores nominais, sem saturacao?**
   Verificado pela fracao de amostras dentro da banda nominal de corrente e
   tensao de cada canal e pela ausencia de eventos sustentados de sobrecorrente,
   queda de consumo ou afundamento de alimentacao.

2. **Em que horario apareceram os dados anormais?**
   Cada anomalia e agrupada em um *evento* com inicio, fim, duracao, canal e
   valor extremo, apresentado em horario local.

Algoritmo (visao geral)
-----------------------
    S1  Carregar e normalizar o NDJSON (envelope aninhado ou formato achatado)
    S2  Qualidade: intervalo de amostragem, lacunas, campos ausentes
    S3  Referencia: mediana do dia e sigma do ruido obtido dos residuos apos
        remover a deriva lenta por nivel local (mediana movel de ~1 h). Sem
        esse passo, a variacao natural de temperatura e umidade ao longo do
        dia seria confundida com anomalia.
    S4  Detectar: limites absolutos (config) + z-score robusto + flatline +
        tendencia termica
    S5  Agrupar sinalizacoes proximas em eventos
    S6  Veredito por canal e tabela horaria

Uso
---
    python tools/analyze_day.py --input data/2026-09-20 \\
        --limits tools/lna_limits.toml \\
        --report out/relatorio_2026-09-20.md \\
        --observations out/observacoes_rf.csv
"""

from __future__ import annotations

import argparse
import csv
import json
import math
import statistics
import sys
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Iterable, Sequence

CHANNELS = (1, 2, 3)
DEFAULT_LIMITS = Path(__file__).with_name("lna_limits.toml")

# Grandezas monitoradas e como cada uma se comporta.
KEYS = ("t_c", "rh_pct") + tuple(
    f"ch{ch}_{suffix}" for ch in CHANNELS for suffix in ("v", "i")
)

_KIND_HIGH_LOW: dict[str, tuple[str, str]] = {
    "temperature": ("OVERHEAT", "UNDERTEMP"),
    "humidity": ("RH_HIGH", "RH_LOW"),
    "voltage": ("OVERVOLTAGE", "VOLTAGE_SAG"),
    "current": ("OVERCURRENT", "UNDERCURRENT"),
}

_HIGH_KINDS = {high for high, _ in _KIND_HIGH_LOW.values()}
_LOW_KINDS = {low for _, low in _KIND_HIGH_LOW.values()}
_FLAG_KINDS = _HIGH_KINDS | _LOW_KINDS


# =====================================================================
#  S1 - Carregamento e normalizacao
# =====================================================================


def _num(value: Any) -> float | None:
    """Converte para float finito; devolve None para ausente/invalido."""
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        number = float(value)
        return number if math.isfinite(number) else None
    return None


def flatten(record: dict[str, Any]) -> dict[str, float | None]:
    """Normaliza uma mensagem em grandezas planas.

    Aceita o envelope do ``lna_case.ino``
    (``{"sensor": "INA_CASE", "dht11": {...}, "ina3221": {...}}``) e o formato
    achatado com um sensor por mensagem.
    """
    out: dict[str, float | None] = {key: None for key in KEYS}

    dht = record.get("dht11")
    if isinstance(dht, dict):
        out["t_c"] = _num(dht.get("t_c", dht.get("temperature_c")))
        out["rh_pct"] = _num(dht.get("rh", dht.get("humidity_pct")))
    elif str(record.get("sensor", "")).upper() == "DHT11":
        out["t_c"] = _num(record.get("temperature_c", record.get("t_c")))
        out["rh_pct"] = _num(record.get("humidity_pct", record.get("rh")))

    ina = record.get("ina3221")
    if not isinstance(ina, dict) and str(record.get("sensor", "")).upper() == "INA3221":
        ina = record
    if isinstance(ina, dict):
        for ch in CHANNELS:
            data = ina.get(f"channel_{ch}")
            if isinstance(data, dict):
                out[f"ch{ch}_v"] = _num(data.get("bus_voltage_v"))
                out[f"ch{ch}_i"] = _num(data.get("current_a"))

    return out


@dataclass
class Dataset:
    """Series alinhadas por indice, ordenadas no tempo."""

    timestamps: list[float] = field(default_factory=list)
    series: dict[str, list[float | None]] = field(
        default_factory=lambda: {key: [] for key in KEYS}
    )
    total_lines: int = 0
    invalid_lines: int = 0
    without_data: int = 0
    sources: list[Path] = field(default_factory=list)

    def add(self, timestamp: float, values: dict[str, float | None]) -> None:
        self.timestamps.append(timestamp)
        for key in KEYS:
            self.series[key].append(values.get(key))

    @property
    def size(self) -> int:
        return len(self.timestamps)

    def present(self, key: str) -> list[float]:
        return [v for v in self.series[key] if v is not None]


def resolve_inputs(path: Path) -> list[Path]:
    """Aceita arquivo .jsonl, diretorio de dia ou diretorio raiz de dados."""
    if path.is_file():
        return [path]
    if not path.is_dir():
        raise FileNotFoundError(f"Entrada nao encontrada: {path}")

    direct = path / "stream.jsonl"
    if direct.exists():
        return [direct]

    found = sorted(path.glob("*/stream.jsonl"))
    if found:
        return found

    found = sorted(path.glob("**/*.jsonl"))
    # status.jsonl (heartbeats) e errors.jsonl (quarentena) nao sao amostras.
    found = [item for item in found if item.name not in {"status.jsonl", "errors.jsonl"}]
    if found:
        return found
    raise FileNotFoundError(f"Nenhum stream.jsonl encontrado em {path}")


def load_dataset(paths: Sequence[Path], tz_shift: float = 0.0) -> Dataset:
    """Carrega e normaliza todos os arquivos informados."""
    dataset = Dataset()
    rows: list[tuple[float, dict[str, float | None]]] = []

    for path in paths:
        dataset.sources.append(path)
        with path.open("r", encoding="utf-8") as handle:
            for line in handle:
                line = line.strip()
                if not line:
                    continue
                dataset.total_lines += 1
                try:
                    record = json.loads(line)
                except json.JSONDecodeError:
                    dataset.invalid_lines += 1
                    continue
                if not isinstance(record, dict):
                    dataset.invalid_lines += 1
                    continue

                timestamp = _num(record.get("timestamp")) or _num(
                    record.get("received_at")
                )
                if timestamp is None:
                    dataset.invalid_lines += 1
                    continue

                values = flatten(record)
                if all(v is None for v in values.values()):
                    dataset.without_data += 1
                rows.append((timestamp + tz_shift, values))

    rows.sort(key=lambda item: item[0])
    for timestamp, values in rows:
        dataset.add(timestamp, values)
    return dataset


# =====================================================================
#  S2 - Qualidade e S3 - Referencia e nivel local
# =====================================================================


def sampling_interval(timestamps: Sequence[float]) -> float:
    """Intervalo mediano entre amostras consecutivas (segundos)."""
    if len(timestamps) < 2:
        return 1.0
    deltas = sorted(b - a for a, b in zip(timestamps, timestamps[1:]) if b > a)
    if not deltas:
        return 1.0
    return statistics.median(deltas)


def robust_stats(values: Sequence[float]) -> tuple[float, float] | None:
    """Mediana e sigma robusto (1.4826 x MAD)."""
    clean = [v for v in values if v is not None and math.isfinite(v)]
    if not clean:
        return None
    median = statistics.median(clean)
    mad = statistics.median([abs(v - median) for v in clean])
    return median, 1.4826 * mad


def _mad_sigma(values: Sequence[float]) -> float:
    stats = robust_stats(values)
    return 0.0 if stats is None else stats[1]


def minute_medians(
    timestamps: Sequence[float], values: Sequence[float | None]
) -> dict[int, float]:
    """Mediana de cada minuto: reduz ruido e o custo computacional."""
    buckets: dict[int, list[float]] = {}
    for timestamp, value in zip(timestamps, values):
        if value is None or not math.isfinite(value):
            continue
        buckets.setdefault(int(timestamp // 60), []).append(value)
    return {minute: statistics.median(vals) for minute, vals in buckets.items()}


def moving_median_levels(medians: dict[int, float], window: int) -> dict[int, float]:
    """Nivel local de cada minuto = mediana movel centrada.

    A mediana e robusta a contaminacao, de modo que um evento anomalo ocupa
    menos da metade da janela e nao desloca o proprio nivel de referencia.
    """
    minutes = sorted(medians)
    half = max(0, window // 2)
    levels: dict[int, float] = {}
    for position, minute in enumerate(minutes):
        lo = max(0, position - half)
        hi = min(len(minutes), position + half + 1)
        levels[minute] = statistics.median([medians[m] for m in minutes[lo:hi]])
    return levels


@dataclass
class Reference:
    """Estatisticas de referencia de uma grandeza ao longo do dia."""

    center: float      # mediana do dia
    sigma: float       # ruido real, medido nos residuos (deriva removida)
    raw_sigma: float   # sigma bruto, inclui a deriva natural
    minimum: float
    maximum: float
    count: int


def compute_reference(
    key: str, dataset: Dataset, cfg: dict[str, Any]
) -> tuple[Reference | None, dict[int, float]]:
    """Calcula a referencia da grandeza e o nivel local por minuto."""
    values = dataset.present(key)
    if not values:
        return None, {}

    medians = minute_medians(dataset.timestamps, dataset.series[key])
    window = int(cfg.get("local_window_min", 61))
    levels = moving_median_levels(medians, window)

    # O sigma e medido nas AMOSTRAS, nao nas medianas por minuto: a mediana de
    # 60 amostras reduz o ruido por um fator de sqrt(60) e subestimaria o
    # desvio real, fazendo com que toda amostra normal parecesse anomala.
    residuals: list[float] = []
    for timestamp, value in zip(dataset.timestamps, dataset.series[key]):
        if value is None or not math.isfinite(value):
            continue
        level = levels.get(int(timestamp // 60))
        if level is not None:
            residuals.append(value - level)

    raw = robust_stats(values)

    reference = Reference(
        center=statistics.median(values),
        sigma=_mad_sigma(residuals),
        raw_sigma=0.0 if raw is None else raw[1],
        minimum=min(values),
        maximum=max(values),
        count=len(values),
    )
    return reference, levels


# =====================================================================
#  S4 - Deteccao
# =====================================================================


@dataclass
class Flag:
    index: int
    timestamp: float
    key: str
    target: str
    kind: str
    value: float | None
    detail: str = ""
    # Verdadeiro quando a sinalizacao vem de um limite absoluto (ou de um fato
    # incontestavel, como leitura nula, lacuna ou mensagem congelada) em vez de
    # um desvio estatistico. Um fato absoluto vale por si; um desvio estatistico
    # precisa de corroboracao para nao confundir ruido com falha.
    strong: bool = False


@dataclass
class Event:
    """Agrupamento de sinalizacoes consecutivas da mesma natureza."""

    key: str
    target: str
    kind: str
    start: float
    end: float
    samples: int
    worst: float | None
    worst_ts: float | None
    details: list[str] = field(default_factory=list)
    strong: bool = False

    @property
    def duration(self) -> float:
        return self.end - self.start


def _quantity_kind(key: str) -> str:
    if key == "t_c":
        return "temperature"
    if key == "rh_pct":
        return "humidity"
    return "voltage" if key.endswith("_v") else "current"


_RESOLUTION_KEY = {
    "temperature": "temperature_c",
    "humidity": "humidity_pct",
    "voltage": "bus_voltage_v",
    "current": "current_a",
}


def _quantity_table_value(key: str, cfg: dict[str, Any], section: str) -> float:
    """Le o valor de ``[analysis.<section>]`` correspondente a grandeza."""
    table = cfg.get(section, {}) or {}
    name = _RESOLUTION_KEY[_quantity_kind(key)]
    return float(table.get(name, 0.0) or 0.0)


def _resolution(key: str, cfg: dict[str, Any]) -> float:
    """Menor variacao fisicamente significativa (LSB do sensor)."""
    return _quantity_table_value(key, cfg, "resolution")


def _deviation_limit(key: str, cfg: dict[str, Any]) -> float:
    """Desvio absoluto tolerado em relacao ao ponto de operacao local."""
    return _quantity_table_value(key, cfg, "deviation")


def _target_name(key: str) -> str:
    if key == "t_c":
        return "Temperatura do caso"
    if key == "rh_pct":
        return "Umidade relativa"
    channel = key[2]
    what = "Tensao" if key.endswith("_v") else "Corrente"
    return f"CH{channel} {what}"


def _absolute_band(
    key: str, limits: dict[str, Any]
) -> tuple[float | None, float | None]:
    """Limites absolutos configurados para a grandeza (low, high)."""
    kind = _quantity_kind(key)
    if kind == "temperature":
        section = limits.get("temperature", {})
        return section.get("min_c"), section.get("max_c")
    if kind == "humidity":
        section = limits.get("rh_pct", {})
        return section.get("min_pct"), section.get("max_pct")

    channel = int(key[2])
    section = limits.get("channel", {}).get(str(channel), {})
    if kind == "voltage":
        return section.get("bus_voltage_min_v"), section.get("bus_voltage_max_v")
    return section.get("current_min_a"), section.get("current_max_a")


def detect(
    dataset: Dataset,
    references: dict[str, Reference],
    local_levels: dict[str, dict[int, float]],
    limits: dict[str, Any],
    cfg: dict[str, Any],
) -> list[Flag]:
    """Aplica limites absolutos e desvio em relacao ao nivel local."""
    z_threshold = float(cfg.get("z_threshold", 3.5))
    flags: list[Flag] = []
    minutes = [int(ts // 60) for ts in dataset.timestamps]

    for key in KEYS:
        values = dataset.series[key]
        kind = _quantity_kind(key)
        high_kind, low_kind = _KIND_HIGH_LOW[kind]
        target = _target_name(key)

        reference = references.get(key)
        if reference is None:
            continue
        levels = local_levels.get(key, {})

        resolution = _resolution(key, cfg)
        deviation_limit = _deviation_limit(key, cfg)
        sigma = max(reference.sigma, resolution)
        if sigma <= 0:
            sigma = 1e-9

        low_limit, high_limit = _absolute_band(key, limits)

        for index, value in enumerate(values):
            timestamp = dataset.timestamps[index]

            if value is None:
                flags.append(
                    Flag(index, timestamp, key, target, "MISSING", None,
                         "leitura ausente (null)", strong=True)
                )
                continue

            # (a) limites absolutos de operacao tem prioridade
            if high_limit is not None and value > float(high_limit):
                flags.append(
                    Flag(index, timestamp, key, target, high_kind, value,
                         f"acima do limite absoluto ({high_limit})", strong=True)
                )
                continue
            if low_limit is not None and value < float(low_limit):
                flags.append(
                    Flag(index, timestamp, key, target, low_kind, value,
                         f"abaixo do limite absoluto ({low_limit})", strong=True)
                )
                continue

            level = levels.get(minutes[index], reference.center)
            deviation = value - level

            # (b) afastamento absoluto do ponto de operacao local
            if deviation_limit > 0 and abs(deviation) > deviation_limit:
                flags.append(
                    Flag(index, timestamp, key, target,
                         high_kind if deviation > 0 else low_kind, value,
                         f"desvio de {deviation:+.4g} sobre o nivel local "
                         f"({level:.4g})", strong=True)
                )
                continue

            # (c) criterio estatistico, respeitando a resolucao do sensor
            if resolution > 0 and abs(deviation) < resolution:
                continue

            z = deviation / sigma
            if z > z_threshold:
                flags.append(
                    Flag(index, timestamp, key, target, high_kind, value,
                         f"desvio z=+{z:.1f} sobre o nivel local ({level:.4g})")
                )
            elif z < -z_threshold:
                flags.append(
                    Flag(index, timestamp, key, target, low_kind, value,
                         f"desvio z={z:.1f} sobre o nivel local ({level:.4g})")
                )

    return flags


def detect_frozen_messages(dataset: Dataset, cfg: dict[str, Any]) -> list[Flag]:
    """Detecta mensagens inteiras repetidas (serial travada / buffer congelado).

    O criterio e o conjunto completo de grandezas repetir identicamente por
    muitas amostras seguidas. Detectar valor constante grandeza por grandeza
    daria falsos positivos em sensores quantizados (o barramento do INA3221
    tem 8 mV de LSB e pode repetir o mesmo codigo legitimamente).
    """
    minimum = int(cfg.get("frozen_message_samples", 60))
    if minimum < 2 or dataset.size < minimum:
        return []

    flags: list[Flag] = []
    start = 0
    while start < dataset.size:
        signature = tuple(dataset.series[key][start] for key in KEYS)
        if all(v is None for v in signature):
            start += 1
            continue
        end = start + 1
        while end < dataset.size and tuple(
            dataset.series[key][end] for key in KEYS
        ) == signature:
            end += 1
        if end - start >= minimum:
            for index in range(start, end):
                flags.append(
                    Flag(index, dataset.timestamps[index], "acquisition", "Aquisicao",
                         "FROZEN", None,
                         f"mesma mensagem repetida por {end - start} amostras",
                         strong=True)
                )
        start = end
    return flags


def detect_thermal_trend(
    dataset: Dataset, cfg: dict[str, Any]
) -> list[Flag]:
    """Sinaliza aquecimento sustentado acima do limite em C/hora."""
    limit = float(cfg.get("thermal_slope_limit", 0.0) or 0.0)
    window_min = float(cfg.get("thermal_window_min", 30.0) or 30.0)
    if limit <= 0 or dataset.size < 60:
        return []

    # Mediana por minuto reduz ruido e custo computacional.
    buckets: dict[int, list[float]] = {}
    for timestamp, value in zip(dataset.timestamps, dataset.series["t_c"]):
        if value is None:
            continue
        buckets.setdefault(int(timestamp // 60), []).append(value)
    if len(buckets) < 2:
        return []

    minutes = sorted(buckets)
    medians = {minute: statistics.median(buckets[minute]) for minute in minutes}
    span = max(1, int(window_min))

    flags: list[Flag] = []
    flagged_minutes: set[int] = set()
    for position, minute in enumerate(minutes):
        lo = max(0, position - span + 1)
        window = minutes[lo : position + 1]
        if len(window) < span // 2 or len(window) < 3:
            continue
        xs = [m / 60.0 for m in window]
        ys = [medians[m] for m in window]
        mean_x = sum(xs) / len(xs)
        mean_y = sum(ys) / len(ys)
        denominator = sum((x - mean_x) ** 2 for x in xs)
        if denominator <= 0:
            continue
        slope = sum((x - mean_x) * (y - mean_y) for x, y in zip(xs, ys)) / denominator
        if slope > limit:
            flagged_minutes.add(minute)

    if not flagged_minutes:
        return flags

    target = "Temperatura do caso"
    for index, timestamp in enumerate(dataset.timestamps):
        if int(timestamp // 60) in flagged_minutes:
            value = dataset.series["t_c"][index]
            if value is None:
                continue
            flags.append(
                Flag(index, timestamp, "t_c", target, "THERMAL_RISE", value,
                     f"tendencia acima de {limit:.1f} C/h")
            )
    return flags


def detect_gaps(dataset: Dataset, cfg: dict[str, Any]) -> list[Flag]:
    """Sinaliza lacunas temporais na aquisicao."""
    if dataset.size < 2:
        return []
    median_dt = sampling_interval(dataset.timestamps)
    threshold = max(
        float(cfg.get("gap_min_seconds", 5.0)),
        float(cfg.get("gap_factor", 5.0)) * median_dt,
    )
    flags: list[Flag] = []
    for index in range(1, dataset.size):
        delta = dataset.timestamps[index] - dataset.timestamps[index - 1]
        if delta > threshold:
            flags.append(
                Flag(index, dataset.timestamps[index], "acquisition", "Aquisicao",
                     "GAP", delta, f"lacuna de {delta:.1f} s sem dados", strong=True)
            )
    return flags


# =====================================================================
#  S5 - Agrupamento em eventos
# =====================================================================


def group_events(flags: Sequence[Flag], cfg: dict[str, Any]) -> list[Event]:
    """Agrupa sinalizacoes proximas da mesma grandeza e natureza."""
    merge_gap = float(cfg.get("merge_gap_seconds", 15.0))
    ordered = sorted(flags, key=lambda f: (f.key, f.kind, f.timestamp))

    events: list[Event] = []
    current: list[Flag] = []

    def flush() -> None:
        if not current:
            return
        first, last = current[0], current[-1]
        values = [f.value for f in current if f.value is not None]
        worst: float | None = None
        worst_ts: float | None = None
        if values:
            if first.kind in _HIGH_KINDS:
                worst = max(values)
            elif first.kind in _LOW_KINDS:
                worst = min(values)
            for flag in current:
                if flag.value is not None and flag.value == worst:
                    worst_ts = flag.timestamp
                    break
        details: list[str] = []
        for flag in current:
            if flag.detail and flag.detail not in details:
                details.append(flag.detail)
        # Para uma lacuna, o evento comeca no ultimo instante com dados.
        start = first.timestamp
        if first.kind == "GAP" and first.value:
            start = first.timestamp - float(first.value)

        events.append(
            Event(
                key=first.key, target=first.target, kind=first.kind,
                start=start, end=last.timestamp,
                samples=len(current), worst=worst, worst_ts=worst_ts,
                details=details[:3],
                strong=any(flag.strong for flag in current),
            )
        )
        current.clear()

    for flag in ordered:
        if current:
            same = current[-1].key == flag.key and current[-1].kind == flag.kind
            close = flag.timestamp - current[-1].timestamp <= merge_gap
            if not (same and close):
                flush()
        current.append(flag)
    flush()

    return sorted(events, key=lambda e: e.start)


# =====================================================================
#  S6 - Veredito, tabelas e relatorio
# =====================================================================


def resolve_event_thresholds(
    cfg: dict[str, Any], median_dt: float
) -> tuple[float, int]:
    """Adapta os limiares de relevancia a cadencia real de amostragem.

    Os valores de ``lna_limits.toml`` foram pensados para aquisicao a 1 Hz.
    Como o intervalo de leitura pode ser diferente, os limiares se adaptam a
    cadencia mediana observada. Regra aplicada: um evento precisa cobrir cerca
    de **1 minuto de dados**.
    O limite configurado pelo usuario continua valendo sempre que for mais
    restritivo que isso.
    """
    if median_dt <= 0:
        median_dt = 1.0

    max_samples = max(1, int(round(60.0 / median_dt)))
    samples = int(cfg.get("min_event_samples") or 10)
    samples = max(1, min(samples, max_samples))

    max_seconds = max(0.0, median_dt * (samples - 1))
    seconds = float(cfg.get("min_event_seconds") or 10.0)
    seconds = max(0.0, min(seconds, max_seconds))

    return seconds, samples


# Eventos que representam um unico instante amostrado, ainda que longos.
_SINGLE_SAMPLE_KINDS = {"GAP"}


def is_relevant(event: Event, min_seconds: float, min_samples: int) -> bool:
    """Um evento so e considerado falha se durar e persistir o suficiente.

    O criterio depende da **forca da evidencia**:

    * fato absoluto (limite configurado violado, leitura nula, lacuna, mensagem
      congelada) vale pelo limiar normal de amostras;
    * desvio **apenas estatistico** exige ao menos duas amostras, porque um unico
      ponto fora da curva e indistinguivel de ruido --- o que importa muito em
      cadencia baixa, onde a amostra ja nao tem continuidade;
    * lacunas sao isentas do requisito de amostras: um unico registro representa
      um intervalo inteiro sem dados.
    """
    if event.kind in _SINGLE_SAMPLE_KINDS:
        required_samples = 1
    elif event.strong:
        required_samples = min_samples
    else:
        required_samples = max(2, min_samples)
    return event.duration >= min_seconds and event.samples >= required_samples


@dataclass
class ChannelVerdict:
    channel: int
    name: str
    current_center: float | None
    current_min: float | None
    current_max: float | None
    voltage_center: float | None
    nominal_pct: float
    source: str
    significant: list[Event]
    informative: list[Event]
    verdict: str


def analyse_channel(
    channel: int,
    dataset: Dataset,
    references: dict[str, Reference],
    events: Sequence[Event],
    limits: dict[str, Any],
    cfg: dict[str, Any],
    min_event_seconds: float,
    min_event_samples: int,
) -> ChannelVerdict:
    section = limits.get("channel", {}).get(str(channel), {})
    name = str(section.get("name", f"canal {channel}"))
    current_key = f"ch{channel}_i"
    voltage_key = f"ch{channel}_v"

    current_reference = references.get(current_key)
    voltage_reference = references.get(voltage_key)
    current_center = None if current_reference is None else current_reference.center
    voltage_center = None if voltage_reference is None else voltage_reference.center

    low = section.get("current_min_a")
    high = section.get("current_max_a")
    if low is not None and high is not None:
        current_min, current_max = float(low), float(high)
        source = "configurado"
    elif current_reference is not None:
        sigma = max(current_reference.sigma, _resolution(current_key, cfg))
        k = float(cfg.get("sigma_k", 6.0))
        current_min = current_reference.center - k * sigma
        current_max = current_reference.center + k * sigma
        source = "aprendido"
    else:
        current_min = current_max = None
        source = "indisponivel"

    values = dataset.present(current_key)
    if values and current_min is not None and current_max is not None:
        inside = sum(1 for v in values if current_min <= v <= current_max)
        nominal_pct = 100.0 * inside / len(values)
    else:
        nominal_pct = float("nan")

    channel_events = [
        event for event in events
        if event.key in (current_key, voltage_key)
    ]
    significant = [e for e in channel_events if is_relevant(e, min_event_seconds, min_event_samples)]
    informative = [e for e in channel_events if not is_relevant(e, min_event_seconds, min_event_samples)]

    critical = {
        "OVERCURRENT", "UNDERCURRENT", "VOLTAGE_SAG", "OVERVOLTAGE",
    }
    if any(e.kind in critical for e in significant):
        verdict = "ANOMALO"
    elif significant or nominal_pct != nominal_pct or nominal_pct < 99.0:
        verdict = "ATENCAO"
    else:
        verdict = "NOMINAL"

    return ChannelVerdict(
        channel=channel, name=name,
        current_center=current_center, current_min=current_min,
        current_max=current_max, voltage_center=voltage_center,
        nominal_pct=nominal_pct, source=source,
        significant=significant, informative=informative, verdict=verdict,
    )


@dataclass
class RfWindow:
    label: str
    start: float
    end: float
    samples: int = 0
    anomalies: int = 0
    nominal_pct: float = float("nan")


def load_rf_windows(path: Path, day: datetime) -> list[RfWindow]:
    """Le um CSV ``start,end,label`` com as janelas de observacao de RF."""
    windows: list[RfWindow] = []
    with path.open("r", encoding="utf-8", newline="") as handle:
        for row in csv.DictReader(handle):
            start = _parse_moment(row.get("start", ""), day)
            end = _parse_moment(row.get("end", ""), day)
            if start is None or end is None or end <= start:
                continue
            windows.append(RfWindow(label=row.get("label") or "observacao",
                                    start=start, end=end))
    return windows


def _parse_moment(text: str, day: datetime) -> float | None:
    text = (text or "").strip()
    if not text:
        return None
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S", "%Y-%m-%d %H:%M"):
        try:
            return datetime.strptime(text, fmt).timestamp()
        except ValueError:
            continue
    try:  # apenas hora, no dia do conjunto de dados
        parsed = datetime.strptime(text, "%H:%M:%S").time()
        return datetime.combine(day.date(), parsed).timestamp()
    except ValueError:
        return None


def fill_rf_windows(
    windows: Sequence[RfWindow],
    dataset: Dataset,
    events: Sequence[Event],
    min_seconds: float,
    min_samples: int,
) -> None:
    """Conta amostras e eventos RELEVANTES dentro de cada janela de observacao."""
    relevant = [e for e in events if is_relevant(e, min_seconds, min_samples)]
    for window in windows:
        window.samples = sum(
            1 for ts in dataset.timestamps if window.start <= ts <= window.end
        )
        window.anomalies = sum(
            1 for event in relevant
            if not (event.end < window.start or event.start > window.end)
        )


def _fmt_time(timestamp: float) -> str:
    return datetime.fromtimestamp(timestamp).strftime("%d/%m/%Y %H:%M:%S")


def _fmt_value(value: float | None, unit: str = "") -> str:
    if value is None:
        return "-"
    return f"{value:.4g}{unit}"


def hourly_table(dataset: Dataset, flags: Sequence[Flag]) -> list[tuple[str, int, int, int]]:
    """(hora, amostras, ausentes, sinalizacoes) por hora local."""
    buckets: dict[str, list[int]] = {}
    for index, timestamp in enumerate(dataset.timestamps):
        hour = datetime.fromtimestamp(timestamp).strftime("%H:00")
        slot = buckets.setdefault(hour, [0, 0, 0])
        slot[0] += 1

    for flag in flags:
        hour = datetime.fromtimestamp(flag.timestamp).strftime("%H:00")
        slot = buckets.setdefault(hour, [0, 0, 0])
        if flag.kind == "MISSING":
            slot[1] += 1
        else:
            slot[2] += 1

    return [(hour, *buckets[hour]) for hour in sorted(buckets)]


def render_report(
    dataset: Dataset,
    references: dict[str, Reference],
    events: Sequence[Event],
    verdicts: Sequence[ChannelVerdict],
    flags: Sequence[Flag],
    windows: Sequence[RfWindow],
    cfg: dict[str, Any],
    min_event_seconds: float,
    min_event_samples: int,
) -> str:
    lines: list[str] = []
    add = lines.append

    if dataset.timestamps:
        first = datetime.fromtimestamp(dataset.timestamps[0])
        last = datetime.fromtimestamp(dataset.timestamps[-1])
        span = dataset.timestamps[-1] - dataset.timestamps[0]
    else:
        first = last = datetime.fromtimestamp(0)
        span = 0.0

    median_dt = sampling_interval(dataset.timestamps)
    expected = (span / median_dt + 1) if median_dt > 0 else dataset.size
    availability = 100.0 * dataset.size / expected if expected > 0 else float("nan")

    add(f"# Relatorio de analise - {first.strftime('%d/%m/%Y')}")
    add("")
    if dataset.timestamps:
        add(f"* Janela analisada: **{_fmt_time(dataset.timestamps[0])}** a "
            f"**{_fmt_time(dataset.timestamps[-1])}**")
        add(f"* Duracao observada: **{span / 3600.0:.2f} h**")
        add(f"* Intervalo de amostragem (mediano): **{median_dt:.2f} s**")
        add(f"* Amostras validas: **{dataset.size}** de "
            f"{int(expected)} esperadas -> disponibilidade **{availability:.2f} %**")
    add(f"* Arquivos lidos: {', '.join(f'`{p.name}`' for p in dataset.sources)}")
    add(f"* Linhas invalidas descartadas: {dataset.invalid_lines} de {dataset.total_lines}")
    add(f"* Mensagens sem grandezas reconhecidas (ex.: boot): {dataset.without_data}")
    add("")

    # -- 1. valores nominais ------------------------------------------
    add("## 1. Valores de referencia medidos")
    add("")
    add("`sigma` e o ruido real da grandeza, medido nos residuos apos remover a deriva "
        "lenta pelo nivel local. `sigma bruto` inclui a variacao natural do dia e serve "
        "de comparacao.")
    add("")
    add("| Grandeza | Mediana | Sigma (ruido) | Resolucao | Sigma bruto | Minimo | Maximo | n |")
    add("|---|---:|---:|---:|---:|---:|---:|---:|")
    for key in KEYS:
        reference = references.get(key)
        if reference is None:
            continue
        add(f"| {_target_name(key)} | {reference.center:.4g} | {reference.sigma:.4g} | "
            f"{_resolution(key, cfg):.4g} | {reference.raw_sigma:.4g} | "
            f"{reference.minimum:.4g} | {reference.maximum:.4g} | {reference.count} |")
    add("")
    add("O sigma efetivo usado na deteccao e `max(sigma, resolucao)`; nenhuma "
        "variacao menor que a resolucao do sensor e considerada.")
    add("")

    # -- 2. veredito ---------------------------------------------------
    add("## 2. Os LNAs operaram dentro do nominal?")
    add("")
    add("| Canal | I nominal (mediana) | Banda considerada (A) | Origem | "
        "% dentro da banda | Eventos relevantes | Veredito |")
    add("|---|---:|---|---|---:|---:|---|")
    for verdict in verdicts:
        band = (
            f"{verdict.current_min:.4g} a {verdict.current_max:.4g}"
            if verdict.current_min is not None and verdict.current_max is not None
            else "-"
        )
        pct = "-" if verdict.nominal_pct != verdict.nominal_pct else f"{verdict.nominal_pct:.2f} %"
        add(f"| {verdict.name} | {_fmt_value(verdict.current_center)} | {band} | "
            f"{verdict.source} | {pct} | {len(verdict.significant)} | "
            f"**{verdict.verdict}** |")
    add("")

    # Erro de escala e a causa mais comum de "tudo anormal": o valor medido
    # fica sempre 1000x ou 10x fora, por conversao de unidade ou por o valor
    # fisico do shunt nao corresponder ao configurado.
    suspeitos = [
        verdict for verdict in verdicts
        if verdict.nominal_pct == verdict.nominal_pct and verdict.nominal_pct < 5.0
    ]
    if suspeitos:
        nomes = ", ".join(verdict.name for verdict in suspeitos)
        add(f"> **Atencao — possivel erro de escala em {nomes}:** esses canais "
            "passaram praticamente todo o periodo fora da banda nominal."
            "\n>\n"
            "> Se a corrente medida for sempre muito menor que a esperada, "
            "verifique (a) o valor **fisico** do resistor de shunt — 1 ohm lido "
            "como 0,1 ohm erra por 10x; e (b) a **conversao de unidades** da "
            "biblioteca do INA3221 — a Adafruit retorna a tensao de shunt em "
            "volts, e divide-la por 1000 erra por 1000x."
            "\n>\n"
            "> O campo `shunt_voltage_mv` no JSON permite conferir em segundos "
            "contra uma medicao de multimetro.")
        add("")

    worst = max((v.verdict for v in verdicts), key=lambda s: {"NOMINAL": 0, "ATENCAO": 1, "ANOMALO": 2}.get(s, 3), default="NOMINAL")
    if worst == "NOMINAL":
        add("> **Conclusao parcial:** nenhum canal apresentou evento sustentado de "
            "sobrecorrente, queda de consumo ou afundamento de alimentacao. As leituras "
            "de corrente permaneceram dentro da banda nominal durante todo o periodo.")
    elif worst == "ATENCAO":
        add("> **Conclusao parcial:** ha desvios pontuais, mas nenhum evento sustentado "
            "de saturacao. Recomenda-se inspecionar os eventos listados na secao 3.")
    else:
        add("> **Conclusao parcial:** pelo menos um canal apresentou evento sustentado "
            "fora do nominal — possivel saturacao, desligamento ou problema de "
            "alimentacao. Ver secao 3.")
    add("")

    # -- 3. eventos ----------------------------------------------------
    significant = [e for e in events if is_relevant(e, min_event_seconds, min_event_samples)]
    informative = [e for e in events if not is_relevant(e, min_event_seconds, min_event_samples)]

    add("## 3. Quando apareceram os dados anormais?")
    add("")
    if not significant:
        add("Nenhum evento sustentado foi detectado: nenhuma grandeza permaneceu "
            f"fora do nominal por {min_event_seconds:.0f} s ou mais "
            f"({min_event_samples} amostras ou mais).")
    else:
        add(f"{len(significant)} evento(s) relevante(s), em ordem cronologica "
            "(horario local):")
        add("")
        add("| # | Inicio | Fim | Duracao | Grandeza | Tipo | Criterio | "
            "Valor extremo | Amostras | Observacao |")
        add("|---|---|---|---:|---|---|---|---:|---:|---|")
        for position, event in enumerate(significant, start=1):
            detail = "; ".join(event.details)
            criterion = "limite absoluto" if event.strong else "estatistico"
            add(f"| {position} | {_fmt_time(event.start)} | {_fmt_time(event.end)} | "
                f"{event.duration:.1f} s | {event.target} | {event.kind} | "
                f"{criterion} | {_fmt_value(event.worst)} | {event.samples} | {detail} |")
    add("")
    if informative:
        add(f"Alem disso, {len(informative)} sinalizacao(oes) pontual(is) que nao "
            f"persistiram por {min_event_seconds:.0f} s / {min_event_samples} amostras "
            "foram registradas (ruido estatistico, transitorios de comutacao ou bordas "
            "de eventos maiores) e nao entram como falha:")
        add("")
        counters: dict[tuple[str, str], int] = {}
        for event in informative:
            counters[(event.target, event.kind)] = counters.get((event.target, event.kind), 0) + 1
        add("| Grandeza | Tipo | Ocorrencias |")
        add("|---|---|---:|")
        for (target, kind), count in sorted(counters.items()):
            add(f"| {target} | {kind} | {count} |")
        add("")

    # -- 4. tabela horaria ---------------------------------------------
    add("## 4. Distribuicao horaria")
    add("")
    add("| Hora | Amostras | Leituras ausentes | Sinalizacoes |")
    add("|---|---:|---:|---:|")
    for hour, samples, missing, anomalies in hourly_table(dataset, flags):
        add(f"| {hour} | {samples} | {missing} | {anomalies} |")
    add("")

    # -- 5. janelas de RF ----------------------------------------------
    if windows:
        add("## 5. Cruzamento com as janelas de observacao de RF")
        add("")
        add("| Janela | Inicio | Fim | Amostras | Eventos relevantes | Veredito |")
        add("|---|---|---|---:|---:|---|")
        for window in windows:
            veredito = "ANOMALO" if window.anomalies else ("SEM DADOS" if not window.samples else "NOMINAL")
            add(f"| {window.label} | {_fmt_time(window.start)} | {_fmt_time(window.end)} | "
                f"{window.samples} | {window.anomalies} | {veredito} |")
        add("")

    # -- 6. criterios --------------------------------------------------
    add("## 6. Criterios utilizados")
    add("")
    add("| Parametro | Valor |")
    add("|---|---:|")
    for key in ("local_window_min", "sigma_k", "z_threshold", "gap_factor",
                "gap_min_seconds", "merge_gap_seconds", "min_event_seconds",
                "min_event_samples", "frozen_message_samples", "thermal_slope_limit"):
        add(f"| {key} | {cfg.get(key)} |")
    for key in KEYS:
        add(f"| resolucao {_target_name(key)} | {_resolution(key, cfg):.4g} |")
        add(f"| desvio tolerado {_target_name(key)} | {_deviation_limit(key, cfg):.4g} |")
    add("")

    return "\n".join(lines)


# =====================================================================
#  CLI
# =====================================================================


def load_toml(path: Path) -> dict[str, Any]:
    if sys.version_info >= (3, 11):
        import tomllib

        with path.open("rb") as handle:
            return tomllib.load(handle)
    import tomli  # type: ignore[no-redef]

    with path.open("rb") as handle:
        return tomli.load(handle)


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Analisa um dia de leitura e verifica a operacao nominal dos LNAs.",
    )
    parser.add_argument("--input", "-i", required=True,
                        help="Arquivo stream.jsonl ou diretorio de dados.")
    parser.add_argument("--limits", default=str(DEFAULT_LIMITS),
                        help="TOML com valores nominais e limites.")
    parser.add_argument("--report", "-r", default=None,
                        help="Arquivo Markdown de saida.")
    parser.add_argument("--json", dest="json_out", default=None,
                        help="Arquivo JSON com o resultado estruturado.")
    parser.add_argument("--observations", default=None,
                        help="CSV start,end,label com as janelas de RF.")
    parser.add_argument("--local-window-min", type=int, default=None,
                        help="Janela (min) do nivel local que remove a deriva.")
    parser.add_argument("--tz-shift", type=float, default=0.0,
                        help="Deslocamento em segundos aplicado aos carimbos.")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)

    limits_path = Path(args.limits)
    limits = load_toml(limits_path) if limits_path.exists() else {}
    cfg: dict[str, Any] = dict(limits.get("analysis", {}))
    if args.local_window_min is not None:
        cfg["local_window_min"] = args.local_window_min

    paths = resolve_inputs(Path(args.input))
    dataset = load_dataset(paths, tz_shift=args.tz_shift)

    print(f"Arquivos lidos   : {len(paths)}")
    print(f"Linhas           : {dataset.total_lines} (invalidas: {dataset.invalid_lines})")
    print(f"Amostras validas : {dataset.size}")

    if dataset.size == 0:
        print("Nada a analisar.", file=sys.stderr)
        return 2

    # S2 - qualidade
    median_dt = sampling_interval(dataset.timestamps)
    print(f"Intervalo mediano: {median_dt:.2f} s")

    # S3 - referencia e nivel local (remove a deriva natural do dia)
    references: dict[str, Reference] = {}
    local_levels: dict[str, dict[int, float]] = {}
    for key in KEYS:
        reference_stats, levels = compute_reference(key, dataset, cfg)
        if reference_stats is not None:
            references[key] = reference_stats
            local_levels[key] = levels
    print(f"Nivel local      : mediana movel de "
          f"{int(cfg.get('local_window_min', 61))} min")

    # S4 - deteccao
    flags = detect(dataset, references, local_levels, limits, cfg)
    flags += detect_frozen_messages(dataset, cfg)
    flags += detect_thermal_trend(dataset, cfg)
    flags += detect_gaps(dataset, cfg)

    # S5 - eventos
    events = group_events(flags, cfg)
    min_event_seconds, min_event_samples = resolve_event_thresholds(cfg, median_dt)
    # Grava os valores efetivos de volta na config, para que a secao 6 do
    # relatorio mostre o que realmente foi usado.
    cfg["min_event_seconds"] = min_event_seconds
    cfg["min_event_samples"] = min_event_samples
    significant = [
        e for e in events if is_relevant(e, min_event_seconds, min_event_samples)
    ]
    print(f"Sinalizacoes     : {len(flags)}")
    print(f"Eventos          : {len(events)} ({len(significant)} relevantes)")
    print(f"Relevancia       : >= {min_event_samples} amostra(s) "
          f"e >= {min_event_seconds:.0f} s de duracao")

    # S6 - veredito por canal
    verdicts = [
        analyse_channel(ch, dataset, references, events, limits, cfg,
                        min_event_seconds, min_event_samples)
        for ch in CHANNELS
    ]
    for verdict in verdicts:
        print(f"  {verdict.name:<14} {verdict.verdict:<9} "
              f"nominal={verdict.nominal_pct:.2f}%  origem={verdict.source}")

    windows: list[RfWindow] = []
    if args.observations:
        day = datetime.fromtimestamp(dataset.timestamps[0])
        windows = load_rf_windows(Path(args.observations), day)
        fill_rf_windows(windows, dataset, events, min_event_seconds, min_event_samples)

    report = render_report(
        dataset, references, events, verdicts, flags, windows, cfg,
        min_event_seconds, min_event_samples,
    )

    if args.report:
        out = Path(args.report)
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(report, encoding="utf-8")
        print(f"Relatorio salvo em {out}")
    else:
        print()
        print(report)

    if args.json_out:
        payload = {
            "samples": dataset.size,
            "invalid_lines": dataset.invalid_lines,
            "interval_s": median_dt,
            "reference": {
                k: {
                    "center": v.center,
                    "sigma": v.sigma,
                    "raw_sigma": v.raw_sigma,
                    "min": v.minimum,
                    "max": v.maximum,
                    "count": v.count,
                }
                for k, v in references.items()
            },
            "verdicts": [
                {
                    "channel": v.channel,
                    "name": v.name,
                    "verdict": v.verdict,
                    "nominal_pct": None if v.nominal_pct != v.nominal_pct else v.nominal_pct,
                    "band_a": [v.current_min, v.current_max],
                    "source": v.source,
                    "significant_events": len(v.significant),
                }
                for v in verdicts
            ],
            "events": [
                {
                    "start": e.start,
                    "end": e.end,
                    "start_local": _fmt_time(e.start),
                    "duration_s": e.duration,
                    "target": e.target,
                    "kind": e.kind,
                    "worst": e.worst,
                    "samples": e.samples,
                    "strong": e.strong,
                    "significant": is_relevant(e, min_event_seconds, min_event_samples),
                }
                for e in events
            ],
            "rf_windows": [
                {
                    "label": w.label,
                    "start_local": _fmt_time(w.start),
                    "end_local": _fmt_time(w.end),
                    "samples": w.samples,
                    "anomalies": w.anomalies,
                }
                for w in windows
            ],
        }
        out = Path(args.json_out)
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
        print(f"Resultado JSON salvo em {out}")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
