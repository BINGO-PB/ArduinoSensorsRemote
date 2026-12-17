"""Une os dados gravados no host com os gravados no pendrive do Raspberry Pi.

Contexto
--------
A gravacao no host (``tools/log_stream.py``) e o caminho padrao. A gravacao no
pendrive do Pi (``[recording]`` no ``settings.toml``) e a rede de seguranca: se o
host cair, o Pi continua gravando. Como as duas copias cobrem o mesmo periodo,
este utilitario:

1. **une** as duas series removendo amostras duplicadas (mesmo ``timestamp``);
2. **mostra quem cobriu o que** --- em quais intervalos os dados vieram apenas do
   host, apenas do pendrive, ou de ambos;
3. **aponta as lacunas reais** --- intervalos em que nenhuma das duas fontes
   registrou nada (host fora *e* Pi fora, ou Pi desligado).

Uso:
    python tools/merge_days.py --source host=data --source pendrive=E:\\lna \\
        --outdir data_unificado
"""

from __future__ import annotations

import argparse
import json
import statistics
import sys
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any, Iterable, Sequence

sys.path.insert(0, str(Path(__file__).parent))
from analyze_day import resolve_inputs  # noqa: E402  (reaproveita a descoberta)

# Rótulos canônicos para conjuntos de origem.
ALL_LABELS = "host+pendrive"

# Um intervalo só é reportado se durar ao menos isto.
_MIN_RUN_SECONDS = 30.0


# ---------------------------------------------------------------------
#  Estruturas
# ---------------------------------------------------------------------


@dataclass
class Source:
    """Um conjunto de dados (host, pendrive, ...)."""

    label: str
    root: Path
    paths: list[Path] = field(default_factory=list)
    total: int = 0
    unique: int = 0
    duplicate: int = 0
    invalid: int = 0
    first_ts: float | None = None
    last_ts: float | None = None

    def note(self, timestamp: float) -> None:
        if self.first_ts is None or timestamp < self.first_ts:
            self.first_ts = timestamp
        if self.last_ts is None or timestamp > self.last_ts:
            self.last_ts = timestamp

    def coverage(self) -> float:
        if self.first_ts is None or self.last_ts is None:
            return 0.0
        return self.last_ts - self.first_ts


@dataclass
class Merged:
    timestamp: float
    record: dict[str, Any]
    sources: set[str] = field(default_factory=set)


@dataclass
class Run:
    """Intervalo contínuo com o mesmo conjunto de fontes."""

    labels: tuple[str, ...]
    start: float
    end: float
    samples: int

    @property
    def duration(self) -> float:
        return self.end - self.start


# ---------------------------------------------------------------------
#  Leitura
# ---------------------------------------------------------------------


def load_sources(specs: Sequence[str]) -> list[Source]:
    """Interpreta ``--source rotulo=caminho``."""
    sources: list[Source] = []
    for spec in specs:
        label, _, raw = spec.partition("=")
        if not raw:
            raise SystemExit(f"--source invalido (use rotulo=caminho): {spec}")
        root = Path(raw)
        paths = resolve_inputs(root)
        sources.append(Source(label=label.strip(), root=root, paths=paths))
    return sources


def merge_sources(sources: Sequence[Source]) -> dict[int, Merged]:
    """Une as fontes por ``timestamp`` (chave em milissegundos).

    Em caso de duplicata, a copia da PRIMEIRA fonte da lista e mantida (a ordem
    dos ``--source`` define a preferencia). Os rotulos sao acumulados, de modo
    que se sabe quem cobriu cada amostra.
    """
    merged: dict[int, Merged] = {}

    for source in sources:
        for path in source.paths:
            with path.open("r", encoding="utf-8") as handle:
                for line in handle:
                    line = line.strip()
                    if not line:
                        continue
                    source.total += 1
                    try:
                        record = json.loads(line)
                    except json.JSONDecodeError:
                        source.invalid += 1
                        continue
                    if not isinstance(record, dict):
                        source.invalid += 1
                        continue

                    stamp = record.get("timestamp", record.get("received_at"))
                    if not isinstance(stamp, (int, float)):
                        source.invalid += 1
                        continue

                    timestamp = float(stamp)
                    key = int(round(timestamp * 1000))
                    source.note(timestamp)

                    existing = merged.get(key)
                    if existing is None:
                        merged[key] = Merged(timestamp, record, {source.label})
                        source.unique += 1
                    else:
                        existing.sources.add(source.label)
                        source.duplicate += 1

    return merged


# ---------------------------------------------------------------------
#  Analise de cobertura
# ---------------------------------------------------------------------


def runs_by_source(merged: dict[int, Merged], total_sources: int) -> list[Run]:
    """Agrupa amostras consecutivas pelo conjunto de fontes que as registrou.

    O filtro de duracao minima fica a cargo de quem consome o resultado, para
    que este agrupamento continue descrevendo fielmente a serie.
    """
    ordered = sorted(merged.values(), key=lambda item: item.timestamp)
    runs: list[Run] = []
    current: Run | None = None

    for item in ordered:
        labels = tuple(sorted(item.sources))
        if current is not None and current.labels == labels:
            current.end = item.timestamp
            current.samples += 1
        else:
            if current is not None:
                runs.append(current)
            current = Run(labels=labels, start=item.timestamp, end=item.timestamp, samples=1)

    if current is not None:
        runs.append(current)

    return runs


def find_gaps(merged: dict[int, Merged], gap_factor: float = 5.0,
              gap_min_seconds: float = 5.0) -> list[tuple[float, float]]:
    """Intervalos sem NENHUMA amostra em nenhuma fonte."""
    stamps = sorted(merged.values(), key=lambda item: item.timestamp)
    if len(stamps) < 2:
        return []
    deltas = sorted(
        b.timestamp - a.timestamp
        for a, b in zip(stamps, stamps[1:])
        if b.timestamp > a.timestamp
    )
    median = statistics.median(deltas) if deltas else 1.0
    threshold = max(gap_min_seconds, gap_factor * median)

    gaps: list[tuple[float, float]] = []
    for first, second in zip(stamps, stamps[1:]):
        delta = second.timestamp - first.timestamp
        if delta > threshold:
            gaps.append((first.timestamp, second.timestamp))
    return gaps


# ---------------------------------------------------------------------
#  Saida
# ---------------------------------------------------------------------


def _fmt(timestamp: float) -> str:
    return datetime.fromtimestamp(timestamp).strftime("%d/%m/%Y %H:%M:%S")


def write_merged(merged: dict[int, Merged], outdir: Path) -> dict[str, int]:
    """Grava um arquivo NDJSON por dia e devolve a contagem por dia."""
    counts: dict[str, int] = {}
    handles: dict[str, Any] = {}
    try:
        for item in sorted(merged.values(), key=lambda entry: entry.timestamp):
            day = datetime.fromtimestamp(item.timestamp).strftime("%Y-%m-%d")
            handle = handles.get(day)
            if handle is None:
                day_dir = outdir / day
                day_dir.mkdir(parents=True, exist_ok=True)
                handle = (day_dir / "stream.jsonl").open("w", encoding="utf-8")
                handles[day] = handle
            handle.write(json.dumps(item.record, ensure_ascii=False,
                                    separators=(",", ":")) + "\n")
            counts[day] = counts.get(day, 0) + 1
    finally:
        for handle in handles.values():
            handle.close()
    return counts


def build_report(
    sources: Sequence[Source],
    merged: dict[int, Merged],
    runs: Sequence[Run],
    gaps: Sequence[tuple[float, float]],
    counts: dict[str, int],
) -> str:
    lines: list[str] = []
    add = lines.append
    total_sources = len(sources)
    ordered = sorted(merged.values(), key=lambda item: item.timestamp)

    add("# Uniao dos dados: host + pendrive do Raspberry Pi")
    add("")
    if ordered:
        add(f"* Periodo unificado: **{_fmt(ordered[0].timestamp)}** a "
            f"**{_fmt(ordered[-1].timestamp)}**")
    add(f"* Amostras unicas no conjunto final: **{len(merged)}**")

    # -- fontes ------------------------------------------------------
    add("")
    add("## 1. Contribuicao de cada fonte")
    add("")
    add("| Fonte | Arquivos | Linhas lidas | Amostras exclusivas | Duplicadas | "
        "Invalidas | Cobertura |")
    add("|---|---:|---:|---:|---:|---:|---|")
    for source in sources:
        exclusive = sum(1 for item in ordered if item.sources == {source.label})
        add(f"| **{source.label}** | {len(source.paths)} | {source.total} | "
            f"{exclusive} | {source.duplicate} | {source.invalid} | "
            f"{source.coverage() / 3600.0:.2f} h |")
    add("")

    both = sum(1 for item in ordered if len(item.sources) == total_sources)
    add(f"Amostras presentes nas {total_sources} fontes (redundancia efetiva): "
        f"**{both}** ({100.0 * both / len(ordered):.1f} %)." if ordered else "")
    add("")

    # -- quem cobriu o que -------------------------------------------
    add("## 2. Quem cobriu cada intervalo")
    add("")
    exclusive_runs = [run for run in runs
                      if len(run.labels) < total_sources
                      and run.duration >= _MIN_RUN_SECONDS]
    if not exclusive_runs:
        add("Todas as fontes cobriram o dia inteiro. Nao houve falha de nenhum lado.")
    else:
        add("Intervalos em que **nem todas** as fontes registraram dados "
            "(ou seja, onde a redundancia foi efetivamente usada):")
        add("")
        add("| Inicio | Fim | Duracao | Fontes que gravaram |")
        add("|---|---|---:|---|")
        for run in sorted(exclusive_runs, key=lambda item: item.start):
            minutes = f"{run.duration / 60.0:.1f} min"
            add(f"| {_fmt(run.start)} | {_fmt(run.end)} | {minutes} | "
                f"{', '.join(run.labels)} |")
    add("")

    # -- lacunas reais -----------------------------------------------
    add("## 3. Lacunas reais (nenhuma fonte registrou)")
    add("")
    if not gaps:
        add("Nenhuma lacuna: a serie e continua em todas as fontes somadas.")
    else:
        total_missing = sum(end - start for start, end in gaps)
        add(f"{len(gaps)} lacuna(s), totalizando {total_missing / 60.0:.1f} min:")
        add("")
        add("| # | Ultimo dado | Retomada | Duracao |")
        add("|---|---|---|---:|")
        for index, (start, end) in enumerate(gaps, start=1):
            add(f"| {index} | {_fmt(start)} | {_fmt(end)} | "
                f"{(end - start) / 60.0:.1f} min |")
    add("")

    # -- saida -------------------------------------------------------
    add("## 4. Arquivos gerados")
    add("")
    add("| Dia | Amostras |")
    add("|---|---:|")
    for day, count in sorted(counts.items()):
        add(f"| {day} | {count} |")
    add("")
    return "\n".join(lines)


# ---------------------------------------------------------------------
#  CLI
# ---------------------------------------------------------------------


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Une os dados do host com os do pendrive do Raspberry Pi.",
    )
    parser.add_argument(
        "--source", action="append", required=True, metavar="ROTULO=CAMINHO",
        help="Conjunto de dados; repita para cada fonte. A ordem define a "
             "preferencia em caso de duplicata. Ex.: --source host=data",
    )
    parser.add_argument("--outdir", "-o", default="data_unificado",
                        help="Pasta de saida com o conjunto unificado.")
    parser.add_argument("--report", "-r", default=None,
                        help="Arquivo Markdown com o relatorio da uniao.")
    parser.add_argument("--gap-factor", type=float, default=5.0,
                        help="Lacuna se dt > fator * intervalo mediano.")
    parser.add_argument("--gap-min-seconds", type=float, default=5.0)
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)

    sources = load_sources(args.source)
    for source in sources:
        print(f"Fonte '{source.label}': {len(source.paths)} arquivo(s) em {source.root}")

    merged = merge_sources(sources)
    if not merged:
        print("Nenhuma amostra encontrada.", file=sys.stderr)
        return 2

    runs = runs_by_source(merged, len(sources))
    gaps = find_gaps(merged, args.gap_factor, args.gap_min_seconds)

    outdir = Path(args.outdir)
    counts = write_merged(merged, outdir)

    report = build_report(sources, merged, runs, gaps, counts)
    if args.report:
        target = Path(args.report)
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(report, encoding="utf-8")
        print(f"Relatorio salvo em {target}")
    else:
        print()
        print(report)

    print()
    print(f"Amostras unicas : {len(merged)}")
    print(f"Lacunas reais   : {len(gaps)}")
    print(f"Unificado em    : {outdir}")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
