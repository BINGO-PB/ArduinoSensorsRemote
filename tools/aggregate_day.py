"""Agrega leituras cruas em janelas fixas, no pos-processamento.

O sketch envia uma leitura crua a cada 1 s e o Raspberry apenas grava e
repassa (sem agregar, para nao gastar CPU nem atrasar o envio). Este utilitario
produz o conjunto em janelas -- por padrao de 30 min -- com media, minimo e
maximo de cada grandeza, no mesmo formato que ``analyze_day.py``, ``plot_day.py``
e os notebooks esperam: ``window_samples``, ``window_seconds`` e ``*_min`` /
``*_max``.

Uso:
    python tools/aggregate_day.py --source data --outdir data_janelas
    python tools/aggregate_day.py --source data/2026-10-22 --window-s 1800
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
from datetime import datetime
from pathlib import Path
from typing import Any, Sequence

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(Path(__file__).parent))

from analyze_day import resolve_inputs  # noqa: E402
from ArduinoSensorsStream.raspberry.payload.aggregate import aggregate_samples  # noqa: E402

logger = logging.getLogger("aggregate_day")

# Campos por amostra que nao fazem sentido no resumo da janela (diagnostico ou
# carimbo de recepcao). O resumo fica com as grandezas medidas.
_DROP_KEYS = {
    "received_at",
    "received_at_pi",
    "health",
    "sample_sequence",
    "uptime_ms",
    "status",
}


def _timestamp(record: dict[str, Any]) -> float | None:
    value = record.get("timestamp", record.get("received_at"))
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return float(value)
    return None


def load_records(paths: Sequence[Path]) -> list[dict[str, Any]]:
    """Le e ordena as leituras de todos os arquivos informados."""
    records: list[dict[str, Any]] = []
    for path in paths:
        with path.open(encoding="utf-8") as handle:
            for line in handle:
                line = line.strip()
                if not line:
                    continue
                try:
                    record = json.loads(line)
                except json.JSONDecodeError:
                    logger.warning("Linha invalida ignorada em %s", path)
                    continue
                if isinstance(record, dict) and _timestamp(record) is not None:
                    records.append(record)
    records.sort(key=lambda item: _timestamp(item) or 0.0)
    return records


def aggregate_windows(
    records: Sequence[dict[str, Any]], window_s: float
) -> list[dict[str, Any]]:
    """Agrupa leituras em janelas alinhadas de ``window_s`` segundos."""
    if window_s <= 0:
        raise ValueError("window_s precisa ser > 0")

    buckets: dict[int, list[dict[str, Any]]] = {}
    for record in records:
        stamp = _timestamp(record)
        if stamp is None:
            continue
        buckets.setdefault(int(stamp // window_s), []).append(record)

    windows: list[dict[str, Any]] = []
    for key in sorted(buckets):
        samples = [dict(item) for item in buckets[key]]
        for sample in samples:
            for key_to_drop in _DROP_KEYS:
                sample.pop(key_to_drop, None)
        windows.append(aggregate_samples(samples))
    return windows


def write_windows(
    windows: Sequence[dict[str, Any]],
    outdir: Path,
    window_s: float,
    sources: Sequence[Path],
) -> list[Path]:
    """Grava ``AAAA-MM-DD/stream.jsonl`` por dia, no mesmo layout do host."""
    per_day: dict[str, list[dict[str, Any]]] = {}
    for window in windows:
        stamp = _timestamp(window)
        if stamp is None:
            continue
        day = datetime.fromtimestamp(stamp).date().isoformat()
        per_day.setdefault(day, []).append(window)

    written: list[Path] = []
    for day, items in sorted(per_day.items()):
        day_dir = outdir / day
        day_dir.mkdir(parents=True, exist_ok=True)
        path = day_dir / "stream.jsonl"
        with path.open("w", encoding="utf-8") as handle:
            for item in items:
                handle.write(
                    json.dumps(item, ensure_ascii=False, separators=(",", ":")) + "\n"
                )
        meta = {
            "window_s": window_s,
            "windows": len(items),
            "samples": sum(int(item.get("window_samples", 0)) for item in items),
            "sources": [str(source) for source in sources],
        }
        (day_dir / "meta.json").write_text(
            json.dumps(meta, ensure_ascii=False, indent=2), encoding="utf-8"
        )
        written.append(path)
    return written


def _parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Agrega leituras cruas (1 s) em janelas para analise.",
    )
    parser.add_argument(
        "--source", "-s", default="data",
        help="Arquivo .jsonl, pasta de dia ou pasta raiz de dados.",
    )
    parser.add_argument(
        "--outdir", "-o", default="data_janelas",
        help="Pasta de saida com o conjunto em janelas.",
    )
    parser.add_argument(
        "--window-s", type=float, default=1800.0,
        help="Tamanho da janela em segundos (padrao: 1800 = 30 min).",
    )
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)-7s %(name)s: %(message)s",
    )
    args = _parse_args(argv)

    paths = resolve_inputs(Path(args.source))
    records = load_records(paths)
    if not records:
        logger.error("Nenhuma leitura valida encontrada em %s", args.source)
        return 1

    windows = aggregate_windows(records, args.window_s)
    written = write_windows(windows, Path(args.outdir), args.window_s, paths)

    logger.info(
        "%d leituras -> %d janelas de %.0f s em %s",
        len(records), len(windows), args.window_s, Path(args.outdir),
    )
    for path in written:
        logger.info("  %s", path)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
