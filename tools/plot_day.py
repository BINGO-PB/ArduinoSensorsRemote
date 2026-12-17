"""Gera graficos de um dia de leitura para analise posterior.

Le os arquivos NDJSON gravados por ``tools/log_stream.py`` e produz, em uma pasta
de saida, graficos de:

* temperatura, umidade, correntes e tensoes em funcao do tempo, com as janelas
  de anomalia detectadas sombreadas;
* mapa de calor horario ("intensidade" de cada grandeza ao longo do dia);
* correlacao entre temperatura e corrente de cada canal (dispersao + matriz de
  coeficientes de Pearson);
* distribuicoes (histogramas).

Uso:
    python tools/plot_day.py --input data/2026-09-20 \\
        --events out/resultado_2026-09-20.json \\
        --outdir out/graficos_2026-09-20
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import statistics
import sys
from pathlib import Path
from typing import Any, Sequence

import matplotlib

matplotlib.use("Agg")  # permite rodar sem interface grafica

import matplotlib.dates as mdates  # noqa: E402
import matplotlib.pyplot as plt  # noqa: E402
import numpy as np  # noqa: E402
from matplotlib.ticker import MaxNLocator  # noqa: E402

sys.path.insert(0, str(Path(__file__).parent))
from analyze_day import (  # noqa: E402
    CHANNELS,
    Dataset,
    load_dataset,
    load_toml,
    resolve_inputs,
)

DEFAULT_LIMITS = Path(__file__).with_name("lna_limits.toml")

QUANTITIES = (
    ("t_c", "Temperatura do caso", "\u00b0C", "#c0392b"),
    ("rh_pct", "Umidade relativa", "%", "#2980b9"),
)
for _channel in CHANNELS:
    QUANTITIES += (
        (f"ch{_channel}_i", f"Corrente CH{_channel}", "A", f"C{_channel}"),
        (f"ch{_channel}_v", f"Tensao CH{_channel}", "V", f"C{_channel}"),
    )

LABELS = {key: label for key, label, _unit, _color in QUANTITIES}
UNITS = {key: unit for key, _label, unit, _color in QUANTITIES}

# Cores distinguiveis para as series de cada canal.
CHANNEL_COLORS = {1: "#1f77b4", 2: "#2ca02c", 3: "#d62728"}

_ABNORMAL_KINDS = {
    "OVERHEAT", "UNDERTEMP", "RH_HIGH", "RH_LOW",
    "OVERVOLTAGE", "VOLTAGE_SAG", "OVERCURRENT", "UNDERCURRENT",
    "THERMAL_RISE", "MISSING", "FROZEN",
}

plt.rcParams.update({
    "figure.figsize": (14, 7),
    "figure.dpi": 110,
    "axes.grid": True,
    "grid.alpha": 0.25,
    "font.size": 10,
    "axes.titlesize": 12,
    "axes.titleweight": "bold",
})


# ---------------------------------------------------------------------
#  Dados auxiliares
# ---------------------------------------------------------------------


def series_array(dataset: Dataset, key: str) -> np.ndarray:
    """Serie como array de floats, com None -> NaN."""
    return np.array(
        [np.nan if v is None else float(v) for v in dataset.series[key]],
        dtype=float,
    )


def time_axis(dataset: Dataset) -> list[dt.datetime]:
    return [dt.datetime.fromtimestamp(ts) for ts in dataset.timestamps]


def load_events(path: str | None) -> list[dict[str, Any]]:
    """Le os eventos do JSON gerado por ``analyze_day.py --json``."""
    if not path:
        return []
    file = Path(path)
    if not file.exists():
        print(f"[aviso] arquivo de eventos nao encontrado: {file}", file=sys.stderr)
        return []
    payload = json.loads(file.read_text(encoding="utf-8"))
    return list(payload.get("events", []))


def shade_events(
    ax: plt.Axes,
    events: Sequence[dict[str, Any]],
    targets: Sequence[str] | None = None,
    only_significant: bool = True,
) -> None:
    """Sombreia no eixo do tempo as janelas dos eventos detectados."""
    used: set[str] = set()
    for event in events:
        if only_significant and not event.get("significant", True):
            continue
        if event.get("kind") not in _ABNORMAL_KINDS:
            continue
        if targets and event.get("target") not in targets:
            continue
        start = dt.datetime.fromtimestamp(event["start"])
        end = dt.datetime.fromtimestamp(event["end"])
        if end <= start:
            end = start + dt.timedelta(seconds=max(1.0, event.get("duration_s", 1.0)))
        label = event["kind"] if event["kind"] not in used else None
        used.add(event["kind"])
        ax.axvspan(start, end, color="#e74c3c", alpha=0.22, linewidth=0,
                   label=label)


def _decorate_time_axis(ax: plt.Axes) -> None:
    ax.xaxis.set_major_locator(mdates.HourLocator(interval=2))
    ax.xaxis.set_major_formatter(mdates.DateFormatter("%H:%M"))
    ax.set_xlabel("Hora local")


def minute_medians(dataset: Dataset, key: str) -> dict[int, float]:
    """Mediana por minuto (reduz ruido e o tamanho do grafico)."""
    buckets: dict[int, list[float]] = {}
    for timestamp, value in zip(dataset.timestamps, dataset.series[key]):
        if value is None:
            continue
        buckets.setdefault(int(timestamp // 60), []).append(value)
    return {minute: statistics.median(vals) for minute, vals in buckets.items()}


def moving_median(values: Sequence[float], window: int) -> np.ndarray:
    if window < 3 or len(values) < window:
        return np.asarray(values, dtype=float)
    half = window // 2
    out = np.empty(len(values), dtype=float)
    for index in range(len(values)):
        lo = max(0, index - half)
        hi = min(len(values), index + half + 1)
        out[index] = float(np.median(values[lo:hi]))
    return out


# ---------------------------------------------------------------------
#  Correlacoes
# ---------------------------------------------------------------------


def pearson(x: np.ndarray, y: np.ndarray) -> float:
    mask = np.isfinite(x) & np.isfinite(y)
    if mask.sum() < 3:
        return float("nan")
    a, b = x[mask], y[mask]
    if a.std() == 0 or b.std() == 0:
        return float("nan")
    return float(np.corrcoef(a, b)[0, 1])


def residual_minute_matrix(
    dataset: Dataset, keys: Sequence[str], window_min: int = 61
) -> tuple[list[int], np.ndarray]:
    """Residuos por minuto (deriva lenta removida) alinhados entre grandezas.

    Correlacionar as series brutas apenas mede a deriva comum do dia. Nos
    residuos, a correlacao revela se as grandezas realmente variam juntas.
    """
    per_key: dict[str, dict[int, float]] = {}
    for key in keys:
        medians = minute_medians(dataset, key)
        if not medians:
            continue
        minutes = sorted(medians)
        values = np.array([medians[m] for m in minutes], dtype=float)
        level = moving_median(values, window_min)
        per_key[key] = {m: float(v - l) for m, v, l in zip(minutes, values, level)}

    common = sorted(set.intersection(*(set(v) for v in per_key.values()))) if per_key else []
    if not common:
        return [], np.empty((0, 0))
    matrix = np.array(
        [[per_key[key][m] for key in keys if key in per_key] for m in common], dtype=float
    )
    return common, matrix


def correlation_report(dataset: Dataset, keys: Sequence[str]) -> str:
    """Matriz de correlacao de Pearson, bruta e sem a deriva lenta."""
    lines: list[str] = []
    keys = [key for key in keys if dataset.present(key)]
    if len(keys) < 2:
        return "Dados insuficientes para correlacao.\n"

    raw = {key: series_array(dataset, key) for key in keys}

    lines.append("=" * 78)
    lines.append("CORRELACAO DE PEARSON ENTRE GRANDEZAS")
    lines.append("=" * 78)
    lines.append("")
    lines.append("(1) Series brutas -- inclui a deriva comum do dia; valores altos")
    lines.append("    podem refletir apenas o ciclo termico diurno.")
    lines.append("")
    header = "            " + "".join(f"{key:>10}" for key in keys)
    lines.append(header)
    for a in keys:
        row = f"{a:<12}"
        for b in keys:
            row += f"{pearson(raw[a], raw[b]):>10.3f}"
        lines.append(row)

    lines.append("")
    lines.append("(2) Residuos (deriva lenta removida) -- mede co-variacao real.")
    lines.append("")
    _minutes, matrix = residual_minute_matrix(dataset, keys)
    if matrix.size:
        lines.append("            " + "".join(f"{key:>10}" for key in keys))
        for index, a in enumerate(keys):
            row = f"{a:<12}"
            for j in range(len(keys)):
                row += f"{pearson(matrix[:, index], matrix[:, j]):>10.3f}"
            lines.append(row)
    else:
        lines.append("  (sem dados suficientes)")

    lines.append("")
    lines.append("-" * 78)
    lines.append("Leitura rapida: |r| proximo de 1 indica forte relacao linear;")
    lines.append("proximo de 0 indica que as grandezas variam de forma independente.")
    lines.append("r negativo significa que uma sobe enquanto a outra desce.")
    lines.append("")
    return "\n".join(lines)


# ---------------------------------------------------------------------
#  Graficos
# ---------------------------------------------------------------------


def plot_time_series(
    dataset: Dataset,
    key: str,
    path: Path,
    events: Sequence[dict[str, Any]],
    limits: dict[str, Any],
    targets: Sequence[str] | None = None,
    extra_bands: Sequence[tuple[float, float, str]] = (),
    smooth_minutes: int = 5,
) -> None:
    """Serie temporal de uma grandeza, com medias moveis e eventos sombreados."""
    times = time_axis(dataset)
    values = series_array(dataset, key)
    if not np.isfinite(values).any():
        return

    fig, ax = plt.subplots()

    ax.plot(times, values, linewidth=0.6, alpha=0.35, color="#7f8c8d",
            label="amostras")

    medians = minute_medians(dataset, key)
    if medians:
        minutes = sorted(medians)
        median_times = [dt.datetime.fromtimestamp(m * 60) for m in minutes]
        median_values = np.array([medians[m] for m in minutes], dtype=float)
        ax.plot(median_times, median_values, linewidth=1.1, color="#34495e",
                alpha=0.8, label="mediana por minuto")
        if smooth_minutes >= 3:
            ax.plot(median_times, moving_median(median_values, smooth_minutes),
                    linewidth=2.0, color="#2c3e50", label="tendencia")

    # bandas horizontais de referencia (limites configurados)
    for low, high, label in extra_bands:
        if low is not None:
            ax.axhline(low, color="#e67e22", linestyle="--", linewidth=1.2,
                       label=label)
        if high is not None:
            ax.axhline(high, color="#e67e22", linestyle="--", linewidth=1.2)

    shade_events(ax, events, targets)

    ax.set_title(f"{LABELS.get(key, key)} ao longo do dia")
    ax.set_ylabel(f"{LABELS.get(key, key)} [{UNITS.get(key, '')}]")
    _decorate_time_axis(ax)
    handles, labels = ax.get_legend_handles_labels()
    if handles:
        ax.legend(loc="upper right", fontsize=8, framealpha=0.9)
    fig.tight_layout()
    fig.savefig(path)
    plt.close(fig)


def plot_channels(
    dataset: Dataset,
    quantity: str,
    path: Path,
    events: Sequence[dict[str, Any]],
    limits: dict[str, Any],
) -> None:
    """Corrente ou tensao dos tres canais, com os limites nominais."""
    suffix = "i" if quantity == "current" else "v"
    times = time_axis(dataset)

    fig, ax = plt.subplots()
    plotted = False
    for channel in CHANNELS:
        key = f"ch{channel}_{suffix}"
        values = series_array(dataset, key)
        if not np.isfinite(values).any():
            continue
        plotted = True
        color = CHANNEL_COLORS[channel]
        ax.plot(times, values, linewidth=0.5, alpha=0.25, color=color,
                label=f"CH{channel}")
        medians = minute_medians(dataset, key)
        if medians:
            minutes = sorted(medians)
            ax.plot([dt.datetime.fromtimestamp(m * 60) for m in minutes],
                    [medians[m] for m in minutes], linewidth=1.8, color=color)

        section = limits.get("channel", {}).get(str(channel), {})
        low_key = "current_min_a" if suffix == "i" else "bus_voltage_min_v"
        high_key = "current_max_a" if suffix == "i" else "bus_voltage_max_v"
        low, high = section.get(low_key), section.get(high_key)
        for bound in (low, high):
            if bound is not None:
                ax.axhline(float(bound), color=color, linestyle=":", linewidth=1.0,
                           alpha=0.7)

    if not plotted:
        plt.close(fig)
        return

    targets = [f"CH{ch} {'Corrente' if suffix == 'i' else 'Tensao'}"
               for ch in CHANNELS]
    shade_events(ax, events, targets)

    title = "Correntes" if suffix == "i" else "Tensoes"
    unit = "A" if suffix == "i" else "V"
    ax.set_title(f"{title} dos canais (linhas pontilhadas = limites nominais)")
    ax.set_ylabel(f"{title} [{unit}]")
    _decorate_time_axis(ax)
    # Dashes representam os limites; remove entradas duplicadas da legenda.
    handles, labels = ax.get_legend_handles_labels()
    unique = dict(zip(labels, handles))
    ax.legend(unique.values(), unique.keys(), loc="upper right", fontsize=8,
              ncol=3, framealpha=0.9)
    fig.tight_layout()
    fig.savefig(path)
    plt.close(fig)


def plot_hourly_heatmap(dataset: Dataset, path: Path) -> None:
    """Mapa de calor hora x grandeza, normalizado por grandeza.

    Cada linha e expressa em desvios-padrao em relacao a mediana do dia, o que
    permite comparar grandezas de unidades diferentes no mesmo mapa.
    """
    keys = [key for key in ("t_c", "rh_pct", "ch1_i", "ch2_i", "ch3_i")
            if dataset.present(key)]
    if not keys:
        return

    hours = np.arange(24)
    grid = np.full((len(keys), 24), np.nan)

    for row, key in enumerate(keys):
        hourly: dict[int, list[float]] = {}
        for timestamp, value in zip(dataset.timestamps, dataset.series[key]):
            if value is None:
                continue
            hourly.setdefault(dt.datetime.fromtimestamp(timestamp).hour, []).append(value)
        medians = {hour: statistics.median(vals) for hour, vals in hourly.items()}
        values = np.array([medians.get(int(hour), np.nan) for hour in hours], dtype=float)
        finite = values[np.isfinite(values)]
        if finite.size < 2:
            continue
        center = float(np.median(finite))
        spread = float(np.median(np.abs(finite - center))) * 1.4826 or 1.0
        grid[row] = (values - center) / spread

    fig, ax = plt.subplots(figsize=(14, 4.6))
    limit = float(np.nanmax(np.abs(grid))) if np.isfinite(grid).any() else 1.0
    image = ax.imshow(grid, aspect="auto", cmap="RdBu_r", vmin=-limit, vmax=limit,
                      extent=(-0.5, 23.5, len(keys) - 0.5, -0.5))
    ax.set_xticks(range(0, 24, 2))
    ax.set_xticklabels([f"{hour:02d}h" for hour in range(0, 24, 2)])
    ax.set_yticks(range(len(keys)))
    ax.set_yticklabels([LABELS.get(key, key) for key in keys])
    ax.set_title("Intensidade horaria (desvios em relacao a mediana do dia)")
    ax.set_xlabel("Hora local")
    ax.grid(False)
    fig.colorbar(image, ax=ax, label="desvio padronizado")
    fig.tight_layout()
    fig.savefig(path)
    plt.close(fig)


def plot_correlation_scatter(
    dataset: Dataset, path: Path, keys: Sequence[str]
) -> None:
    """Dispersao temperatura x corrente de cada canal, com o r de Pearson."""
    if not dataset.present("t_c"):
        return
    current_keys = [key for key in keys if key.endswith("_i") and dataset.present(key)]
    if not current_keys:
        return

    _minutes, matrix = residual_minute_matrix(dataset, ["t_c"] + list(current_keys))
    columns = ["t_c"] + list(current_keys)
    if not matrix.size:
        return

    fig, axes = plt.subplots(1, len(current_keys), squeeze=False,
                             figsize=(5 * len(current_keys), 4.6))
    for index, key in enumerate(current_keys):
        ax = axes[0][index]
        x = matrix[:, columns.index("t_c")]
        y = matrix[:, columns.index(key)]
        r = pearson(x, y)
        ax.scatter(x, y, s=6, alpha=0.35, color=CHANNEL_COLORS[int(key[2])])
        ax.set_title(f"{LABELS[key]}  (r = {r:.3f})")
        ax.set_xlabel("Temperatura - residuo [\u00b0C]")
        ax.set_ylabel(f"{LABELS[key]} - residuo [A]")
    fig.suptitle("Correlacao temperatura x corrente (deriva lenta removida)",
                 fontweight="bold")
    fig.tight_layout()
    fig.savefig(path)
    plt.close(fig)


def plot_correlation_matrix(dataset: Dataset, path: Path, keys: Sequence[str]) -> None:
    """Mapa de calor da matriz de correlacao dos residuos."""
    keys = [key for key in keys if dataset.present(key)]
    if len(keys) < 2:
        return
    _minutes, matrix = residual_minute_matrix(dataset, keys)
    if not matrix.size:
        return

    size = len(keys)
    grid = np.full((size, size), np.nan)
    for i in range(size):
        for j in range(size):
            grid[i, j] = pearson(matrix[:, i], matrix[:, j])

    fig, ax = plt.subplots(figsize=(1.15 * size + 3, 1.15 * size + 1.6))
    image = ax.imshow(grid, cmap="RdBu_r", vmin=-1, vmax=1)
    ax.set_xticks(range(size))
    ax.set_yticks(range(size))
    ax.set_xticklabels(keys, rotation=45, ha="right")
    ax.set_yticklabels(keys)
    for i in range(size):
        for j in range(size):
            value = grid[i, j]
            if np.isfinite(value):
                ax.text(j, i, f"{value:.2f}", ha="center", va="center",
                        fontsize=8,
                        color="white" if abs(value) > 0.55 else "black")
    ax.set_title("Matriz de correlacao de Pearson (residuos, deriva removida)")
    ax.grid(False)
    fig.colorbar(image, ax=ax, label="r")
    fig.tight_layout()
    fig.savefig(path)
    plt.close(fig)


def plot_distributions(dataset: Dataset, path: Path, keys: Sequence[str]) -> None:
    """Histogramas das grandezas com dados."""
    keys = [key for key in keys if dataset.present(key)]
    if not keys:
        return
    columns = min(4, len(keys))
    rows = (len(keys) + columns - 1) // columns
    fig, axes = plt.subplots(rows, columns, squeeze=False,
                             figsize=(4.2 * columns, 3.2 * rows))
    for index, key in enumerate(keys):
        ax = axes[index // columns][index % columns]
        values = series_array(dataset, key)
        values = values[np.isfinite(values)]
        ax.hist(values, bins=40, color="#5d6d7e", alpha=0.85)
        ax.set_title(LABELS.get(key, key))
        ax.set_xlabel(f"[{UNITS.get(key, '')}]")
        ax.set_ylabel("amostras")
        ax.yaxis.set_major_locator(MaxNLocator(4))
    for index in range(len(keys), rows * columns):
        axes[index // columns][index % columns].axis("off")
    fig.suptitle("Distribuicoes das grandezas no dia", fontweight="bold")
    fig.tight_layout()
    fig.savefig(path)
    plt.close(fig)


# ---------------------------------------------------------------------
#  CLI
# ---------------------------------------------------------------------


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Gera graficos e correlacoes de um dia de leitura.",
    )
    parser.add_argument("--input", "-i", required=True,
                        help="Arquivo stream.jsonl ou diretorio de dados.")
    parser.add_argument("--outdir", "-o", default=None,
                        help="Pasta de saida dos graficos.")
    parser.add_argument("--limits", default=str(DEFAULT_LIMITS),
                        help="TOML com os limites nominais.")
    parser.add_argument("--events", default=None,
                        help="JSON gerado por analyze_day.py --json, para sombrear "
                             "as janelas de anomalia.")
    parser.add_argument("--smooth-minutes", type=int, default=5,
                        help="Janela da media movel das series temporais.")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)

    paths = resolve_inputs(Path(args.input))
    dataset = load_dataset(paths)
    if dataset.size == 0:
        print("Nenhuma amostra valida para graficar.", file=sys.stderr)
        return 2

    limits_path = Path(args.limits)
    limits = load_toml(limits_path) if limits_path.exists() else {}

    first = dt.datetime.fromtimestamp(dataset.timestamps[0])
    outdir = Path(args.outdir) if args.outdir else Path("out") / f"graficos_{first:%Y-%m-%d}"
    outdir.mkdir(parents=True, exist_ok=True)

    events = load_events(args.events)

    print(f"Amostras  : {dataset.size}")
    print(f"Periodo   : {first:%d/%m/%Y %H:%M} .. "
          f"{dt.datetime.fromtimestamp(dataset.timestamps[-1]):%d/%m/%Y %H:%M}")
    print(f"Eventos   : {len([e for e in events if e.get('significant')])} relevantes")
    print(f"Saida     : {outdir}")

    all_keys = [key for key, *_ in QUANTITIES]

    plot_time_series(dataset, "t_c", outdir / "01_temperatura.png", events, limits,
                     targets=["Temperatura do caso"],
                     smooth_minutes=args.smooth_minutes)
    plot_time_series(dataset, "rh_pct", outdir / "02_umidade.png", events, limits,
                     targets=["Umidade relativa"],
                     smooth_minutes=args.smooth_minutes)
    plot_channels(dataset, "current", outdir / "03_correntes.png", events, limits)
    plot_channels(dataset, "voltage", outdir / "04_tensoes.png", events, limits)

    for channel in CHANNELS:
        plot_time_series(
            dataset, f"ch{channel}_i",
            outdir / f"03{channel}_corrente_ch{channel}.png", events, limits,
            targets=[f"CH{channel} Corrente"], smooth_minutes=args.smooth_minutes,
        )

    plot_hourly_heatmap(dataset, outdir / "05_mapa_calor_horario.png")
    plot_correlation_scatter(dataset, outdir / "06_correlacao_temperatura_corrente.png",
                             all_keys)
    plot_correlation_matrix(dataset, outdir / "07_matriz_correlacao.png", all_keys)
    plot_distributions(dataset, outdir / "08_distribuicoes.png", all_keys)

    report = correlation_report(dataset, all_keys)
    (outdir / "correlacoes.txt").write_text(report, encoding="utf-8")
    print()
    print(report)

    generated = sorted(outdir.glob("*.png"))
    print(f"Graficos gerados: {len(generated)}")
    for image in generated:
        print(f"  {image.name}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
