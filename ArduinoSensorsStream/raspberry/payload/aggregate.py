"""Agregacao explicita de uma lista de leituras (media, minimo e maximo).

Este helper nao e usado pelo ``PayloadServer``: o caminho de aquisicao transmite
cada leitura imediatamente, sem acumular janelas nem calcular medias. A funcao
fica disponivel para quem precisar agregar dados explicitamente fora do fluxo
ao vivo.

Em vez de descartar, a janela e **resumida**:

* cada grandeza numerica vira a **media** da janela, no proprio campo original
  (assim todo o restante da ferramenta --- metricas, analisador, graficos ---
  continua funcionando sem alteracao);
* cada grandeza ganha dois campos irmaos, ``<campo>_min`` e ``<campo>_max``,
  que preservam a **excusao** do sinal dentro da janela;
* ``timestamp`` passa a ser o **centro** da janela (media dos instantes),
  que e o instante correto para associar a um valor medio;
* ``window_samples`` e ``window_seconds`` registram quantas amostras e quanto
  tempo foram resumidos, tornando a decimacao auditavel.

Campos nao numericos (como ``i2c_address``) sao mantidos a partir da ultima
amostra da janela.
"""

from __future__ import annotations

from typing import Any

# Chaves reservadas, acrescentadas ao registro agregado.
WINDOW_SAMPLES_KEY = "window_samples"
WINDOW_SECONDS_KEY = "window_seconds"


def _is_number(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def _aggregate_node(samples: list[dict[str, Any]]) -> dict[str, Any]:
    """Percorre a estrutura do registro agregando cada folha numerica."""
    out: dict[str, Any] = {}

    keys: list[str] = []
    for sample in samples:
        for key in sample:
            if key not in keys:
                keys.append(key)

    for key in keys:
        values = [sample[key] for sample in samples if key in sample]
        if not values:
            continue

        if all(isinstance(value, dict) for value in values):
            out[key] = _aggregate_node(values)
            continue

        numbers = [value for value in values if _is_number(value)]
        if numbers:
            out[key] = sum(numbers) / len(numbers)
            out[f"{key}_min"] = min(numbers)
            out[f"{key}_max"] = max(numbers)
            # Quantas amostras da janela vieram nulas. Preserva a informacao de
            # falha intermitente do sensor, que de outro modo se perderia na
            # media: leituras nulas somem no resumo sem esta contagem.
            missing = len(values) - len(numbers)
            if missing:
                out[f"{key}_missing"] = missing
            continue

        # Nao numerico, ou misto (secao ausente em parte da janela): mantem o
        # ultimo valor observado, que e o mais representativo do estado atual.
        out[key] = values[-1]

    return out


def aggregate_samples(samples: list[dict[str, Any]]) -> dict[str, Any]:
    """Resume uma lista de leituras em uma unica leitura agregada.

    Args:
        samples: leituras da janela, em ordem cronologica.

    Returns:
        A leitura agregada. Uma janela de uma unica amostra e devolvida como
        esta, apenas anotada com os campos de janela.
    """
    if not samples:
        return {}

    if len(samples) == 1:
        result = dict(samples[0])
        result[WINDOW_SAMPLES_KEY] = 1
        result[WINDOW_SECONDS_KEY] = 0.0
        return result

    result = _aggregate_node(samples)

    stamps = [sample["timestamp"] for sample in samples if _is_number(sample.get("timestamp"))]
    if stamps:
        result["timestamp"] = sum(stamps) / len(stamps)
        span = max(stamps) - min(stamps)
    else:
        span = 0.0

    # O agregado de timestamp_min/timestamp_max nao agrega valor ao relatorio:
    # o intervalo e melhor expresso por window_seconds.
    result.pop("timestamp_min", None)
    result.pop("timestamp_max", None)

    result[WINDOW_SAMPLES_KEY] = len(samples)
    result[WINDOW_SECONDS_KEY] = span
    return result
