"""Registrador de uma campanha de leitura do stream TCP de sensores.

Objetivo
--------
Persistir de forma confiavel todas as leituras recebidas do Raspberry Pi ao
longo de uma campanha (tipicamente 2 h, uma leitura a cada 1 s), de modo que a
operacao dos LNAs durante as medicoes de RF possa ser auditada depois, offline.

Uso
---
    python tools/log_stream.py --host 192.168.10.7 --port 5556 \\
        --outdir data --hours 2

Formato de saida
----------------
    data/<AAAA-MM-DD>/stream.jsonl   uma mensagem JSON por linha (NDJSON)
    data/<AAAA-MM-DD>/errors.jsonl   linhas invalidas (quarentena)
    data/<AAAA-MM-DD>/meta.json      metadados de integridade da sessao

Garantias implementadas
-----------------------
* rotacao automatica do arquivo na virada do dia;
* reconexao automatica com backoff exponencial;
* quarentena de linhas que nao sejam JSON valido (a campanha nao para);
* carimbo ``received_at`` (relogio do host) para detectar lacunas e deriva;
* ``flush`` + ``fsync`` periodicos, para sobreviver a queda de energia;
* registro de lacunas e encerramento graciosos em SIGINT/SIGTERM.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import signal
import socket
import statistics
import sys
import threading
import time
from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import date, datetime
from pathlib import Path
from typing import Any

logger = logging.getLogger("log_stream")

_DELIMITER = b"\n"
_RECV_SIZE = 8192

# Timeout de inatividade: quanto tempo sem NENHUM dado antes de considerar a
# conexao perdida. O valor inicial e generoso ate que a cadencia de publicacao
# seja observada; depois, o limite se ajusta a partir dos intervalos recebidos.
# Com o heartbeat do Pi (padrao 3 s), a cadencia observada cai para ~3 s e o
# limite assenta no piso de 20 s: queda detectada em ~20 s, nao em meia hora.
_IDLE_TIMEOUT_INITIAL = 1800.0  # ate a cadencia real ser conhecida
_IDLE_TIMEOUT_MIN = 20.0
_IDLE_TIMEOUT_FACTOR = 6.0  # margem sobre a cadencia observada
_HEARTBEAT_TYPE = "heartbeat"


def next_idle_timeout(observed: Sequence[float], explicit: float | None) -> float:
    """Timeout de inatividade adequado a cadencia observada.

    Args:
        observed: intervalos recentes entre mensagens recebidas (segundos).
        explicit: valor informado pelo usuario; quando presente, prevalece.
    """
    if explicit:
        return float(explicit)
    if not observed:
        return _IDLE_TIMEOUT_INITIAL
    return max(_IDLE_TIMEOUT_MIN, _IDLE_TIMEOUT_FACTOR * statistics.median(observed))


def _read_settings(project_root: Path) -> dict[str, Any]:
    """Le ``settings.toml``; devolve ``{}`` se nao existir ou falhar."""
    settings = project_root / "settings.toml"
    if not settings.exists():
        return {}
    try:
        if sys.version_info >= (3, 11):
            import tomllib

            with settings.open("rb") as handle:
                return tomllib.load(handle)
        import tomli  # pragma: no cover - host antigo

        with settings.open("rb") as handle:
            return tomli.load(handle)
    except Exception:
        logger.debug("Nao foi possivel ler %s", settings, exc_info=True)
        return {}


def _positive(value: Any) -> float | None:
    try:
        numeric = float(value)
    except (TypeError, ValueError):
        return None
    return numeric if numeric > 0 else None


def configured_cadence(project_root: Path) -> float | None:
    """Le ``[storage].interval_s`` (janela de agregacao) do ``settings.toml``."""
    return _positive(
        (_read_settings(project_root).get("storage") or {}).get("interval_s")
    )


def configured_heartbeat(project_root: Path) -> float | None:
    """Le ``[streaming].heartbeat_interval_s``; quando presente, ha heartbeat."""
    return _positive(
        (_read_settings(project_root).get("streaming") or {}).get(
            "heartbeat_interval_s"
        )
    )


def configured_duration_hours(project_root: Path) -> float | None:
    """Le ``[campaign].duration_hours``; ``None`` quando ausente."""
    raw = (_read_settings(project_root).get("campaign") or {}).get("duration_hours")
    if raw is None:
        return None
    try:
        return float(raw)
    except (TypeError, ValueError):
        return None


# ---------------------------------------------------------------------------
# Armazenamento por dia
# ---------------------------------------------------------------------------


@dataclass
class DayStats:
    """Contadores de integridade de um dia de gravacao."""

    samples: int = 0
    invalid: int = 0
    status_messages: int = 0
    bytes_received: int = 0
    first_received_at: float | None = None
    last_received_at: float | None = None
    gaps: list[dict[str, Any]] = field(default_factory=list)

    def as_dict(self) -> dict[str, Any]:
        return {
            "samples": self.samples,
            "invalid": self.invalid,
            "status_messages": self.status_messages,
            "bytes_received": self.bytes_received,
            "first_received_at": self.first_received_at,
            "last_received_at": self.last_received_at,
            "duration_s": (
                None
                if self.first_received_at is None or self.last_received_at is None
                else round(self.last_received_at - self.first_received_at, 3)
            ),
            "gaps": self.gaps,
        }


class DailyNDJSONLogger:
    """Grava as mensagens em arquivos NDJSON rotacionados por dia."""

    def __init__(self, outdir: Path, quarantine: bool = True) -> None:
        # Resolvido para caminho ABSOLUTO de proposito: o padrao e uma pasta
        # relativa ("data"), e executar o comando de outro diretorio faria os
        # dados caírem em outro lugar sem que ninguem percebesse.
        self._outdir = Path(outdir).expanduser().resolve()
        self._outdir.mkdir(parents=True, exist_ok=True)
        self._quarantine = quarantine
        self._current_day: date | None = None
        self._fh: Any = None
        self._qfh: Any = None
        self._sh: Any = None
        self._stats: dict[str, DayStats] = {}
        self._pending = 0
        self._last_flush = time.monotonic()

    # -- ciclo de vida dos arquivos --------------------------------------
    @property
    def base_dir(self) -> Path:
        """Diretorio absoluto onde os dados estao sendo gravados."""
        return self._outdir

    def _open_day(self, day: date) -> None:
        self.close()
        day_dir = self._outdir / day.isoformat()
        day_dir.mkdir(parents=True, exist_ok=True)
        self._fh = (day_dir / "stream.jsonl").open("a", encoding="utf-8")
        # Heartbeats ficam fora do stream.jsonl: sao sinal de vida, nao amostra,
        # e nao podem contaminar analyze_day/merge_days.
        self._sh = (day_dir / "status.jsonl").open("a", encoding="utf-8")
        if self._quarantine:
            self._qfh = (day_dir / "errors.jsonl").open("a", encoding="utf-8")
        self._current_day = day
        self._stats.setdefault(day.isoformat(), DayStats())
        logger.info("Gravando leituras em %s", day_dir / "stream.jsonl")

    def close(self) -> None:
        for fh in (self._fh, self._qfh, self._sh):
            if fh is not None:
                try:
                    fh.flush()
                    fh.close()
                except OSError:
                    logger.debug("Falha ao fechar arquivo", exc_info=True)
        self._fh = None
        self._qfh = None
        self._sh = None
        self._current_day = None

    # -- escrita ----------------------------------------------------------
    def write(self, line: str, received_at: float) -> bool:
        """Valida e grava uma linha. Devolve False se foi para a quarentena."""
        day = datetime.fromtimestamp(received_at).date()
        if day != self._current_day:
            self._open_day(day)

        stats = self._stats.setdefault(day.isoformat(), DayStats())
        assert self._fh is not None

        try:
            obj = json.loads(line)
        except json.JSONDecodeError as exc:
            stats.invalid += 1
            if self._qfh is not None:
                self._qfh.write(
                    json.dumps(
                        {"received_at": received_at, "error": str(exc), "raw": line},
                        ensure_ascii=False,
                    )
                    + "\n"
                )
            logger.warning("Linha invalida descartada para quarentena: %s", exc)
            return False

        if isinstance(obj, dict) and obj.get("type") == _HEARTBEAT_TYPE:
            obj.setdefault("received_at", received_at)
            if self._sh is not None:
                self._sh.write(
                    json.dumps(obj, ensure_ascii=False, separators=(",", ":")) + "\n"
                )
            stats.status_messages += 1
            self._pending += 1
            return True

        if isinstance(obj, dict):
            obj.setdefault("received_at", received_at)

        self._fh.write(
            json.dumps(obj, ensure_ascii=False, separators=(",", ":")) + "\n"
        )
        stats.samples += 1
        stats.bytes_received += len(line)
        if stats.first_received_at is None:
            stats.first_received_at = received_at
        stats.last_received_at = received_at
        self._pending += 1
        return True

    def register_gap(self, started_at: float, ended_at: float, reason: str) -> None:
        """Registra um periodo sem dados no dia correspondente."""
        day = datetime.fromtimestamp(started_at).date().isoformat()
        stats = self._stats.setdefault(day, DayStats())
        stats.gaps.append(
            {
                "start": started_at,
                "end": ended_at,
                "duration_s": round(ended_at - started_at, 3),
                "reason": reason,
            }
        )

    # -- persistencia ------------------------------------------------------
    def maybe_flush(self, interval_s: float, force: bool = False) -> None:
        now = time.monotonic()
        if not force and self._pending < 100 and (now - self._last_flush) < interval_s:
            return
        for fh in (self._fh, self._qfh, self._sh):
            if fh is None:
                continue
            fh.flush()
            try:
                os.fsync(fh.fileno())
            except OSError:
                logger.debug("fsync indisponivel", exc_info=True)
        self._pending = 0
        self._last_flush = now

    def write_meta(self, extra: dict[str, Any] | None = None) -> list[Path]:
        """Escreve ``meta.json`` em cada diretorio de dia gravado."""
        written: list[Path] = []
        self.maybe_flush(0.0, force=True)
        for day_str, stats in self._stats.items():
            payload = dict(stats.as_dict())
            if extra:
                payload.update(extra)
            path = self._outdir / day_str / "meta.json"
            # Uma sessao que nao gravou nenhuma amostra (ex.: enlace caiu o
            # tempo todo) so aparece em ``_stats`` por ``register_gap``: o
            # diretorio do dia nunca foi criado e ``write_text`` falhava com
            # FileNotFoundError ao encerrar.
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(
                json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8"
            )
            written.append(path)
        return written


# ---------------------------------------------------------------------------
# Gravador do stream
# ---------------------------------------------------------------------------


class StreamRecorder:
    """Conecta ao TCPPublisher, valida e grava as mensagens recebidas."""

    def __init__(
        self,
        host: str,
        port: int,
        logger_obj: DailyNDJSONLogger,
        *,
        connect_timeout: float = 10.0,
        read_timeout: float = 1.0,
        idle_timeout: float | None = None,
        fsync_interval: float = 5.0,
        backoff_initial: float = 1.0,
        backoff_max: float = 30.0,
    ) -> None:
        self.host = host
        self.port = port
        self._log = logger_obj
        self._connect_timeout = connect_timeout
        self._read_timeout = read_timeout
        self._idle_timeout_explicit = idle_timeout
        self._idle_timeout = next_idle_timeout((), idle_timeout)
        self._observed_intervals: list[float] = []
        self._last_message_at: float | None = None
        self._fsync_interval = fsync_interval
        self._backoff_initial = backoff_initial
        self._backoff_max = backoff_max
        self._stop = threading.Event()
        self._deadline: float | None = None
        self.sessions = 0
        self.reconnects = 0

    @property
    def idle_timeout(self) -> float:
        """Limite atual de inatividade, em segundos."""
        return self._idle_timeout

    def _note_arrival(self) -> None:
        """Reajusta o limite de inatividade conforme a cadencia observada."""
        now = time.monotonic()
        if self._last_message_at is not None:
            interval = now - self._last_message_at
            if interval > 0:
                self._observed_intervals.append(interval)
                del self._observed_intervals[:-10]
                updated = next_idle_timeout(
                    self._observed_intervals, self._idle_timeout_explicit
                )
                if abs(updated - self._idle_timeout) > 1.0:
                    logger.info(
                        "Cadencia observada de %.1f s; limite de inatividade "
                        "ajustado para %.0f s.",
                        statistics.median(self._observed_intervals),
                        updated,
                    )
                    self._idle_timeout = updated
        self._last_message_at = now

    # -- controle ---------------------------------------------------------
    def stop(self, *_args: Any) -> None:
        if not self._stop.is_set():
            logger.info("Encerrando a pedido (aguardando flush) ...")
        self._stop.set()

    def set_duration(self, seconds: float) -> None:
        self._deadline = time.monotonic() + seconds

    # -- conexao ----------------------------------------------------------
    def _connect(self) -> socket.socket:
        sock = socket.create_connection(
            (self.host, self.port), timeout=self._connect_timeout
        )
        sock.settimeout(self._read_timeout)
        return sock

    def run(self) -> None:
        """Laco principal: conecta, grava, reconecta se necessario."""
        delay = self._backoff_initial
        while not self._stop.is_set():
            if self._deadline is not None and time.monotonic() >= self._deadline:
                logger.info("Duracao solicitada atingida; encerrando.")
                break
            try:
                self._session()
                self.reconnects += 1
                delay = self._backoff_initial
            except (TimeoutError, OSError) as exc:
                logger.warning("Conexao interrompida: %s", exc)

            if self._stop.is_set():
                break
            if self._deadline is not None and time.monotonic() >= self._deadline:
                break

            # Espera interrompivel antes de tentar de novo.
            started = time.time()
            if self._stop.wait(min(delay, self._backoff_max)):
                break
            self._log.register_gap(started, time.time(), "reconexao")
            logger.info("Reconectando em %.1f s ...", delay)
            delay = min(delay * 2.0, self._backoff_max)

    def _session(self) -> None:
        """Uma sessao de conexao continua. Retorna quando a conexao cai."""
        sock = self._connect()
        self.sessions += 1
        logger.info(
            "Conectado a %s:%d (sessao %d)", self.host, self.port, self.sessions
        )

        buffer = b""
        last_data = time.monotonic()
        # Nao medir intervalo entre sessoes: o buraco da reconexao inflaria a
        # estimativa de cadencia.
        self._last_message_at = None

        with sock:
            while not self._stop.is_set():
                if self._deadline is not None and time.monotonic() >= self._deadline:
                    return
                try:
                    chunk = sock.recv(_RECV_SIZE)
                except TimeoutError:
                    idle = time.monotonic() - last_data
                    if idle > self._idle_timeout:
                        self._log.register_gap(
                            time.time() - idle, time.time(), "sem dados do publicador"
                        )
                        raise ConnectionResetError(
                            f"Sem dados por {idle:.0f} s "
                            f"(limite {self._idle_timeout:.0f} s); forcando reconexao"
                        ) from None
                    continue

                if not chunk:
                    raise ConnectionResetError("conexao encerrada pelo publicador")

                last_data = time.monotonic()
                buffer += chunk

                while _DELIMITER in buffer:
                    raw, buffer = buffer.split(_DELIMITER, 1)
                    text = raw.decode("utf-8", errors="replace").strip()
                    if text:
                        self._log.write(text, time.time())
                        self._note_arrival()

                self._log.maybe_flush(self._fsync_interval)


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Grava uma campanha de leituras do stream TCP de sensores.",
    )
    parser.add_argument("--host", default="192.168.10.7", help="IP do Raspberry Pi.")
    parser.add_argument("--port", type=int, default=5556, help="Porta do TCPPublisher.")
    parser.add_argument("--outdir", default="data", help="Diretorio de saida.")
    parser.add_argument(
        "--hours",
        type=float,
        default=None,
        help="Duracao da campanha em horas (0 = sem limite). Padrao: "
        "[campaign].duration_hours do settings.toml.",
    )
    parser.add_argument(
        "--idle-timeout",
        type=float,
        default=None,
        help="Segundos sem dados antes de forcar reconexao. Padrao: acompanha a "
        "cadencia observada, com piso de 20 s (heartbeat do Pi a cada 3 s).",
    )
    parser.add_argument(
        "--no-quarantine",
        action="store_true",
        help="Descarta linhas invalidas em vez de grava-las em errors.jsonl.",
    )
    parser.add_argument(
        "--verbose",
        "-v",
        action="store_true",
        help="Habilita log de depuracao.",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)-7s %(name)s: %(message)s",
        stream=sys.stderr,
    )

    recorder_log = DailyNDJSONLogger(
        Path(args.outdir), quarantine=not args.no_quarantine
    )

    # O limite de inatividade precisa acompanhar a cadencia do que chega. Com
    # heartbeat, a referencia e o intervalo dele (segundos), NAO a janela de
    # agregacao: fixar o limite pelo intervalo da janela (ex.: 30 min) traria
    # de volta a cegueira de meia hora.
    project_root = Path(__file__).resolve().parent.parent
    heartbeat = configured_heartbeat(project_root)
    cadence = None if heartbeat else configured_cadence(project_root)
    idle_timeout = args.idle_timeout
    if idle_timeout is None and cadence:
        idle_timeout = next_idle_timeout([cadence], None)
        logger.info(
            "Cadencia configurada: 1 leitura a cada %.0f s (%d por dia).",
            cadence,
            int(86400 / cadence),
        )

    logger.info("Destino no host: %s", recorder_log.base_dir)
    if heartbeat:
        logger.info(
            "Heartbeat do Pi: %.1f s (queda detectada em ~%.0f s).",
            heartbeat,
            next_idle_timeout([heartbeat], None),
        )
    if idle_timeout is None:
        logger.info(
            "Limite de inatividade: %.0f s inicial, ajustando-se a cadencia "
            "(piso %.0f s).",
            next_idle_timeout((), None),
            _IDLE_TIMEOUT_MIN,
        )
    else:
        logger.info("Limite de inatividade: %.0f s sem dados (fixo).", idle_timeout)

    recorder = StreamRecorder(
        args.host, args.port, recorder_log, idle_timeout=idle_timeout
    )

    hours = args.hours
    if hours is None:
        configured_hours = configured_duration_hours(project_root)
        # Sem [campaign] no settings.toml, mantem o padrao historico de 24 h.
        hours = 24.0 if configured_hours is None else configured_hours

    if hours > 0:
        recorder.set_duration(hours * 3600.0)
        logger.info("Campanha de %.1f h iniciada.", hours)
    else:
        logger.info("Campanha sem limite de duracao (Ctrl+C para encerrar).")

    signal.signal(signal.SIGINT, recorder.stop)
    signal.signal(signal.SIGTERM, recorder.stop)

    started_at = time.time()
    exit_code = 0
    try:
        recorder.run()
    except Exception:
        logger.exception("Falha inesperada no gravador.")
        exit_code = 1
    finally:
        recorder_log.maybe_flush(0.0, force=True)
        written = recorder_log.write_meta(
            {
                "started_at": started_at,
                "finished_at": time.time(),
                "host": args.host,
                "port": args.port,
                "sessions": recorder.sessions,
                "reconnects": recorder.reconnects,
            }
        )
        recorder_log.close()
        total = sum(s.samples for s in recorder_log._stats.values())
        logger.info("Encerrado. %d leituras gravadas.", total)
        for path in written:
            logger.info("Metadados: %s", path)

    return exit_code


if __name__ == "__main__":
    raise SystemExit(main())
