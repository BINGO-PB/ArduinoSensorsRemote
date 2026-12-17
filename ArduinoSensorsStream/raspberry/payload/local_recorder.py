"""Gravacao local redundante no Raspberry Pi (pendrive USB).

Papel no sistema
----------------
O armazenamento **padrao** continua sendo o host, via ``tools/log_stream.py``.
Este gravador e a **rede de seguranca**: ele roda dentro do ``payload/server.py``
e escreve continuamente no pendrive conectado ao Raspberry Pi, no mesmo formato
NDJSON. Se o host cair, a serie continua existindo no pendrive e os dois
conjuntos podem ser unidos depois com ``tools/merge_days.py``.

Garantias
---------
* **Retomada** --- o arquivo do dia e aberto em modo acrescimo (``"a"``), nunca
  truncado. Um reinicio do servidor continua a serie de onde parou, e o log
  informa quantas leituras ja existiam e o horario da ultima.
* **Nunca derruba o streaming** --- qualquer falha de gravacao e capturada e
  registrada; o ``TCPPublisher`` continua funcionando normalmente.
* **Deteccao do pendrive** --- se o destino principal nao existir ou nao for
  gravavel, cai para ``fallback_path``; se nenhum servir, a gravacao e desligada
  com aviso explicito (em vez de falhar silenciosamente).
* **Espaco livre** --- verificacao periodica; ao atingir ``min_free_mb`` a
  gravacao e suspensa e o motivo e registrado no ``meta.json``.
* **Integridade** --- ``flush`` + ``fsync`` periodicos e ``meta.json`` por dia.
"""

from __future__ import annotations

import json
import logging
import os
import shutil
import time
from datetime import date, datetime
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)

_SPACE_CHECK_INTERVAL_S = 60.0
_LINE_CHUNK = 4096


def _count_lines(path: Path) -> int:
    """Conta as linhas de um arquivo em streaming (sem carrega-lo em memoria)."""
    count = 0
    with path.open("rb") as handle:
        for _ in handle:
            count += 1
    return count


def _last_non_empty_line(path: Path) -> str | None:
    """Le a ultima linha nao vazia lendo apenas o final do arquivo."""
    with path.open("rb") as handle:
        handle.seek(0, os.SEEK_END)
        position = handle.tell()
        data = b""
        while position > 0:
            step = min(_LINE_CHUNK, position)
            position -= step
            handle.seek(position)
            data = handle.read(step) + data
            lines = [item for item in data.split(b"\n") if item.strip()]
            if len(lines) >= 2:
                return lines[-1].decode("utf-8", errors="replace")
            if position == 0:
                return lines[-1].decode("utf-8", errors="replace") if lines else None
    return None


def _is_same_filesystem(path: Path, reference: Path) -> bool:
    """Diz se dois caminhos estao no mesmo dispositivo (``st_dev``).

    Serve para distinguir um **pendrive montado** de um diretorio comum: se o
    ``st_dev`` coincide com o da raiz, o caminho esta no cartao SD.
    """
    try:
        return os.stat(path).st_dev == os.stat(reference).st_dev
    except OSError:
        return False


class LocalRecorder:
    """Grava as leituras em NDJSON no pendrive do Raspberry Pi.

    Args:
        config: A secao ``[recording]`` do ``settings.toml``.
    """

    def __init__(self, config: dict[str, Any] | None = None) -> None:
        config = config or {}
        self._enabled: bool = bool(config.get("enabled", False))
        self._primary: str = str(config.get("path", "") or "").strip()
        self._fallback: str = str(config.get("fallback_path", "") or "").strip()
        self._min_free_mb: float = float(config.get("min_free_mb", 100.0) or 0.0)
        self._flush_interval: float = float(config.get("flush_interval_s", 5.0) or 5.0)
        self._meta_interval: float = float(config.get("meta_interval_s", 60.0) or 60.0)

        self._base: Path | None = None
        self._destination_kind: str = "desligado"
        self._day: date | None = None
        self._handle: Any = None
        self._pending = 0
        self._last_flush = 0.0
        self._last_meta = 0.0
        self._last_space_check = 0.0
        self._space_ok = True
        self._warned_space = False

        self._started_at = time.time()
        self._samples = 0
        self._invalid = 0
        self._bytes_written = 0
        self._errors = 0
        self._flush_errors = 0
        self._sessions = 0
        self._resumed_samples = 0
        self._day_samples: dict[str, int] = {}
        self._day_resumed: dict[str, int] = {}
        self._first_ts: float | None = None
        self._last_ts: float | None = None
        self._stop_reason: str | None = None

    # ------------------------------------------------------------------
    # Ciclo de vida
    # ------------------------------------------------------------------

    @property
    def enabled(self) -> bool:
        return self._enabled

    @property
    def base(self) -> Path | None:
        return self._base

    def start(self) -> None:
        """Resolve o destino e prepara a gravacao."""
        if not self._enabled:
            logger.info("Gravacao local desabilitada ([recording].enabled = false).")
            self._destination_kind = "desligado"
            return

        self._base, self._destination_kind = self._resolve_base()
        if self._base is None:
            logger.error(
                "GRAVACAO LOCAL DESABILITADA: nenhum destino gravavel. "
                "Verifique [recording].path (pendrive montado?) e fallback_path. "
                "O streaming TCP continua normalmente."
            )
            self._enabled = False
            self._stop_reason = "nenhum destino gravavel"
            return

        logger.info("Gravacao local ativa em %s (destino: %s).",
                    self._base, self._destination_kind)

    def stop(self) -> None:
        """Fecha o arquivo, gravando antes os dados pendentes e o meta.json."""
        if not self._enabled:
            return
        try:
            self.flush(force=True)
            self._write_meta()
        except Exception:
            logger.warning("Falha ao finalizar a gravacao local.", exc_info=True)
        finally:
            self._close_handle()
        if self._samples:
            logger.info(
                "Gravacao local encerrada: %d leituras novas nesta sessao em %s.",
                self._samples, self._base,
            )

    # ------------------------------------------------------------------
    # Escrita
    # ------------------------------------------------------------------

    def write(self, line: str) -> None:
        """Grava uma leitura. **Nunca levanta excecao.**

        Uma falha de gravacao nao pode interromper o streaming TCP, que e a
        funcao principal do servidor.
        """
        if not self._enabled or self._base is None:
            return
        try:
            self._write_inner(line)
        except Exception as exc:
            self._errors += 1
            logger.error("Falha ao gravar localmente: %s", exc, exc_info=True)

    def _write_inner(self, line: str) -> None:
        now = time.time()
        day = datetime.fromtimestamp(now).date()
        if day != self._day:
            self._open_day(day)

        try:
            record = json.loads(line)
        except json.JSONDecodeError:
            self._invalid += 1
            return
        if not isinstance(record, dict):
            self._invalid += 1
            return

        if not self._check_space():
            return

        record.setdefault("received_at_pi", now)
        encoded = json.dumps(record, ensure_ascii=False, separators=(",", ":"))
        assert self._handle is not None
        self._handle.write(encoded + "\n")

        self._samples += 1
        self._bytes_written += len(encoded) + 1
        self._day_samples[day.isoformat()] = self._day_samples.get(day.isoformat(), 0) + 1

        stamp = record.get("timestamp")
        if isinstance(stamp, (int, float)):
            if self._first_ts is None:
                self._first_ts = float(stamp)
            self._last_ts = float(stamp)

        self._pending += 1
        self.tick()

    def _open_day(self, day: date) -> None:
        self._close_handle()
        assert self._base is not None

        day_dir = self._base / day.isoformat()
        day_dir.mkdir(parents=True, exist_ok=True)
        target = day_dir / "stream.jsonl"

        # RETOMADA: abre em acrescimo, nunca truncando o que ja existe.
        already = _count_lines(target) if target.exists() else 0
        self._handle = target.open("a", encoding="utf-8")
        self._day = day
        self._sessions += 1

        if already:
            self._resumed_samples += already
            self._day_resumed[day.isoformat()] = already
            previous = _last_non_empty_line(target)
            when = ""
            if previous:
                try:
                    stamp = json.loads(previous).get("timestamp")
                    if isinstance(stamp, (int, float)):
                        when = (f", ultima em "
                                f"{datetime.fromtimestamp(float(stamp)):%d/%m %H:%M:%S}")
                except json.JSONDecodeError:
                    pass
            logger.info(
                "RETOMANDO %s: %d leituras ja gravadas%s. "
                "Novas leituras serao acrescentadas.",
                target, already, when,
            )
        else:
            logger.info("Gravando leituras em %s", target)

        self._last_meta = 0.0
        self._write_meta()

    # ------------------------------------------------------------------
    # Persistencia e verificacoes
    # ------------------------------------------------------------------

    def tick(self) -> None:
        """Faz flush periodicamente; escreve o meta.json com menos frequencia."""
        now = time.monotonic()
        if self._pending >= 100 or (now - self._last_flush) >= self._flush_interval:
            self.flush()

    def flush(self, force: bool = False) -> None:
        """Descarga o buffer no disco e atualiza o meta.json se for a hora."""
        handle = self._handle
        if handle is None:
            return
        if not force and self._pending == 0 and self._last_flush:
            return
        handle.flush()
        try:
            os.fsync(handle.fileno())
        except OSError:
            self._flush_errors += 1
            logger.debug("fsync indisponivel neste sistema de arquivos.", exc_info=True)
        self._pending = 0
        self._last_flush = time.monotonic()

        if force or (self._last_flush - self._last_meta) >= self._meta_interval:
            self._write_meta()

    def _check_space(self) -> bool:
        if self._min_free_mb <= 0 or self._base is None:
            return True
        now = time.monotonic()
        if self._space_ok and (now - self._last_space_check) < _SPACE_CHECK_INTERVAL_S:
            return True
        if not self._space_ok and (now - self._last_space_check) < _SPACE_CHECK_INTERVAL_S:
            return False
        self._last_space_check = now

        try:
            free_mb = shutil.disk_usage(self._base).free / (1024 * 1024)
        except OSError:
            return True

        if free_mb < self._min_free_mb:
            if not self._warned_space:
                logger.error(
                    "ESPACO INSUFICIENTE em %s: %.0f MB livres (minimo %.0f MB). "
                    "Gravacao local suspensa; o streaming TCP continua.",
                    self._base, free_mb, self._min_free_mb,
                )
                self._warned_space = True
                self._stop_reason = f"espaco insuficiente ({free_mb:.0f} MB livres)"
            self._space_ok = False
            return False

        if self._warned_space:
            logger.info("Espaco liberado em %s (%.0f MB livres). Gravacao retomada.",
                        self._base, free_mb)
            self._warned_space = False
            self._stop_reason = None
        self._space_ok = True
        return True

    def _write_meta(self) -> None:
        if self._base is None or self._day is None:
            return
        payload = self.status()
        payload["day"] = self._day.isoformat()
        payload["day_samples"] = self._day_samples.get(self._day.isoformat(), 0)
        payload["day_resumed_samples"] = self._day_resumed.get(self._day.isoformat(), 0)
        target = self._base / self._day.isoformat() / "meta.json"
        try:
            target.write_text(
                json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8"
            )
        except OSError:
            logger.debug("Nao foi possivel escrever %s", target, exc_info=True)

    def status(self) -> dict[str, Any]:
        """Resumo da gravacao local, para log e para o meta.json."""
        return {
            "role": "raspberry",
            "enabled": self._enabled,
            "destination": str(self._base) if self._base else None,
            "destination_kind": self._destination_kind,
            "samples": self._samples,
            "invalid": self._invalid,
            "bytes_written": self._bytes_written,
            "errors": self._errors,
            "sessions": self._sessions,
            "resumed_samples": self._resumed_samples,
            "first_timestamp": self._first_ts,
            "last_timestamp": self._last_ts,
            "last_timestamp_local": (
                None if self._last_ts is None
                else datetime.fromtimestamp(self._last_ts).strftime("%d/%m/%Y %H:%M:%S")
            ),
            "started_at": self._started_at,
            "updated_at": time.time(),
            "stopped_reason": self._stop_reason,
        }

    def health_snapshot(self) -> dict[str, Any]:
        """Report whether local recording is active and where it is writing."""
        try:
            free_mb = (
                round(shutil.disk_usage(self._base).free / (1024 * 1024))
                if self._base is not None and self._base.exists()
                else None
            )
        except OSError:
            free_mb = None
        if not self._enabled:
            status = "degraded"
        elif self._handle is None:
            status = "starting" if self._samples == 0 else "degraded"
        elif self._errors or self._flush_errors or not self._space_ok or free_mb is None:
            status = "degraded"
        elif (
            self._destination_kind != "pendrive"
            or (
                self._base is not None
                and _is_same_filesystem(self._base, Path("/"))
            )
        ):
            status = "warning"
        else:
            status = "ok"
        return {
            "status": status,
            "enabled": self._enabled,
            "file_open": self._handle is not None,
            "destination": str(self._base) if self._base else None,
            "destination_kind": self._destination_kind,
            "on_separate_filesystem": (
                None if self._base is None
                else not _is_same_filesystem(self._base, Path("/"))
            ),
            "samples_written": self._samples,
            "write_errors": self._errors,
            "flush_errors": self._flush_errors,
            "free_mb": free_mb,
        }

    def _close_handle(self) -> None:
        if self._handle is not None:
            try:
                self._handle.flush()
                self._handle.close()
            except OSError:
                logger.debug("Falha ao fechar o arquivo de gravacao.", exc_info=True)
        self._handle = None
        self._day = None

    @staticmethod
    def _warn_if_not_a_mount(path: Path) -> None:
        """Avisa quando o destino 'pendrive' esta, na pratica, no cartao SD.

        ``mkdir -p`` cria o diretorio em qualquer lugar, inclusive no sistema de
        arquivos raiz. Sem esta verificacao, um caminho como
        ``/media/uirapuru/LNA_PENDRIVE`` que **nao** seja um ponto de montagem
        recebe a gravacao no cartao SD: a redundancia deixa de existir e ninguem
        percebe, porque o diretorio existe e aceita escrita.
        """
        if _is_same_filesystem(path, Path("/")):
            logger.warning(
                "ATENCAO: o destino 'pendrive' (%s) esta no MESMO sistema de "
                "arquivos de /. O dispositivo provavelmente NAO esta montado e "
                "os dados estao indo para o cartao SD. Monte-o ANTES de iniciar "
                "o servidor: o destino e escolhido uma unica vez, na partida.",
                path,
            )

    def _resolve_base(self) -> tuple[Path | None, str]:
        """Escolhe o destino: pendrive primeiro, diretorio local depois."""
        candidates = (("pendrive", self._primary), ("fallback", self._fallback))
        for kind, raw in candidates:
            if not raw:
                continue
            path = Path(raw)
            try:
                path.mkdir(parents=True, exist_ok=True)
            except OSError as exc:
                logger.warning("Destino '%s' (%s) indisponivel: %s", raw, kind, exc)
                continue
            if os.access(path, os.W_OK):
                if kind == "fallback" and self._primary:
                    logger.warning(
                        "Pendrive nao encontrado em %s; gravando no diretorio local %s.",
                        self._primary, path,
                    )
                elif kind == "pendrive":
                    self._warn_if_not_a_mount(path)
                return path, kind
            logger.warning("Sem permissao de escrita em '%s' (%s).", raw, kind)
        return None, "desligado"
