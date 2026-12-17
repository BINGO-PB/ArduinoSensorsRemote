"""Deploy the sensor-stream payload to a Raspberry Pi over SSH."""

from __future__ import annotations

import asyncio
import getpass
import logging
import os
import tarfile
import tempfile
import time
from collections.abc import Awaitable, Callable
from pathlib import Path, PurePosixPath
from typing import Any

import asyncssh

logger = logging.getLogger(__name__)

# Directory containing the payload source (relative to this file)
_PAYLOAD_SOURCE = Path(__file__).parent / "payload"

# Directory containing the Python package source to ship to the Pi
# (this resolves to .../ArduinoSensorsStream)
_PKG_SOURCE = Path(__file__).resolve().parents[1]

# Directory containing the Arduino sketch source to ship to the Pi
_ARDUINO_SOURCE = _PKG_SOURCE / "arduino"

#: Unidade systemd (escopo de usuario) que supervisiona o publicador no Pi.
_SYSTEMD_UNIT = "arduino-sensors-publisher"

#: Prefixo de ambiente necessario para falar com o systemd do usuario via SSH.
_XDG_ENV = 'XDG_RUNTIME_DIR="${XDG_RUNTIME_DIR:-/run/user/$(id -u)}"'

#: Tempo maximo, em segundos, para o servidor iniciar e criar o PID file.
_START_TIMEOUT_S = 30.0

#: Tentativas do upload do sketch. O handshake STK500 do bootloader e sensivel a
#: tempo e falha de forma intermitente; reenviar costuma resolver.
_UPLOAD_ATTEMPTS = 3

#: Pausa entre tentativas de upload, em segundos.
_UPLOAD_RETRY_DELAY_S = 2.0

#: Tempo maximo, em segundos, esperando a porta serial ser liberada.
_PORT_FREE_TIMEOUT_S = 15.0


#: Tempo maximo, em segundos, esperando o servidor atender ao SIGTERM. Cobre
#: servidores antigos, que so encerram ao fim do timeout de leitura serial.
_STOP_TIMEOUT_S = 80.0

#: Variavel de ambiente aceita como alternativa a ``[raspberry].ssh_key``.
#: Serve para automatizar o deploy sem deixar o caminho de uma chave pessoal no
#: ``settings.toml`` versionado.
SSH_KEY_ENV_VAR = "SENSOR_PI_SSH_KEY"

#: Tempo maximo, em segundos, esperando a conexao SSH fechar. ``wait_closed()``
#: ja ficou pendurado depois de o payload subir: o deploy terminava no Pi, mas o
#: processo do host nunca saia e o comando parecia travado.
_CLOSE_TIMEOUT_S = 5.0

#: Tempo maximo para o comando que inicia o payload retornar. O servidor roda
#: em segundo plano; se o canal nao fechar, seguimos e verificamos o PID file.
_START_EXEC_TIMEOUT_S = 20.0

#: Nomes procurados em ``~/.ssh`` quando nada foi configurado. A ordem importa:
#: ``id_ed25519`` e o formato gerado por padrao nas instalacoes atuais.
_DEFAULT_KEY_NAMES = ("id_ed25519", "id_rsa", "id_ecdsa")


def resolve_ssh_key(
    configured: str, environ: dict[str, str] | None = None
) -> str | None:
    """Descobre a chave SSH do Raspberry Pi sem prompt interativo.

    Ordem de precedencia:

    1. ``[raspberry].ssh_key`` do ``settings.toml`` (aceita ``~``);
    2. variavel de ambiente :data:`SSH_KEY_ENV_VAR`;
    3. primeira chave padrao existente em ``~/.ssh``
       (:data:`_DEFAULT_KEY_NAMES`).

    Devolve ``None`` quando nada foi encontrado --- nesse caso
    :meth:`RaspberryDeployer.connect` cai no prompt de senha, que e o
    comportamento antigo e continua valido para uso manual.

    Levanta :class:`FileNotFoundError` se um caminho foi configurado
    explicitamente mas nao existe: falhar aqui e melhor do que deixar o
    ``asyncssh`` pedir senha por causa de um caminho com erro de digitacao.
    """
    env = os.environ if environ is None else environ

    explicit = (configured or "").strip() or env.get(SSH_KEY_ENV_VAR, "").strip()
    if explicit:
        key_path = Path(explicit).expanduser()
        if not key_path.is_file():
            raise FileNotFoundError(
                f"Chave SSH nao encontrada: {key_path}. Corrija [raspberry].ssh_key "
                f"ou a variavel {SSH_KEY_ENV_VAR}."
            )
        return str(key_path)

    ssh_dir = Path.home() / ".ssh"
    for name in _DEFAULT_KEY_NAMES:
        candidate = ssh_dir / name
        if candidate.is_file():
            return str(candidate)
    return None


def stop_server_script(pid_file: str, timeout_s: float = _STOP_TIMEOUT_S) -> str:
    """Script de parada executado no Raspberry Pi.

    Extraido do metodo ``stop_server`` para poder ser verificado isoladamente
    (inclusive com ``bash -n``), ja que e um trecho de shell nao trivial.
    """
    tries = max(1, int(timeout_s / 0.3))
    return f"""set -e
PID_FILE='{pid_file}'
PATTERN='payload/server\\.py'
FOUND=''
RUNTIME_DIR="${{XDG_RUNTIME_DIR:-/run/user/$(id -u)}}"

# Servico supervisionado: o systemd e o dono do processo (Restart=always).
# Encerrar so o PID faria o systemd subir outro em paralelo.
if XDG_RUNTIME_DIR="$RUNTIME_DIR" systemctl --user cat {_SYSTEMD_UNIT} >/dev/null 2>&1; then
  XDG_RUNTIME_DIR="$RUNTIME_DIR" systemctl --user stop {_SYSTEMD_UNIT}
  rm -f "$PID_FILE"
  echo 'Servidor parado via systemd ({_SYSTEMD_UNIT}).'
  exit 0
fi

# 1) PID registrado no arquivo
if [ -f "$PID_FILE" ]; then
  PID=$(cat "$PID_FILE" 2>/dev/null || true)
  if [ -n "$PID" ] && kill -0 "$PID" 2>/dev/null; then
    if tr '\\0' ' ' < "/proc/$PID/cmdline" 2>/dev/null | grep -q "$PATTERN"; then
      FOUND="$PID"
    else
      echo "PID $PID nao pertence ao servidor (reuso de PID); ignorando."
    fi
  fi
  rm -f "$PID_FILE"
fi

# 2) Processos orfaos que nao estejam no PID file
if command -v pgrep >/dev/null 2>&1; then
  for p in $(pgrep -f '^python3 payload/server\\.py' 2>/dev/null || true); do
    case " $FOUND " in
      *" $p "*) ;;
      *) FOUND="$FOUND $p" ;;
    esac
  done
fi

set -- $FOUND

if [ $# -eq 0 ]; then
  echo 'Nenhum servidor em execucao.'
  exit 0
fi

echo "Parando PID(s): $*"
for p in "$@"; do kill -TERM "$p" 2>/dev/null || true; done

for i in $(seq 1 {tries}); do
  RESTANTES=''
  for p in "$@"; do
    if kill -0 "$p" 2>/dev/null; then RESTANTES="$RESTANTES $p"; fi
  done
  if [ -z "$RESTANTES" ]; then break; fi
  sleep 0.3
done

RESTANTES=''
for p in "$@"; do
  if kill -0 "$p" 2>/dev/null; then RESTANTES="$RESTANTES $p"; fi
done

if [ -n "$RESTANTES" ]; then
  echo "AVISO: ainda ativo apos SIGTERM:$RESTANTES (nao forcando SIGKILL)."
else
  echo 'Servidor parado.'
fi
"""


async def wait_for_pid_file(
    run: Callable[[str], Awaitable[str]],
    pid_file: str,
    log_file: str,
    timeout: float = _START_TIMEOUT_S,
    interval: float = 0.5,
) -> None:
    """Espera o PID file aparecer, mostrando o log do servidor se nao vier.

    O comando que inicia o servidor apenas dispara o processo em segundo plano e
    retorna. O interpretador Python leva alguns segundos para iniciar, importar
    os modulos, ler o ``settings.toml`` e escrever o PID --- em um Raspberry Pi
    com cartao SD lento, mais do que um unico round-trip SSH. Verificar uma unica
    vez falha por **corrida**.

    Ao desistir, o erro inclui as ultimas linhas de ``server.log``: sem isso, a
    falha aparece apenas como ``test -s`` com saida 1, escondendo a causa real.

    Args:
        run: funcao assincrona que executa um comando remoto.
        pid_file: caminho do PID file no Raspberry Pi.
        log_file: caminho do log do servidor, usado para diagnosticar.
        timeout: tempo maximo de espera.
        interval: pausa entre verificacoes.
    """
    deadline = time.monotonic() + timeout
    while True:
        try:
            await run(f"test -s {pid_file}")
            return
        except RuntimeError:
            if time.monotonic() >= deadline:
                log_tail = await run(f"tail -40 {log_file} 2>&1 || true")
                raise RuntimeError(
                    f"O servidor nao criou o PID file em {timeout:.0f} s.\n"
                    f"---- ultimas linhas de {log_file} ----\n{log_tail}"
                ) from None
            await asyncio.sleep(interval)


async def wait_for_systemd_active(
    run: Callable[[str], Awaitable[str]],
    unit: str,
    log_file: str,
    timeout: float = _START_TIMEOUT_S,
    interval: float = 0.5,
) -> None:
    """Espera a unidade systemd do publicador ficar ``active``.

    Quando o publicador e supervisionado, o systemd inicia o processo; nao ha
    garantia de que ele escreva o PID file antes do primeiro round-trip SSH.
    """
    deadline = time.monotonic() + timeout
    while True:
        try:
            await run(f"{_XDG_ENV} systemctl --user is-active --quiet {unit}")
            return
        except RuntimeError:
            if time.monotonic() >= deadline:
                log_tail = await run(f"tail -40 {log_file} 2>&1 || true")
                raise RuntimeError(
                    f"A unidade {unit} nao ficou ativa em {timeout:.0f} s.\n"
                    f"---- ultimas linhas de {log_file} ----\n{log_tail}"
                ) from None
            await asyncio.sleep(interval)


class RaspberryDeployer:
    """SSH-based deployer that copies the payload to a Raspberry Pi and starts it.

    Args:
        config: The ``[raspberry]`` section of the settings.
    """

    async def deploy_arduino(self, settings: dict[str, Any]) -> None:
        """Compile and upload the Arduino sketch on the Raspberry Pi using arduino-cli.

        This assumes:
        - arduino-cli is installed on the Raspberry Pi (or cli_path is set)
        - the Arduino is physically connected to the Raspberry Pi USB (e.g. /dev/ttyUSB0)
        - the sketch directory is shipped to the Pi (we will add it to the payload tarball)
        """
        self._require_connection()

        arduino_cfg = settings.get("arduino", {})
        fqbn = arduino_cfg.get("fqbn", "arduino:avr:uno")
        port = arduino_cfg.get("port", "/dev/ttyUSB0")
        libraries = arduino_cfg.get("libraries", [])

        # Caminho do arduino-cli NO RASPBERRY, resolvido em tempo de execucao.
        # Antes era um caminho fixo no codigo: se o binario estivesse em outro
        # lugar (por exemplo /usr/local/bin), o deploy parava no meio.
        candidates = [
            arduino_cfg.get("cli_path"),
            "arduino-cli",
            "/home/uirapuru/local/bin/arduino-cli",
            "/usr/local/bin/arduino-cli",
            "/usr/bin/arduino-cli",
        ]
        probe = " || ".join(f"command -v '{item}'" for item in candidates if item)
        cli_path = (await self.exec(f"({probe}) | head -n1 || true")).strip()
        if not cli_path:
            raise RuntimeError(
                "arduino-cli nao encontrado no Raspberry Pi. Instale-o ou aponte "
                "[arduino].cli_path no settings.toml. Locais testados: "
                + ", ".join(str(item) for item in candidates if item)
            )
        logger.info("arduino-cli encontrado no Raspberry Pi em %s", cli_path)

        # Nome do sketch: vem do settings.toml ([arduino].sketch); o padrao
        # acompanha o sketch distribuido no pacote (arduino/lna_case).
        sketch_name = arduino_cfg.get("sketch", "lna_case")

        # Montar o caminho no Raspberry
        sketch_dir = str(PurePosixPath(self.remote_dir) / "arduino" / sketch_name)

        # Install core + libs
        await self.exec(f"{cli_path} core update-index")
        await self.exec(f"{cli_path} core install arduino:avr || true")
        await self.exec(f"{cli_path} lib update-index")

        for lib in libraries:
            # Quote the library name safely
            lib_q = str(lib).replace('"', '\\"')
            await self.exec(f'{cli_path} lib install "{lib_q}"')

        # Compile
        await self.exec(f"{cli_path} compile --fqbn {fqbn} {sketch_dir}")

        # Liberar a porta serial ANTES do upload. O servidor do payload mantem
        # /dev/ttyUSB0 aberto via pyserial; com a porta ocupada o bootloader do
        # Arduino nao responde ao handshake e o arduino-cli falha com
        # "protocol expects sync byte 0x14 but got 0x10".
        logger.info("Liberando a porta serial %s antes do upload ...", port)
        await self.stop_server()
        await self.wait_serial_port_free(port)

        last_error: RuntimeError | None = None
        for attempt in range(1, _UPLOAD_ATTEMPTS + 1):
            try:
                await self.exec(
                    f"{cli_path} upload -p {port} --fqbn {fqbn} {sketch_dir}"
                )
                last_error = None
                break
            except RuntimeError as exc:
                last_error = exc
                if attempt < _UPLOAD_ATTEMPTS:
                    logger.warning(
                        "Upload falhou (tentativa %d/%d), repetindo em %.1f s ...",
                        attempt,
                        _UPLOAD_ATTEMPTS,
                        _UPLOAD_RETRY_DELAY_S,
                    )
                    await asyncio.sleep(_UPLOAD_RETRY_DELAY_S)
                    await self.wait_serial_port_free(port)

        if last_error is not None:
            raise RuntimeError(
                f"Upload do sketch falhou apos {_UPLOAD_ATTEMPTS} tentativas "
                f"em {port}.\n"
                f"Verifique, no Raspberry Pi:\n"
                f"  1) quem esta usando a porta: sudo fuser -v {port}\n"
                f"  2) o brltty, que costuma sequestrar adaptadores USB-serial: "
                f"sudo systemctl status brltty\n"
                f"  3) cabo USB e alimentacao do Arduino.\n"
                f"---- ultimo erro ----\n{last_error}"
            ) from None

        logger.info("Arduino sketch uploaded (fqbn=%s port=%s).", fqbn, port)

    def __init__(self, config: dict[str, Any]) -> None:
        self.host: str = config["host"]
        self.port: int = int(config.get("ssh_port", 22))
        self.user: str = config.get("user", "pi")
        self.ssh_key: str = resolve_ssh_key(str(config.get("ssh_key", "") or "")) or ""
        self.remote_dir: str = config.get(
            "remote_dir", "/home/pi/arduino_sensors_stream"
        )
        self._client: asyncssh.SSHClientConnection | None = None

    # ------------------------------------------------------------------
    # Async context manager support
    # ------------------------------------------------------------------

    async def __aenter__(self) -> RaspberryDeployer:
        await self.connect()
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.disconnect()

    # ------------------------------------------------------------------
    # Public API (async)
    # ------------------------------------------------------------------

    async def connect(self) -> None:
        """Open an SSH connection to the Raspberry Pi."""
        logger.info("Connecting to %s@%s:%d", self.user, self.host, self.port)

        password: str | None = None
        client_keys: list[str] | None = None

        if self.ssh_key:
            client_keys = [self.ssh_key]
            logger.info("Usando chave SSH %s", self.ssh_key)
        else:
            password = getpass.getpass(f"SSH password for {self.user}@{self.host}: ")

        self._client = await asyncssh.connect(
            host=self.host,
            port=self.port,
            username=self.user,
            client_keys=client_keys,
            password=password,
            known_hosts=None,  # relaxes known_hosts checking
        )

        logger.info("SSH connection established.")

    async def disconnect(self) -> None:
        """Close the SSH connection.

        O fechamento e limitado por :data:`_CLOSE_TIMEOUT_S`: o payload ja esta
        rodando quando ele acontece, e um ``wait_closed()`` pendurado nao pode
        impedir o processo de deploy de terminar.
        """
        if self._client is not None:
            self._client.close()
            try:
                await asyncio.wait_for(self._client.wait_closed(), timeout=_CLOSE_TIMEOUT_S)
            except (asyncio.TimeoutError, Exception) as exc:  # noqa: B014
                logger.warning("Conexao SSH encerrada a forca: %s", exc)
            finally:
                self._client = None

    async def deploy_payload(self) -> None:
        """Package the payload directory and upload it to the Raspberry Pi."""
        self._require_connection()

        if not _PAYLOAD_SOURCE.exists():
            raise FileNotFoundError(
                f"Payload source directory not found: {_PAYLOAD_SOURCE}"
            )

        server_py = _PAYLOAD_SOURCE / "server.py"
        if not server_py.exists():
            raise FileNotFoundError(f"Payload entrypoint not found: {server_py}")

        logger.info("Packaging payload from %s", _PAYLOAD_SOURCE)
        with tempfile.NamedTemporaryFile(suffix=".tar.gz", delete=False) as tmp:
            archive_path = tmp.name

        if not _ARDUINO_SOURCE.exists():
            raise FileNotFoundError(
                f"Arduino source directory not found: {_ARDUINO_SOURCE}"
            )

        try:
            with tarfile.open(archive_path, "w:gz") as tar:
                # Payload entrypoint + local payload code
                tar.add(_PAYLOAD_SOURCE, arcname="payload")

                # Ship the ArduinoSensorsStream package too, since payload imports it
                tar.add(_PKG_SOURCE, arcname="ArduinoSensorsStream")

                # Ship the Arduino source code
                tar.add(_ARDUINO_SOURCE, arcname="arduino")

            # Ensure remote folder exists
            await self.exec(f"mkdir -p {self.remote_dir}")

            remote_archive = str(PurePosixPath(self.remote_dir) / "payload.tar.gz")

            # Upload using SFTP (asyncssh)
            await self.put_file(archive_path, remote_archive)

            # Remove old copies to avoid mixing versions
            await self.exec(
                f"rm -rf {self.remote_dir}/payload {self.remote_dir}/ArduinoSensorsStream {self.remote_dir}/arduino || true"
            )

            await self.exec(
                f"cd {self.remote_dir} && tar -xzf payload.tar.gz && rm payload.tar.gz"
            )

            # Keep only what's required for payload runtime
            # Instala as dependencias do payload apenas se faltarem. Sem esta
            # verificacao, um Pi sem rota para o PyPI faz o ``pip3 install``
            # esperar por timeout em todas as tentativas e o deploy inteiro
            # parece travado (medido: mais de 10 min sem rede).
            await self.exec(
                "python3 -c 'import prometheus_client, serial' >/dev/null 2>&1 || "
                "pip3 install --quiet --timeout 20 prometheus-client pyserial"
            )

            logger.info("Payload deployed to %s:%s", self.host, self.remote_dir)
        finally:
            os.unlink(archive_path)

    async def start_server(self, settings_content: str) -> None:
        """Write settings and start the payload server on the Raspberry Pi."""
        self._require_connection()

        # Encerra um servidor anterior ANTES de subir o novo. Sem isto, um
        # segundo deploy deixaria o processo antigo vivo (o novo morreria ao
        # tentar reservar a porta 5556), o PID file ficaria orfao e o servidor
        # antigo se tornaria impossivel de parar pelo stop-raspberry.
        logger.info("Encerrando servidor anterior, se houver ...")
        await self.stop_server()

        # Ensure remote folder exists (start_server may be called without deploy_payload)
        await self.exec(f"mkdir -p {self.remote_dir}")

        settings_remote = str(PurePosixPath(self.remote_dir) / "settings.toml")
        pid_remote = str(PurePosixPath(self.remote_dir) / "server.pid")
        log_remote = str(PurePosixPath(self.remote_dir) / "server.log")

        await self.write_remote_file(settings_remote, settings_content)

        # Clean stale pid file
        await self.exec(f"rm -f {pid_remote}")

        unit = await self.systemd_unit()
        if unit:
            cmd = f"{_XDG_ENV} systemctl --user start {unit}"
            logger.info("Unidade systemd %s encontrada; iniciando por ela.", unit)
        else:
            cmd = (
                f"cd {self.remote_dir} && "
                f"PYTHONPATH=. setsid nohup python3 payload/server.py "
                f"--config {settings_remote} "
                f"--pid-file {pid_remote} "
                f"> {log_remote} 2>&1 < /dev/null &"
            )
            logger.info("Starting payload server on %s", self.host)
        # ``setsid`` + ``< /dev/null`` desligam o servidor do canal SSH: sem
        # isso o processo em segundo plano herda o stdin do canal e o
        # ``run()`` do asyncssh pode nunca enxergar o fim da sessao --- o
        # deploy terminava no Pi, mas o comando do host ficava preso no socket.
        try:
            await asyncio.wait_for(self.exec(cmd), timeout=_START_EXEC_TIMEOUT_S)
        except asyncio.TimeoutError:
            logger.warning(
                "O comando de start nao retornou em %.0f s; seguindo para a "
                "verificacao do PID file (o servidor roda em segundo plano).",
                _START_EXEC_TIMEOUT_S,
            )

        # O comando acima apenas dispara o processo em segundo plano e retorna
        # imediatamente: esperar um pouco e mostrar o log se ele nao subir.
        if unit:
            await wait_for_systemd_active(
                self.exec, unit, log_remote, _START_TIMEOUT_S
            )
            logger.info("Payload server started (systemd: %s).", unit)
        else:
            await wait_for_pid_file(
                self.exec, pid_remote, log_remote, _START_TIMEOUT_S
            )
            logger.info(
                "Payload server started. PID file: %s  Log: %s", pid_remote, log_remote
            )

    async def systemd_unit(self) -> str | None:
        """Return the user-scope systemd unit supervising the publisher, if any."""
        self._require_connection()
        output = await self.exec(
            f"{_XDG_ENV} systemctl --user cat {_SYSTEMD_UNIT} >/dev/null 2>&1 "
            f"&& echo PRESENTE || echo AUSENTE"
        )
        return _SYSTEMD_UNIT if "PRESENTE" in output else None

    async def stop_server(self) -> None:
        """Stop the payload server running on the Raspberry Pi (graceful, PID-based).

        Trata tres situacoes que aparecem na pratica:

        * o PID registrado em ``server.pid``;
        * **processos orfaos** de deploys anteriores, que nao estao no PID file;
        * **reuso de PID** --- antes de enviar o sinal, confirma em
          ``/proc/<pid>/cmdline`` que o processo realmente e o servidor, para
          nao matar um processo alheio que herdou o mesmo numero.
        """
        self._require_connection()

        pid_remote = str(PurePosixPath(self.remote_dir) / "server.pid")

        output = await self.exec(stop_server_script(pid_remote))
        for line in output.splitlines():
            if line.strip():
                logger.info("Pi: %s", line.strip())
        if "AVISO: ainda ativo" in output:
            # Subir outro servidor agora so produziria "Address already in use".
            raise RuntimeError(
                "O servidor anterior nao encerrou apos SIGTERM; nao e seguro "
                "iniciar outro. Verifique no Pi: pgrep -af payload/server.py\n"
                f"{output.strip()}"
            )
        logger.info("Comando de parada concluido.")

    async def wait_serial_port_free(
        self, port: str, timeout: float = _PORT_FREE_TIMEOUT_S
    ) -> None:
        """Espera ate nenhum processo manter a porta serial aberta.

        O servidor do payload mantem ``/dev/ttyUSB0`` aberto enquanto roda. Com
        a porta ocupada, o bootloader do Arduino nao responde ao handshake
        STK500 e o ``arduino-cli`` falha com mensagens como *"protocol expects
        sync byte 0x14 but got 0x10"* --- que descrevem o sintoma, nunca a causa.

        Se a porta continuar ocupada, o erro lista quem a esta usando.
        """
        self._require_connection()

        tries = max(1, int(timeout / 0.5))
        script = (
            f"i=0; while [ $i -lt {tries} ]; do "
            "if ! command -v fuser >/dev/null 2>&1 && "
            "! command -v lsof >/dev/null 2>&1; then echo LIVRE; exit 0; fi; "
            f"if command -v fuser >/dev/null 2>&1; then fuser {port} >/dev/null 2>&1; "
            f"else lsof {port} >/dev/null 2>&1; fi; "
            "if [ $? -ne 0 ]; then echo LIVRE; exit 0; fi; "
            "i=$((i+1)); sleep 0.5; "
            "done; echo OCUPADA; exit 0"
        )

        if (await self.exec(script)).strip().endswith("LIVRE"):
            logger.info("Porta serial %s livre.", port)
            return

        holders = await self.exec(
            f"(fuser -v {port} 2>&1 || lsof {port} 2>&1 || true) | head -20 || true"
        )
        raise RuntimeError(
            f"A porta serial {port} continua ocupada apos {timeout:.0f} s:\n"
            f"{holders.strip()}\n"
            "Outro processo (servidor do payload, brltty ou ModemManager) esta "
            "segurando a porta e impede o upload do sketch."
        )

    # ------------------------------------------------------------------
    # Internal helpers (async)
    # ------------------------------------------------------------------

    def _require_connection(self) -> None:
        if self._client is None:
            raise RuntimeError("Not connected. Call connect() first.")

    async def exec(self, cmd: str) -> str:
        self._require_connection()
        assert self._client is not None

        logger.debug("SSH exec: %s", cmd)
        result = await self._client.run(cmd, check=False)

        if result.exit_status != 0:
            raise RuntimeError(
                f"Remote command failed (exit {result.exit_status}): {cmd}\n"
                f"stdout: {result.stdout}\n"
                f"stderr: {result.stderr}"
            )

        return result.stdout

    async def put_file(self, local_path: str, remote_path: str) -> None:
        self._require_connection()
        assert self._client is not None

        async with self._client.start_sftp_client() as sftp:
            await sftp.put(local_path, remote_path)

    async def write_remote_file(self, remote_path: str, content: str) -> None:
        self._require_connection()
        assert self._client is not None

        async with self._client.start_sftp_client() as sftp:
            async with sftp.open(remote_path, "w") as fh:
                await fh.write(content)
