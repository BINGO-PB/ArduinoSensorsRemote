"""Testes do deployer: encerramento do servidor no Raspberry Pi.

O script de parada e um trecho de shell nao trivial e roda em uma maquina
remota, onde nao ha depurador. Estes testes verificam:

* a **sintaxe** do script, com ``bash -n``;
* o comportamento quando **nao ha servidor**;
* que a verificacao de **reuso de PID** esta presente --- sem ela, um PID
  reciclado pelo kernel faria o deploy matar um processo alheio.
"""

from __future__ import annotations

import asyncio
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

pytest.importorskip("asyncssh", reason="o deployer depende de asyncssh")

from ArduinoSensorsStream.raspberry import deployer as deployer_module
from ArduinoSensorsStream.raspberry.deployer import (
    RaspberryDeployer,
    resolve_ssh_key,
    stop_server_script,
    wait_for_pid_file,
)


def find_bash() -> str | None:
    """Localiza um bash que aceite caminhos deste sistema.

    E preciso cuidado: no Windows, ``shutil.which("bash")`` costuma encontrar o
    bash do WSL, que **nao** entende caminhos como ``C:\\...`` e faria os
    testes falharem por um motivo que nada tem a ver com o script.
    """
    candidates = [
        r"C:\Program Files\Git\bin\bash.exe",
        r"C:\Program Files (x86)\Git\bin\bash.exe",
        shutil.which("bash"),
    ]
    for candidate in candidates:
        if (
            candidate
            and Path(candidate).exists()
            and "system32" not in candidate.lower()
        ):
            return candidate
    return None


BASH = find_bash()
HAS_BASH = BASH is not None
needs_bash = pytest.mark.skipif(not HAS_BASH, reason="bash nao disponivel neste host")

PID_PATH = "/home/uirapuru/arduino-sensors-stream/server.pid"


def posix(path: Path) -> str:
    """Caminho em formato aceito pelo bash (barras normais)."""
    return str(path).replace("\\", "/")


def run_script(
    tmp_path: Path, script: str, prelude: str = ""
) -> subprocess.CompletedProcess:
    target = tmp_path / "stop.sh"
    target.write_text(prelude + script, encoding="utf-8", newline="\n")
    return subprocess.run(
        [BASH, str(target)], capture_output=True, text=True, timeout=60
    )


class TestStopServerScript:
    def test_uses_the_configured_pid_file(self) -> None:
        script = stop_server_script(PID_PATH)
        assert PID_PATH in script
        assert "kill -TERM" in script

    def test_verifies_pid_ownership_before_killing(self) -> None:
        """Sem isto, um PID reciclado faria o deploy matar outro processo."""
        script = stop_server_script(PID_PATH)
        assert "/proc/$PID/cmdline" in script
        assert "reuso de PID" in script

    def test_handles_orphan_processes(self) -> None:
        """Deploys anteriores podem deixar processo fora do PID file."""
        script = stop_server_script(PID_PATH)
        assert "pgrep" in script
        assert "command -v pgrep" in script

    def test_never_forces_kill(self) -> None:
        script = stop_server_script(PID_PATH)
        assert "kill -9" not in script
        assert "nao forcando" in script

    @needs_bash
    def test_waits_for_the_process_to_exit_before_giving_up(
        self, tmp_path: Path
    ) -> None:
        """Um servidor que atende ao SIGTERM em ~1 s nao pode ser dado como preso."""
        pid_file = tmp_path / "server.pid"
        script = stop_server_script(posix(pid_file), timeout_s=10.0)
        # Processo fake cujo cmdline casa com o servidor e que encerra apos 1 s.
        prelude = (
            f"mkdir -p '{posix(tmp_path)}/payload'\n"
            f"printf 'import time\\ntime.sleep(1)\\n' > '{posix(tmp_path)}/payload/server.py'\n"
            f"cd '{posix(tmp_path)}'\n"
            f"python3 payload/server.py >/dev/null 2>&1 &\n"
            f"echo $! > '{posix(pid_file)}'\n"
            "sleep 0.3\n"
        )

        result = run_script(tmp_path, script, prelude)

        assert result.returncode == 0, result.stderr
        assert "AVISO" not in result.stdout
        assert "Servidor parado" in result.stdout

    def test_wait_scales_with_the_requested_timeout(self) -> None:
        short = stop_server_script(PID_PATH, timeout_s=3.0)
        long = stop_server_script(PID_PATH, timeout_s=80.0)
        assert "seq 1 10)" in short
        assert "seq 1 266)" in long

    @needs_bash
    def test_syntax_is_valid(self, tmp_path: Path) -> None:
        target = tmp_path / "stop.sh"
        target.write_text(stop_server_script(PID_PATH), encoding="utf-8", newline="\n")
        result = subprocess.run(
            [BASH, "-n", str(target)], capture_output=True, text=True, timeout=60
        )
        assert result.returncode == 0, f"erro de sintaxe: {result.stderr}"

    @needs_bash
    def test_reports_nothing_to_stop_when_pid_file_is_absent(
        self, tmp_path: Path
    ) -> None:
        result = run_script(
            tmp_path, stop_server_script(posix(tmp_path / "ausente.pid"))
        )
        assert result.returncode == 0
        assert "Nenhum servidor em execucao" in result.stdout

    @needs_bash
    def test_cleans_stale_pid_file_pointing_to_dead_process(
        self, tmp_path: Path
    ) -> None:
        pid_file = tmp_path / "server.pid"
        script = stop_server_script(posix(pid_file))
        prelude = f"echo 999999 > '{posix(pid_file)}'\n"

        result = run_script(tmp_path, script, prelude)

        assert result.returncode == 0
        assert "Nenhum servidor em execucao" in result.stdout
        assert not pid_file.exists(), "o PID file obsoleto deveria ter sido removido"


class TestWaitForPidFile:
    """O servidor inicia em segundo plano; o PID demora alguns segundos."""

    def test_returns_as_soon_as_the_pid_file_exists(self) -> None:
        calls: list[str] = []

        async def run(command: str) -> str:
            calls.append(command)
            return ""

        asyncio.run(wait_for_pid_file(run, "/tmp/s.pid", "/tmp/s.log", timeout=5.0))
        assert calls == ["test -s /tmp/s.pid"]

    def test_retries_until_the_pid_file_appears(self) -> None:
        attempts = {"count": 0}

        async def run(command: str) -> str:
            if command.startswith("test -s"):
                attempts["count"] += 1
                if attempts["count"] < 3:
                    raise RuntimeError("Remote command failed (exit 1)")
            return ""

        asyncio.run(
            wait_for_pid_file(
                run, "/tmp/s.pid", "/tmp/s.log", timeout=5.0, interval=0.01
            )
        )
        assert attempts["count"] == 3

    def test_error_carries_the_server_log(self) -> None:
        """Sem o log, a falha aparece so como 'test -s' com saida 1."""
        traceback = (
            "Traceback (most recent call last):\nImportError: no module named serial"
        )

        async def run(command: str) -> str:
            if command.startswith("test -s"):
                raise RuntimeError("Remote command failed (exit 1)")
            return traceback

        with pytest.raises(RuntimeError) as captured:
            asyncio.run(
                wait_for_pid_file(
                    run, "/tmp/s.pid", "/tmp/s.log", timeout=0.05, interval=0.01
                )
            )

        message = str(captured.value)
        assert "/tmp/s.log" in message
        assert "ImportError" in message


class _FakeDeployer(RaspberryDeployer):
    """Deployer com ``exec`` simulado: registra comandos e injeta falhas."""

    def __init__(self, upload_failures: int = 0, port_free: bool = True) -> None:
        super().__init__({"host": "pi", "remote_dir": "/srv/app"})
        self._client = object()  # satisfaz _require_connection()
        self.commands: list[str] = []
        self.uploads = 0
        self._upload_failures = upload_failures
        self._port_free = port_free

    async def exec(self, cmd: str) -> str:
        self.commands.append(cmd)
        if "command -v" in cmd and "arduino-cli" in cmd:
            return "/usr/bin/arduino-cli\n"
        if "upload -p" in cmd:
            self.uploads += 1
            if self.uploads <= self._upload_failures:
                raise RuntimeError(
                    "Remote command failed (exit 1)\n"
                    "Error: protocol expects sync byte 0x14 but got 0x10"
                )
            return ""
        if "OCUPADA" in cmd:  # a sonda que espera a porta serial vagar
            return "LIVRE\n" if self._port_free else "OCUPADA\n"
        return ""

    @property
    def stop_index(self) -> int:
        return next(i for i, c in enumerate(self.commands) if "PID_FILE=" in c)

    @property
    def upload_index(self) -> int:
        return next(i for i, c in enumerate(self.commands) if "upload -p" in c)


class TestStopServerAbortsWhenServerSurvives:
    """Subir outro servidor com o antigo vivo so gera 'Address already in use'."""

    def test_raises_instead_of_starting_a_second_server(self) -> None:
        class Stuck(_FakeDeployer):
            async def exec(self, cmd: str) -> str:
                self.commands.append(cmd)
                if "PID_FILE=" in cmd:
                    return (
                        "Parando PID(s): 123\n"
                        "AVISO: ainda ativo apos SIGTERM: 123 (nao forcando SIGKILL).\n"
                    )
                return ""

        dep = Stuck()
        with pytest.raises(RuntimeError, match="nao encerrou"):
            asyncio.run(dep.start_server("[x]\n"))
        assert not any("nohup python3" in c for c in dep.commands)

    def test_starts_normally_when_the_server_stops(self) -> None:
        class Stops(_FakeDeployer):
            async def exec(self, cmd: str) -> str:
                self.commands.append(cmd)
                if "PID_FILE=" in cmd:
                    return "Parando PID(s): 123\nServidor parado.\n"
                return ""

            async def write_remote_file(self, remote_path: str, content: str) -> None:
                return None

        dep = Stops()
        asyncio.run(dep.start_server("[x]\n"))
        assert any("nohup python3" in c for c in dep.commands)


class TestSystemdSupervision:
    """Com unidade systemd, o supervisor e o dono do processo.

    Matar o PID a mao faria o systemd subir outro em paralelo (porta 5556
    ocupada), e um ``nohup`` extra criaria um segundo publicador fora do
    controle do systemd.
    """

    def test_stop_script_stops_the_systemd_unit(self) -> None:
        script = stop_server_script(PID_PATH)

        assert "systemctl --user cat arduino-sensors-publisher" in script
        assert "systemctl --user stop arduino-sensors-publisher" in script

    def test_start_server_uses_systemctl_when_unit_exists(self) -> None:
        class WithSystemd(_FakeDeployer):
            async def exec(self, cmd: str) -> str:
                self.commands.append(cmd)
                if "systemctl --user cat" in cmd:
                    return "PRESENTE\n"
                if "PID_FILE=" in cmd:
                    return "Servidor parado.\n"
                return ""

            async def write_remote_file(
                self, remote_path: str, content: str
            ) -> None:
                return None

        dep = WithSystemd()
        asyncio.run(dep.start_server("[x]\n"))

        assert any(
            "systemctl --user start arduino-sensors-publisher" in c
            for c in dep.commands
        )
        assert not any("nohup python3" in c for c in dep.commands)


class TestDeployArduinoFreesSerialPort:
    """O upload falhava com 'protocol expects sync byte 0x14 but got 0x10'.

    A mensagem descreve o sintoma (handshake STK500 fora de sincronia), nunca a
    causa: o servidor do payload mantinha ``/dev/ttyUSB0`` aberto.
    """

    SETTINGS = {"arduino": {"port": "/dev/ttyUSB0", "fqbn": "arduino:avr:uno"}}

    def test_stops_the_server_before_uploading(self) -> None:
        dep = _FakeDeployer()
        asyncio.run(dep.deploy_arduino(self.SETTINGS))
        assert dep.stop_index < dep.upload_index

    def test_waits_for_the_serial_port_to_be_free(self) -> None:
        dep = _FakeDeployer()
        asyncio.run(dep.deploy_arduino(self.SETTINGS))
        assert any("OCUPADA" in c for c in dep.commands)

    def test_retries_the_upload_until_it_succeeds(self, monkeypatch) -> None:
        monkeypatch.setattr(deployer_module, "_UPLOAD_RETRY_DELAY_S", 0.01)
        dep = _FakeDeployer(upload_failures=2)
        asyncio.run(dep.deploy_arduino(self.SETTINGS))
        assert dep.uploads == 3

    def test_gives_up_with_an_actionable_diagnosis(self, monkeypatch) -> None:
        monkeypatch.setattr(deployer_module, "_UPLOAD_RETRY_DELAY_S", 0.01)
        monkeypatch.setattr(deployer_module, "_UPLOAD_ATTEMPTS", 2)
        dep = _FakeDeployer(upload_failures=99)

        with pytest.raises(RuntimeError) as captured:
            asyncio.run(dep.deploy_arduino(self.SETTINGS))

        message = str(captured.value)
        assert dep.uploads == 2
        assert "sync byte 0x14" in message  # preserva a causa original
        assert "brltty" in message  # sugere a outra hipotese comum
        assert "fuser" in message

    def test_busy_port_is_reported_instead_of_uploading(self) -> None:
        dep = _FakeDeployer(port_free=False)
        with pytest.raises(RuntimeError) as captured:
            asyncio.run(dep.deploy_arduino(self.SETTINGS))
        assert "continua ocupada" in str(captured.value)
        assert dep.uploads == 0


class _PayloadDeployer(RaspberryDeployer):
    """Deployer com transporte falso, para inspecionar os comandos do payload."""

    def __init__(self) -> None:
        super().__init__({"host": "pi", "remote_dir": "/srv/app"})
        self._client = object()  # satisfaz _require_connection()
        self.commands: list[str] = []

    async def exec(self, cmd: str) -> str:
        self.commands.append(cmd)
        return ""

    async def put_file(self, local: str, remote: str) -> None:  # noqa: ARG002
        return None


class TestPayloadInstallIsGuarded:
    """``pip3 install`` sem rede trava o deploy por muitos minutos no Pi."""

    def test_import_check_precedes_the_install(self) -> None:
        dep = _PayloadDeployer()

        asyncio.run(dep.deploy_payload())

        install = [c for c in dep.commands if "pip3 install" in c]
        assert install, "o deploy deveria instalar as dependencias quando faltam"
        assert all("import prometheus_client" in c for c in install)
        assert all("--timeout" in c for c in install)


class TestDisconnectDoesNotHang:
    """O payload ja subiu; travar no fechamento deixa o deploy 'eterno'."""

    def test_gives_up_when_wait_closed_never_returns(self, monkeypatch) -> None:
        monkeypatch.setattr(deployer_module, "_CLOSE_TIMEOUT_S", 0.05)

        class HangingClient:
            closed = False

            def close(self) -> None:
                self.closed = True

            async def wait_closed(self) -> None:
                await asyncio.sleep(3600)

        dep = RaspberryDeployer({"host": "pi", "remote_dir": "/srv/app"})
        dep._client = HangingClient()  # type: ignore[assignment]

        asyncio.run(asyncio.wait_for(dep.disconnect(), timeout=2.0))

        assert dep._client is None


class TestResolveSshKey:
    """Deploy automatizado nao pode parar em ``getpass`` por falta de configuracao."""

    def test_configured_path_wins_over_the_environment(self, tmp_path: Path) -> None:
        key = tmp_path / "id_deploy"
        key.write_text("chave", encoding="utf-8")
        env_key = tmp_path / "id_env"
        env_key.write_text("chave", encoding="utf-8")

        resolved = resolve_ssh_key(str(key), {"SENSOR_PI_SSH_KEY": str(env_key)})

        assert resolved == str(key)

    def test_environment_variable_is_used_when_settings_is_empty(
        self, tmp_path: Path
    ) -> None:
        key = tmp_path / "id_env"
        key.write_text("chave", encoding="utf-8")

        resolved = resolve_ssh_key("", {"SENSOR_PI_SSH_KEY": str(key)})

        assert resolved == str(key)

    def test_missing_explicit_key_fails_before_connecting(self, tmp_path: Path) -> None:
        """Falhar aqui evita o ``getpass`` silencioso por erro de digitacao."""
        with pytest.raises(FileNotFoundError, match="id_que_nao_existe"):
            resolve_ssh_key(str(tmp_path / "id_que_nao_existe"), {})

    def test_falls_back_to_none_when_nothing_is_available(
        self, monkeypatch, tmp_path: Path
    ) -> None:
        monkeypatch.setattr(deployer_module.Path, "home", lambda: tmp_path)
        assert resolve_ssh_key("", {}) is None

    def test_finds_a_default_key_in_the_home_directory(
        self, monkeypatch, tmp_path: Path
    ) -> None:
        ssh_dir = tmp_path / ".ssh"
        ssh_dir.mkdir()
        key = ssh_dir / "id_ed25519"
        key.write_text("chave", encoding="utf-8")
        monkeypatch.setattr(deployer_module.Path, "home", lambda: tmp_path)

        assert resolve_ssh_key("", {}) == str(key)

    def test_deployer_uses_the_resolved_key(self, monkeypatch, tmp_path: Path) -> None:
        key = tmp_path / "id_ed25519"
        key.write_text("chave", encoding="utf-8")
        monkeypatch.setenv("SENSOR_PI_SSH_KEY", str(key))

        dep = RaspberryDeployer({"host": "pi", "remote_dir": "/srv/app"})

        assert dep.ssh_key == str(key)
