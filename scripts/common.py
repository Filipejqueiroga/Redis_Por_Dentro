"""Utilitários compartilhados pelas demonstrações D1–D6.

- conexões com o Redis (cliente normal e sessões "cruas" que imitam o redis-cli);
- controle dos contêineres via socket do Docker (SIGKILL, start, exec);
- leitura dos arquivos de persistência montados em /redisdata (somente leitura);
- gravação da saída de cada demonstração em outputs/<nome>.txt.
"""

from __future__ import annotations

import contextlib
import datetime as dt
import io
import json
import os
import sys
import time
from pathlib import Path

import docker
import redis

REDIS_HOST = os.environ.get("REDIS_HOST", "redis")
REDIS_RDB_HOST = os.environ.get("REDIS_RDB_HOST", "redis-rdb")
REDIS_CONTAINER = os.environ.get("REDIS_CONTAINER", "rpd-redis")
REDIS_RDB_CONTAINER = os.environ.get("REDIS_RDB_CONTAINER", "rpd-redis-rdb")
REDIS_IMAGE = "redis:8.2.11"

OUT_DIR = Path("/app/outputs")
DATA_DIR = Path("/app/data")
REDISDATA = Path("/redisdata")          # volume do servidor principal (AOF)
REDISDATA_RDB = Path("/redisdata-rdb")  # volume do servidor só-RDB

# Chave e leitura usadas na aula (estação A320, João Pessoa, 12/11/2026 10h)
CHAVE = "inmet:A320:2026-11-12T10"


# --------------------------------------------------------------------------- #
# Saída: tudo o que é impresso vai para o terminal e para outputs/<nome>.txt
# --------------------------------------------------------------------------- #
class _Tee(io.TextIOBase):
    def __init__(self, *streams):
        self.streams = streams

    def write(self, s):
        for st in self.streams:
            st.write(s)
        return len(s)

    def flush(self):
        for st in self.streams:
            st.flush()


@contextlib.contextmanager
def saida(nome: str, titulo: str):
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    caminho = OUT_DIR / f"{nome}.txt"
    with open(caminho, "w", encoding="utf-8") as f:
        antigo = sys.stdout
        sys.stdout = _Tee(antigo, f)
        try:
            agora = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
            versao = cliente().info("server")["redis_version"]
            print("=" * 78)
            print(f"{titulo}")
            print(f"Executado em {agora} · Redis {versao}")
            print("=" * 78)
            yield
        finally:
            sys.stdout.flush()
            sys.stdout = antigo


def secao(texto: str):
    print()
    print(f"--- {texto} " + "-" * max(3, 74 - len(texto)))


def nota(texto: str):
    for linha in texto.strip().splitlines():
        print(f"  » {linha.strip()}")


def salvar_json(nome: str, dados: dict):
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    with open(OUT_DIR / f"{nome}.json", "w", encoding="utf-8") as f:
        json.dump(dados, f, indent=2, ensure_ascii=False)


def carregar_json(nome: str) -> dict:
    p = OUT_DIR / f"{nome}.json"
    if p.exists():
        return json.loads(p.read_text(encoding="utf-8"))
    return {}


# --------------------------------------------------------------------------- #
# Conexões
# --------------------------------------------------------------------------- #
def cliente(host: str = REDIS_HOST, raw: bool = False) -> redis.Redis:
    return redis.Redis(host=host, port=6379, decode_responses=not raw,
                       socket_timeout=60)


def esperar_redis(host: str = REDIS_HOST, timeout: float = 60.0) -> float:
    """Espera o servidor aceitar comandos (inclusive terminar o LOADING)."""
    t0 = time.time()
    while True:
        try:
            if cliente(host).ping():
                return time.time() - t0
        except (redis.ConnectionError, redis.BusyLoadingError, redis.TimeoutError):
            pass
        except redis.ResponseError as e:  # LOADING
            if "LOADING" not in str(e):
                raise
        if time.time() - t0 > timeout:
            raise TimeoutError(f"Redis em {host} não respondeu em {timeout}s")
        time.sleep(0.1)


def fmt_resp(resp, indent: str = "   ") -> str:
    """Formata uma resposta como o redis-cli mostraria."""
    if resp is None:
        return f"{indent}(nil)"
    if isinstance(resp, redis.ResponseError):
        return f"{indent}(error) {resp}"
    if isinstance(resp, int):
        return f"{indent}(integer) {resp}"
    if isinstance(resp, bytes):
        resp = resp.decode(errors="replace")
    if isinstance(resp, str):
        if resp in ("OK", "QUEUED", "PONG"):
            return f"{indent}{resp}"
        return f'{indent}"{resp}"'
    if isinstance(resp, (list, tuple)):
        if not resp:
            return f"{indent}(empty array)"
        linhas = []
        for i, item in enumerate(resp, 1):
            prefixo = f"{i}) "
            sub = fmt_resp(item, "").split("\n")
            linhas.append(f"{indent}{prefixo}{sub[0]}")
            for s in sub[1:]:
                linhas.append(f"{indent}{' ' * len(prefixo)}{s}")
        return "\n".join(linhas)
    return f"{indent}{resp}"


class Sessao:
    """Uma conexão TCP dedicada, como um redis-cli aberto num terminal.

    Necessária para MULTI/EXEC/WATCH, que valem por conexão. Cada comando é
    impresso no formato "A> COMANDO" seguido da resposta real do servidor.
    """

    def __init__(self, nome: str, host: str = REDIS_HOST):
        self.nome = nome
        self.conn = redis.Connection(host=host, port=6379, socket_timeout=60)
        self.conn.connect()

    def cmd(self, *args, comentario: str = "", silencioso: bool = False):
        self.conn.send_command(*args)
        try:
            resp = self.conn.read_response()
        except redis.ResponseError as e:
            resp = e
        if not silencioso:
            texto = " ".join(str(a) for a in args)
            print(f"{self.nome}> {texto}")
            linha = fmt_resp(resp)
            if comentario:
                partes = linha.split("\n")
                partes[0] = f"{partes[0]:<38} # {comentario}"
                linha = "\n".join(partes)
            print(linha)
        return resp

    def fechar(self):
        self.conn.disconnect()


# --------------------------------------------------------------------------- #
# Docker
# --------------------------------------------------------------------------- #
_dk = None


def dk() -> docker.DockerClient:
    global _dk
    if _dk is None:
        _dk = docker.from_env()
    return _dk


def conteiner(nome: str):
    return dk().containers.get(nome)


def matar_9(nome: str) -> dict:
    """Envia SIGKILL ao processo principal do contêiner (equivale a kill -9)."""
    c = conteiner(nome)
    c.kill(signal="SIGKILL")
    for _ in range(100):
        c.reload()
        if c.status == "exited":
            break
        time.sleep(0.05)
    return {"status": c.status, "exit_code": c.attrs["State"]["ExitCode"]}


def iniciar(nome: str, host: str) -> float:
    c = conteiner(nome)
    t_start = dt.datetime.now(dt.timezone.utc)
    c.start()
    esperar_redis(host)
    return t_start


def logs_desde(nome: str, desde: dt.datetime) -> list[str]:
    c = conteiner(nome)
    txt = c.logs(since=desde - dt.timedelta(seconds=1)).decode(errors="replace")
    return [l for l in txt.splitlines() if l.strip()]


def exec_em(nome: str, cmd, user: str | None = None) -> tuple[int, str]:
    c = conteiner(nome)
    res = c.exec_run(cmd, user=user or "")
    return res.exit_code, res.output.decode(errors="replace")


def volume_de(nome: str, destino: str = "/data") -> str:
    c = conteiner(nome)
    for m in c.attrs["Mounts"]:
        if m["Destination"] == destino:
            return m["Name"]
    raise RuntimeError(f"volume {destino} não encontrado em {nome}")


def rodar_temporario(volume: str, cmd: str) -> str:
    """Roda um comando num contêiner descartável com o volume do Redis em /data
    (usado quando o servidor está parado, p.ex. para corromper/verificar o AOF)."""
    out = dk().containers.run(REDIS_IMAGE, ["sh", "-c", cmd],
                              volumes={volume: {"bind": "/data", "mode": "rw"}},
                              remove=True, stdout=True, stderr=True,
                              entrypoint="")
    return out.decode(errors="replace")


def proc_io(nome: str = REDIS_CONTAINER) -> dict:
    """Lê /proc/1/io do redis-server (PID 1 no contêiner, usuário redis)."""
    import re
    for _ in range(5):
        code, out = exec_em(nome, ["cat", "/proc/1/io"], user="redis")
        d = {k: int(v) for k, v in re.findall(r"(\w+):\s*(\d+)", out)}
        if code == 0 and "write_bytes" in d and "read_bytes" in d:
            return d
        time.sleep(0.2)
    raise RuntimeError(f"não foi possível ler /proc/1/io: {out!r}")


# --------------------------------------------------------------------------- #
# Arquivos de persistência
# --------------------------------------------------------------------------- #
def listar_aof(base: Path = REDISDATA) -> list[tuple[str, int]]:
    d = base / "appendonlydir"
    if not d.exists():
        return []
    return sorted((p.name, p.stat().st_size) for p in d.iterdir())


def mostrar_aof(base: Path = REDISDATA, titulo: str = "appendonlydir/"):
    arquivos = listar_aof(base)
    total = sum(s for _, s in arquivos)
    print(f"  {titulo}")
    for nome, tam in arquivos:
        print(f"    {tam:>12,} B  {nome}")
    print(f"    {total:>12,} B  (total)")
    return total


def manifesto(base: Path = REDISDATA) -> str:
    p = base / "appendonlydir" / "appendonly.aof.manifest"
    return p.read_text() if p.exists() else ""


def arquivo_incr(base: Path = REDISDATA) -> Path | None:
    for linha in manifesto(base).splitlines():
        partes = linha.split()
        if "type" in partes and partes[partes.index("type") + 1] == "i":
            return base / "appendonlydir" / partes[partes.index("file") + 1]
    return None


def arquivo_base(base: Path = REDISDATA) -> Path | None:
    for linha in manifesto(base).splitlines():
        partes = linha.split()
        if "type" in partes and partes[partes.index("type") + 1] == "b":
            return base / "appendonlydir" / partes[partes.index("file") + 1]
    return None


def comandos_resp(dados: bytes) -> list[list[bytes]]:
    """Decodifica uma sequência de comandos RESP (*N\\r\\n$len\\r\\n...)."""
    cmds, i = [], 0
    while i < len(dados):
        if dados[i:i + 1] != b"*":
            break
        fim = dados.index(b"\r\n", i)
        n = int(dados[i + 1:fim])
        i = fim + 2
        args = []
        for _ in range(n):
            fim = dados.index(b"\r\n", i)
            ln = int(dados[i + 1:fim])
            i = fim + 2
            args.append(dados[i:i + ln])
            i += ln + 2
        cmds.append(args)
    return cmds


def esperar_rewrite(r: redis.Redis, timeout: float = 60):
    t0 = time.time()
    while True:
        info = r.info("persistence")
        if (not info["aof_rewrite_in_progress"] and not info["aof_rewrite_scheduled"]
                and not info["rdb_bgsave_in_progress"]):
            return
        if time.time() - t0 > timeout:
            raise TimeoutError("BGREWRITEAOF demorou demais")
        time.sleep(0.1)


def esperar_bgsave(r: redis.Redis, timeout: float = 60):
    t0 = time.time()
    while r.info("persistence")["rdb_bgsave_in_progress"]:
        if time.time() - t0 > timeout:
            raise TimeoutError("BGSAVE demorou demais")
        time.sleep(0.1)


def hexdump(dados: bytes, base: int = 0, destaque: tuple[int, int] | None = None) -> str:
    linhas = []
    for off in range(0, len(dados), 16):
        bloco = dados[off:off + 16]
        hexs = []
        for j, b in enumerate(bloco):
            pos = off + j
            h = f"{b:02x}"
            if destaque and destaque[0] <= pos < destaque[1]:
                h = h.upper()
            hexs.append(h)
        asc = "".join(chr(b) if 32 <= b < 127 else "." for b in bloco)
        linhas.append(f"    {base + off:08x}  {' '.join(hexs):<47}  |{asc}|")
    return "\n".join(linhas)


def kib(n: float) -> str:
    return f"{n / 1024:,.1f} KiB"
