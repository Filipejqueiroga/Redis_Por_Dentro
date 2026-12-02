"""Executa D1–D6 em sequência e registra o ambiente.

Cada demonstração grava outputs/dN_*.txt (saída real) e, quando há números
usados no relatório, outputs/dN_metricas.json.
"""

from __future__ import annotations

import platform
import sys
import time
import traceback

import common as c
import d1_estrutura
import d2_durabilidade
import d3_concorrencia
import d4_limpeza
import d5_rum
import d6_extensao
import dados

DEMOS = [
    ("D1", d1_estrutura),
    ("D2", d2_durabilidade),
    ("D3", d3_concorrencia),
    ("D4", d4_limpeza),
    ("D5", d5_rum),
    ("D6", d6_extensao),
]


def ambiente():
    c.esperar_redis()
    srv = c.cliente().info("server")
    mem = c.cliente().info("memory")
    dk = c.dk().version()
    mods = c.cliente().execute_command("MODULE", "LIST")
    _, fonte = dados.leituras()
    linhas = [
        "Ambiente de execução",
        f"  Redis ............ {srv['redis_version']} ({srv['os']}, {srv['arch_bits']} bits, "
        f"alocador {mem['mem_allocator']}, io-threads {c.cliente().config_get('io-threads')['io-threads']})",
        "  Módulos .......... " + ", ".join(
            f"{m[1]} {m[3]}" if isinstance(m, list) else str(m) for m in mods),
        f"  Docker Engine .... {dk['Version']} ({dk['Os']}/{dk['Arch']}, kernel {dk['KernelVersion']})",
        f"  Runner ........... Python {platform.python_version()}",
        f"  Dados ............ {fonte}",
    ]
    (c.OUT_DIR / "ambiente.txt").write_text("\n".join(linhas) + "\n", encoding="utf-8")
    print("\n".join(linhas))


def main():
    c.OUT_DIR.mkdir(parents=True, exist_ok=True)
    ambiente()
    falhas = []
    for nome, mod in DEMOS:
        print(f"\n\n######## {nome} ########")
        t0 = time.time()
        try:
            mod.main()
            print(f"\n[{nome}] concluída em {time.time() - t0:.1f} s")
        except Exception:  # noqa: BLE001
            traceback.print_exc()
            falhas.append(nome)
    print("\nSaídas em outputs/:", ", ".join(sorted(p.name for p in c.OUT_DIR.iterdir())))
    if falhas:
        print("FALHARAM:", ", ".join(falhas))
        sys.exit(1)


if __name__ == "__main__":
    main()
