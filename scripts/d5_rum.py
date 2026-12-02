"""D5 — Posição no triângulo RUM.

Mede as três amplificações no Redis com um ano de leituras horárias (8.760 HASHes):
  M: memória (e disco) ocupados ÷ bytes lógicos;
  U: bytes gravados por update (AOF e /proc/<pid>/io), everysec vs always;
  R: bytes/páginas lidos do disco por consulta e custo por comando.
"""

from __future__ import annotations

import random
import statistics
import time

import common as c
import dados


def bytes_logicos(leituras) -> int:
    tot = 0
    for d in leituras:
        tot += len(dados.chave(d["ts"]))
        for k, v in dados.campos(d).items():
            tot += len(k) + len(v)
    return tot


def espaco(r, leituras, m):
    c.secao("M. Amplificação de espaço: 8.760 leituras como HASH")
    r.flushall()
    r.bgrewriteaof()
    c.esperar_rewrite(r)
    u0 = r.info("memory")["used_memory"]
    p = r.pipeline(transaction=False)
    for d in leituras:
        p.hset(dados.chave(d["ts"]), mapping=dados.campos(d))
    p.execute()
    u1 = r.info("memory")["used_memory"]
    logico = bytes_logicos(leituras)
    soma_mu = sum(r.memory_usage(dados.chave(d["ts"])) for d in leituras)
    time.sleep(1.2)
    aof = c.arquivo_incr().stat().st_size
    r.save()
    rdb = (c.REDISDATA / "dump.rdb").stat().st_size
    n = len(leituras)
    exemplo = dados.campos(leituras[0])
    print(f"  uma leitura: chave '{dados.chave(leituras[0]['ts'])}' + {exemplo}")
    print(f"  bytes lógicos (chave + campos + valores) = {logico:,} B ({logico / n:.1f} B/leitura)\n")
    print(f"  {'medida':<36}{'bytes':>12}{'B/leitura':>11}{'÷ lógico':>10}")
    linhas = [("RAM: Δ used_memory", u1 - u0), ("RAM: Σ MEMORY USAGE", soma_mu),
              ("disco: AOF (comandos RESP)", aof), ("disco: RDB (snapshot, LZF)", rdb)]
    for nome, v in linhas:
        print(f"  {nome:<36}{v:>12,}{v / n:>11.1f}{v / logico:>9.2f}x")
    c.nota(f"""
    Cada leitura de ~{logico / n:.0f} B lógicos custa ~{(u1 - u0) / n:.0f} B de RAM: entrada no dicionário
    global (dictEntry), robj, SDS da chave, listpack e o arredondamento do jemalloc.
    Disco não é o problema: o RDB é compacto. O preço do Redis é a RAM.
    """)
    m["M"] = {"logico": logico, "ram": u1 - u0, "soma_memory_usage": soma_mu, "aof": aof,
              "rdb": rdb, "n": n, "amp_ram": (u1 - u0) / logico, "amp_aof": aof / logico,
              "amp_rdb": rdb / logico}


def escrita(r, m):
    c.secao("U. Amplificação de escrita: bytes gravados por update de 4 B ('28.4')")
    print("  /proc/1/io do redis-server lido via docker exec (write_bytes = bytes enviados ao")
    print("  armazenamento; wchar = bytes passados a write(), inclui respostas de rede)\n")
    resultados = {}
    for modo, n in (("everysec", 3000), ("always", 3000)):
        r.config_set("appendfsync", modo)
        time.sleep(1.2)
        tam0 = c.arquivo_incr().stat().st_size
        io0 = c.proc_io()
        t0 = time.time()
        for i in range(n):  # sem pipeline: um comando = um round-trip, como um cliente real
            r.hset(c.CHAVE, "temp", "28.4" if i % 2 else "27.9")
        dt_s = time.time() - t0
        time.sleep(1.5)
        io1 = c.proc_io()
        tam1 = c.arquivo_incr().stat().st_size
        res = {"n": n, "aof_por_update": (tam1 - tam0) / n,
               "write_bytes_por_update": (io1["write_bytes"] - io0["write_bytes"]) / n,
               "syscw_por_update": (io1["syscw"] - io0["syscw"]) / n,
               "ops_por_s": n / dt_s, "lat_ms": dt_s / n * 1000}
        resultados[modo] = res
        r.config_set("appendfsync", "everysec")
    print(f"  {'appendfsync':<12}{'updates':>8}{'AOF B/upd':>11}{'disco B/upd':>13}"
          f"{'amplif.':>9}{'syscalls/upd':>14}{'ops/s':>9}{'lat. ms':>9}")
    for modo, x in resultados.items():
        print(f"  {modo:<12}{x['n']:>8,}{x['aof_por_update']:>11.1f}{x['write_bytes_por_update']:>13.1f}"
              f"{x['write_bytes_por_update'] / 4:>8.0f}x{x['syscw_por_update']:>14.2f}"
              f"{x['ops_por_s']:>9,.0f}{x['lat_ms']:>9.3f}")
    cmd = f"*4\r\n$4\r\nHSET\r\n${len(c.CHAVE)}\r\n{c.CHAVE}\r\n$4\r\ntemp\r\n$4\r\n28.4\r\n"
    print(f"\n  um HSET no AOF = {len(cmd.encode())} B de RESP para mudar 4 B de valor "
          f"({len(cmd.encode()) / 4:.0f}x só pelo formato do log)")

    c.secao("U2. Snapshot: uma alteração custa o dataset inteiro")
    r.hset(c.CHAVE, "temp", "28.4")
    io0 = c.proc_io()
    r.bgsave()
    c.esperar_bgsave(r)
    rdb = (c.REDISDATA / "dump.rdb").stat().st_size
    info = r.info("persistence")
    print(f"  BGSAVE depois de mudar 1 campo: dump.rdb = {rdb:,} B "
          f"({rdb / 4:,.0f}x os 4 B alterados)")
    dw = c.proc_io()['write_bytes'] - io0['write_bytes']
    print(f"  quem grava é o processo filho do fork; ao recolhê-lo, o kernel soma o I/O dele ao")
    print(f"  /proc/1/io do pai: Δwrite_bytes = {dw:,} B ≈ tamanho do RDB")
    m["U_rdb_write_bytes"] = dw
    print(f"  rdb_last_cow_size = {info['rdb_last_cow_size']:,} B "
          f"(páginas copiadas por copy-on-write durante o fork)")
    c.nota("""
    Com everysec, o Redis agrupa as escritas de ~1 s numa única ida ao disco: o custo físico por
    update fica pequeno. Com always, cada update força fsync de pelo menos uma página
    (4 KiB), uma amplificação de ~1000x, e a vazão despenca. O U do Redis é baixo
    porque o dado vive na RAM e o disco só recebe um log sequencial.
    """)
    m["U"] = resultados
    m["U_rdb"] = {"rdb": rdb, "cow": info["rdb_last_cow_size"]}


def leitura(r, leituras, m):
    c.secao("R. Leitura: quanto disco uma consulta toca?")
    rng = random.Random(7)
    chaves = [dados.chave(d["ts"]) for d in leituras]
    r.config_resetstat()
    io0 = c.proc_io()
    lat = []
    for _ in range(5000):
        k = rng.choice(chaves)
        t0 = time.perf_counter()
        r.hget(k, "temp")
        lat.append((time.perf_counter() - t0) * 1000)
    io1 = c.proc_io()
    cs = r.info("commandstats")["cmdstat_hget"]
    lat.sort()
    p50, p99 = statistics.median(lat), lat[int(0.99 * len(lat))]
    print(f"  5.000 HGET aleatórios em 8.760 chaves")
    print(f"  Δ read_bytes (disco) = {io1['read_bytes'] - io0['read_bytes']} B  ·  "
          f"Δ rchar = {io1['rchar'] - io0['rchar']:,} B (bytes lidos do socket)")
    print(f"  tempo no servidor (INFO commandstats) = {cs['usec_per_call']} µs/HGET")
    print(f"  ida e volta no cliente: p50 = {p50:.3f} ms · p99 = {p99:.3f} ms")
    rb = r.info("persistence")
    print("  caminho da leitura: hash da chave -> bucket do dict -> robj -> listpack (≤ 4 campos)")
    c.nota("""
    Zero bytes lidos do disco: uma leitura é uma busca num dicionário em RAM mais uma varredura
    linear de poucos bytes no listpack. O tempo de servidor é de ~1 µs; o resto é rede.
    """)
    m["R"] = {"read_bytes": io1["read_bytes"] - io0["read_bytes"], "usec_por_hget": cs["usec_per_call"],
              "p50_ms": p50, "p99_ms": p99}
    _ = rb


def triangulo(m):
    c.secao("Posição no triângulo RUM")
    M, U, R = m["M"], m["U"]["everysec"], m["R"]
    print(f"  R (leitura)  : {R['read_bytes']} B de disco por consulta, {R['usec_por_hget']} µs no servidor  -> mínimo")
    print(f"  U (escrita)  : {U['aof_por_update']:.0f} B de log sequencial por update "
          f"(everysec, {U['write_bytes_por_update']:.0f} B físicos)  -> baixo")
    print(f"  M (memória)  : {M['amp_ram']:.1f}x os bytes lógicos, e 100% do dataset precisa caber na RAM  -> alto")
    c.nota("""
    O Redis otimiza R e U e paga em M, a mesma posição que a aula atribui a ele. A conjectura
    RUM aparece no próprio Redis: o listpack economiza M (14 B/campo) trocando por R e U
    (varredura linear, realocação a cada escrita), e por isso só vale até 128 campos. Acima disso
    o hashtable compra R e U com ~4x mais memória (D1, seção 4).
    """)
    grafico(m)


def grafico(m):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    fig, ax = plt.subplots(figsize=(5.2, 4.6))
    v = {"R": (0.5, 0.866), "U": (0.0, 0.0), "M": (1.0, 0.0)}
    xs = [v["R"][0], v["U"][0], v["M"][0], v["R"][0]]
    ys = [v["R"][1], v["U"][1], v["M"][1], v["R"][1]]
    ax.plot(xs, ys, color="#555", lw=1.2)
    rot = {"R": "R — leitura", "U": "U — escrita", "M": "M — memória/espaço"}
    off = {"R": (0, 0.05), "U": (-0.02, -0.08), "M": (0.02, -0.08)}
    for k, (x, y) in v.items():
        ax.annotate(rot[k], (x, y), xytext=(x + off[k][0], y + off[k][1]), ha="center", fontsize=10)
    # Cada vértice é o overhead que o motor minimiza; o ponto fica perto do que ele otimiza.
    pts = {"Redis": ((v["R"][0] + v["U"][0]) / 2, (v["R"][1] + v["U"][1]) / 2 + 0.0),
           "PostgreSQL": (0.5, 0.64), "MongoDB": (0.72, 0.42), "Cassandra": (0.18, 0.16)}
    cores = {"Redis": "#c0392b", "PostgreSQL": "#888", "MongoDB": "#888", "Cassandra": "#888"}
    for nome, (x, y) in pts.items():
        ax.scatter([x], [y], s=70 if nome == "Redis" else 35, color=cores[nome], zorder=3)
        ax.annotate(nome, (x, y), xytext=(6, 4), textcoords="offset points", fontsize=9,
                    color=cores[nome], weight="bold" if nome == "Redis" else "normal")
    ax.text(0.5, -0.34,
            f"Redis (medido): R = {m['R']['read_bytes']} B de disco/leitura · "
            f"U = {m['U']['everysec']['aof_por_update']:.0f} B de log/update\n"
            f"M = {m['M']['amp_ram']:.1f}x os bytes lógicos, tudo em RAM\n"
            f"(demais motores: posição qualitativa da aula, não medida)",
            ha="center", fontsize=8.5, transform=ax.transData)
    ax.set_xlim(-0.15, 1.15)
    ax.set_ylim(-0.5, 1.0)
    ax.set_aspect("equal")
    ax.axis("off")
    ax.set_title("Triângulo RUM: o Redis fica no lado R–U", fontsize=11)
    fig.tight_layout()
    fig.savefig(c.OUT_DIR / "rum_redis.png", dpi=160)
    print(f"  figura salva em outputs/rum_redis.png")


def main():
    leituras, fonte = dados.leituras()
    m = {"fonte": fonte}
    with c.saida("d5_rum", "D5 — Posição RUM: medindo as amplificações de leitura, escrita e memória"):
        print(f"  Dados: {fonte}")
        r = c.cliente()
        espaco(r, leituras, m)
        escrita(r, m)
        leitura(r, leituras, m)
        triangulo(m)
    c.salvar_json("d5_metricas", m)


if __name__ == "__main__":
    import sys
    if "--figura" in sys.argv:   # redesenha a figura a partir de outputs/d5_metricas.json
        grafico(c.carregar_json("d5_metricas"))
    else:
        main()
