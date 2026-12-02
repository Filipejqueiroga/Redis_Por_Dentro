"""D2 — Escrita e durabilidade.

Pergunta: qual log protege a escrita? Mostre o log crescendo, derrube o
processo (kill -9) e mostre a recuperação.

Parte A: servidor com AOF (appendfsync everysec).
Parte B: AOF truncado no meio de um comando (escrita rasgada) e o reparo.
Parte C: contraste com um servidor só com RDB (snapshot), que perde tudo o
         que veio depois da última "foto".
"""

from __future__ import annotations

import time

import common as c
import dados


def lote(r, leituras, ini, fim):
    p = r.pipeline(transaction=False)
    for d in leituras[ini:fim]:
        p.hset(dados.chave(d["ts"]), mapping=dados.campos(d))
    p.execute()


def parte_a(leituras, metricas):
    r = c.cliente()
    c.secao("A1. Configuração de durabilidade do servidor principal")
    for k in ("appendonly", "appendfsync", "aof-use-rdb-preamble", "save"):
        print(f"  {k:<22} = {r.config_get(k)[k]!r}")
    r.flushall()
    r.bgrewriteaof()
    c.esperar_rewrite(r)
    print("\n  Ponto de partida (FLUSHALL + BGREWRITEAOF):")
    c.mostrar_aof()
    print("\n  appendonly.aof.manifest:")
    for linha in c.manifesto().splitlines():
        print(f"    {linha}")

    c.secao("A2. O log crescendo: 3 lotes de 2.000 leituras horárias (HSET)")
    print(f"  {'lote':<6} {'chaves':>8} {'incr.aof (B)':>14} {'aof_current_size':>17} {'B por HSET':>11}")
    anterior = c.arquivo_incr().stat().st_size
    for n in range(3):
        lote(r, leituras, n * 2000, (n + 1) * 2000)
        time.sleep(1.2)   # deixa o fsync de 1 s acontecer
        tam = c.arquivo_incr().stat().st_size
        info = r.info("persistence")
        print(f"  {n + 1:<6} {r.dbsize():>8,} {tam:>14,} {info['aof_current_size']:>17,} "
              f"{(tam - anterior) / 2000:>11.1f}")
        anterior = tam
    ultimo = c.comandos_resp(c.arquivo_incr().read_bytes())[-1]
    print("  último comando no fim do incr.aof: " + " ".join(x.decode() for x in ultimo))

    c.secao("A3. kill -9 logo depois de uma escrita confirmada")
    r.set("marcador:ultima_escrita", "gravado-imediatamente-antes-do-kill")
    for i in range(500):    # rajada final, sem pausa antes do kill
        r.hset(f"rajada:{i}", mapping={"temp": "28.4"})
    antes = r.dbsize()
    t_ack = time.time()
    estado = c.matar_9(c.REDIS_CONTAINER)
    print(f"  DBSIZE antes do kill = {antes:,} (inclui uma rajada de 500 HSET e um marcador)")
    print(f"  docker kill -s SIGKILL {c.REDIS_CONTAINER} concluído "
          f"{(time.time() - t_ack) * 1000:.0f} ms depois da última resposta "
          f"(dentro da janela de 1 s do fsync)")
    print(f"  estado do contêiner: {estado['status']}, exit code {estado['exit_code']} "
          f"(137 = 128 + 9, morto por SIGKILL)")
    c.mostrar_aof(titulo="appendonlydir/ com o servidor morto:")

    desde = c.iniciar(c.REDIS_CONTAINER, c.REDIS_HOST)
    r = c.cliente()
    print("\n  Servidor reiniciado. Log de inicialização (recuperação):")
    for linha in c.logs_desde(c.REDIS_CONTAINER, desde):
        if "Module" in linha:
            continue
        if any(p in linha for p in ("AOF", "RDB", "DB loaded", "Ready", "load", "Reading")):
            print(f"    {linha.split(' * ')[-1] if ' * ' in linha else linha}")
    depois = r.dbsize()
    marcador = r.get("marcador:ultima_escrita")
    print(f"\n  DBSIZE depois = {depois:,}  ·  perdidas = {antes - depois}")
    print(f"  GET marcador:ultima_escrita -> {marcador!r}")
    k = dados.chave(leituras[5999]["ts"])
    print(f"  HGET {k} temp -> {r.hget(k, 'temp')!r} (esperado {leituras[5999]['temp']})")
    c.nota("""
    Nenhuma escrita confirmada foi perdida. Com appendfsync everysec o Redis chama write()
    no AOF antes de responder ao cliente (beforeSleep), e só o fsync() é feito a cada 1 s.
    Um kill -9 mata o processo, mas os bytes já estão no page cache do kernel.
    A janela de até ~1 s de perda vale para queda do SO ou de energia, não para kill -9.
    """)
    metricas["kill9_aof"] = {"antes": antes, "depois": depois, "perdidas": antes - depois}


def parte_b(metricas):
    r = c.cliente()
    c.secao("B1. Escrita rasgada: AOF cortado no meio do último comando")
    r.set("ultimo:comando", "este SET vai ser cortado ao meio")
    antes = r.dbsize()
    time.sleep(1.2)
    c.matar_9(c.REDIS_CONTAINER)
    vol = c.volume_de(c.REDIS_CONTAINER)
    incr = c.arquivo_incr().name
    out = c.rodar_temporario(vol, f"ls -l /data/appendonlydir/{incr} | awk '{{print $5}}'; "
                                  f"truncate -s -20 /data/appendonlydir/{incr}; "
                                  f"ls -l /data/appendonlydir/{incr} | awk '{{print $5}}'")
    t0, t1 = out.split()
    print(f"  servidor morto; {incr}: {int(t0):,} B -> truncate -s -20 -> {int(t1):,} B")
    print("  redis-check-aof (sem --fix) com o servidor parado:")
    out = c.rodar_temporario(vol, "cd /data/appendonlydir && "
                                  "redis-check-aof appendonly.aof.manifest 2>&1; echo exit=$?")
    for linha in out.strip().splitlines()[-6:]:
        print(f"    {linha}")

    desde = c.iniciar(c.REDIS_CONTAINER, c.REDIS_HOST)
    r = c.cliente()
    print("  ao subir (aof-load-truncated yes, o padrão):")
    for linha in c.logs_desde(c.REDIS_CONTAINER, desde):
        if any(p in linha for p in ("truncat", "short read", "AOF", "DB loaded", "Warning")):
            print(f"    {linha.split(' # ')[-1].split(' * ')[-1]}")
    depois = r.dbsize()
    print(f"  DBSIZE: {antes:,} antes -> {depois:,} depois; "
          f"GET ultimo:comando -> {r.get('ultimo:comando')!r}")
    c.nota("""
    O Redis descarta só o comando incompleto no fim do log e carrega o resto. Um comando
    no AOF é a unidade atômica de recuperação: entra inteiro ou não entra.
    """)
    metricas["aof_truncado"] = {"antes": antes, "depois": depois}


def parte_c(leituras, metricas):
    r = c.cliente(c.REDIS_RDB_HOST)
    c.secao("C1. Contraste: servidor só com RDB (appendonly no)")
    for k in ("appendonly", "save"):
        print(f"  {k:<10} = {r.config_get(k)[k]!r}")
    r.flushall()
    lote(r, leituras, 0, 5000)
    t0 = time.time()
    r.save()
    rdb = (c.REDISDATA_RDB / "dump.rdb").stat().st_size
    print(f"  5.000 leituras + SAVE (a 'foto'): dump.rdb = {rdb:,} B em {(time.time() - t0) * 1000:.0f} ms")
    lote(r, leituras, 5000, 8000)
    antes = r.dbsize()
    print(f"  mais 3.000 leituras depois da foto -> DBSIZE = {antes:,}")
    estado = c.matar_9(c.REDIS_RDB_CONTAINER)
    print(f"  kill -9 -> {estado['status']} (exit {estado['exit_code']})")
    desde = c.iniciar(c.REDIS_RDB_CONTAINER, c.REDIS_RDB_HOST)
    r = c.cliente(c.REDIS_RDB_HOST)
    for linha in c.logs_desde(c.REDIS_RDB_CONTAINER, desde):
        if "DB loaded" in linha or "Loading RDB" in linha:
            print(f"    {linha.split(' * ')[-1]}")
    depois = r.dbsize()
    print(f"  DBSIZE depois = {depois:,}  ·  perdidas = {antes - depois:,}")
    c.nota("""
    Sem AOF, a durabilidade é a da última foto: tudo o que mudou depois do SAVE se perdeu.
    """)
    metricas["kill9_rdb"] = {"antes": antes, "depois": depois, "perdidas": antes - depois}


def main():
    leituras, fonte = dados.leituras()
    metricas = {}
    with c.saida("d2_durabilidade", "D2 — Escrita e durabilidade: AOF, kill -9 e recuperação"):
        print(f"  Dados: {fonte}")
        parte_a(leituras, metricas)
        parte_b(metricas)
        parte_c(leituras, metricas)
    c.salvar_json("d2_metricas", metricas)


if __name__ == "__main__":
    main()
