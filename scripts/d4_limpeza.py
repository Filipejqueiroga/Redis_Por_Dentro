"""D4 — Limpeza.

Pergunta: quem remove o que ficou velho (VACUUM, eviction, compactação, nada)?
Mostre o "antes" e o "depois" com números.

No Redis não há versões mortas, então não há VACUUM. A limpeza tem quatro faces:
1. sobrescrita: in place, sem lixo;
2. expiração (TTL): remoção preguiçosa (no acesso) + ciclo ativo (serverCron);
3. eviction: quando bate maxmemory, a política (LRU/LFU aproximados) escolhe vítimas;
4. reescrita do AOF: o log de comandos é compactado numa foto do estado atual.
"""

from __future__ import annotations

import random
import time

import common as c
import dados


def mem(r) -> dict:
    i = r.info("memory")
    return {k: i[k] for k in ("used_memory", "used_memory_rss", "mem_fragmentation_ratio",
                              "lazyfree_pending_objects")}


def carregar(r, leituras, prefixo="inmet:A320", ex: int | None = None, n=None):
    p = r.pipeline(transaction=False)
    for d in leituras[:n]:
        k = dados.chave(d["ts"]).replace("inmet:A320", prefixo)
        p.hset(k, mapping=dados.campos(d))
        if ex:
            p.pexpire(k, ex)
    p.execute()


def sobrescrita(r, metricas):
    c.secao("1. Sobrescrita: 10.000 updates na mesma chave não deixam lixo")
    r.hset(c.CHAVE, mapping={"estacao": "A320", "ts": "2026-11-12T10:00", "temp": "27.9"})
    m0, u0 = r.memory_usage(c.CHAVE), mem(r)["used_memory"]
    p = r.pipeline(transaction=False)
    for i in range(10_000):
        p.hset(c.CHAVE, "temp", f"{27 + (i % 20) / 10:.1f}")
    p.execute()
    m1, u1 = r.memory_usage(c.CHAVE), mem(r)["used_memory"]
    print(f"  {'':<24}{'MEMORY USAGE da chave':>24}{'used_memory':>16}")
    print(f"  {'antes':<24}{m0:>24,}{u0:>16,}")
    print(f"  {'depois de 10.000 HSET':<24}{m1:>24,}{u1:>16,}")
    c.nota("O valor é trocado no lugar; nada acumula na memória (compare com dead tuples no PostgreSQL).")
    metricas["sobrescrita"] = {"chave_antes": m0, "chave_depois": m1, "used_antes": u0, "used_depois": u1}


def expiracao(r, leituras, metricas):
    c.secao("2. Expiração: 8.760 leituras com TTL de 3 s, sem ninguém acessá-las")
    base = mem(r)["used_memory"]
    e0 = r.info("stats")["expired_keys"]
    carregar(r, leituras, prefixo="cache:A320", ex=3000)
    print(f"  {'t (s)':>6} {'chaves':>8} {'com TTL':>8} {'expired_keys':>13} {'used_memory':>13} {'acima da base':>14}")
    serie = []
    t0 = time.time()
    while True:
        t = time.time() - t0
        ks = r.info("keyspace").get("db0", {"keys": 0, "expires": 0})
        exp = r.info("stats")["expired_keys"] - e0
        um = mem(r)["used_memory"]
        serie.append({"t": round(t, 1), "chaves": ks["keys"], "expires": ks["expires"],
                      "expired_keys": exp, "used_memory": um})
        print(f"  {t:>6.1f} {ks['keys']:>8,} {ks['expires']:>8,} {exp:>13,} {um:>13,} {um - base:>14,}")
        if (ks["expires"] == 0 and t > 3) or t > 12:
            break
        time.sleep(0.5)
    st = r.info("stats")
    print(f"  expire_cycle_cpu_milliseconds = {st['expire_cycle_cpu_milliseconds']} "
          f"(CPU gasta pelo ciclo ativo de expiração)")

    c.secao("2b. Expiração preguiçosa: a chave vencida morre quando alguém a toca")
    r.execute_command("DEBUG", "SET-ACTIVE-EXPIRE", 0)
    r.set("cache:preguicosa", "27.9", px=200)
    time.sleep(0.5)
    ks = r.info("keyspace")["db0"]
    print(f"  ciclo ativo desligado (DEBUG SET-ACTIVE-EXPIRE 0); TTL de 200 ms, esperamos 500 ms")
    print(f"  INFO keyspace ainda conta: keys={ks['keys']}, expires={ks['expires']}")
    e0 = r.info("stats")["expired_keys"]
    print(f"  GET cache:preguicosa -> {r.get('cache:preguicosa')!r}  "
          f"(expired_keys +{r.info('stats')['expired_keys'] - e0} no próprio acesso)")
    print(f"  INFO keyspace agora: {r.info('keyspace').get('db0', 'vazio')}")
    r.execute_command("DEBUG", "SET-ACTIVE-EXPIRE", 1)
    metricas["expiracao"] = serie


def eviction(r, leituras, metricas):
    c.secao("3. Eviction: maxmemory + allkeys-lru")
    r.flushall()
    base = mem(r)["used_memory"]
    limite = base + 2 * 1024 * 1024
    r.config_set("maxmemory", limite)
    r.config_set("maxmemory-policy", "allkeys-lru")
    print(f"  CONFIG SET maxmemory {limite:,} (base {base:,} + 2 MiB) · policy allkeys-lru")
    print(f"  maxmemory-samples = {r.config_get('maxmemory-samples')['maxmemory-samples']} "
          f"(LRU aproximado: compara 5 chaves sorteadas, não todas)")

    # 1) primeiro mês de leituras: 744 chaves "quentes", que serão lidas sem parar
    quentes = [dados.chave(d["ts"]) for d in leituras[:744]]
    carregar(r, leituras, n=744)
    ev0 = r.info("stats")["evicted_keys"]
    print(f"\n  {'inseridas':>10} {'DBSIZE':>8} {'evicted_keys':>13} {'used_memory':>12} {'quentes vivas':>14}")
    inseridas = 744
    rng = random.Random(1)
    serie = []
    for rodada in range(12):
        # lê as quentes (atualiza o relógio LRU delas) e insere 3.000 frias
        p = r.pipeline(transaction=False)
        for k in quentes:
            p.hget(k, "temp")
        p.execute()
        p = r.pipeline(transaction=False)
        for i in range(3000):
            d = leituras[rng.randrange(len(leituras))]
            p.hset(f"frio:{rodada}:{i}", mapping=dados.campos(d))
        p.execute()
        inseridas += 3000
        vivas = sum(r.exists(k) for k in quentes)
        st = r.info("stats")["evicted_keys"] - ev0
        um = mem(r)["used_memory"]
        serie.append({"inseridas": inseridas, "dbsize": r.dbsize(), "evicted": st,
                      "used_memory": um, "quentes_vivas": vivas})
        if rodada % 2 == 1 or rodada == 0:
            print(f"  {inseridas:>10,} {r.dbsize():>8,} {st:>13,} {um:>12,} {vivas:>10}/744")
    frias_vivas = r.dbsize() - vivas
    frias_total = inseridas - 744
    print(f"\n  sobreviventes: quentes {vivas / 744:.0%} · frias {frias_vivas / frias_total:.0%}")
    c.nota("""
    used_memory fica colado em maxmemory: antes de cada comando de escrita o Redis despeja
    chaves até voltar ao limite (pode ultrapassá-lo por alguns bytes entre dois comandos).
    As chaves lidas com frequência quase sempre sobrevivem (LRU aproximado por amostragem).
    """)

    c.secao("3b. Mesma pressão de memória com maxmemory-policy noeviction")
    r.config_set("maxmemory-policy", "noeviction")
    aceitas = 0
    erro = None
    for i in range(50_000):
        try:
            r.hset(f"mais:{i}", mapping=dados.campos(leituras[i % len(leituras)]))
            aceitas += 1
        except Exception as e:  # noqa: BLE001
            erro = e
            break
    print(f"  HSET aceitos antes do primeiro erro: {aceitas} "
          f"(used_memory = {mem(r)['used_memory']:,} ≥ maxmemory = {limite:,})")
    print(f"  HSET mais:{aceitas} ... -> (error) {erro}")
    print(f"  GET continua funcionando: HGET {quentes[0]} temp -> {r.hget(quentes[0], 'temp')!r}")
    r.config_set("maxmemory", 0)
    r.config_set("maxmemory-policy", "noeviction")
    metricas["eviction"] = serie
    metricas["eviction_resumo"] = {"maxmemory": limite, "quentes": vivas / 744,
                                   "frias": frias_vivas / frias_total}


def remocao(r, metricas):
    c.secao("4. Apagar um objeto grande: UNLINK devolve a memória em segundo plano")
    r.flushall()
    p = r.pipeline(transaction=False)
    for i in range(0, 200_000, 1000):
        p.hset("historico:A320", mapping={f"{j}": "27.9" for j in range(i, i + 1000)})
    p.execute()
    m0 = mem(r)
    print(f"  HASH historico:A320 com {r.hlen('historico:A320'):,} campos ({r.object('encoding', 'historico:A320')})")
    t0 = time.time()
    r.unlink("historico:A320")
    dt_ms = (time.time() - t0) * 1000
    m1 = mem(r)
    time.sleep(0.5)
    m2 = mem(r)
    print(f"  {'':<30}{'used_memory':>14}{'rss':>14}{'frag. ratio':>12}")
    print(f"  {'antes':<30}{m0['used_memory']:>14,}{m0['used_memory_rss']:>14,}{m0['mem_fragmentation_ratio']:>12}")
    print(f"  {'logo após UNLINK':<30}{m1['used_memory']:>14,}{m1['used_memory_rss']:>14,}{m1['mem_fragmentation_ratio']:>12}")
    print(f"  {'0,5 s depois':<30}{m2['used_memory']:>14,}{m2['used_memory_rss']:>14,}{m2['mem_fragmentation_ratio']:>12}")
    r.execute_command("MEMORY", "PURGE")
    time.sleep(0.3)
    m3 = mem(r)
    print(f"  {'após MEMORY PURGE':<30}{m3['used_memory']:>14,}{m3['used_memory_rss']:>14,}{m3['mem_fragmentation_ratio']:>12}")
    print(f"  UNLINK respondeu em {dt_ms:.2f} ms (a liberação roda na thread lazyfree)")
    c.nota("""
    UNLINK só desliga a chave do dicionário e responde; a memória é liberada pela thread
    lazyfree logo depois (used_memory cai em menos de 0,5 s). O RSS (visão do SO) só cai
    quando o alocador jemalloc devolve as páginas (MEMORY PURGE); enquanto isso a diferença
    aparece em mem_fragmentation_ratio.
    """)
    metricas["unlink"] = {"antes": m0, "apos": m1, "apos_05s": m2, "apos_purge": m3}


def rewrite_aof(r, metricas):
    c.secao("5. A 'compactação' do Redis: reescrita do AOF (BGREWRITEAOF)")
    r.flushall()
    r.bgrewriteaof()
    c.esperar_rewrite(r)
    r.hset(c.CHAVE, mapping={"estacao": "A320", "ts": "2026-11-12T10:00", "temp": "27.9"})
    p = r.pipeline(transaction=False)
    for i in range(20_000):
        p.hset(c.CHAVE, "temp", f"{27 + (i % 20) / 10:.1f}")
    p.execute()
    time.sleep(1.2)
    antes = c.mostrar_aof(titulo="antes: 1 chave, 20.001 comandos no log")
    info = r.info("persistence")
    print(f"  aof_current_size = {info['aof_current_size']:,} · aof_base_size = {info['aof_base_size']:,}")
    t0 = time.time()
    r.bgrewriteaof()
    c.esperar_rewrite(r)
    depois = c.mostrar_aof(titulo=f"depois do BGREWRITEAOF ({(time.time() - t0) * 1000:.0f} ms, "
                                  f"processo filho via fork):")
    info = r.info("persistence")
    print(f"  aof_last_bgrewrite_status = {info['aof_last_bgrewrite_status']} · "
          f"aof_last_cow_size = {info['aof_last_cow_size']:,} B")
    print(f"  redução: {antes:,} B -> {depois:,} B ({antes / max(depois, 1):,.0f}x menor)")
    c.nota("""
    O log de comandos cresce a cada escrita, mesmo quando a chave é a mesma. A reescrita
    gera uma nova base (RDB do estado atual) e um incr vazio, e o manifesto troca de geração.
    É a única "limpeza de disco" do Redis, aqui disparada à mão (auto-aof-rewrite-percentage 0).
    """)
    metricas["aof_rewrite"] = {"antes": antes, "depois": depois}


def main():
    leituras, _ = dados.leituras()
    metricas = {}
    with c.saida("d4_limpeza", "D4 — Limpeza: sobrescrita, expiração, eviction e reescrita do AOF"):
        r = c.cliente()
        r.flushall()
        sobrescrita(r, metricas)
        expiracao(r, leituras, metricas)
        eviction(r, leituras, metricas)
        remocao(r, metricas)
        rewrite_aof(r, metricas)
    c.salvar_json("d4_metricas", metricas)


if __name__ == "__main__":
    main()
