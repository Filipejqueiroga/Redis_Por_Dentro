"""D6 — Uma extensão: séries temporais (Redis 8, tipo time series no core).

Perguntas: onde o índice mora? Ele é atualizado junto com o dado?
Teste: grave e busque imediatamente.

Bônus: o mesmo teste no Query Engine (FT.CREATE/FT.SEARCH) sobre os HASHes.
"""

from __future__ import annotations

import datetime as dt
import time

import common as c
import dados

SERIE = "ts:A320:temp"
DIA_MS = 86_400_000


def ts_info(r, k) -> dict:
    bruto = r.execute_command("TS.INFO", k)
    return {bruto[i].decode() if isinstance(bruto[i], bytes) else bruto[i]: bruto[i + 1]
            for i in range(0, len(bruto), 2)}


def criar_e_carregar(r, leituras, m):
    c.secao("1. Criando a série e a regra de agregação (downsampling)")
    a = c.Sessao("A")
    a.cmd("TS.CREATE", SERIE, "RETENTION", 0, "DUPLICATE_POLICY", "LAST",
          "LABELS", "estacao", "A320", "grandeza", "temp", "uf", "PB")
    a.cmd("TS.CREATE", SERIE + ":max_diaria", "LABELS", "estacao", "A320",
          "grandeza", "temp_max_diaria", "uf", "PB")
    a.cmd("TS.CREATERULE", SERIE, SERIE + ":max_diaria", "AGGREGATION", "max", DIA_MS)
    a.cmd("TS.CREATE", "ts:A320:umid", "LABELS", "estacao", "A320", "grandeza", "umid", "uf", "PB")
    a.cmd("TYPE", SERIE)
    a.fechar()

    c.secao("2. Carregando 1 ano de leituras horárias (TS.MADD em lotes)")
    t0 = time.time()
    for i in range(0, len(leituras), 500):
        args = []
        for d in leituras[i:i + 500]:
            args += [SERIE, dados.ms(d["ts"]), d["temp"], "ts:A320:umid", dados.ms(d["ts"]), d["umid"]]
        r.execute_command("TS.MADD", *args)
    print(f"  {len(leituras):,} amostras x 2 séries em {(time.time() - t0) * 1000:.0f} ms")
    info = ts_info(r, SERIE)
    n = info["totalSamples"]
    mem_ts = info["memoryUsage"]
    print(f"  TS.INFO {SERIE}:")
    for k in ("totalSamples", "memoryUsage", "chunkCount", "chunkSize", "chunkType",
              "duplicatePolicy", "firstTimestamp", "lastTimestamp", "rules"):
        v = info[k]
        if isinstance(v, bytes):
            v = v.decode()
        print(f"    {k:<16} = {v}")
    bruto = n * 16  # 8 B de timestamp + 8 B de double por amostra
    print(f"\n  {n:,} amostras ocupam {mem_ts:,} B = {mem_ts / n:.2f} B/amostra "
          f"(cru seriam 16 B: timestamp int64 + double)")
    print(f"  (memoryUsage conta os chunks de 4 KiB inteiros; o último ainda tem espaço livre)")
    print(f"  compressão (delta-of-delta nos timestamps, XOR nos valores): {bruto / mem_ts:.1f}x")
    mem_umid = ts_info(r, "ts:A320:umid")["memoryUsage"]
    d5 = c.carregar_json("d5_metricas").get("M")
    if d5:
        print(f"  temp + umid de 1 ano em 2 séries = {mem_ts + mem_umid:,} B; os mesmos dados como "
              f"8.760 HASHes (D5) ocupavam {d5['ram']:,} B de RAM -> "
              f"{d5['ram'] / (mem_ts + mem_umid):.0f}x mais")
    chunks = r.execute_command("TS.INFO", SERIE, "DEBUG")
    det = {chunks[i].decode() if isinstance(chunks[i], bytes) else chunks[i]: chunks[i + 1]
           for i in range(0, len(chunks), 2)}
    print(f"\n  TS.INFO {SERIE} DEBUG -> Chunks (os 3 primeiros e o último):")
    lista = det.get("Chunks") or det.get("chunks")
    for j, ch in enumerate(lista):
        if j < 3 or j == len(lista) - 1:
            dch = {ch[i].decode() if isinstance(ch[i], bytes) else ch[i]: ch[i + 1]
                   for i in range(0, len(ch), 2)}
            ini = dt.datetime.fromtimestamp(dch["startTimestamp"] / 1000, dt.timezone.utc)
            fim = dt.datetime.fromtimestamp(dch["endTimestamp"] / 1000, dt.timezone.utc)
            print(f"    chunk {j:>2}: {ini:%Y-%m-%d %H}h -> {fim:%Y-%m-%d %H}h  "
                  f"{dch['samples']:>5} amostras  {dch['size']:>5} B  "
                  f"{float(dch['bytesPerSample']):.2f} B/amostra")
        elif j == 3:
            print("    ...")
    m["ts"] = {"amostras": n, "memoria": mem_ts, "b_por_amostra": mem_ts / n,
               "chunks": info["chunkCount"], "compressao": bruto / mem_ts}


def consultas(r, m):
    c.secao("3. Consultas sobre a série (o 'índice' é a própria ordem temporal dos chunks)")
    a = c.Sessao("A")
    t = dados.ms(dados.TS_AULA)
    a.cmd("TS.RANGE", SERIE, t - 3 * 3600_000, t)
    a.cmd("TS.RANGE", SERIE, t - 7 * DIA_MS, t, "AGGREGATION", "avg", DIA_MS,
          comentario="média diária, última semana")
    a.cmd("TS.RANGE", SERIE + ":max_diaria", t - 3 * DIA_MS, t, comentario="regra pré-calculada")
    a.cmd("TS.MRANGE", t - DIA_MS, t, "AGGREGATION", "max", DIA_MS, "FILTER", "uf=PB",
          "GROUPBY", "grandeza", "REDUCE", "max", comentario="índice de labels")
    a.cmd("TS.QUERYINDEX", "estacao=A320")
    a.fechar()


def atualizacao_imediata(r, m):
    c.secao("4. Grave e busque imediatamente (escritor A, leitor B em outra conexão)")
    a, b = c.Sessao("A"), c.Sessao("B")
    t = dados.ms(dados.TS_AULA) + 365 * DIA_MS  # um ano depois: amostras novas
    a.cmd("TS.ADD", SERIE, t, 27.9)
    b.cmd("TS.GET", SERIE, comentario="B já vê a amostra")
    b.cmd("TS.RANGE", SERIE, t, t)
    visiveis = 0
    N = 1000
    for i in range(1, N + 1):
        a.cmd("TS.ADD", SERIE, t + i * 1000, 20 + i % 10, silencioso=True)
        resp = b.cmd("TS.RANGE", SERIE, t + i * 1000, t + i * 1000, silencioso=True)
        visiveis += 1 if resp else 0
    print(f"  {N} rodadas de TS.ADD (A) seguido de TS.RANGE no mesmo timestamp (B): "
          f"{visiveis}/{N} visíveis na leitura seguinte")

    print("\n  Nova série criada com labels, consultada pelo índice de labels logo em seguida:")
    a.cmd("TS.ADD", "ts:A321:temp", t, 25.1, "LABELS", "estacao", "A321", "grandeza", "temp", "uf", "PB")
    b.cmd("TS.QUERYINDEX", "grandeza=temp", comentario="A321 já está no índice")

    c.secao("5. A regra de agregação só escreve quando o bucket fecha")
    dia = (t // DIA_MS + 2) * DIA_MS   # um dia novo, sem amostras
    a.cmd("TS.ADD", SERIE, dia + 10 * 3600_000, 31.0, comentario="10h do dia novo")
    a.cmd("TS.ADD", SERIE, dia + 14 * 3600_000, 33.5, comentario="14h do dia novo")
    b.cmd("TS.RANGE", SERIE + ":max_diaria", dia, dia, comentario="bucket do dia ainda aberto")
    a.cmd("TS.ADD", SERIE, dia + DIA_MS + 3600_000, 26.0, comentario="1ª amostra do dia seguinte")
    b.cmd("TS.RANGE", SERIE + ":max_diaria", dia, dia, comentario="agora o máximo aparece")
    c.nota("""
    A série bruta e o índice de labels são atualizados de forma síncrona, dentro do próprio
    comando de escrita (o atendente único não responde antes de terminar). A série compactada
    também é escrita pela thread principal, mas só quando o bucket de 24 h fecha.
    """)
    a.fechar(), b.fechar()
    m["imediato"] = {"visiveis": visiveis, "n": N}


def politicas(r, m):
    c.secao("6. 27.9 e 28.4 no mesmo timestamp: DUPLICATE_POLICY em vez de versões")
    a = c.Sessao("A")
    t = dados.ms(dados.TS_AULA)
    res = {}
    for pol in ("BLOCK", "LAST", "MAX", "MIN", "FIRST"):
        k = f"ts:dup:{pol.lower()}"
        a.cmd("TS.CREATE", k, "DUPLICATE_POLICY", pol, silencioso=True)
        a.cmd("TS.ADD", k, t, 27.9, silencioso=True)
        print(f"  [{pol}]")
        a.cmd("TS.ADD", k, t, 28.4)
        g = a.cmd("TS.GET", k)
        res[pol] = g[1].decode() if isinstance(g[1], bytes) else str(g[1])
    a.fechar()
    c.nota("""
    Também aqui não há versões: a amostra é substituída (ou a escrita recusada) dentro do chunk.
    """)
    m["duplicate_policy"] = res


def onde_mora(r, m):
    c.secao("7. Onde mora o 'índice'")
    total = r.info("memory")["used_memory"]
    print(f"  MEMORY USAGE {SERIE} = {r.memory_usage(SERIE):,} B · used_memory total = {total:,} B")
    print(f"  INFO keyspace = {r.info('keyspace')['db0']}")
    time.sleep(1.2)
    cmds = c.comandos_resp(c.arquivo_incr().read_bytes())
    tipos = {}
    for x in cmds:
        tipos[x[0].decode().upper()] = tipos.get(x[0].decode().upper(), 0) + 1
    print(f"  comandos no incr.aof desta demonstração: {tipos}")
    r.bgrewriteaof()
    c.esperar_rewrite(r)
    base = c.arquivo_base().read_bytes()
    k = SERIE.encode()
    off = next(i for i in range(len(base)) if base.startswith(k, i)
               and base[i - 1] == len(k) and base[i - 2] == 7)
    print(f"  após BGREWRITEAOF (base.rdb = {len(base):,} B) a chave {SERIE} está no offset {off}:")
    print(c.hexdump(base[off - 2:off + len(k) + 12], base=off - 2))
    print(f"  byte de tipo = {base[off - 2]} (RDB_TYPE_MODULE_2) + id de 64 bits do módulo: "
          f"o RDB delega a serialização ao módulo de time series (chunks já comprimidos)")
    c.nota("""
    Não existe um índice separado do dado. A série É a estrutura de acesso: uma lista ordenada
    de chunks comprimidos na RAM, dentro do valor da chave. Busca por tempo = localizar o chunk e
    descomprimir. As labels ficam num índice invertido em memória do módulo (label=valor -> chaves),
    mantido a cada TS.CREATE/TS.ADD com LABELS. No disco, só o AOF (comandos TS.*) e o RDB.
    """)


def bonus_busca(r, leituras, m):
    c.secao("Bônus. Query Engine: índice secundário sobre os HASHes (seção 09)")
    r.flushall()
    p = r.pipeline(transaction=False)
    for d in leituras:
        p.hset(dados.chave(d["ts"]), mapping=dados.campos(d))
    p.execute()
    a, b = c.Sessao("A"), c.Sessao("B")
    a.cmd("FT.CREATE", "idx:leituras", "ON", "HASH", "PREFIX", 1, "inmet:", "SCHEMA",
          "estacao", "TAG", "temp", "NUMERIC", "SORTABLE", "umid", "NUMERIC")
    t0 = time.time()
    while True:
        info = r.execute_command("FT.INFO", "idx:leituras")
        d = {info[i].decode() if isinstance(info[i], bytes) else info[i]: info[i + 1]
             for i in range(0, len(info), 2)}
        if str(d.get("indexing", b"0")) in ("0", "b'0'") or time.time() - t0 > 20:
            break
        time.sleep(0.1)
    print(f"  indexação inicial (varredura em background das {len(leituras):,} chaves): "
          f"{(time.time() - t0) * 1000:.0f} ms, num_docs = {d['num_docs']}")
    b.cmd("FT.SEARCH", "idx:leituras", "@temp:[30.5 +inf]", "SORTBY", "temp", "DESC",
          "LIMIT", 0, 2, "RETURN", 2, "ts", "temp", comentario="as 2 horas mais quentes")
    a.cmd("HSET", "inmet:A320:2027-01-01T15", "estacao", "A320", "ts", "2027-01-01T15:00",
          "temp", "41.7", "umid", "30")
    b.cmd("FT.SEARCH", "idx:leituras", "@temp:[41 +inf]", "RETURN", 1, "temp",
          comentario="achou logo após o HSET")
    a.cmd("HDEL", "inmet:A320:2027-01-01T15", "temp")
    b.cmd("FT.SEARCH", "idx:leituras", "@temp:[41 +inf]", comentario="e some logo após o HDEL")
    mem_idx = d.get("inverted_sz_mb")
    print(f"  FT.INFO: inverted_sz_mb = {mem_idx}, total_index_memory_sz_mb = "
          f"{d.get('total_index_memory_sz_mb')}")
    c.nota("""
    O índice do Query Engine também mora na RAM, fora do keyspace, e é atualizado de forma síncrona
    a cada HSET/HDEL de chaves com o prefixo. Só a carga inicial de chaves já existentes é feita
    em background. Em cluster, cada shard indexa apenas as suas chaves.
    """)
    a.fechar(), b.fechar()


def main():
    leituras, fonte = dados.leituras()
    m = {}
    with c.saida("d6_extensao", "D6 — Extensão: séries temporais (e bônus: Query Engine)"):
        print(f"  Dados: {fonte}")
        r = c.cliente()
        r.flushall()
        r.bgrewriteaof()
        c.esperar_rewrite(r)
        criar_e_carregar(r, leituras, m)
        consultas(r, m)
        atualizacao_imediata(r, m)
        politicas(r, m)
        onde_mora(r, m)
        bonus_busca(r, leituras, m)
    c.salvar_json("d6_metricas", m)


if __name__ == "__main__":
    main()
