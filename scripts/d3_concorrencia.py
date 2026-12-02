"""D3 — Concorrência e versões.

Pergunta: reproduza o cenário das sessões A e B (27.9 -> 28.4): o que B vê,
onde fica a versão antiga, o que acontece com dois escritores.

No Redis não há MVCC: há um único "atendente" (a thread principal) que executa
um comando por vez. O que substitui o MVCC é a atomicidade de cada comando, de
MULTI/EXEC e de scripts Lua, mais o controle otimista com WATCH.
"""

from __future__ import annotations

import threading
import time

import common as c


def preparar(a: c.Sessao):
    a.cmd("HSET", c.CHAVE, "estacao", "A320", "ts", "2026-11-12T10:00", "temp", "27.9")


def cenario_1():
    c.secao("1. Sessões A e B, A atualiza dentro de MULTI/EXEC")
    a, b = c.Sessao("A"), c.Sessao("B")
    preparar(a)
    a.cmd("OBJECT", "ENCODING", c.CHAVE)
    a.cmd("MULTI")
    a.cmd("HSET", c.CHAVE, "temp", "28.4", comentario="só enfileirado na conexão de A")
    b.cmd("HGET", c.CHAVE, "temp", comentario="nada foi aplicado ainda")
    a.cmd("EXEC", comentario="0 = campo existente sobrescrito")
    b.cmd("HGET", c.CHAVE, "temp", comentario="B vê o valor novo na hora")
    a.fechar(), b.fechar()


def cenario_2():
    c.secao("2. Dois escritores com WATCH (controle otimista)")
    a, b = c.Sessao("A"), c.Sessao("B")
    preparar(a)
    b.cmd("WATCH", c.CHAVE, comentario="'me avise se alguém mexer'")
    b.cmd("HGET", c.CHAVE, "temp")
    a.cmd("HSET", c.CHAVE, "temp", "28.4", comentario="A escreve no meio")
    b.cmd("MULTI")
    b.cmd("HSET", c.CHAVE, "temp", "30.0", comentario="B tenta sobrescrever")
    b.cmd("EXEC", comentario="transação de B descartada")
    b.cmd("HGET", c.CHAVE, "temp", comentario="B relê e decide de novo")
    a.fechar(), b.fechar()


def cenario_3():
    c.secao("3. Dois escritores sem WATCH: vale o último (lost update)")
    a, b = c.Sessao("A"), c.Sessao("B")
    preparar(a)
    a.cmd("HGET", c.CHAVE, "temp", comentario="A lê 27.9")
    b.cmd("HGET", c.CHAVE, "temp", comentario="B também lê 27.9")
    a.cmd("HSET", c.CHAVE, "temp", "28.4", comentario="A corrige para 28.4")
    b.cmd("HSET", c.CHAVE, "temp", "30.0", comentario="B grava sem saber de A")
    a.cmd("HGET", c.CHAVE, "temp", comentario="a correção de A sumiu")
    a.fechar(), b.fechar()


def cenario_4(metricas):
    c.secao("4. Corrida de leitura-modificação-escrita com 2 clientes reais (threads)")
    r = c.cliente()
    N = 2000

    def rmw():
        cli = c.cliente()
        for _ in range(N):
            v = int(cli.hget("contador:leituras", "n"))
            cli.hset("contador:leituras", "n", v + 1)

    def atomico():
        cli = c.cliente()
        for _ in range(N):
            cli.hincrby("contador:leituras", "n", 1)

    resultados = {}
    for nome, fn in (("HGET + HSET (no cliente)", rmw), ("HINCRBY (no servidor)", atomico)):
        r.hset("contador:leituras", "n", 0)
        ts = [threading.Thread(target=fn) for _ in range(2)]
        t0 = time.time()
        [t.start() for t in ts]
        [t.join() for t in ts]
        final = int(r.hget("contador:leituras", "n"))
        resultados[nome] = final
        print(f"  {nome:<26} 2 clientes x {N} incrementos -> n = {final:>5} "
              f"(esperado {2 * N}, perdidos {2 * N - final}) em {time.time() - t0:.2f} s")
    c.nota("""
    Cada comando é atômico, mas a sequência HGET -> (cliente soma) -> HSET não é:
    o atendente intercala comandos de clientes diferentes. A solução no Redis não é
    um lock nem uma versão, e sim mandar a operação inteira para o servidor
    (HINCRBY, MULTI/EXEC com WATCH, script Lua ou Function).
    """)
    metricas["corrida"] = resultados


def cenario_5(metricas):
    c.secao("5. O atendente único: um comando lento bloqueia todos os clientes")
    r = c.cliente()
    r.slowlog_reset()
    # Laço puro em Lua. (TIME não serve: dentro de um script o relógio fica congelado.)
    script = "local i = 0; while i < tonumber(ARGV[1]) do i = i + 1 end; return i"
    t0 = time.time()
    r.eval(script, 0, 5_000_000)
    voltas = int(5_000_000 * 1.5 / max(time.time() - t0, 1e-3))
    r.slowlog_reset()
    lat = {}

    def lento():
        cli = c.cliente()
        lat["voltas"] = cli.eval(script, 0, voltas)

    def ping():
        cli = c.cliente()
        time.sleep(0.2)
        t0 = time.time()
        cli.ping()
        lat["ping_durante"] = (time.time() - t0) * 1000

    t0 = time.time()
    r.ping()
    lat["ping_normal"] = (time.time() - t0) * 1000
    ta, tb = threading.Thread(target=lento), threading.Thread(target=ping)
    ta.start(), tb.start()
    ta.join(), tb.join()
    print(f"  PING sozinho ............................. {lat['ping_normal']:8.2f} ms")
    print(f"  PING de B enquanto A roda um script de ~1,5 s {lat['ping_durante']:8.2f} ms")
    lento_log = r.slowlog_get(1)[0]
    cmd = lento_log["command"]
    cmd = cmd.decode() if isinstance(cmd, bytes) else cmd
    print(f"  SLOWLOG GET 1 -> {lento_log['duration'] / 1000:.0f} ms: {cmd[:60]}...")
    c.nota("""
    B não conseguiu nem um PING enquanto o script de A rodava: um só atendente executa
    os comandos. Por isso KEYS *, scripts longos ou HGETALL de hashes enormes travam
    o servidor inteiro. Em troca, não há locks nem versões, e cada comando é atômico.
    """)
    metricas["bloqueio"] = lat


def onde_esta_a_versao_antiga(metricas):
    c.secao("6. Onde está a versão antiga (27.9)?")
    r = c.cliente()
    rb = c.cliente(raw=True)
    a = c.Sessao("A")
    r.bgrewriteaof()
    c.esperar_rewrite(r)
    a.cmd("HSET", c.CHAVE, "estacao", "A320", "ts", "2026-11-12T10:00", "temp", "27.9")
    a.cmd("HSET", c.CHAVE, "temp", "28.4")
    b = c.Sessao("B")
    b.cmd("WATCH", c.CHAVE, silencioso=True)
    a.cmd("HSET", c.CHAVE, "umid", "81")
    b.cmd("MULTI", silencioso=True)
    b.cmd("HSET", c.CHAVE, "temp", "30.0", silencioso=True)
    b.cmd("EXEC", silencioso=True)
    print("  (B tentou HSET temp 30.0 com WATCH e EXEC abortado, fora da tela)")

    payload = rb.dump(c.CHAVE)
    print(f"\n  Na memória: DUMP da chave contém '27.9'? {b'27.9' in payload}; "
          f"contém '28.4'? {b'28.4' in payload}")
    print("  Só existe uma versão do valor, mutada no próprio listpack.")
    time.sleep(1.2)
    incr = c.arquivo_incr()
    cmds = [x for x in c.comandos_resp(incr.read_bytes())
            if len(x) > 1 and x[1] == c.CHAVE.encode() or x[0] in (b"MULTI", b"EXEC")]
    print(f"\n  No disco, {incr.name} (o que o log tem sobre a chave):")
    for x in cmds:
        print("    " + " ".join(p.decode() for p in x))
    print("  O EXEC abortado de B (30.0) não aparece: só entra no log o que foi aplicado.")
    print("  O 27.9 aparece apenas como o comando que o criou, que nenhuma consulta lê.")

    antes = c.mostrar_aof(titulo="appendonlydir/ antes do BGREWRITEAOF:")
    r.bgrewriteaof()
    c.esperar_rewrite(r)
    depois = c.mostrar_aof(titulo="appendonlydir/ depois do BGREWRITEAOF:")
    base = c.arquivo_base().read_bytes()
    print(f"  base.rdb nova contém '27.9'? {b'27.9' in base}; contém '28.4'? {b'28.4' in base}")
    c.nota("""
    Depois da reescrita o histórico desaparece do disco também: o base.rdb é a foto do
    estado atual. Não existe versão antiga para limpar (não há VACUUM), porque ela nunca
    foi guardada. O "snapshot" que B teria no PostgreSQL ou no MongoDB não existe aqui:
    cada leitura vê o quadro branco naquele instante.
    """)
    metricas["aof_rewrite"] = {"antes": antes, "depois": depois}
    a.fechar(), b.fechar()


def main():
    metricas = {}
    with c.saida("d3_concorrencia", "D3 — Concorrência e versões: o atendente único"):
        c.cliente().flushall()
        cenario_1()
        cenario_2()
        cenario_3()
        cenario_4(metricas)
        cenario_5(metricas)
        onde_esta_a_versao_antiga(metricas)
    c.salvar_json("d3_metricas", metricas)


if __name__ == "__main__":
    main()
