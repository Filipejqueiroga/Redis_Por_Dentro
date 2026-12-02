"""D1 — Estrutura física.

Pergunta: como a leitura (A320, 10h, temp = 27.9) fica armazenada?
Resposta esperada: um HASH pequeno no dicionário global, codificado como
listpack (bytes contíguos); no disco, o mesmo listpack aparece dentro do RDB
(e o comando que o criou, no AOF).
"""

from __future__ import annotations

import common as c
from bytes_redis import decodificar_dump, entradas_listpack, imprimir_listpack, rdb_string


def crc16(dados: bytes) -> int:
    """CRC16-CCITT (XMODEM), o mesmo de src/crc16.c usado no hash slot."""
    crc = 0
    for b in dados:
        crc ^= b << 8
        for _ in range(8):
            crc = ((crc << 1) ^ 0x1021) if crc & 0x8000 else (crc << 1)
            crc &= 0xFFFF
    return crc


def main():
    with c.saida("d1_estrutura", "D1 — Estrutura física: onde mora a leitura A320 10h = 27.9"):
        r = c.cliente()
        rb = c.cliente(raw=True)
        a = c.Sessao("A")

        c.secao("1. Gravando a leitura da aula como HASH")
        a.cmd("FLUSHALL")
        a.cmd("BGREWRITEAOF", comentario="AOF limpo: só o que vier daqui")
        c.esperar_rewrite(r)
        a.cmd("HSET", c.CHAVE, "estacao", "A320", "ts", "2026-11-12T10:00", "temp", "27.9")
        a.cmd("TYPE", c.CHAVE)
        a.cmd("OBJECT", "ENCODING", c.CHAVE, comentario="hash pequeno = listpack")
        a.cmd("MEMORY", "USAGE", c.CHAVE, comentario="bytes alocados p/ chave+valor")
        a.cmd("DEBUG", "OBJECT", c.CHAVE)
        a.cmd("CONFIG", "GET", "hash-max-listpack-*")

        c.secao("2. Os bytes do valor (comando DUMP = serialização RDB do objeto)")
        payload = rb.dump(c.CHAVE)
        print(f"  DUMP retornou {len(payload)} B:")
        print(c.hexdump(payload))
        d = decodificar_dump(payload)
        print(f"\n  byte 0      = {d['tipo']} -> RDB_TYPE_{d['tipo_nome']}")
        print(f"  em seguida  = {d['blob_desc']} (o listpack inteiro)")
        print(f"  10 B finais = versão RDB {d['versao_rdb']} + CRC64 {d['crc']}")
        print("\n  Listpack decodificado entrada a entrada:")
        lp = d["blob"]
        info_lp = imprimir_listpack(lp, destacar="27.9")
        e_temp = next(e for e in info_lp["entradas"] if e["valor"] == "27.9")
        c.nota(f"""
        A temperatura 27.9 ocupa {len(e_temp['bytes'])} bytes: {e_temp['bytes'].hex(' ')}
        (1 B de codificação '{e_temp['bytes'][0]:08b}' = string de {e_temp['tam_entrada'] - 1} B,
        4 B ASCII '27.9', 1 B de backlen para percorrer a lista de trás para frente).
        Campos e valores ficam alternados (campo, valor, campo, valor...) num único bloco
        contíguo de {info_lp['total_bytes']} B: não há ponteiros nem tabela hash ainda.
        """)

        c.secao("3. Mesmo campo, valor inteiro: o listpack muda a codificação")
        r.hset("demo:inteiro", mapping={"temp": "28"})
        lp_int = decodificar_dump(rb.dump("demo:inteiro"))["blob"]
        imprimir_listpack(lp_int, destacar="28")
        c.nota("""
        '28' é guardado como inteiro de 7 bits em 1 byte (0x1c), não como texto.
        '27.9' não é inteiro, por isso vira string. A codificação é escolhida por valor.
        """)
        r.delete("demo:inteiro")

        c.secao("4. Codificação adaptativa: ultrapassando hash-max-listpack-entries (128)")
        r.hset("demo:crescendo", mapping={f"h{i:03d}": f"{20 + i % 10}.{i % 10}" for i in range(128)})
        enc128 = r.object("encoding", "demo:crescendo")
        mem128 = r.memory_usage("demo:crescendo")
        print(f"  128 campos -> OBJECT ENCODING = {enc128:<10} MEMORY USAGE = {mem128:>6} B "
              f"({mem128 / 128:.1f} B/campo)")
        r.hset("demo:crescendo", "h128", "27.9")
        enc129 = r.object("encoding", "demo:crescendo")
        mem129 = r.memory_usage("demo:crescendo")
        print(f"  129 campos -> OBJECT ENCODING = {enc129:<10} MEMORY USAGE = {mem129:>6} B "
              f"({mem129 / 129:.1f} B/campo)")
        print(f"  salto de memória ao converter: {mem129 / mem128:.2f}x")

        r.hset("demo:valor_longo", mapping={"estacao": "A320", "obs": "x" * 64})
        e64 = r.object("encoding", "demo:valor_longo")
        r.hset("demo:valor_longo", "obs", "x" * 65)
        e65 = r.object("encoding", "demo:valor_longo")
        print(f"  valor de 64 B -> {e64};  valor de 65 B -> {e65}  (hash-max-listpack-value = 64)")

        for i in range(4, 129):
            r.hdel("demo:crescendo", f"h{i:03d}")
        enc_volta = r.object("encoding", "demo:crescendo")
        print(f"  depois de apagar até sobrar {r.hlen('demo:crescendo')} campos -> {enc_volta}"
              f"  (a conversão não é desfeita em memória)")
        r.execute_command("DEBUG", "RELOAD")
        enc_reload = r.object("encoding", "demo:crescendo")
        print(f"  após DEBUG RELOAD (salva e recarrega o RDB) -> {enc_reload}"
              f"  (ao carregar, o Redis reavalia o limiar)")
        r.delete("demo:crescendo", "demo:valor_longo")

        c.secao("5. Strings: as três codificações do tipo mais simples")
        r.set("demo:s:int", "28")
        r.set("demo:s:embstr", "27.9")
        r.set("demo:s:raw", "A320 João Pessoa leitura horária temperatura 27.9")
        for k in ("demo:s:int", "demo:s:embstr", "demo:s:raw"):
            v = r.get(k)
            print(f"  {k:<14} valor de {len(v.encode()):>2} B -> OBJECT ENCODING = "
                  f"{r.object('encoding', k):<7} MEMORY USAGE = {r.memory_usage(k)} B")
        r.delete("demo:s:int", "demo:s:embstr", "demo:s:raw")
        c.nota("int: o número cabe no próprio ponteiro; embstr (<= 44 B): objeto e texto "
               "numa única alocação; raw: duas alocações.")

        c.secao("6. Dicionário global (keyspace) e onde a chave mora")
        print(f"  DBSIZE = {r.dbsize()}  ·  INFO keyspace = {r.info('keyspace')}")
        resp = a.cmd("CLUSTER", "KEYSLOT", c.CHAVE)
        slot = crc16(c.CHAVE.encode()) % 16384
        print(f"  Instância standalone: CLUSTER KEYSLOT não está disponível ({resp}).")
        print(f"  Calculando como o cluster faria, CRC16-XMODEM(chave) mod 16384 = {slot}:")
        print(f"  num Redis Cluster esta leitura moraria na gaveta (hash slot) {slot}.")
        print(f"  Com hash tag, 'inmet:{{A320}}:...' -> slot "
              f"{crc16(b'A320') % 16384} para todas as leituras da estação.")

        c.secao("7. No disco (1): o snapshot RDB (dump.rdb)")
        r.save()
        rdb = (c.REDISDATA / "dump.rdb").read_bytes()
        print(f"  SAVE -> /data/dump.rdb com {len(rdb)} B; cabeçalho: {rdb[:9].decode()}")
        chave_b = c.CHAVE.encode()
        off = rdb.find(chave_b)
        # [tipo][len da chave][chave][valor]
        ini = off - 2
        _, fim, _ = rdb_string(rdb, off + len(chave_b))
        print(f"  a chave aparece no offset {off}; registro completo ocupa "
              f"bytes {ini}..{fim - 1} ({fim - ini} B):")
        print(c.hexdump(rdb[ini:fim], base=ini))
        lp_disco, _, desc = rdb_string(rdb, off + len(chave_b))
        print(f"  byte {ini} = {rdb[ini]} (HASH_LISTPACK); byte {ini + 1} = {rdb[ini + 1]} "
              f"(tamanho da chave); valor = {desc}")
        print(f"  listpack no disco é idêntico ao da memória (DUMP)? {lp_disco == lp}")
        code, out = c.exec_em(c.REDIS_CONTAINER, ["redis-check-rdb", "/data/dump.rdb"])
        print("  redis-check-rdb /data/dump.rdb:")
        for linha in out.strip().splitlines():
            print(f"    {linha}")

        c.secao("8. No disco (2): o AOF guarda o comando, não o objeto")
        incr = c.arquivo_incr()
        c.mostrar_aof()
        cmds = c.comandos_resp(incr.read_bytes())
        print(f"  {incr.name}: {len(cmds)} comandos; os que tocam a chave da aula:")
        for cmd in cmds:
            if len(cmd) > 1 and cmd[1] == chave_b:
                print("    " + " ".join(x.decode() for x in cmd))
        bruto = incr.read_bytes()
        pos = bruto.find(b"HSET")
        trecho = bruto[pos - 8:pos + 120]
        print("  trecho bruto (formato RESP):")
        print("    " + trecho.decode(errors="replace").replace("\r\n", "\\r\\n ")[:200])
        a.fechar()


if __name__ == "__main__":
    main()
