"""Decodificação dos bytes que o Redis grava: payload do DUMP/RDB, LZF e listpack.

Referências no código-fonte do Redis: src/rdb.c (rdbSaveObject, rdbLoadLen,
rdbLoadLzfStringObject), src/lzf_d.c e src/listpack.c (formato das entradas).
"""

from __future__ import annotations

import struct

RDB_TIPOS = {
    0: "STRING", 1: "LIST", 2: "SET", 3: "ZSET", 4: "HASH", 5: "ZSET_2",
    6: "MODULE", 7: "MODULE_2", 9: "HASH_ZIPMAP", 10: "LIST_ZIPLIST",
    11: "SET_INTSET", 12: "ZSET_ZIPLIST", 13: "HASH_ZIPLIST",
    14: "LIST_QUICKLIST", 15: "STREAM_LISTPACKS", 16: "HASH_LISTPACK",
    17: "ZSET_LISTPACK", 18: "LIST_QUICKLIST_2", 19: "STREAM_LISTPACKS_2",
    20: "SET_LISTPACK", 21: "STREAM_LISTPACKS_3", 22: "HASH_METADATA_PRE_GA",
    23: "HASH_LISTPACK_EX_PRE_GA", 24: "HASH_METADATA", 25: "HASH_LISTPACK_EX",
}


def lzf_descomprimir(dados: bytes, ulen: int) -> bytes:
    out = bytearray()
    i = 0
    while i < len(dados):
        ctrl = dados[i]
        i += 1
        if ctrl < 32:                       # literal de ctrl+1 bytes
            n = ctrl + 1
            out += dados[i:i + n]
            i += n
        else:                               # referência para trás
            tam = ctrl >> 5
            ref = len(out) - ((ctrl & 0x1F) << 8) - 1
            if tam == 7:
                tam += dados[i]
                i += 1
            ref -= dados[i]
            i += 1
            for _ in range(tam + 2):
                out.append(out[ref])
                ref += 1
    assert len(out) == ulen, (len(out), ulen)
    return bytes(out)


def _rdb_len(buf: bytes, i: int) -> tuple[int, int, bool]:
    """Retorna (valor, novo_i, especial)."""
    b = buf[i]
    tipo = b >> 6
    if tipo == 0:
        return b & 0x3F, i + 1, False
    if tipo == 1:
        return ((b & 0x3F) << 8) | buf[i + 1], i + 2, False
    if tipo == 2:
        if b == 0x80:
            return struct.unpack(">I", buf[i + 1:i + 5])[0], i + 5, False
        return struct.unpack(">Q", buf[i + 1:i + 9])[0], i + 9, False
    return b & 0x3F, i + 1, True


def rdb_string(buf: bytes, i: int) -> tuple[bytes, int, str]:
    """Lê uma string no formato RDB. Retorna (bytes, novo_i, descrição)."""
    n, j, especial = _rdb_len(buf, i)
    if not especial:
        return buf[j:j + n], j + n, f"string crua de {n} B"
    if n == 3:  # LZF
        clen, j, _ = _rdb_len(buf, j)
        ulen, j, _ = _rdb_len(buf, j)
        dados = lzf_descomprimir(buf[j:j + clen], ulen)
        return dados, j + clen, f"string LZF: {clen} B comprimidos -> {ulen} B"
    tam = {0: 1, 1: 2, 2: 4}[n]
    val = int.from_bytes(buf[j:j + tam], "little", signed=True)
    return str(val).encode(), j + tam, f"inteiro de {tam} B"


def decodificar_dump(payload: bytes) -> dict:
    """Payload do comando DUMP: [tipo][objeto][versão RDB (2 B)][CRC64 (8 B)]."""
    tipo = payload[0]
    corpo, fim, desc = rdb_string(payload, 1)
    versao = struct.unpack("<H", payload[-10:-8])[0]
    return {"tipo": tipo, "tipo_nome": RDB_TIPOS.get(tipo, "?"), "blob": corpo,
            "blob_desc": desc, "versao_rdb": versao, "crc": payload[-8:].hex()}


def _backlen_tam(n: int) -> int:
    if n < 128:
        return 1
    if n < 16384:
        return 2
    if n < 2097152:
        return 3
    if n < 268435456:
        return 4
    return 5


def entradas_listpack(lp: bytes) -> dict:
    total, n = struct.unpack("<IH", lp[:6])
    entradas = []
    i = 6
    while lp[i] != 0xFF:
        ini = i
        b = lp[i]
        if b & 0x80 == 0:
            cod, val, tam = "inteiro 7 bits (0xxxxxxx)", b & 0x7F, 1
        elif b & 0xC0 == 0x80:
            ln = b & 0x3F
            cod, val, tam = f"string 6 bits (10xxxxxx), {ln} B", lp[i + 1:i + 1 + ln].decode(), 1 + ln
        elif b & 0xE0 == 0xC0:
            v = ((b & 0x1F) << 8) | lp[i + 1]
            if v >= 1 << 12:
                v -= 1 << 13
            cod, val, tam = "inteiro 13 bits (110xxxxx)", v, 2
        elif b & 0xF0 == 0xE0:
            ln = ((b & 0x0F) << 8) | lp[i + 1]
            cod, val, tam = f"string 12 bits (1110xxxx), {ln} B", lp[i + 2:i + 2 + ln].decode(), 2 + ln
        elif b == 0xF0:
            ln = struct.unpack("<I", lp[i + 1:i + 5])[0]
            cod, val, tam = f"string 32 bits, {ln} B", lp[i + 5:i + 5 + ln].decode(), 5 + ln
        else:
            larg = {0xF1: 2, 0xF2: 3, 0xF3: 4, 0xF4: 8}[b]
            val = int.from_bytes(lp[i + 1:i + 1 + larg], "little", signed=True)
            cod, tam = f"inteiro {larg * 8} bits", 1 + larg
        bl = _backlen_tam(tam)
        entradas.append({"offset": ini, "bytes": lp[ini:ini + tam + bl], "codificacao": cod,
                         "valor": val, "tam_entrada": tam, "backlen": bl})
        i += tam + bl
    return {"total_bytes": total, "num_elementos": n, "entradas": entradas, "fim": i}


def imprimir_listpack(lp: bytes, destacar: str | None = None):
    d = entradas_listpack(lp)
    print(f"    cabeçalho: {lp[:4].hex(' ')} = total {d['total_bytes']} B | "
          f"{lp[4:6].hex(' ')} = {d['num_elementos']} elementos")
    print(f"    {'off':>4}  {'bytes (hex)':<40} {'valor':<20} codificação")
    for e in d["entradas"]:
        marca = "  <==" if destacar is not None and str(e["valor"]) == destacar else ""
        hx = e["bytes"].hex(" ")
        if len(hx) > 40:
            hx = hx[:36] + " ..."
        print(f"    {e['offset']:>4}  {hx:<40} {repr(e['valor']):<20} "
              f"{e['codificacao']} + backlen {e['backlen']} B{marca}")
    print(f"    {d['fim']:>4}  ff{'':<38} {'':<20} terminador (EOF)")
    return d
