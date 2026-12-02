"""Leituras horárias da estação A320 (João Pessoa/PB) usadas nas demonstrações.

Se existir um CSV do INMET em data/ (formato do portal de dados históricos,
p.ex. "INMET_NE_PB_A320_JOAO PESSOA_01-01-2026_A_31-12-2026.CSV"), ele é usado.
Caso contrário, gera-se uma série sintética determinística (semente fixa) com o
perfil climático da A320: ciclo diário de ~6 °C em torno de 26,5 °C e
sazonalidade leve. Em ambos os casos a leitura da aula
(2026-11-12 10h, temp = 27.9) é mantida.
"""

from __future__ import annotations

import csv
import datetime as dt
import math
import random
from pathlib import Path

from common import DATA_DIR

UTC = dt.timezone.utc
TS_AULA = dt.datetime(2026, 11, 12, 10, tzinfo=UTC)


def _do_inmet() -> list[dict] | None:
    arquivos = sorted(DATA_DIR.glob("*A320*.CSV")) + sorted(DATA_DIR.glob("*A320*.csv"))
    if not arquivos:
        return None
    leituras = []
    with open(arquivos[0], encoding="latin-1") as f:
        linhas = f.read().splitlines()
    # o cabeçalho de dados começa na linha que contém "Data;"
    ini = next(i for i, l in enumerate(linhas) if l.upper().startswith("DATA;"))
    leitor = csv.reader(linhas[ini:], delimiter=";")
    cab = [c.upper() for c in next(leitor)]
    i_data = 0
    i_hora = 1
    i_temp = next(i for i, c in enumerate(cab) if "BULBO SECO" in c)
    i_umid = next((i for i, c in enumerate(cab) if "UMIDADE RELATIVA DO AR, HORARIA" in c), None)
    for row in leitor:
        try:
            data = row[i_data].replace("/", "-")
            hora = int(row[i_hora].split()[0][:2])
            ts = dt.datetime.fromisoformat(data).replace(hour=hora, tzinfo=UTC)
            temp = float(row[i_temp].replace(",", "."))
        except (ValueError, IndexError):
            continue
        if temp <= -9999:
            continue
        umid = None
        if i_umid is not None:
            try:
                umid = int(float(row[i_umid].replace(",", ".")))
            except ValueError:
                umid = None
        leituras.append({"ts": ts, "temp": temp, "umid": umid if umid is not None else 75})
    return leituras or None


def _sintetico(ano: int = 2026) -> list[dict]:
    rng = random.Random(320)
    ini = dt.datetime(ano, 1, 1, tzinfo=UTC)
    leituras = []
    for h in range(365 * 24):
        ts = ini + dt.timedelta(hours=h)
        dia = ts.timetuple().tm_yday
        hora_local = (ts.hour - 3) % 24
        sazonal = 1.2 * math.cos(2 * math.pi * (dia - 45) / 365)
        diario = 3.1 * math.sin(2 * math.pi * (hora_local - 9) / 24)
        temp = round(26.5 + sazonal + diario + rng.gauss(0, 0.45), 1)
        umid = max(40, min(100, int(78 - 2.6 * diario + rng.gauss(0, 4))))
        leituras.append({"ts": ts, "temp": temp, "umid": umid})
    return leituras


def leituras() -> tuple[list[dict], str]:
    dados = _do_inmet()
    fonte = "INMET (CSV em data/)"
    if dados is None:
        dados = _sintetico()
        fonte = "série sintética determinística (perfil A320, semente 320)"
    for d in dados:
        if d["ts"] == TS_AULA:
            d["temp"] = 27.9
    return dados, fonte


def chave(ts: dt.datetime) -> str:
    return f"inmet:A320:{ts.strftime('%Y-%m-%dT%H')}"


def campos(d: dict) -> dict:
    return {"estacao": "A320", "ts": d["ts"].strftime("%Y-%m-%dT%H:%M"),
            "temp": f"{d['temp']}", "umid": str(d["umid"])}


def ms(ts: dt.datetime) -> int:
    return int(ts.timestamp() * 1000)
