"""Coleta feeds RSS vencidos, grava no SQLite e calcula o próximo intervalo.

Uso: python coletor.py --db dados/rss.db --fontes fontes.json --bruto dados/bruto
"""

from __future__ import annotations

import argparse
import calendar
import gzip
import json
import sqlite3
import sys
import time
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path
from typing import Callable
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit
from zoneinfo import ZoneInfo

import feedparser
import httpx

USER_AGENT = "rss-continuo/0.1"
TOLERANCIA = timedelta(minutes=5)
JANELA_HORARIO_FIXO = timedelta(minutes=30)
FATOR_CRESCIMENTO = 1.5
BRASILIA = ZoneInfo("America/Sao_Paulo")
DIAS_MINIMOS_RITMO = 3
PARAMETROS_RASTREIO = {"fbclid", "gclid", "mc_cid", "mc_eid", "_ga", "ref"}

SCHEMA = """
CREATE TABLE IF NOT EXISTS fonte (
    id TEXT PRIMARY KEY,
    nome TEXT NOT NULL,
    url TEXT NOT NULL,
    intervalo_min INTEGER NOT NULL,
    intervalo_max INTEGER NOT NULL,
    intervalo_atual INTEGER,
    proxima_consulta TEXT,
    retry_ate TEXT,
    etag TEXT,
    last_modified TEXT,
    ativa INTEGER NOT NULL DEFAULT 1
);
CREATE TABLE IF NOT EXISTS consulta (
    id INTEGER PRIMARY KEY,
    fonte_id TEXT NOT NULL REFERENCES fonte(id),
    motivo TEXT NOT NULL,
    agendada_para TEXT,
    iniciada_em TEXT NOT NULL,
    duracao_ms INTEGER,
    status_http INTEGER,
    erro TEXT,
    bytes INTEGER,
    itens INTEGER,
    novos INTEGER,
    em_comum_anterior INTEGER,
    janela_min REAL,
    ritmo_itens_hora REAL,
    proximo_intervalo INTEGER,
    arquivo_bruto TEXT
);
CREATE TABLE IF NOT EXISTS item (
    id INTEGER PRIMARY KEY,
    fonte_id TEXT NOT NULL REFERENCES fonte(id),
    url TEXT NOT NULL,
    url_original TEXT,
    guid TEXT,
    titulo TEXT,
    publicado_em TEXT,
    resumo TEXT,
    conteudo TEXT,
    primeira_vez_visto TEXT NOT NULL,
    ultima_vez_visto TEXT NOT NULL,
    UNIQUE (fonte_id, url)
);
CREATE TABLE IF NOT EXISTS consulta_item (
    consulta_id INTEGER NOT NULL REFERENCES consulta(id),
    item_id INTEGER NOT NULL REFERENCES item(id),
    posicao INTEGER NOT NULL,
    PRIMARY KEY (consulta_id, item_id)
);
CREATE TABLE IF NOT EXISTS execucao (
    agendada_para TEXT PRIMARY KEY,
    iniciada_em TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS consulta_fonte ON consulta (fonte_id, iniciada_em);
CREATE INDEX IF NOT EXISTS item_primeira_vez ON item (primeira_vez_visto);
CREATE INDEX IF NOT EXISTS item_fonte_publicado ON item (fonte_id, publicado_em);
CREATE INDEX IF NOT EXISTS consulta_item_item ON consulta_item (item_id);
"""


def iso(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def de_iso(texto: str) -> datetime:
    return datetime.strptime(texto, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)


def normalizar_url(url: str) -> str:
    """Chave de deduplicação: https, host minúsculo, sem fragmento e sem rastreio."""
    partes = urlsplit(url.strip())
    esquema = "https" if partes.scheme in ("http", "https") else partes.scheme
    consulta = [
        (k, v)
        for k, v in parse_qsl(partes.query, keep_blank_values=True)
        if not k.lower().startswith("utm_") and k.lower() not in PARAMETROS_RASTREIO
    ]
    return urlunsplit((esquema, partes.netloc.lower(), partes.path or "/", urlencode(consulta), ""))


def abrir_banco(caminho: Path) -> sqlite3.Connection:
    caminho.parent.mkdir(parents=True, exist_ok=True)
    banco = sqlite3.connect(caminho)
    banco.row_factory = sqlite3.Row
    banco.execute("PRAGMA foreign_keys = ON")
    banco.executescript(SCHEMA)
    if "retry_ate" not in {coluna[1] for coluna in banco.execute("PRAGMA table_info(fonte)")}:
        banco.execute("ALTER TABLE fonte ADD COLUMN retry_ate TEXT")
    if "ritmo_itens_hora" not in {coluna[1] for coluna in banco.execute("PRAGMA table_info(consulta)")}:
        banco.execute("ALTER TABLE consulta ADD COLUMN ritmo_itens_hora REAL")
    return banco


def sincronizar_fontes(banco: sqlite3.Connection, fontes: list[dict]) -> None:
    """Aplica a configuração sem apagar o estado de cada fonte."""
    ids = [f["id"] for f in fontes]
    for f in fontes:
        banco.execute(
            """INSERT INTO fonte (id, nome, url, intervalo_min, intervalo_max, ativa)
               VALUES (?, ?, ?, ?, ?, 1)
               ON CONFLICT (id) DO UPDATE SET nome = excluded.nome, url = excluded.url,
                 intervalo_min = excluded.intervalo_min, intervalo_max = excluded.intervalo_max,
                 ativa = 1""",
            (f["id"], f["nome"], f["url"], f["intervalo_min"], f["intervalo_max"]),
        )
    banco.execute(
        f"UPDATE fonte SET ativa = 0 WHERE id NOT IN ({','.join('?' * len(ids))})", ids
    )
    banco.commit()


def em_horario_fixo(agora: datetime, horarios: list[str]) -> bool:
    for h in horarios:
        hora, minuto = map(int, h.split(":"))
        inicio = agora.replace(hour=hora, minute=minuto, second=0, microsecond=0)
        if inicio <= agora < inicio + JANELA_HORARIO_FIXO:
            return True
    return False


def fontes_vencidas(
    banco: sqlite3.Connection, agora: datetime, horarios_fixos: list[str], todas: bool,
    agendada: datetime | None = None,
) -> list[tuple[sqlite3.Row, str]]:
    fixo = em_horario_fixo(agendada or agora, horarios_fixos)
    vencidas = []
    for fonte in banco.execute("SELECT * FROM fonte WHERE ativa = 1 ORDER BY id"):
        if fonte["retry_ate"] and de_iso(fonte["retry_ate"]) > agora:
            continue
        if todas:
            vencidas.append((fonte, "manual"))
        elif fixo:
            vencidas.append((fonte, "horario_fixo"))
        elif fonte["proxima_consulta"] is None:
            vencidas.append((fonte, "primeira"))
        elif de_iso(fonte["proxima_consulta"]) <= agora + TOLERANCIA:
            vencidas.append((fonte, "intervalo"))
    return vencidas


def proximo_intervalo(
    atual: int | None,
    minimo: int,
    maximo: int,
    *,
    janela_min: float | None,
    em_comum: int | None,
    novos: int | None,
    nao_modificado: bool,
) -> int:
    """Próximo intervalo em minutos.

    Sem itens em comum com a consulta anterior: volta ao mínimo, pois itens podem ter
    passado sem ser vistos. Sem novidade: cresce aos poucos. Nos demais casos: metade da
    janela coberta pelo feed.
    """
    base = atual or minimo
    if em_comum == 0:
        alvo = minimo
    elif nao_modificado or novos == 0:
        alvo = base * FATOR_CRESCIMENTO
    elif janela_min:
        alvo = janela_min / 2
    else:
        alvo = base
    return int(max(minimo, min(maximo, round(alvo))))


def retry_after(valor: str | None, agora: datetime) -> datetime | None:
    if not valor:
        return None
    valor = valor.strip()
    try:
        if valor.isdecimal():
            return agora + timedelta(seconds=int(valor))
        data = parsedate_to_datetime(valor)
        return data.astimezone(timezone.utc) if data.tzinfo else data.replace(tzinfo=timezone.utc)
    except (OverflowError, TypeError, ValueError):
        return None


def ritmo_publicacao(banco: sqlite3.Connection, fonte: sqlite3.Row, agora: datetime) -> float | None:
    local = agora.astimezone(BRASILIA)
    dia_semana = local.weekday()
    hora = local.replace(minute=0, second=0, microsecond=0)
    margem = timedelta(minutes=fonte["intervalo_max"] + 30)
    dias_comparaveis = []
    mesmo_dia_semana = []
    for dias in range(1, 29):
        inicio = hora - timedelta(days=dias)
        if (inicio.weekday() < 5) != (dia_semana < 5):
            continue
        fim = inicio + timedelta(hours=1)
        antes, depois = banco.execute(
            """SELECT MAX(iniciada_em) FILTER (WHERE iniciada_em <= ?),
                      MIN(iniciada_em) FILTER (WHERE iniciada_em >= ?)
               FROM consulta
               WHERE fonte_id = ? AND iniciada_em BETWEEN ? AND ?
                 AND status_http IN (200, 304) AND erro IS NULL""",
            (iso(inicio), iso(fim), fonte["id"], iso(inicio - margem), iso(fim + margem)),
        ).fetchone()
        if antes is None or depois is None or de_iso(depois) - de_iso(antes) > margem:
            continue
        (itens,) = banco.execute(
            """SELECT COUNT(*) FROM item
               WHERE fonte_id = ? AND publicado_em >= ? AND publicado_em < ?""",
            (fonte["id"], iso(inicio), iso(fim)),
        ).fetchone()
        dias_comparaveis.append(itens)
        if inicio.weekday() == dia_semana:
            mesmo_dia_semana.append(itens)
    amostra = mesmo_dia_semana if len(mesmo_dia_semana) >= DIAS_MINIMOS_RITMO else dias_comparaveis
    if len(amostra) >= DIAS_MINIMOS_RITMO and sum(amostra):
        return sum(amostra) / len(amostra)
    return None


def data_entrada(entrada) -> datetime | None:
    estrutura = entrada.get("published_parsed") or entrada.get("updated_parsed")
    if not estrutura:
        return None
    return datetime.fromtimestamp(calendar.timegm(estrutura), tz=timezone.utc)


def gravar_bruto(dir_bruto: Path, fonte_id: str, agora: datetime, corpo: bytes) -> str:
    relativo = Path(fonte_id) / agora.strftime("%Y-%m-%d") / f"{agora:%H%M%S}.xml.gz"
    destino = dir_bruto / relativo
    destino.parent.mkdir(parents=True, exist_ok=True)
    destino.write_bytes(gzip.compress(corpo))
    return relativo.as_posix()


def itens_consulta_anterior(banco: sqlite3.Connection, fonte_id: str) -> list[int] | None:
    linha = banco.execute(
        """SELECT id FROM consulta WHERE fonte_id = ? AND status_http = 200
             AND erro IS NULL AND itens IS NOT NULL
           ORDER BY id DESC LIMIT 1""",
        (fonte_id,),
    ).fetchone()
    if linha is None:
        return None
    return [
        r[0]
        for r in banco.execute(
            "SELECT item_id FROM consulta_item WHERE consulta_id = ? ORDER BY posicao", (linha[0],)
        )
    ]


def consultar(
    banco: sqlite3.Connection,
    cliente: httpx.Client,
    fonte: sqlite3.Row,
    motivo: str,
    agora: datetime,
    dir_bruto: Path,
    agendada: datetime | None = None,
) -> dict:
    cabecalhos = {}
    if motivo != "horario_fixo":
        if fonte["etag"]:
            cabecalhos["If-None-Match"] = fonte["etag"]
        if fonte["last_modified"]:
            cabecalhos["If-Modified-Since"] = fonte["last_modified"]

    registro = {
        "fonte_id": fonte["id"],
        "motivo": motivo,
        "agendada_para": iso(agendada) if agendada else None,
        "iniciada_em": iso(agora),
    }
    inicio = time.monotonic()
    try:
        resposta = cliente.get(fonte["url"], headers=cabecalhos)
    except httpx.HTTPError as erro:
        registro.update(erro=f"{type(erro).__name__}: {erro}", duracao_ms=_ms(inicio))
        return _encerrar(banco, fonte, registro, agora, None)

    registro.update(status_http=resposta.status_code, duracao_ms=_ms(inicio))
    espera = retry_after(resposta.headers.get("retry-after"), agora)
    corpo = resposta.content
    registro["bytes"] = len(corpo)
    if corpo:
        registro["arquivo_bruto"] = gravar_bruto(dir_bruto, fonte["id"], agora, corpo)

    if resposta.status_code == 304:
        vistos = itens_consulta_anterior(banco, fonte["id"])
        if vistos is not None:
            registro.update(itens=len(vistos), novos=0, em_comum_anterior=len(vistos))
            banco.executemany(
                "UPDATE item SET ultima_vez_visto = ? WHERE id = ?",
                ((iso(agora), item_id) for item_id in vistos),
            )
        registro["proximo_intervalo"] = proximo_intervalo(
            fonte["intervalo_atual"], fonte["intervalo_min"], fonte["intervalo_max"],
            janela_min=None, em_comum=None, novos=None, nao_modificado=True,
        )
        return _encerrar(banco, fonte, registro, agora, espera, vistos)

    if resposta.status_code != 200:
        registro["erro"] = f"HTTP {resposta.status_code}"
        return _encerrar(banco, fonte, registro, agora, espera)

    feed = feedparser.parse(corpo)
    if not feed.version or (not feed.entries and feed.bozo):
        detalhe = feed.get("bozo_exception") or "resposta não identificada como RSS ou Atom"
        registro["erro"] = f"feed inválido: {detalhe}"
        return _encerrar(banco, fonte, registro, agora, espera)

    anteriores = itens_consulta_anterior(banco, fonte["id"])
    vistos: list[int] = []
    datas: list[datetime] = []
    novos = 0
    for entrada in feed.entries:
        link = entrada.get("link") or entrada.get("id")
        if not link:
            continue
        publicado = data_entrada(entrada)
        if publicado:
            datas.append(publicado)
        conteudo = entrada.get("content") or []
        cursor = banco.execute(
            """INSERT INTO item (fonte_id, url, url_original, guid, titulo, publicado_em,
                 resumo, conteudo, primeira_vez_visto, ultima_vez_visto)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
               ON CONFLICT (fonte_id, url) DO UPDATE SET ultima_vez_visto = excluded.ultima_vez_visto
               RETURNING id, primeira_vez_visto""",
            (
                fonte["id"],
                normalizar_url(link),
                link,
                entrada.get("id"),
                entrada.get("title"),
                iso(publicado) if publicado else None,
                entrada.get("summary"),
                conteudo[0].get("value") if conteudo else None,
                iso(agora),
                iso(agora),
            ),
        )
        item_id, primeira = cursor.fetchone()
        if primeira == iso(agora) and item_id not in vistos:
            novos += 1
        if item_id not in vistos:
            vistos.append(item_id)

    janela = (max(datas) - min(datas)).total_seconds() / 60 if len(datas) > 1 else None
    em_comum = len(set(anteriores).intersection(vistos)) if anteriores is not None else None
    ritmo = ritmo_publicacao(banco, fonte, agora) if novos and em_comum != 0 else None
    janela_esperada = len(vistos) * 60 / ritmo if ritmo else janela
    registro.update(
        itens=len(vistos),
        novos=novos,
        em_comum_anterior=em_comum,
        janela_min=round(janela, 1) if janela is not None else None,
        ritmo_itens_hora=round(ritmo, 2) if ritmo is not None else None,
        proximo_intervalo=proximo_intervalo(
            fonte["intervalo_atual"], fonte["intervalo_min"], fonte["intervalo_max"],
            janela_min=janela_esperada, em_comum=em_comum, novos=novos if anteriores is not None else None,
            nao_modificado=False,
        ),
    )
    banco.execute(
        "UPDATE fonte SET etag = ?, last_modified = ? WHERE id = ?",
        (resposta.headers.get("etag"), resposta.headers.get("last-modified"), fonte["id"]),
    )
    return _encerrar(banco, fonte, registro, agora, espera, vistos)


def _ms(inicio: float) -> int:
    return round((time.monotonic() - inicio) * 1000)


def _encerrar(
    banco: sqlite3.Connection,
    fonte: sqlite3.Row,
    registro: dict,
    agora: datetime,
    espera: datetime | None,
    itens: list[int] | None = None,
) -> dict:
    intervalo = registro.get("proximo_intervalo") or fonte["intervalo_atual"] or fonte["intervalo_min"]
    registro["proximo_intervalo"] = intervalo
    proxima = agora + timedelta(minutes=intervalo)
    if espera and espera > proxima:
        proxima = espera
    colunas = ", ".join(registro)
    cursor = banco.execute(
        f"INSERT INTO consulta ({colunas}) VALUES ({', '.join('?' * len(registro))})",
        list(registro.values()),
    )
    consulta_id = cursor.lastrowid
    for posicao, item_id in enumerate(itens or []):
        banco.execute(
            "INSERT INTO consulta_item (consulta_id, item_id, posicao) VALUES (?, ?, ?)",
            (consulta_id, item_id, posicao),
        )
    banco.execute(
        "UPDATE fonte SET intervalo_atual = ?, proxima_consulta = ?, retry_ate = ? WHERE id = ?",
        (intervalo, iso(proxima), iso(espera) if espera else None, fonte["id"]),
    )
    banco.commit()
    return {**registro, "proxima_consulta": iso(proxima)}


def coletar(
    banco: sqlite3.Connection,
    config: dict,
    cliente: httpx.Client,
    dir_bruto: Path,
    agora: Callable[[], datetime] = lambda: datetime.now(timezone.utc),
    todas: bool = False,
    agendada: datetime | None = None,
) -> list[dict]:
    inicio = agora()
    if agendada and banco.execute(
        "SELECT 1 FROM execucao WHERE agendada_para = ?", (iso(agendada),)
    ).fetchone():
        return []
    sincronizar_fontes(banco, config["fontes"])
    vencidas = fontes_vencidas(banco, inicio, config.get("horarios_fixos_utc", []), todas, agendada)
    resultados = [consultar(banco, cliente, f, motivo, agora(), dir_bruto, agendada) for f, motivo in vencidas]
    if agendada:
        with banco:
            banco.execute("INSERT INTO execucao VALUES (?, ?)", (iso(agendada), iso(inicio)))
    return resultados


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--db", type=Path, required=True)
    parser.add_argument("--fontes", type=Path, required=True)
    parser.add_argument("--bruto", type=Path, required=True)
    parser.add_argument("--todas", action="store_true", help="consulta todas as fontes ativas")
    parser.add_argument("--agendada-para", type=de_iso, help="horário UTC nominal da execução")
    args = parser.parse_args(argv)

    config = json.loads(args.fontes.read_text(encoding="utf-8"))
    banco = abrir_banco(args.db)
    with httpx.Client(
        headers={"User-Agent": USER_AGENT}, follow_redirects=True, timeout=30
    ) as cliente:
        resultados = coletar(banco, config, cliente, args.bruto, todas=args.todas, agendada=args.agendada_para)
    banco.close()
    json.dump(resultados, sys.stdout, ensure_ascii=False, indent=2)
    print()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
