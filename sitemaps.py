"""Registra URLs e datas dos sitemaps editoriais usados na comparação do piloto."""

import argparse
import json
import re
import sqlite3
from contextlib import closing
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import urlsplit
from xml.etree import ElementTree as ET
from zoneinfo import ZoneInfo

import httpx

from coletor import USER_AGENT, normalizar_url

BRASILIA = ZoneInfo("America/Sao_Paulo")
DATA_NO_CAMINHO = re.compile(r"/(20\d\d)/(\d\d)/(\d\d)/")
PADRAO_G1 = ".*/%Y/%m/%d_.*"
SCHEMA = """
CREATE TABLE IF NOT EXISTS sitemap_leitura (
    id INTEGER PRIMARY KEY,
    fonte_id TEXT NOT NULL REFERENCES fonte(id),
    iniciada_em TEXT NOT NULL,
    erro TEXT
);
CREATE TABLE IF NOT EXISTS sitemap_item (
    fonte_id TEXT NOT NULL REFERENCES fonte(id),
    dia TEXT NOT NULL,
    url TEXT NOT NULL,
    origem_data TEXT NOT NULL,
    PRIMARY KEY (fonte_id, dia, url)
);
"""


def raiz_xml(cliente: httpx.Client, url: str) -> ET.Element:
    resposta = cliente.get(url)
    resposta.raise_for_status()
    return ET.fromstring(resposta.content)


def dia_brasilia(texto: str, *, publicacao: bool = False) -> date:
    instante = datetime.fromisoformat(texto)
    if instante.tzinfo is not None:
        return instante.astimezone(BRASILIA).date()
    if publicacao:
        raise ValueError("data de publicação sem fuso horário")
    # lastmod pode trazer só a data, sem horário nem fuso.
    return instante.date()


def partes_relevantes(raiz: ET.Element, config: dict, dias: tuple[date, date]) -> list[str]:
    diario = config.get("padrao_indice_diario")
    if config.get("indice_diario"):
        diario = PADRAO_G1
    padroes = tuple(re.compile(dia.strftime(diario)) for dia in dias) if diario else ()
    filtro = re.compile(config["padrao_partes"]) if "padrao_partes" in config else None
    partes = []
    for no in raiz.findall("{*}sitemap"):
        url = no.findtext("{*}loc", "").strip()
        endereco = urlsplit(url)
        if endereco.scheme not in {"http", "https"} or not endereco.netloc:
            continue
        if padroes:
            if any(padrao.fullmatch(endereco.path) for padrao in padroes):
                partes.append(url)
            continue
        if filtro and not filtro.fullmatch(endereco.path):
            continue
        lastmod = no.findtext("{*}lastmod", "").strip()
        if (lastmod and dia_brasilia(lastmod) >= dias[1]) or (not lastmod and filtro):
            partes.append(url)
    if padroes and not partes:
        raise ValueError("índice sem partes dos dois dias mais recentes")
    return partes


def data_url(no: ET.Element, caminho: str, config: dict) -> tuple[date, str] | None:
    if config.get("indice_diario"):
        data = DATA_NO_CAMINHO.search(caminho)
        return (date(*map(int, data.groups())), "caminho") if data else None
    publicado = no.findtext(".//{*}publication_date", "").strip()
    if publicado:
        return dia_brasilia(publicado, publicacao=True), "publication_date"
    if config.get("usar_lastmod"):
        lastmod = no.findtext("{*}lastmod", "").strip()
        if lastmod:
            return dia_brasilia(lastmod), "lastmod"
    return None


def urls_sitemap(cliente: httpx.Client, config: dict, hoje: date) -> dict[tuple[str, str], str]:
    dias = hoje, hoje - timedelta(days=1)
    pendentes = [config["url"]]
    lidos = set()
    urls = {}
    com_data_editorial = set()
    while pendentes:
        endereco = pendentes.pop()
        if endereco in lidos:
            continue
        lidos.add(endereco)
        try:
            raiz = raiz_xml(cliente, endereco)
            tipo = raiz.tag.split("}")[-1]
            if tipo == "sitemapindex":
                pendentes.extend(reversed(partes_relevantes(raiz, config, dias)))
                continue
            if tipo != "urlset":
                raise ValueError("sitemap sem lista de URLs")
            for no in raiz.findall("{*}url"):
                url = no.findtext("{*}loc", "").strip()
                link = urlsplit(url)
                if link.scheme not in {"http", "https"} or not link.netloc:
                    continue
                data = data_url(no, link.path, config)
                if data is None:
                    continue
                dia, origem = data
                url = normalizar_url(url)
                chave = dia.isoformat(), url
                if origem == "lastmod":
                    urls.setdefault(chave, origem)
                else:
                    com_data_editorial.add(url)
                    urls[chave] = origem
        except (httpx.HTTPError, httpx.InvalidURL, ET.ParseError, ValueError) as exc:
            raise ValueError(f"{endereco}: {exc}") from exc
    return {
        (dia, url): origem for (dia, url), origem in urls.items()
        if origem != "lastmod" or url not in com_data_editorial
    }


def preparar_banco(banco: sqlite3.Connection) -> None:
    banco.executescript(SCHEMA)
    with banco:
        banco.execute("BEGIN IMMEDIATE")
        colunas = {coluna[1] for coluna in banco.execute("PRAGMA table_info(sitemap_item)")}
        if "origem_data" not in colunas:
            banco.execute("ALTER TABLE sitemap_item ADD COLUMN origem_data TEXT NOT NULL DEFAULT 'publication_date'")
            banco.execute("UPDATE sitemap_item SET origem_data = 'caminho' WHERE fonte_id = 'g1'")


def coletar_sitemaps(banco: sqlite3.Connection, config: dict, cliente: httpx.Client) -> None:
    preparar_banco(banco)
    for fonte in config["fontes"]:
        if "sitemap" not in fonte:
            continue
        agora = datetime.now(timezone.utc)
        erro = None
        hoje = agora.astimezone(BRASILIA).date()
        dias = {hoje.isoformat(), (hoje - timedelta(days=1)).isoformat()}
        itens = []
        try:
            urls = urls_sitemap(cliente, fonte["sitemap"], hoje)
            itens = [(fonte["id"], dia, url, origem) for (dia, url), origem in urls.items() if dia in dias]
        except ValueError as exc:
            erro = str(exc)
        with banco:
            banco.execute(
                "INSERT INTO sitemap_leitura (fonte_id, iniciada_em, erro) VALUES (?, ?, ?)",
                (fonte["id"], agora.isoformat(timespec="seconds"), erro),
            )
            banco.executemany(
                """INSERT INTO sitemap_item (fonte_id, dia, url, origem_data) VALUES (?, ?, ?, ?)
                   ON CONFLICT (fonte_id, dia, url) DO UPDATE SET origem_data = excluded.origem_data
                   WHERE sitemap_item.origem_data = 'lastmod' AND excluded.origem_data <> 'lastmod'""",
                itens,
            )
        print(f"{fonte['id']}: {erro or f'{len(itens)} URLs no sitemap'}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", type=Path, required=True)
    parser.add_argument("--fontes", type=Path, required=True)
    args = parser.parse_args()
    config = json.loads(args.fontes.read_text(encoding="utf-8"))
    with (
        closing(sqlite3.connect(args.db)) as banco,
        httpx.Client(headers={"User-Agent": USER_AGENT}, follow_redirects=True, timeout=20) as cliente,
    ):
        banco.execute("PRAGMA foreign_keys = ON")
        coletar_sitemaps(banco, config, cliente)


if __name__ == "__main__":
    main()
