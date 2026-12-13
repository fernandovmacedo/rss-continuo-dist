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
    PRIMARY KEY (fonte_id, dia, url)
);
"""


def raiz_xml(cliente: httpx.Client, url: str) -> ET.Element:
    resposta = cliente.get(url)
    resposta.raise_for_status()
    return ET.fromstring(resposta.content)


def urls_sitemap(cliente: httpx.Client, config: dict, hoje: date) -> set[tuple[str, str]]:
    raiz = raiz_xml(cliente, config["url"])
    por_indice = config.get("indice_diario", False)
    raizes = [raiz]
    if por_indice:
        prefixos = tuple(f"/{dia:%Y/%m/%d}_" for dia in (hoje, hoje - timedelta(days=1)))
        partes = [
            tag.text.strip() for tag in raiz.findall("./{*}sitemap/{*}loc")
            if tag.text and any(p in urlsplit(tag.text.strip()).path for p in prefixos)
        ]
        if not partes:
            raise ValueError("índice sem partes dos dois dias mais recentes")
        raizes = [raiz_xml(cliente, parte) for parte in partes]

    urls = set()
    for mapa in raizes:
        if mapa.tag.split("}")[-1] != "urlset":
            raise ValueError("sitemap sem lista de URLs")
        for no in mapa.findall("./{*}url"):
            url = (no.findtext("{*}loc") or "").strip()
            if urlsplit(url).scheme not in {"http", "https"}:
                continue
            if por_indice:
                data = DATA_NO_CAMINHO.search(urlsplit(url).path)
                if not data:
                    continue
                dia = date(*map(int, data.groups()))
            else:
                publicado = no.findtext(".//{*}publication_date")
                if not publicado:
                    continue
                data_publicacao = datetime.fromisoformat(publicado.strip())
                if data_publicacao.tzinfo is None:
                    raise ValueError("data de publicação sem fuso horário")
                dia = data_publicacao.astimezone(BRASILIA).date()
            urls.add((dia.isoformat(), normalizar_url(url)))
    return urls


def coletar_sitemaps(banco: sqlite3.Connection, config: dict, cliente: httpx.Client) -> None:
    banco.executescript(SCHEMA)
    for fonte in config["fontes"]:
        if "sitemap" not in fonte:
            continue
        agora = datetime.now(timezone.utc)
        erro = None
        urls = set()
        try:
            urls = urls_sitemap(cliente, fonte["sitemap"], agora.astimezone(BRASILIA).date())
        except (httpx.HTTPError, ET.ParseError, ValueError) as exc:
            erro = str(exc)
        with banco:
            banco.execute(
                "INSERT INTO sitemap_leitura (fonte_id, iniciada_em, erro) VALUES (?, ?, ?)",
                (fonte["id"], agora.isoformat(timespec="seconds"), erro),
            )
            banco.executemany(
                "INSERT OR IGNORE INTO sitemap_item VALUES (?, ?, ?)",
                ((fonte["id"], dia, url) for dia, url in urls),
            )
        print(f"{fonte['id']}: {erro or f'{len(urls)} URLs no sitemap'}")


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
