"""Calcula os resultados do piloto a partir do SQLite do coletor."""

import argparse
import json
import sqlite3
from contextlib import closing
from datetime import datetime, timedelta, timezone
from pathlib import Path
from statistics import median

from coletor import BRASILIA, de_iso, iso

UNIAO_DIARIA = """
WITH leituras AS (
    SELECT id, fonte_id, motivo
    FROM consulta
    WHERE COALESCE(agendada_para, iniciada_em) >= :inicio
      AND COALESCE(agendada_para, iniciada_em) < :fim
      AND erro IS NULL AND itens IS NOT NULL
),
uniao AS (
    SELECT l.fonte_id, COUNT(DISTINCT ci.item_id) AS urls
    FROM leituras l LEFT JOIN consulta_item ci ON ci.consulta_id = l.id
    GROUP BY l.fonte_id
),
fixa AS (
    SELECT fonte_id, MIN(id) AS consulta_id
    FROM leituras WHERE motivo = 'horario_fixo' GROUP BY fonte_id
)
SELECT f.id AS fonte_id, uniao.urls AS rss_continuo, c.itens AS rss_leitura_fixa,
       uniao.urls - c.itens AS urls_adicionais, c.iniciada_em AS leitura_fixa_em
FROM fonte f
LEFT JOIN uniao ON uniao.fonte_id = f.id
LEFT JOIN fixa ON fixa.fonte_id = f.id
LEFT JOIN consulta c ON c.id = fixa.consulta_id
WHERE f.ativa = 1
ORDER BY f.id
"""

COBERTURA_SITEMAP = """
WITH rss AS (
    SELECT DISTINCT i.fonte_id, i.url
    FROM item i JOIN consulta_item ci ON ci.item_id = i.id
    JOIN consulta c ON c.id = ci.consulta_id
    WHERE i.publicado_em >= :inicio_dia AND i.publicado_em < :fim_dia
      AND COALESCE(c.agendada_para, c.iniciada_em) >= :inicio_piloto
      AND COALESCE(c.agendada_para, c.iniciada_em) < :fim_piloto
),
comparacao AS (
    SELECT fonte_id, url, 1 AS rss, NULL AS origem_data FROM rss
    UNION ALL
    SELECT fonte_id, url, 0, {origem_data} FROM sitemap_item WHERE dia = :dia
),
urls AS (
    SELECT fonte_id, url, MAX(rss) AS rss, MAX(origem_data) AS origem_data,
           MAX(origem_data IS NOT NULL) AS sitemap
    FROM comparacao GROUP BY fonte_id, url
)
SELECT fonte_id, SUM(rss) AS rss, SUM(sitemap) AS sitemap,
       SUM(rss * sitemap) AS em_ambos,
       SUM(rss * (1 - sitemap)) AS apenas_rss,
       SUM(sitemap * (1 - rss)) AS apenas_sitemap,
       COUNT(CASE WHEN origem_data = 'publication_date' THEN 1 END) AS sitemap_com_publication_date,
       COUNT(CASE WHEN origem_data = 'caminho' THEN 1 END) AS sitemap_com_data_no_caminho,
       COUNT(CASE WHEN origem_data = 'lastmod' THEN 1 END) AS sitemap_com_lastmod,
       COUNT(CASE WHEN rss = 1 AND origem_data = 'lastmod' THEN 1 END) AS em_ambos_com_lastmod,
       SUM(rss) - COUNT(CASE WHEN rss = 1 AND origem_data <> 'lastmod' THEN 1 END)
           AS apenas_rss_sem_lastmod
FROM urls
WHERE fonte_id IN (SELECT fonte_id FROM sitemap_item WHERE dia = :dia)
GROUP BY fonte_id ORDER BY fonte_id
"""

PARES_SEM_COMUM = """
WITH pares AS (
    SELECT fonte_id, iniciada_em, agendada_para, status_http, em_comum_anterior, itens,
           LAG(iniciada_em) OVER por_fonte AS anterior_em,
           LAG(itens) OVER por_fonte AS itens_anteriores
    FROM consulta
    WHERE erro IS NULL AND itens IS NOT NULL AND status_http IN (200, 304)
    WINDOW por_fonte AS (PARTITION BY fonte_id ORDER BY id)
)
SELECT fonte_id, anterior_em, iniciada_em, itens_anteriores, itens
FROM pares
WHERE status_http = 200 AND em_comum_anterior = 0
  AND itens_anteriores > 0 AND itens > 0
  AND COALESCE(agendada_para, iniciada_em) >= :inicio
  AND COALESCE(agendada_para, iniciada_em) < :fim
ORDER BY iniciada_em, fonte_id
"""

RESPOSTAS = """
SELECT fonte_id, status_http, COUNT(*) AS consultas,
       SUM(erro IS NOT NULL) AS com_erro,
       SUM(CASE WHEN erro LIKE 'feed inválido:%' THEN 1 ELSE 0 END) AS feed_invalido,
       SUM(CASE WHEN ritmo_itens_hora IS NOT NULL THEN 1 ELSE 0 END) AS usaram_ritmo,
       MAX(unixepoch(iniciada_em) - unixepoch(agendada_para)) AS atraso_maximo_segundos
FROM consulta
WHERE COALESCE(agendada_para, iniciada_em) >= :inicio
  AND COALESCE(agendada_para, iniciada_em) < :fim
GROUP BY fonte_id, status_http ORDER BY fonte_id, status_http
"""

CONTEUDO_RSS = """
WITH itens AS (
    SELECT DISTINCT item_id
    FROM consulta_item ci JOIN consulta c ON c.id = ci.consulta_id
    WHERE COALESCE(agendada_para, iniciada_em) >= :inicio
      AND COALESCE(agendada_para, iniciada_em) < :fim
)
SELECT fonte_id, COUNT(*) AS urls, COUNT(NULLIF(TRIM(conteudo), '')) AS com_campo_conteudo,
       COUNT(NULLIF(TRIM(resumo), '')) AS com_resumo,
       SUM(CASE WHEN LENGTH(TRIM(conteudo)) > LENGTH(TRIM(COALESCE(resumo, '')))
                THEN 1 ELSE 0 END) AS conteudo_maior_que_resumo
FROM item JOIN itens ON itens.item_id = item.id
GROUP BY fonte_id ORDER BY fonte_id
"""


def linhas(banco: sqlite3.Connection, sql: str, parametros: dict) -> list[dict]:
    return [dict(linha) for linha in banco.execute(sql, parametros)]


def agenda(banco: sqlite3.Connection, inicio: datetime, fim: datetime) -> dict:
    execucoes = dict(banco.execute(
        "SELECT agendada_para, iniciada_em FROM execucao WHERE agendada_para >= ? AND agendada_para < ?",
        (iso(inicio), iso(fim)),
    ))
    slot = inicio.astimezone(timezone.utc).replace(minute=7, second=0, microsecond=0)
    while slot < inicio:
        slot += timedelta(minutes=30)
    faltantes = []
    while slot < fim:
        # A rodada das :37 fica fora de 03h–09h UTC, conforme o cron do Worker.
        previsto = slot.minute == 7 or not 3 <= slot.hour < 9
        if previsto and iso(slot) not in execucoes:
            faltantes.append(iso(slot))
        slot += timedelta(minutes=30)
    atrasos = [(de_iso(real) - de_iso(prevista)).total_seconds() for prevista, real in execucoes.items()]
    return {
        "execucoes_registradas": len(execucoes), "slots_sem_registro": faltantes,
        "atraso_mediano_segundos": median(atrasos) if atrasos else None,
        "atraso_maximo_segundos": max(atrasos, default=None),
    }


def analisar(banco: sqlite3.Connection, inicio: datetime, fim: datetime) -> dict:
    banco.row_factory = sqlite3.Row
    periodo = {"inicio": iso(inicio), "fim": iso(fim)}
    colunas_sitemap = {coluna["name"] for coluna in banco.execute("PRAGMA table_info(sitemap_item)")}
    cobertura = COBERTURA_SITEMAP.format(
        origem_data="origem_data" if "origem_data" in colunas_sitemap else
        "CASE WHEN fonte_id = 'g1' THEN 'caminho' ELSE 'publication_date' END",
    )
    dias = []
    dia = inicio.astimezone(BRASILIA).replace(hour=0, minute=0, second=0, microsecond=0)
    while dia < fim:
        proximo_dia = dia + timedelta(days=1)
        dias.append({
            "dia_brasilia": str(dia.date()),
            "parcial": dia < inicio or proximo_dia > fim,
            "comparacao_rss": linhas(banco, UNIAO_DIARIA, {
                "inicio": iso(max(dia, inicio)), "fim": iso(min(proximo_dia, fim)),
            }),
            "cobertura_sitemap": linhas(banco, cobertura, {
                "dia": str(dia.date()), "inicio_dia": iso(dia), "fim_dia": iso(proximo_dia),
                "inicio_piloto": periodo["inicio"], "fim_piloto": periodo["fim"],
            }) if colunas_sitemap else [],
        })
        dia = proximo_dia
    return {
        "periodo_utc": periodo, "dias": dias,
        "agenda": agenda(banco, inicio, fim),
        "pares_sem_itens_em_comum": linhas(banco, PARES_SEM_COMUM, periodo),
        "respostas_por_fonte": linhas(banco, RESPOSTAS, periodo),
        "conteudo_rss": linhas(banco, CONTEUDO_RSS, periodo),
        "falhas_sitemap": linhas(banco, """
            SELECT fonte_id, iniciada_em, erro FROM sitemap_leitura
            WHERE erro IS NOT NULL ORDER BY iniciada_em, fonte_id
        """, {}) if colunas_sitemap else [],
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("db", type=Path)
    parser.add_argument("--inicio", required=True, type=de_iso)
    parser.add_argument("--fim", required=True, type=de_iso)
    args = parser.parse_args()
    if args.inicio >= args.fim:
        parser.error("--fim deve ser posterior a --inicio")
    with closing(sqlite3.connect(f"{args.db.resolve().as_uri()}?mode=ro", uri=True)) as banco:
        print(json.dumps(analisar(banco, args.inicio, args.fim), ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
