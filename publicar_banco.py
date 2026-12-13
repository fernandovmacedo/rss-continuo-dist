"""Gera a cópia publicável do banco: sem texto integral, fora do modo WAL e compactada.

Uso: python publicar_banco.py dados/rss.db dados/rss-pub.db
"""

import sqlite3
import sys
from pathlib import Path

# Páginas pequenas reduzem os bytes baixados por consulta no sql.js-httpvfs.
TAMANHO_PAGINA = 1024


def publicar(origem: Path, destino: Path) -> None:
    destino.unlink(missing_ok=True)
    with sqlite3.connect(origem) as banco:
        banco.execute("VACUUM INTO ?", (str(destino),))
    copia = sqlite3.connect(destino)
    copia.execute("UPDATE item SET conteudo = NULL")
    copia.execute("DROP TABLE IF EXISTS sitemap_item")
    copia.execute("DROP TABLE IF EXISTS sitemap_leitura")
    copia.commit()
    copia.execute("PRAGMA journal_mode = DELETE")
    copia.execute(f"PRAGMA page_size = {TAMANHO_PAGINA}")
    copia.execute("VACUUM")
    copia.close()


if __name__ == "__main__":
    publicar(Path(sys.argv[1]), Path(sys.argv[2]))
