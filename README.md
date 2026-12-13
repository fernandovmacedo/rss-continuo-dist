# rss-continuo-dist

Rotina de coleta contínua de feeds RSS. Este repositório é gerado a partir de
um repositório de desenvolvimento; alterações feitas aqui serão sobrescritas.

- `coletor.py` consulta as fontes vencidas de `fontes.json` e grava no SQLite.
- `publicar_banco.py` gera a cópia pública do banco, sem o texto integral.
- `.github/workflows/coleta.yml` baixa o banco do Cloudflare R2, roda a coleta
  e envia o banco, as respostas brutas e a cópia pública.

Banco publicado: <https://pub-3d80c8c5b7a74c82a63c0b5821fbd7ce.r2.dev/rss.db>.
Cópias diárias: `https://pub-3d80c8c5b7a74c82a63c0b5821fbd7ce.r2.dev/versoes/AAAA-MM-DD.db`.
