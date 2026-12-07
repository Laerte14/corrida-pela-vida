# Corrida Pela Vida — Pipeline de Dados Medallion e Painel de BI

Projeto Extensionista Integrador VI — **Implementação de Inteligência de Negócios**
Engenharia de Software — UNIVAG — 2026/2

**Autores:** João Lucas de Oliveira Martins · João Pedro Felismino Chiroli · Laerte De Lara
**Orientador:** Prof. Germano Manente Neto

---

## Sobre o projeto

A **Corrida Pela Vida** é uma corrida solidária em que cada inscrição vale **2 kg de alimento** doados.
Os dados das edições de 2023, 2024 e 2025 estavam em três planilhas diferentes, com colunas, formatos
e problemas distintos (linhas vazias, duplicadas, CPFs inválidos).

Este projeto organiza esses dados em um **pipeline automatizado** e entrega um **painel de BI** e uma
**análise de mineração de dados** para apoiar a organização das próximas edições.

![Visão geral do painel](docs/painel/painel_1.png)

## Arquitetura

```
Planilhas 2023/2024/2025
        │
        ▼
 Apache Airflow (Docker) ── DAG corrida_pela_vida_medallion
        │
        ├── 1. verificar_planilhas
        ├── 2. carregar_bronze    → dados brutos
        ├── 3. construir_silver   → limpeza, padronização, ID anonimizado (HMAC-SHA256)
        ├── 4. construir_gold     → modelo estrela (fato + dimensões)
        ├── 5. validar_gold       → regras de qualidade
        ├── 6. minerar_dados      → árvore de decisão (scikit-learn)
        └── 7. exportar_csv       → CSVs para o Power BI
        │
        ▼
 SQLite (Bronze / Silver / Gold)  →  CSVs  →  Power BI
```

**Modelo estrela (camada Gold):** `fato_retirada_kit` + `dim_edicao`, `dim_participante`,
`dim_faixa_etaria`, `dim_modalidade`.

## Tecnologias

- Apache Airflow 2.10.5 (Docker)
- Python (pandas, scikit-learn, openpyxl)
- SQLite
- Power BI (tema escuro personalizado, 4 páginas)

## Estrutura do repositório

```
airflow/
  dags/                    código do pipeline (DAG + ETL + mineração)
  dados/entrada/           onde ficam as planilhas (NÃO versionadas)
  dados/saida/             banco e CSVs gerados (NÃO versionados)
  Dockerfile               imagem com as bibliotecas já instaladas (funciona sem internet)
  docker-compose.yml
  .env.exemplo             modelo do arquivo de segredo
  INICIAR_AIRFLOW.bat      atalho para Windows
powerbi/
  corrida_pela_vida_tema.json   tema do painel
  fundos/                       imagens de fundo das páginas (1920×1080)
docs/
  painel/                  capturas das 4 páginas do painel
  Corrida_Pela_Vida_Pre-banca.pdf
  Banner_Corrida_Pela_Vida.pdf
```

## Como executar

Pré-requisito: **Docker Desktop** instalado.

1. Entre na pasta `airflow`.
2. Copie `.env.exemplo` para `.env` e troque o valor de `SALT_SEGREDO` por uma frase secreta.
3. Coloque as planilhas das edições em `airflow/dados/entrada/`.
4. Rode:
   ```bash
   docker compose up -d --build
   ```
5. Abra http://localhost:8080 (usuário `admin`). A senha aparece com:
   ```bash
   docker compose exec airflow cat /opt/airflow/standalone_admin_password.txt
   ```
6. Ative e execute a DAG `corrida_pela_vida_medallion`. Os CSVs saem em `airflow/dados/saida/`.
7. No Power BI, importe os CSVs (localidade **Inglês (EUA)**) e aplique o tema de `powerbi/`.

## Principais resultados

- A arrecadação de alimentos **dobrou** entre a primeira e a última edição.
- As **mulheres passaram a ser maioria** entre os participantes.
- Quem já correu antes tem **até 3 vezes mais chance de voltar**; o modelo estima cerca de
  **401 retornantes** para 2026.
- O pipeline tratou **210 linhas vazias** e **11 registros duplicados** automaticamente.

## Mineração de dados

Árvore de decisão (`max_depth=2`, `class_weight="balanced"`) com validação cruzada estratificada
(5 partes) para prever se um participante volta na edição seguinte. AUC ≈ 0,57, recall 71,9%:
o modelo é usado como **apoio para entender perfis**, não como previsão individual.

## Proteção de dados (LGPD)

- As planilhas originais e o banco `.db` **não estão neste repositório** (contêm nome e CPF).
- O participante é identificado por um **ID anonimizado** (HMAC-SHA256 com segredo guardado no `.env`).
- O arquivo `.env` com o segredo **não é versionado**.
- Menores de 18 anos aparecem apenas em dados agregados.

## Uso de IA generativa

Ferramentas de IA generativa foram usadas como apoio no código, nas medidas DAX e na documentação.
