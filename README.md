# Projeto BI de Voos 2025: LATAM, Azul e GOL

Mini-projeto de BI ponta a ponta sobre voos de 2025: arquivo CSV bruto → ETL no **Databricks Free Edition** (PySpark, camadas Bronze/Silver/Gold) → modelo dimensional → dashboard de duas páginas no **Power BI Desktop**.

> **Links obrigatórios**
>
> - Vídeo de apresentação (até 5 min): `[COLE AQUI O LINK DO VÍDEO]`
> - Relatório Power BI (`.pbix`): `powerbi/dashboard_voos.pbix`
> - Repositório GitHub: [github.com/GUTOMQ/Projeto_Avaliativo_ETL_Curso_SCTEC.git](https://github.com/GUTOMQ/Projeto_Avaliativo_ETL_Curso_SCTEC.git)

**Autor(a):** `GUSTAVO MACHADO QUEIROGA` · **Curso:** Análise de Dados com Python T4 · Módulo 2 · Projeto avaliativo · Semana 13

---

## Sumário

1. [Apresentação do projeto](#1-apresentação-do-projeto)
2. [Informações sobre a base de dados](#2-informações-sobre-a-base-de-dados)
3. [Arquitetura e processamento dos dados](#3-arquitetura-e-processamento-dos-dados)
4. [Instruções de execução](#4-instruções-de-execução)
5. [Regras de tratamento e qualidade dos dados](#5-regras-de-tratamento-e-qualidade-dos-dados)
6. [Indicadores e resultados](#6-indicadores-e-resultados)
7. [Melhorias futuras](#7-melhorias-futuras)
8. [Mapa de evidências por critério de avaliação](#8-mapa-de-evidências-por-critério-de-avaliação)
9. [Segurança, privacidade e uso de IA](#9-segurança-privacidade-e-uso-de-ia)

---

## 1. Apresentação do projeto

### Contexto do problema

Uma equipe de inteligência de negócios quer acompanhar a operação de voos de **LATAM, Azul e GOL**. O arquivo recebido tem formatos de data diferentes, nomes de companhia inconsistentes, valores monetários e de distância misturados com texto, marcadores de ausência variados e texto com codificação corrompida. Antes de qualquer gráfico, é preciso transformar os registros em uma base confiável e registrar o que foi alterado, rejeitado e por quê.

### Objetivo

Auditar a qualidade do arquivo, tratar os dados exclusivamente no Databricks Free Edition, registrar rejeições com motivo e entregar uma camada Gold que alimenta um dashboard interativo com indicadores de ocupação, pontualidade, rotas e qualidade dos dados.

### Público

Pessoas gestoras de operação e de inteligência de negócios, que precisam decidir onde investigar ocupação, pontualidade e rotas.

### Pergunta central

> Como variam a ocupação e a pontualidade dos voos realizados por companhia, mês e rota, e quais recortes merecem investigação operacional?

### Perguntas de negócio e onde são respondidas

| # | Pergunta                                                                         | Onde no dashboard                                                      |
| - | -------------------------------------------------------------------------------- | ---------------------------------------------------------------------- |
| 1 | Quantos voos válidos e como se distribuem por companhia e mês?                 | Página 1: cartões e gráfico de linhas                               |
| 2 | Qual a ocupação média ponderada por companhia?                                | Página 1: cartões e barras de ocupação                             |
| 3 | Qual a proporção de voos realizados que chegaram até 15 min após o previsto? | Página 1: cartões e barras de pontualidade                           |
| 4 | Quais rotas têm maior volume e quais têm maiores atrasos médios?              | Página 2: top 10 de rotas, tabela de atraso, matriz origem × destino |
| 5 | Como se distribuem cancelamentos e demais status?                                | Página 2: gráfico de status                                          |
| 6 | Que limitações de qualidade, cobertura, privacidade ou viés afetam a leitura? | Página 2: cartões de qualidade e notas; seção 6 deste README       |

---

## 2. Informações sobre a base de dados

| Item                                   | Descrição                                                                                                                                   |
| -------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------- |
| Arquivo                                | `dataset_voos_aviacao_2025.csv`                                                                                                             |
| Origem                                 | Pasta compartilhada do Google Drive indicada pelo curso: https://drive.google.com/drive/folders/1J8LLGx3m2vLqPi5ZL3d9xezaw2Cth2Nr?usp=sharing |
| Data de obtenção                     | `13/12/2026`                                                                                                                                |
| Licença / redistribuição            | Não informada na origem. Por isso **o CSV não está versionado neste repositório**.                                                  |
| Finalidade                             | Exercício didático de BI (Módulo 2).                                                                                                       |
| Tamanho bruto                          | 300.000 linhas e 17 colunas                                                                                                                   |
| Período abrangido (após a qualidade) | 01/01/2025 a 31/12/2025                                                                                                                       |
| Voos analisados (válidos)             | **294.450**                                                                                                                             |
| Voos rejeitados                        | 5.550 (ver seção 5)                                                                                                                         |

### Colunas (17)

`id_voo`, `companhia`, `numero_voo`, `data_voo`, `aeroporto_origem`, `aeroporto_destino`, `aeronave_modelo`, `hora_partida_prevista`, `hora_chegada_prevista`, `hora_partida_real`, `hora_chegada_real`, `assentos_ofertados`, `passageiros`, `distancia_km`, `tarifa_media`, `status_voo`, `motivo_ocorrencia`.

### Limitações da amostra

Os resultados descrevem **somente este dataset**. Eles não representam necessariamente toda a operação aérea das companhias nem o desempenho oficial delas. Detalhes na seção 6.

---

## 3. Arquitetura e processamento dos dados

### Fluxo

```
CSV (Google Drive, acesso autorizado)
      │  upload manual
      ▼
Volume Databricks: workspace.default.dados_voos
      │
      ▼
BRONZE  voos_bronze        cópia fiel, tudo como texto (+ _arquivo_origem, _data_carga)
      │
      ▼
SILVER  voos_silver        tipos, categorias e regras aplicadas (só voos válidos)
        voos_rejeitados    registros rejeitados + motivo_rejeicao
      │
      ▼
GOLD    fato_voo + dim_companhia, dim_origem, dim_destino, dim_status, dim_data
      │
      ▼
Power BI Desktop (conector Databricks) → dashboard_voos.pbix (2 páginas)
```

![Fluxo do pipeline](docs/diagrama_fluxo.png)

### Componentes e responsabilidades

| Componente                         | Responsabilidade                                                        |
| ---------------------------------- | ----------------------------------------------------------------------- |
| Google Drive                       | Guarda o CSV original (origem autorizada, não alterada).               |
| Volume `dados_voos` (Databricks) | Recebe o CSV carregado; acesso restrito.                                |
| Notebook `etl_voos` (PySpark)    | Executa todo o ETL, as validações e o log.                            |
| Tabelas Delta (Unity Catalog)      | Armazenam Bronze, Silver, rejeitados, Gold e o log de execução.       |
| Power BI Desktop                   | Consome a Gold, modela, calcula as medidas DAX e apresenta o dashboard. |

### Finalidade de cada camada

| Camada     | Tabela(s)                             | Finalidade                                                                                                                                                                  |
| ---------- | ------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Bronze     | `workspace.default.voos_bronze`     | Cópia fiel da origem, lida 100% como texto (`inferSchema=False`). Recebe só duas colunas de rastreabilidade: `_arquivo_origem` e `_data_carga`. Nada é limpo aqui. |
| Silver     | `workspace.default.voos_silver`     | Dados tipados, padronizados e validados. Mantém `companhia_original` e `data_voo_original` para comparar antes/depois.                                                 |
| Rejeitados | `workspace.default.voos_rejeitados` | Registros não carregados na Silver, cada um com um único `motivo_rejeicao`. Acesso restrito; não alimenta KPIs.                                                        |
| Gold       | `fato_voo`, `dim_*`               | Modelo dimensional para o BI.                                                                                                                                               |
| Log        | `workspace.default.log_execucao`    | Uma linha por execução: lidas, válidas, rejeitadas, reconciliação, linhas da fato e FKs órfãs.                                                                       |

### Granularidade da tabela fato

**`fato_voo`: uma linha por voo válido (`id_voo` único).** Voo *válido* passou na qualidade; é diferente de voo *realizado*, que é um valor de status.

| Tabela            | Grão                                 | Linhas  |
| ----------------- | ------------------------------------- | ------- |
| `fato_voo`      | 1 por `id_voo` válido              | 294.450 |
| `dim_companhia` | 1 por companhia padronizada           | 3       |
| `dim_origem`    | 1 por código de aeroporto de origem  | 20      |
| `dim_destino`   | 1 por código de aeroporto de destino | 20      |
| `dim_status`    | 1 por status padronizado              | 2       |
| `dim_data`      | 1 por data                            | 365     |

### Modelo no Power BI

Cinco relacionamentos, todos **1:N**, filtro único, da dimensão para a fato (todos ativos):

| Dimensão                        | → | Fato                        |
| -------------------------------- | -- | --------------------------- |
| `dim_companhia[companhia_key]` | → | `fato_voo[companhia_key]` |
| `dim_origem[origem_key]`       | → | `fato_voo[origem_key]`    |
| `dim_destino[destino_key]`     | → | `fato_voo[destino_key]`   |
| `dim_status[status_key]`       | → | `fato_voo[status_key]`    |
| `dim_data[data]`               | → | `fato_voo[data_voo]`      |

`dim_data` está marcada como tabela de datas; `mes_nome` é ordenado por `mes_num` e `dia_semana` por `dia_semana_num`. As medidas ficam na tabela `Medidas`. A coluna calculada `Rota` (`origem → destino`) fica na `fato_voo`. Origem e destino são dimensões separadas, sem relacionamento muitos-para-muitos.

### Estrutura do repositório

```
projeto-aviacao-bi/
├── databricks/
│   └── notebooks/etl_voos.py      # notebook PySpark exportado do Databricks
├── powerbi/
│   ├── dashboard_voos.pbix
│   └── medidas.dax                # medidas e coluna calculada (referência)
├── docs/
│   ├── diagrama_fluxo.png
│   └── evidencias/                # prints: Bronze, reconciliação, FKs, tabela de medidas, dashboard
├── README.md
├── .env.example                   # sem valores secretos
└── .gitignore                     # ignora CSV, .env e dados
```

---

## 4. Instruções de execução

### Requisitos

- Conta no **Databricks Free Edition** (Unity Catalog, catálogo `workspace`).
- **Power BI Desktop** gratuito.
- Acesso autorizado à pasta do Google Drive com o CSV.
- Nenhum ambiente local de ETL, banco externo ou biblioteca adicional é necessário. Todo o processamento ocorre no Databricks.

### Passo a passo

1. **Obter o CSV** na pasta compartilhada do Google Drive, com acesso autorizado.
2. **Carregar no Databricks:** *Catalog → workspace → default → dados_voos → Upload to this volume*. Caminho esperado: `/Volumes/workspace/default/dados_voos/dataset_voos_aviacao_2025.csv`.
3. **Importar o notebook** `databricks/notebooks/etl_voos.py` (*Workspace → Import*).
4. **Conferir a configuração** na primeira célula (`CATALOGO`, `ESQUEMA`, `VOLUME`, `ARQUIVO`).
5. **Executar com Run all.** Ordem: configuração e verificação do arquivo → Bronze → auditoria → Silver (texto; datas, horários e números; ajustes; rejeitados) → Gold → validações e log.
6. **Conferir a validação** impressa ao final (seção 5): reconciliação `True`, `id_voo` único e 0 FKs órfãs. O notebook interrompe a execução (`assert`) se alguma dessas verificações falhar.
7. **Conectar o Power BI à Gold:** *Obter dados → Databricks*, informando *Server hostname* e *HTTP Path* do SQL Warehouse (*SQL Warehouses → Connection details*). Autenticar com token pessoal ou OAuth. **Nunca versione o token.** Selecionar `workspace → default` e as 6 tabelas da Gold (`fato_voo` e as 5 dimensões), modo Importar.
8. **Abrir e atualizar o `.pbix`:** abrir `powerbi/dashboard_voos.pbix` no Power BI Desktop → *Página Inicial → Atualizar*. Se a origem pedir credenciais, refaça a autenticação do Databricks.

### Reexecução (idempotência)

Bronze, Silver, rejeitados e Gold usam `overwrite`: rodar o notebook de novo recria as tabelas sem duplicar dados. O único registro que acumula é `log_execucao` (modo `append`), git add .
git commit -m "Atualização do projeto"
git pushde propósito, para guardar o histórico de execuções.

### Registro do ambiente

| Registro           | Valor                                                                                                                                                                                          |
| ------------------ | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Plataforma         | Databricks Free Edition (serverless, PySpark) · `runtime (Spark): 4.2.0`                                                                                                                    |
| Entrada            | `/Volumes/workspace/default/dados_voos/dataset_voos_aviacao_2025.csv`                                                                                                                        |
| Saídas            | `workspace.default`: `voos_bronze`, `voos_silver`, `voos_rejeitados`, `fato_voo`, `dim_companhia`, `dim_origem`, `dim_destino`, `dim_status`, `dim_data`, `log_execucao` |
| Última execução | `17/12/2026`                                                                                                                                                                                 |

---

## 5. Regras de tratamento e qualidade dos dados

### Auditoria inicial (Bronze, 300.000 linhas)

| Achado                        | Resultado                                                                                                                       |
| ----------------------------- | ------------------------------------------------------------------------------------------------------------------------------- |
| Formatos de data              | `dd/MM/yyyy`: 120.195 · `yyyy-MM-dd`: 179.805 · nenhum outro                                                              |
| Duplicidade de `id_voo`     | 3.000 ids repetidos, todos **cópias exatas** (297.000 ids distintos)                                                     |
| Companhias                    | Variações de caixa, espaço e nome longo; mais **VOEPASS** (606 linhas), fora do escopo                                 |
| Status                        | Apenas `REALIZADO` (292.218) e `CANCELADO` (7.782), com variações de caixa e espaço                                      |
| Texto corrompido              | Cerca de 3.900 linhas de `motivo_ocorrencia` com UTF-8 lido como Latin-1 (`ManutenÃ§Ã£o`)                               |
| Marcadores de ausência       | `NULL`, `N/A`, `-`, `SEM INFORMAÇÃO`; e `--:--` nos horários                                                       |
| `motivo_ocorrencia` ausente | 210.386 linhas. **Nulo significa "não informado", não "sem ocorrência".**                                              |
| Números                      | `distancia_km` com sufixo `km` e vírgula decimal; `tarifa_media` com `R$`, vírgula e ponto                            |
| Horários reais ausentes      | `--:--` e `N/A`                                                                                                             |
| Rotas inconsistentes          | Voos com aeroporto de origem igual ao de destino (ex.: VIX → VIX), percebidos na análise exploratória do dashboard; 450 voos |

### Regras de normalização

- **Nulos:** espaços vazios, `NULL`, `NONE`, `NA`, `N/A`, `-` e `SEM INFORMAÇÃO` viram nulo. Antes, o texto corrompido é consertado (senão `SEM INFORMAÃÃO` escaparia). O conserto só atua sobre `Ã`/`Â` seguido de caractere U+0080–U+00BF, para não danificar `INFORMAÇÃO` escrito corretamente.
- **Trim robusto:** remove também o espaço não separável (U+00A0).
- **Companhia:** `LATAM*` → LATAM; `AZUL*` → AZUL; `GOL*` → GOL. O valor original é guardado em `companhia_original`. Valores desconhecidos (VOEPASS) ficam nulos e são rejeitados, nunca mapeados.
- **Status:** `REALIZADO` e `CANCELADO`, sem inventar categorias.
- **Aeronave e aeroportos:** maiúsculas, sem inferir cidade ou município.
- **Datas:** parser com formato explícito para os dois padrões observados; data inexistente (`31/04/2025`, `30/02/2025`, `00/00/0000`, mês 13) vira nula e é rejeitada.
- **Números:** remove `R$`, `km` e espaços. Se há vírgula, remove os pontos (milhar) e troca a vírgula por ponto (`1.234,50` → `1234.50`). Se não há vírgula, o ponto é decimal (`419.40`). Verificado: todos os valores "só ponto" de `tarifa_media` têm exatamente 2 casas decimais, logo não há milhar ambíguo. Identificadores (`id_voo`, `numero_voo`) nunca viram número.
- **Sem imputação:** tarifa, horário ou passageiros ausentes ficam nulos e sinalizados.

### Definição de pontual e atrasado

> **Regra didática do exercício, não uma definição oficial das companhias.**
> `atraso_chegada_min = horário real − horário previsto` (chegada), com ajuste de meia-noite.
> **Pontual (`pontual_15min = 1`):** voo `REALIZADO`, horários previsto e real válidos e `atraso ≤ 15 min`. Chegada antecipada (atraso negativo) conta como pontual.
> **Atrasado (`0`):** realizado, horários válidos e `atraso > 15 min`.
> **Nulo:** voo não realizado ou sem horário válido.

### Tratamento de horários e meia-noite

Horários `HH:MM` são convertidos em minutos desde 00:00. Diferença `< −12 h` → soma 24 h (previsto 23:55, real 00:20 → +25 min).

**Exceção documentada (extensão da regra):** há voos com chegada prevista `00:0x` e real `23:5x`. A regra original os contaria como atraso de cerca de 23 h. Como todos seguem o mesmo padrão (chegada antecipada de poucos minutos), foi aplicada a correção **simétrica**: diferença `> +12 h` → subtrai 24 h, sinalizada em `flag_ajuste_meia_noite_invertido`. Na `fato_voo` final há **273** voos com esse ajuste (eram 280 na base de 300.000 linhas, antes das rejeições). Efeito: o atraso máximo caiu de 1.439 para 308 min e não restou nenhum atraso extremo (> 12 h).

### Critérios de rejeição

Cada linha recebe **um único motivo**, em ordem de prioridade (sem sobreposição):

| Motivo                                                                 | Linhas          |
| ---------------------------------------------------------------------- | --------------- |
| `id_voo` duplicado (linha idêntica; mantida a 1ª)                  | 3.000           |
| Data inválida (inexistente)                                           | 900             |
| Companhia fora do escopo ou não reconhecida (VOEPASS)                 | 600             |
| Assentos inválidos (nulo ou ≤ 0)                                     | 300             |
| Data fora do período de 2025 (nov/2024, dez/2024, jan/2026, fev/2026) | 300             |
| Rota inválida (origem igual ao destino)                               | 450             |
| **Total rejeitado**                                              | **5.550** |

A regra de rota inválida é a última da cadeia. Ela foi acrescentada depois da análise exploratória do dashboard, que mostrou rotas como VIX → VIX; o notebook foi reexecutado do início ao fim com ela. Os registros rejeitados ficam em `voos_rejeitados`, com acesso restrito, para auditoria. Nenhum registro é excluído silenciosamente.

### Reconciliação (evidência de rastreabilidade)

```
lidas: 300.000 = válidas: 294.450 + rejeitadas: 5.550   → reconcilia: True
id_voo único na Silver: True
intervalo de datas na Silver: 2025-01-01 a 2025-12-31
voos com origem = destino na fato: 0
```

### Validações da Gold

- `fato_voo` = 294.450 linhas, igual à Silver; `id_voo` único.
- Chaves estrangeiras sem correspondência: **0** em companhia, origem, destino, status e data.
- Contagens: 3 companhias, 20 origens, 20 destinos, 2 status, 365 datas.
- Os KPIs calculados no notebook coincidem com os do Power BI (seção 6).

### Flags e exceções adicionais

| Situação                                                                  | Tratamento                                                                      |
| --------------------------------------------------------------------------- | ------------------------------------------------------------------------------- |
| Passageiros nulos (4.669 na Bronze)                                         | Todos em voos `CANCELADO`. Nenhum voo realizado tem passageiros nulos.        |
| Cancelados com passageiros preenchidos (cerca de 3.000)                     | Incomum. A **ocupação é calculada apenas para `REALIZADO`**.         |
| Passageiros > assentos (581 voos realizados)                                | Mantidos, **sem corte em 100%**, com `flag_pass_acima_assentos`.        |
| 874 voos realizados sem horário de chegada real                            | Válidos, mas fora do denominador da pontualidade.                              |
| `distancia_km` ≤ 0 (cerca de 300) e `tarifa_media` ≤ 0 (cerca de 180) | Valor impossível vira **nulo** com flag; o original permanece na Bronze. |

---

## 6. Indicadores e resultados

### KPIs e fórmulas (medidas DAX em `powerbi/medidas.dax`)

| KPI                                                | Numerador                      | Denominador                      | Filtros                                                                                                            |
| -------------------------------------------------- | ------------------------------ | -------------------------------- | ------------------------------------------------------------------------------------------------------------------ |
| **Voos**                                     | `DISTINCTCOUNT(id_voo)`      | n/a                              | contexto de filtro                                                                                                 |
| **Voos realizados**                          | voos com status `REALIZADO`  | n/a                              | n/a                                                                                                                |
| **Ocupação %**                             | soma de passageiros            | soma de assentos ofertados       | `REALIZADO` e passageiros preenchido. É **ponderada**; não é a média simples das porcentagens por voo. |
| **Voos com horário válido**                | n/a                            | n/a                              | `REALIZADO` e `atraso_chegada_min` preenchido (denominador da pontualidade)                                    |
| **Pontualidade %**                           | voos com `pontual_15min = 1` | voos com horário válido        | n/a                                                                                                                |
| **Atraso médio (min)**                      | soma de `atraso_chegada_min` | nº de voos com horário válido | `REALIZADO`; inclui chegadas antecipadas (negativas)                                                             |
| **Cancelamento %**                           | voos `CANCELADO`             | todos os voos                    | n/a                                                                                                                |
| **% dos voos**                               | voos do status                 | todos os voos                    | `REMOVEFILTERS(dim_status)`; participação de cada status                                                       |
| **Atraso médio (rotas com volume mínimo)** | idem Atraso médio             | idem                             | só exibe a rota se tiver **≥ 300** voos com horário válido                                               |

```DAX
Voos = DISTINCTCOUNT(fato_voo[id_voo])
Voos realizados = CALCULATE([Voos], dim_status[status_key] = "REALIZADO")
Passageiros = CALCULATE(SUM(fato_voo[passageiros]), dim_status[status_key] = "REALIZADO")
Assentos (realizados com passageiros) =
    CALCULATE(SUM(fato_voo[assentos_ofertados]),
              dim_status[status_key] = "REALIZADO", NOT ISBLANK(fato_voo[passageiros]))
Ocupação % = DIVIDE([Passageiros], [Assentos (realizados com passageiros)])
Voos com horário válido =
    CALCULATE([Voos], dim_status[status_key] = "REALIZADO", NOT ISBLANK(fato_voo[atraso_chegada_min]))
Voos pontuais = CALCULATE([Voos], fato_voo[pontual_15min] = 1)
Pontualidade % = DIVIDE([Voos pontuais], [Voos com horário válido])
Atraso médio (min) =
    CALCULATE(AVERAGE(fato_voo[atraso_chegada_min]), dim_status[status_key] = "REALIZADO")
```

As demais medidas (cancelamento, qualidade, rotas) estão em `powerbi/medidas.dax`.

### Dashboard

**Página 1: Operação de voos 2025.** Cartões por companhia (voos, realizados, ocupação, voos com horário válido, pontualidade, atraso médio), linha de voos por mês, barras de pontualidade e de ocupação por companhia, segmentadores de mês, companhia e status. Os cartões de contagem mostram o número exato (medidas de texto formatadas), para o denominador da pontualidade ficar visível. A mesma cor identifica cada companhia em todos os visuais.

**Página 2: Rotas e qualidade dos dados.** Top 10 rotas por volume, tabela de rotas com atraso médio (somente rotas com ≥ 300 voos com horário válido), matriz origem × destino com escala de cor, distribuição de status, cartões de qualidade e notas de interpretação.

### Resultados (amostra de 2025, 294.450 voos válidos)

Valores **conferidos entre o Databricks e o Power BI**; coincidem.

| Companhia       | Voos              | Realizados        | Ocupação %     | Voos c/ horário válido | Pontualidade %   | Atraso médio (min) |
| --------------- | ----------------- | ----------------- | ---------------- | ------------------------ | ---------------- | ------------------- |
| AZUL            | 85.278            | 83.078            | 80,84%           | 82.852                   | 69,84%           | 15,8                |
| GOL             | 97.138            | 94.419            | 80,75%           | 94.138                   | 65,80%           | 18,3                |
| LATAM           | 112.034           | 109.304           | 80,85%           | 108.937                  | 70,05%           | 16,0                |
| **Total** | **294.450** | **286.801** | **80,81%** | **285.927**        | **68,59%** | **16,7**      |

O total de pontualidade é ponderado por voos com horário válido, não a média simples das três companhias.

### Principais achados

1. **Volume por mês:** dezembro foi o mês de maior volume (cerca de 32 mil voos) e abril/maio os menores (cerca de 21 mil), com picos também em janeiro e julho.
2. **Ocupação:** praticamente igual entre as três companhias (80,75% a 80,85%); nesta amostra ela não diferencia a operação.
3. **Pontualidade por companhia:** a GOL teve 65,8% de chegadas até 15 min, cerca de 4 pontos abaixo de LATAM (70,05%) e AZUL (69,84%), em 94.138 voos com horário válido. A GOL também teve o maior atraso médio (18,3 min). **Recomenda-se investigar por rota e mês** antes de qualquer conclusão sobre causa.
4. **Cancelamentos:** 7.649 voos cancelados (2,60% dos voos válidos), fora do cálculo de ocupação e pontualidade.
5. **Cauda de atrasos:** o atraso médio (cerca de 16,7 min) é bem maior que a mediana (cerca de 5 min, medida na Silver antes do filtro de 2025 e das últimas rejeições), o que indica uma cauda de atrasos longos. A média sozinha pode exagerar.
6. **Rotas de maior volume:** as 10 maiores rotas somam 60.290 voos (**20,5%** do total) e envolvem principalmente GRU, BSB, CGH e GIG. A líder, GRU → BSB, tem 10.696 voos, bem mais que o sentido inverso, BSB → GRU (7.794). Essa assimetria é uma característica desta amostra e não foi investigada.
7. **Rotas com maior atraso:** entre as rotas com mais de 1.000 voos com horário válido, os maiores atrasos médios foram GRU → VIX (21,2 min; 60,5% de pontualidade), GRU → MCZ (20,9 min), SDU → CNF (20,8 min), GRU → GYN (20,5 min), GRU → FLN e GRU → REC (20,3 min cada), CGH → BSB (20,2 min, em 7.339 voos) e GRU → BEL (20,2 min), contra 16,7 min na média geral.
8. **Aeroportos de origem:** GRU (19,6 min), SDU (19,3 min) e CGH (18,9 min) concentram os maiores atrasos médios; o quarto colocado, POA, tem 16,1 min, e BSB tem o menor (14,0 min). Recomenda-se investigar esses três aeroportos. O dado **não indica causa**: eles também estão entre os de maior volume.
9. **Qualidade:** 874 voos realizados sem horário de chegada real, 581 realizados com passageiros acima dos assentos e 273 com ajuste de meia-noite invertido.

### Limitações e possíveis vieses

- **Amostragem:** o arquivo não prova cobertura de toda a operação; os resultados valem para este dataset.
- **Seleção:** a pontualidade considera só voos realizados com horário válido. Cancelados e os 874 realizados sem chegada real ficam fora, o que pode fazer o indicador parecer melhor que a experiência total.
- **Cobertura da tabela de rotas:** ela exibe rotas com **pelo menos 300** voos com horário válido, para evitar conclusões em grupos pequenos. Isso cobre 262.879 dos 285.927 voos com horário válido (**91,9%**); as rotas menores não aparecem na tabela nem na matriz.
- **Medição:** horários ausentes (`--:--`, `N/A`) podem afetar companhias de forma diferente.
- **Escopo:** 600 linhas da VOEPASS foram rejeitadas por estarem fora das três companhias.
- **Período:** 300 voos fora de 2025 foram rejeitados.
- **Base didática:** os totais redondos de rejeição (3.000, 900, 600, 300, 300 e 450) sugerem um dataset com problemas inseridos, e não uma extração operacional real.
- **Rotas inconsistentes:** os 450 voos com origem igual ao destino (0,15% das linhas lidas) foram rejeitados. A regra foi criada depois da análise exploratória, e não na auditoria inicial; isso mostra que a auditoria inicial não cobre todos os problemas possíveis e que outros podem existir.
- **Qualidade do status:** cancelados com passageiros preenchidos sugerem que `passageiros` pode não ter o mesmo significado para voos cancelados.
- **Regra didática:** "pontual até 15 min" não é definição oficial das companhias.
- **Associação ≠ causa:** o dashboard não prova causa nem irregularidade. A leitura correta é "nesta amostra e neste recorte, observamos X; recomenda-se investigar Y".
- **Privacidade:** não há dados de passageiros, mas a combinação de data, rota, horário e número do voo pode permitir associação com informações externas. O CSV e o `.pbix` (que pode conter cópia dos dados) devem ter acesso restrito.

---

## 7. Melhorias futuras

- **Carga incremental** com `MERGE` (upsert) por `id_voo`, em vez do reprocessamento completo.
- **Testes automatizados** das funções de conversão (data ISO e `dd/MM/yyyy`, `R$ 1011,00`, `756 km`, travessia de meia-noite, atraso negativo) e das regras de rejeição (inclusive rota com origem igual ao destino).
- **SCD tipo 1/2** nas dimensões (por exemplo, histórico de nome de companhia), caso a fonte passe a trazer histórico.
- **Orquestração e monitoramento** (Jobs do Databricks, alertas de falha e de variação de volume), aproveitando a tabela `log_execucao`.
- **Controle de acesso e publicação autorizada** dos dados e do relatório.
- **Mais verificações de consistência** na auditoria inicial (por exemplo, origem igual ao destino e distância incompatível com a rota).
- Análises adicionais: mediana e distribuição do atraso, pontualidade por rota e mês com intervalo de confiança, e comparação de aeroportos controlando pelo volume.

---

## 8. Mapa de evidências por critério de avaliação

Onde encontrar a evidência de cada critério (entrega: 10 pontos).

| #  | Critério                               | Evidência neste projeto                                                                                                                                                                             |
| -- | --------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| 01 | Clareza do vídeo                       | Vídeo de até 5 min, na ordem do roteiro (link no topo deste README e no AVA).                                                                                                                      |
| 02 | Domínio técnico                       | Vídeo: ETL, modelo dimensional, pelo menos duas medidas DAX (`Ocupação %`, `Pontualidade %`) e interpretação. Seções 3, 5 e 6.                                                            |
| 03 | Arquivos e versionamento                | Estrutura da seção 3; commits pequenos e semânticos no GitHub; `.gitignore` e `.env.example`.                                                                                                 |
| 04 | Documentação                          | Este README (7 itens obrigatórios, passo a passo da seção 4, links no topo).                                                                                                                      |
| 05 | Arquitetura e organização             | Fluxo e componentes na seção 3; diagrama em `docs/diagrama_fluxo.png`.                                                                                                                           |
| 06 | Auditoria e qualidade                   | Seção 5: auditoria da origem, Bronze preservada, contagens e problemas, `voos_rejeitados` com motivo, sem exclusão silenciosa.                                                                  |
| 07 | Regras de negócio e transformação    | Seção 5 e notebook `etl_voos.py`: padronização, datas, horários, números, ocupação ponderada e pontualidade (≤ 15 min) só para realizados com horário válido; exceções documentadas. |
| 08 | Modelo dimensional e integridade        | Seção 3: fato com grão explícito (1 linha por voo válido), 5 dimensões, 5 relacionamentos 1:N, 0 FKs órfãs; sem PostgreSQL.                                                                  |
| 09 | Pipeline ETL no Databricks              | Notebook único executado por *Run all* no Databricks Free Edition; `assert` nas validações; reexecução idempotente (`overwrite`); Gold consumida pelo Power BI.                           |
| 10 | Validações e rastreabilidade          | Reconciliação 300.000 = 294.450 + 5.550; `id_voo` único; 0 FKs órfãs; tabela `log_execucao`; prints em `docs/evidencias/`.                                                                |
| 11 | Integração e modelagem no Power BI    | `.pbix` conectado à Gold exportada do Databricks; relacionamentos e calendário ordenado (seção 3).                                                                                             |
| 12 | Medidas DAX                             | Seção 6 e `powerbi/medidas.dax`: voos, ocupação ponderada, pontualidade com denominador válido, atraso médio e demais indicadores.                                                           |
| 13 | Visualizações e perguntas de negócio | Tabela de perguntas na seção 1; denominadores, período e limitações no rodapé e nas notas do dashboard; sem extrapolar a amostra.                                                              |
| 14 | Design e usabilidade                    | Cor fixa por companhia, títulos como perguntas, rótulos e unidades, alinhamento entre visuais, escala de cor na matriz, segmentadores.                                                             |

---

## 9. Segurança, privacidade e uso de IA

- Nenhuma senha, token ou chave de API foi versionada. Use `.env.example` sem valores secretos.
- O CSV e qualquer dado restrito estão no `.gitignore`. O `.pbix` pode conter cópia dos dados; avalie antes de compartilhá-lo.
- A tabela `voos_rejeitados` tem acesso restrito e não alimenta KPIs.
- Não se presume que dados operacionais sejam anônimos. A combinação de data, rota, horário e número do voo pode ser identificável no contexto; compartilhe apenas resultados agregados autorizados.
- A camada Bronze guarda o arquivo completo com acesso restrito; a minimização de colunas vale para Silver, Gold e exportações.
- Ferramentas de IA foram usadas como apoio. As soluções foram revisadas e são compreendidas e explicáveis pela autoria do projeto.
