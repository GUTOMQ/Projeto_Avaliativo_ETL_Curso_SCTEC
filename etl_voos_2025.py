# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # ETL de voos 2025 (LATAM, Azul e GOL)
# MAGIC
# MAGIC Pipeline medalhão no **Databricks Free Edition** (PySpark): **Bronze → Silver (+ rejeitados) → Gold**.
# MAGIC
# MAGIC **Ordem de execução:** use *Run all*. O pipeline é idempotente (todas as gravações usam `overwrite`).
# MAGIC
# MAGIC | Seção | Conteúdo |
# MAGIC |---|---|
# MAGIC | 0 | Configuração e verificação do arquivo de origem |
# MAGIC | 1 | Bronze: cópia fiel, tudo como texto |
# MAGIC | 2 | Auditoria da origem |
# MAGIC | 3 | Silver: padronização, regras de negócio, rejeitados |
# MAGIC | 4 | Gold: fato e dimensões |
# MAGIC | 5 | Validações e log de execução |

# COMMAND ----------

# MAGIC %md
# MAGIC ## 0. Configuração

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

# Ajuste para o seu ambiente
CATALOGO = "workspace"
ESQUEMA  = "default"
VOLUME   = "dados_voos"
ARQUIVO  = "dataset_voos_aviacao_2025.csv"

G        = f"{CATALOGO}.{ESQUEMA}"
CSV_PATH = f"/Volumes/{CATALOGO}/{ESQUEMA}/{VOLUME}/{ARQUIVO}"

T_BRONZE     = f"{G}.voos_bronze"
T_SILVER     = f"{G}.voos_silver"
T_REJEITADOS = f"{G}.voos_rejeitados"
T_LOG        = f"{G}.log_execucao"

# Falha cedo e com mensagem clara se o arquivo não estiver no Volume
try:
    dbutils.fs.ls(CSV_PATH)
except Exception as e:
    raise FileNotFoundError(
        f"CSV não encontrado em {CSV_PATH}. Faça o upload para o Volume "
        f"(Catalog > {CATALOGO} > {ESQUEMA} > {VOLUME} > Upload to this volume) e confira o nome do arquivo."
    ) from e

print("Origem:", CSV_PATH)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Bronze: cópia fiel da origem
# MAGIC
# MAGIC Leitura 100% como texto (`inferSchema=False`). Nenhuma limpeza ou conversão acontece aqui.
# MAGIC Apenas duas colunas de rastreabilidade são acrescentadas: `_arquivo_origem` e `_data_carga`.

# COMMAND ----------

raw = (spark.read
       .option("header", True)
       .option("inferSchema", False)
       .option("mode", "PERMISSIVE")
       .option("encoding", "UTF-8")        # se vier texto quebrado em todas as colunas, teste "ISO-8859-1"
       .csv(CSV_PATH))

bronze = (raw
          .withColumn("_arquivo_origem", F.lit(ARQUIVO))
          .withColumn("_data_carga", F.current_timestamp()))

(bronze.write
       .mode("overwrite")
       .format("delta")
       .option("overwriteSchema", "true")
       .saveAsTable(T_BRONZE))

n_raw    = raw.count()
n_bronze = spark.table(T_BRONZE).count()
print({"linhas_csv": n_raw, "linhas_bronze": n_bronze, "ok": n_raw == n_bronze})
assert n_raw == n_bronze, "Bronze não reconcilia com o CSV de origem"

# COMMAND ----------

# Conferência da Bronze (guardar print para o README)
spark.table(T_BRONZE).printSchema()
spark.table(T_BRONZE).show(5, truncate=False)
spark.sql(f"DESCRIBE DETAIL {T_BRONZE}").select("format", "numFiles", "sizeInBytes").show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Auditoria da origem
# MAGIC
# MAGIC Todas as células desta seção apenas leem a Bronze. Os resultados definem as regras da Silver.

# COMMAND ----------

# 2.1 Visão geral, nulos e marcadores de ausência
b = spark.table(T_BRONZE)
cols = [c for c in b.columns if not c.startswith("_")]
total = b.count()
print("linhas:", total, "| colunas de dados:", len(cols))

AUSENTES_AUDITORIA = ["", "NULL", "NONE", "NA", "N/A", "-", "SEM INFORMAÇÃO", "SEM INFORMACAO"]

def contagem_ausentes(c):
    s = F.upper(F.trim(F.col(c).cast("string")))
    nulo_real = F.col(c).isNull()
    marcador  = s.isin(AUSENTES_AUDITORIA)
    return (F.sum(nulo_real.cast("int")).alias(f"{c}__nulo"),
            F.sum((~nulo_real & marcador).cast("int")).alias(f"{c}__marcador"))

exprs = [e for c in cols for e in contagem_ausentes(c)]
res = b.agg(*exprs).collect()[0].asDict()

linhas = [(c, res[f"{c}__nulo"], res[f"{c}__marcador"],
           res[f"{c}__nulo"] + res[f"{c}__marcador"],
           round(100 * (res[f"{c}__nulo"] + res[f"{c}__marcador"]) / total, 2))
          for c in cols]
(spark.createDataFrame(linhas, ["coluna", "nulos_reais", "marcadores_texto", "total_ausente", "pct_ausente"])
      .orderBy(F.desc("total_ausente")).show(30, truncate=False))

# COMMAND ----------

# 2.2 Categorias
for c in ["companhia", "status_voo", "motivo_ocorrencia", "aeronave_modelo"]:
    print(f"\n=== {c} ===")
    b.groupBy(c).count().orderBy(F.desc("count")).show(40, truncate=False)

# COMMAND ----------

# 2.3 Duplicatas e chave
n_id_nulo   = b.filter(F.col("id_voo").isNull() | (F.trim("id_voo") == "")).count()
n_distintos = b.select("id_voo").distinct().count()
print({"linhas": total, "id_voo_nulo_ou_vazio": n_id_nulo,
       "id_voo_distintos": n_distintos, "linhas_em_excesso": total - n_distintos})

dups = b.groupBy("id_voo").count().filter("count > 1")
print("ids repetidos:", dups.count())
dups.orderBy(F.desc("count")).show(10, truncate=False)

# Duplicata exata (todas as colunas iguais) ou só o id repete?
n_linhas_distintas = b.select(*cols).distinct().count()
print("linhas totalmente idênticas em excesso:", total - n_linhas_distintas)

# COMMAND ----------

# 2.4 Formatos de data, horário e número
print("=== formatos de data_voo ===")
(b.withColumn("padrao",
     F.when(F.col("data_voo").rlike(r"^\d{4}-\d{2}-\d{2}$"), "yyyy-MM-dd")
      .when(F.col("data_voo").rlike(r"^\d{2}/\d{2}/\d{4}$"), "dd/MM/yyyy")
      .when(F.col("data_voo").isNull(), "nulo")
      .otherwise("outro"))
   .groupBy("padrao").count().show())

for c in ["hora_partida_prevista", "hora_partida_real", "hora_chegada_prevista", "hora_chegada_real"]:
    fora = b.filter(F.col(c).isNotNull() & ~F.col(c).rlike(r"^\d{1,2}:\d{2}$")).count()
    print(c, "-> fora do padrão HH:MM:", fora)

for c in ["assentos_ofertados", "passageiros", "distancia_km", "tarifa_media"]:
    print(f"\n=== amostra {c} (fora de número puro) ===")
    (b.filter(F.col(c).isNotNull() & ~F.col(c).rlike(r"^-?\d+(\.\d+)?$"))
       .select(c).distinct().show(8, truncate=False))

# COMMAND ----------

# 2.5 Complemento: horários reais, status x chegada, assentos/passageiros, separadores, texto corrompido
for c in ["hora_partida_real", "hora_chegada_real"]:
    print(f"\n=== {c}: valores fora de HH:MM ===")
    (b.filter(F.col(c).isNotNull() & ~F.col(c).rlike(r"^\d{1,2}:\d{2}$"))
       .groupBy(c).count().orderBy(F.desc("count")).show(10, truncate=False))

valido = F.coalesce(F.col("hora_chegada_real").rlike(r"^\d{1,2}:\d{2}$"), F.lit(False))
print("\n=== status x chegada_real válida ===")
(b.withColumn("st", F.upper(F.trim("status_voo")))
  .groupBy("st", valido.alias("chegada_real_valida")).count().orderBy("st").show(truncate=False))

# try_cast evita erro no modo ANSI quando há 'N/A'
n = b.select(F.expr("try_cast(assentos_ofertados as double)").alias("a"),
             F.expr("try_cast(passageiros as double)").alias("p"))
n.agg(
    F.sum((F.col("a") <= 0).cast("int")).alias("assentos_menor_igual_0"),
    F.sum(F.col("a").isNull().cast("int")).alias("assentos_nao_numerico"),
    F.sum((F.col("p") < 0).cast("int")).alias("pass_negativos"),
    F.sum(F.col("p").isNull().cast("int")).alias("pass_nao_numerico"),
    F.sum((F.col("p") > F.col("a")).cast("int")).alias("pass_acima_assentos"),
).show()

for c in ["distancia_km", "tarifa_media"]:
    print(c,
          "| ponto E vírgula:", b.filter(F.col(c).contains(".") & F.col(c).contains(",")).count(),
          "| só ponto:",        b.filter(F.col(c).contains(".") & ~F.col(c).contains(",")).count(),
          "| só vírgula:",      b.filter(~F.col(c).contains(".") & F.col(c).contains(",")).count())

for c in ["companhia", "status_voo", "motivo_ocorrencia", "aeronave_modelo", "aeroporto_origem", "aeroporto_destino"]:
    print(c, "-> com Ã/Â/�:", b.filter(F.col(c).rlike("Ã|Â|�")).count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Silver: padronização, regras de negócio e rejeitados
# MAGIC
# MAGIC Os passos 3.1 a 3.3 constroem os DataFrames `s1`, `s2` em memória; o passo 3.4 grava `voos_silver` e `voos_rejeitados`.
# MAGIC **Execute 3.1 a 3.4 em sequência.**
# MAGIC
# MAGIC ### 3.1 Texto: nulos, texto corrompido, companhia, status

# COMMAND ----------

b = spark.table(T_BRONZE)
cols_dados = [c for c in b.columns if not c.startswith("_")]

AUSENTES = ["", "NULL", "NONE", "NA", "N/A", "-", "SEM INFORMAÇÃO", "SEM INFORMACAO"]

# UTF-8 lido como Latin-1: Ã/Â seguido de caractere U+0080 a U+00BF.
# Restrito a esse padrão para NÃO estragar 'INFORMAÇÃO' escrito corretamente.
PADRAO_MOJIBAKE = r"[ÃÂ][\u0080-\u00BF]"

def limpa(c):
    # trim robusto: remove espaços comuns e espaço não separável (U+00A0)
    return F.regexp_replace(F.col(c).cast("string"), r"^[\s\u00A0]+|[\s\u00A0]+$", "")

def conserta_mojibake(s):
    return F.when(s.rlike(PADRAO_MOJIBAKE),
                  F.decode(F.encode(s, "ISO-8859-1"), "UTF-8")).otherwise(s)

def texto(c):
    # Ordem importa: consertar o texto ANTES de converter marcadores em nulo
    s = conserta_mojibake(limpa(c))
    return F.when(F.upper(s).isin(AUSENTES), F.lit(None)).otherwise(s)

s1 = b
for c in cols_dados:
    s1 = s1.withColumn(c, texto(c))

# Companhia: guarda o valor original (da Bronze) para auditoria
comp = F.upper(F.col("companhia"))
s1 = (s1.withColumn("companhia_original", b["companhia"])
        .withColumn("companhia",
            F.when(comp.contains("LATAM"), "LATAM")
             .when(comp.contains("AZUL"), "AZUL")
             .when(comp.startswith("GOL"), "GOL")))   # VOEPASS e outros ficam nulos (rejeitados)

# Status: só mapeia o que foi observado; o resto fica em maiúsculas, sem inventar categoria
st = F.upper(F.col("status_voo"))
s1 = s1.withColumn("status_padronizado",
        F.when(st == "REALIZADO", "REALIZADO")
         .when(st == "CANCELADO", "CANCELADO")
         .otherwise(st))

# Aeronave e aeroportos em maiúsculas (sem inferir cidade)
for c in ["aeronave_modelo", "aeroporto_origem", "aeroporto_destino"]:
    s1 = s1.withColumn(c, F.upper(F.col(c)))

# Conferência (base ainda com duplicatas)
print("companhia:");  s1.groupBy("companhia").count().orderBy(F.desc("count")).show()
print("status:");     s1.groupBy("status_padronizado").count().show()
print("motivo_ocorrencia:"); s1.groupBy("motivo_ocorrencia").count().orderBy(F.desc("count")).show(truncate=False)
print("texto corrompido restante:",
      {c: s1.filter(F.col(c).rlike(PADRAO_MOJIBAKE + "|�")).count() for c in cols_dados})

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3.2 Datas, horários, números, atraso e pontualidade

# COMMAND ----------

s2 = s1.withColumn("data_voo_original", F.col("data_voo"))

# ---------- Datas: formato explícito; inválida vira nulo (sem erro no modo ANSI) ----------
d = F.col("data_voo")
data_ts = (F.when(d.rlike(r"^\d{4}-\d{2}-\d{2}$"), F.expr("try_to_timestamp(data_voo, 'yyyy-MM-dd')"))
            .when(d.rlike(r"^\d{2}/\d{2}/\d{4}$"), F.expr("try_to_timestamp(data_voo, 'dd/MM/yyyy')")))
s2 = s2.withColumn("data_voo", data_ts.cast("date"))

# ---------- Horários HH:MM -> minutos desde 00:00 ('--:--' e 'N/A' viram nulo) ----------
RE_HORA = r"^([01]?\d|2[0-3]):[0-5]\d$"

def minutos(c):
    h = F.expr(f"try_cast(split({c}, ':')[0] as int)")
    m = F.expr(f"try_cast(split({c}, ':')[1] as int)")
    return F.when(F.col(c).rlike(RE_HORA), h * 60 + m)

for c in ["hora_partida_prevista", "hora_partida_real", "hora_chegada_prevista", "hora_chegada_real"]:
    s2 = s2.withColumn(c + "_min", minutos(c))

def atraso(prev, real):
    diff = F.col(real) - F.col(prev)
    return F.when(diff < -720, diff + 1440).otherwise(diff)   # travessia da meia-noite

realizado = F.col("status_padronizado") == "REALIZADO"
s2 = (s2.withColumn("atraso_partida_min", F.when(realizado, atraso("hora_partida_prevista_min", "hora_partida_real_min")))
        .withColumn("atraso_chegada_min",  F.when(realizado, atraso("hora_chegada_prevista_min", "hora_chegada_real_min"))))

s2 = s2.withColumn("pontual_15min",
        F.when(realizado & F.col("atraso_chegada_min").isNotNull(),
               (F.col("atraso_chegada_min") <= 15).cast("int")))
s2 = s2.withColumn("flag_atraso_extremo", (F.col("atraso_chegada_min") > 720))

# ---------- Números ----------
def numero(c):
    s = F.regexp_replace(F.col(c), r"(?i)R\$|km|\s|\u00A0", "")
    # Com vírgula: remove pontos (milhar) e troca vírgula por ponto. Sem vírgula: ponto é decimal.
    norm = F.when(s.contains(","), F.regexp_replace(F.regexp_replace(s, r"\.", ""), ",", ".")).otherwise(s)
    return F.when(norm.rlike(r"^-?\d+(\.\d+)?$"), norm.cast("double"))

for c in ["assentos_ofertados", "passageiros", "distancia_km", "tarifa_media"]:
    s2 = s2.withColumn(c, numero(c))
s2 = (s2.withColumn("assentos_ofertados", F.col("assentos_ofertados").cast("int"))
        .withColumn("passageiros", F.col("passageiros").cast("int")))

ocup_ok = F.col("passageiros").isNotNull() & (F.col("assentos_ofertados") > 0)
s2 = (s2.withColumn("ocupacao_pct", F.when(ocup_ok, F.col("passageiros") / F.col("assentos_ofertados")))
        .withColumn("flag_passageiros_nulo", F.col("passageiros").isNull())
        .withColumn("flag_pass_acima_assentos", F.col("passageiros") > F.col("assentos_ofertados")))

# Conferência (base de 300.000 linhas, ainda sem rejeição)
print("data_voo nula:", s2.filter(F.col("data_voo").isNull()).count(),
      "| intervalo:", s2.agg(F.min("data_voo"), F.max("data_voo")).first())
print("realizado sem atraso de chegada:", s2.filter(realizado & F.col("atraso_chegada_min").isNull()).count())
print("assentos <= 0:", s2.filter(F.col("assentos_ofertados") <= 0).count())
print("passageiros nulos:", s2.filter("flag_passageiros_nulo").count())
print("pass > assentos:", s2.filter("flag_pass_acima_assentos").count())

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3.3 Ajustes: meia-noite invertida e valores impossíveis
# MAGIC
# MAGIC **Exceção documentada:** a regra do projeto só soma 24 h quando a diferença é `< -12 h`. A auditoria mostrou voos com
# MAGIC chegada prevista `00:0x` e real `23:5x` (chegada antecipada de poucos minutos) contados como ~23 h de atraso.
# MAGIC Aplica-se a correção simétrica (diferença `> +12 h` → subtrai 24 h), sinalizada em `flag_ajuste_meia_noite_invertido`.
# MAGIC
# MAGIC Distância e tarifa `<= 0` viram nulo, com flag. Sem imputação; o original permanece na Bronze.

# COMMAND ----------

realizado = F.col("status_padronizado") == "REALIZADO"

def atraso_circular(prev, real):
    diff = F.col(real) - F.col(prev)
    return (F.when(diff < -720, diff + 1440)    # previsto 23:55, real 00:20
             .when(diff > 720,  diff - 1440)    # previsto 00:05, real 23:50 (antecipado)
             .otherwise(diff))

dif_cheg = F.col("hora_chegada_real_min") - F.col("hora_chegada_prevista_min")

s2 = (s2
  .withColumn("flag_ajuste_meia_noite_invertido", realizado & (dif_cheg > 720))
  .withColumn("atraso_partida_min", F.when(realizado, atraso_circular("hora_partida_prevista_min", "hora_partida_real_min")))
  .withColumn("atraso_chegada_min",  F.when(realizado, atraso_circular("hora_chegada_prevista_min", "hora_chegada_real_min"))))

s2 = (s2
  .withColumn("pontual_15min",
      F.when(realizado & F.col("atraso_chegada_min").isNotNull(),
             (F.col("atraso_chegada_min") <= 15).cast("int")))
  .withColumn("flag_atraso_extremo", F.abs(F.col("atraso_chegada_min")) > 720))

s2 = (s2
  .withColumn("flag_distancia_invalida", F.coalesce(F.col("distancia_km") <= 0, F.lit(False)))
  .withColumn("flag_tarifa_invalida",    F.coalesce(F.col("tarifa_media") <= 0, F.lit(False)))
  .withColumn("distancia_km", F.when(F.col("distancia_km") > 0, F.col("distancia_km")))
  .withColumn("tarifa_media", F.when(F.col("tarifa_media") > 0, F.col("tarifa_media"))))

# Conferência
print("pontual_15min:"); s2.groupBy("pontual_15min").count().orderBy("pontual_15min").show()
print("ajuste invertido:", s2.filter("flag_ajuste_meia_noite_invertido").count())
print("atraso extremo restante (esperado 0):", s2.filter("flag_atraso_extremo").count())
s2.select("atraso_chegada_min").summary("min", "25%", "50%", "75%", "max").show()
print("distancia inválida:", s2.filter("flag_distancia_invalida").count(),
      "| tarifa inválida:", s2.filter("flag_tarifa_invalida").count())

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3.4 Rejeitados, válidos e gravação da Silver
# MAGIC
# MAGIC Cada linha recebe **um único motivo**, em ordem de prioridade, então os motivos não se sobrepõem
# MAGIC e a soma `válidas + rejeitadas` reconcilia com as linhas lidas.
# MAGIC
# MAGIC Duplicatas: as cópias são idênticas (verificado na auditoria); mantém-se a 1ª linha de cada `id_voo`.

# COMMAND ----------

w = Window.partitionBy("id_voo").orderBy(F.lit(1))
s3 = s2.withColumn("ordem_id", F.row_number().over(w))

motivo = (F.when(F.col("ordem_id") > 1, "id_voo duplicado (linha idêntica)")
           .when(F.col("id_voo").isNull(), "id_voo ausente")
           .when(F.col("companhia").isNull(), "companhia fora do escopo ou não reconhecida")
           .when(F.col("data_voo").isNull(), "data inválida")
           .when(F.year("data_voo") != 2025, "data fora do período de 2025")
           .when(F.col("assentos_ofertados").isNull() | (F.col("assentos_ofertados") <= 0), "assentos inválidos")
           .when(F.col("aeroporto_origem") == F.col("aeroporto_destino"), "rota inválida (origem igual ao destino)"))
s3 = s3.withColumn("motivo_rejeicao", motivo)

rejeitados = s3.filter(F.col("motivo_rejeicao").isNotNull())
validos    = s3.filter(F.col("motivo_rejeicao").isNull()).drop("ordem_id", "motivo_rejeicao")

(rejeitados.write.mode("overwrite").format("delta").option("overwriteSchema", "true")
    .saveAsTable(T_REJEITADOS))
(validos.write.mode("overwrite").format("delta").option("overwriteSchema", "true")
    .saveAsTable(T_SILVER))

n_lidas = spark.table(T_BRONZE).count()
n_val   = spark.table(T_SILVER).count()
n_rej   = spark.table(T_REJEITADOS).count()
reconcilia = (n_lidas == n_val + n_rej)
print({"lidas": n_lidas, "validas": n_val, "rejeitadas": n_rej, "reconcilia": reconcilia})
assert reconcilia, "Contagens não reconciliam: lidas != válidas + rejeitadas"

print("\nRejeitados por motivo:")
spark.table(T_REJEITADOS).groupBy("motivo_rejeicao").count().orderBy(F.desc("count")).show(truncate=False)

sv = spark.table(T_SILVER)
id_unico = sv.select("id_voo").distinct().count() == n_val
print("id_voo único na Silver:", id_unico)
print("intervalo de datas:", sv.agg(F.min("data_voo"), F.max("data_voo")).first())
assert id_unico, "id_voo duplicado na Silver"

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Gold: fato e dimensões
# MAGIC
# MAGIC Lê `voos_silver` (não depende do estado em memória). **Grão da fato: 1 linha por `id_voo` válido.**
# MAGIC Origem e destino ficam em dimensões separadas, só com o código do aeroporto (sem inferir cidade).

# COMMAND ----------

sv = spark.table(T_SILVER)

def grava(df, nome):
    (df.write.mode("overwrite").format("delta")
       .option("overwriteSchema", "true").saveAsTable(f"{G}.{nome}"))

MESES = ["janeiro","fevereiro","março","abril","maio","junho",
         "julho","agosto","setembro","outubro","novembro","dezembro"]
DIAS  = ["domingo","segunda-feira","terça-feira","quarta-feira",
         "quinta-feira","sexta-feira","sábado"]   # dayofweek: 1 = domingo

# ---------- Dimensões ----------
dim_companhia = (sv.select(F.col("companhia").alias("companhia_key")).distinct()
                   .withColumn("nome_padronizado", F.col("companhia_key")))

dim_origem  = sv.select(F.col("aeroporto_origem").alias("origem_key")).where("origem_key is not null").distinct()
dim_destino = sv.select(F.col("aeroporto_destino").alias("destino_key")).where("destino_key is not null").distinct()
dim_status  = sv.select(F.col("status_padronizado").alias("status_key")).distinct()

dim_data = (sv.select(F.col("data_voo").alias("data")).distinct()
    .withColumn("ano", F.year("data"))
    .withColumn("mes_num", F.month("data"))
    .withColumn("mes_nome", F.element_at(F.array(*[F.lit(m) for m in MESES]), F.month("data")))
    .withColumn("ano_mes", F.date_format("data", "yyyy-MM"))
    .withColumn("trimestre", F.quarter("data"))
    .withColumn("dia_semana_num", F.dayofweek("data"))
    .withColumn("dia_semana", F.element_at(F.array(*[F.lit(d) for d in DIAS]), F.dayofweek("data"))))

# ---------- Fato ----------
fato_voo = sv.select(
    "id_voo",
    F.col("companhia").alias("companhia_key"),
    F.col("aeroporto_origem").alias("origem_key"),
    F.col("aeroporto_destino").alias("destino_key"),
    "data_voo", "numero_voo", "aeronave_modelo",
    F.col("status_padronizado").alias("status_key"),
    "assentos_ofertados", "passageiros", "distancia_km", "tarifa_media",
    "atraso_partida_min", "atraso_chegada_min", "pontual_15min", "ocupacao_pct",
    "flag_pass_acima_assentos", "flag_passageiros_nulo", "flag_ajuste_meia_noite_invertido",
    "flag_distancia_invalida", "flag_tarifa_invalida")

for df, nome in [(fato_voo, "fato_voo"), (dim_companhia, "dim_companhia"), (dim_origem, "dim_origem"),
                 (dim_destino, "dim_destino"), (dim_status, "dim_status"), (dim_data, "dim_data")]:
    grava(df, nome)

for t in ["fato_voo", "dim_companhia", "dim_origem", "dim_destino", "dim_status", "dim_data"]:
    print(t, spark.table(f"{G}.{t}").count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Validações da Gold e log de execução

# COMMAND ----------

f = spark.table(f"{G}.fato_voo")
n = f.count()

fato_igual_silver = (n == spark.table(T_SILVER).count())
fato_id_unico     = (f.select("id_voo").distinct().count() == n)
print("linhas fato == válidas Silver:", fato_igual_silver)
print("id_voo único:", fato_id_unico)

# Chaves estrangeiras sem correspondência (esperado 0)
total_orfas = 0
for dim, chave_f, chave_d in [("dim_companhia", "companhia_key", "companhia_key"),
                              ("dim_origem", "origem_key", "origem_key"),
                              ("dim_destino", "destino_key", "destino_key"),
                              ("dim_status", "status_key", "status_key"),
                              ("dim_data", "data_voo", "data")]:
    d = spark.table(f"{G}.{dim}")
    orfas = f.join(d, f[chave_f] == d[chave_d], "left_anti").count()
    total_orfas += orfas
    print(f"FK {chave_f} -> {dim}: órfãs =", orfas)

assert fato_igual_silver and fato_id_unico and total_orfas == 0, "Validação da Gold falhou"

# KPIs de referência (devem bater com o Power BI)
real = f.filter("status_key = 'REALIZADO'")
print("\nOcupação ponderada (realizados com passageiros):")
real.filter("passageiros is not null").agg(
    (F.sum("passageiros") / F.sum("assentos_ofertados")).alias("ocupacao")).show()

print("Pontualidade e atraso por companhia:")
(real.filter("pontual_15min is not null")
     .groupBy("companhia_key")
     .agg(F.count("*").alias("voos_validos_horario"),
          F.round(F.avg("pontual_15min") * 100, 2).alias("pontualidade_pct"),
          F.round(F.avg("atraso_chegada_min"), 2).alias("atraso_medio_min"))
     .show())

print("status:"); f.groupBy("status_key").count().show()

# COMMAND ----------

# Log de execução (uma linha por execução; sem credenciais)
log = spark.createDataFrame(
    [(n_lidas, n_val, n_rej, bool(reconcilia), int(n), int(total_orfas))],
    "linhas_lidas long, linhas_validas long, linhas_rejeitadas long, reconcilia boolean, linhas_fato long, fks_orfas long"
).withColumn("executado_em", F.current_timestamp())

log.write.mode("append").format("delta").option("mergeSchema", "true").saveAsTable(T_LOG)
spark.table(T_LOG).orderBy(F.desc("executado_em")).show(5, truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Próximo passo: Power BI
# MAGIC
# MAGIC Conecte o Power BI Desktop à Gold (`workspace.default`): `fato_voo`, `dim_companhia`, `dim_origem`, `dim_destino`, `dim_status`, `dim_data`.
# MAGIC Se o conector Databricks não estiver disponível no Free Edition, exporte as tabelas em CSV para o Volume e importe no Power BI.
