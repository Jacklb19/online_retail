"""
Taller 1 – ETL con PySpark: Online Retail Dataset
Dataset: https://archive.ics.uci.edu/ml/datasets/Online+Retail
"""

import os
import requests
import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType,
    IntegerType, DoubleType
)
from pyspark.sql.window import Window


# ─────────────────────────────────────────────
# 1. DESCARGA Y CONVERSIÓN DEL DATASET
# ─────────────────────────────────────────────
URL       = "https://archive.ics.uci.edu/ml/machine-learning-databases/00352/Online%20Retail.xlsx"
XLSX_FILE = "online_retail.xlsx"
CSV_FILE  = "online_retail.csv"
OUTPUT    = "output_results"

os.makedirs(OUTPUT, exist_ok=True)

if not os.path.exists(CSV_FILE):
    if not os.path.exists(XLSX_FILE):
        print("Descargando dataset...")
        response = requests.get(URL, stream=True)
        with open(XLSX_FILE, "wb") as f:
            for chunk in response.iter_content(chunk_size=8192):
                f.write(chunk)
        print("  ✓ Descarga completada")

    print("Convirtiendo xlsx → csv...")
    pd.read_excel(XLSX_FILE, sheet_name="Online Retail").to_csv(CSV_FILE, index=False)
    print("  ✓ CSV generado")
else:
    print("  ✓ Dataset ya existe, omitiendo descarga")


# ─────────────────────────────────────────────
# 2. INICIO DE SPARK
# ─────────────────────────────────────────────
spark = (
    SparkSession.builder
    .appName("Taller ETL - Online Retail")
    .config("spark.sql.legacy.timeParserPolicy", "LEGACY")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")


# ─────────────────────────────────────────────
# 3. LECTURA DE DATOS
# ─────────────────────────────────────────────
schema = StructType([
    StructField("InvoiceNo",   StringType(),  True),
    StructField("StockCode",   StringType(),  True),
    StructField("Description", StringType(),  True),
    StructField("Quantity",    IntegerType(), True),
    StructField("InvoiceDate", StringType(),  True),
    StructField("UnitPrice",   DoubleType(),  True),
    StructField("CustomerID",  StringType(),  True),
    StructField("Country",     StringType(),  True),
])

df_raw = (
    spark.read
    .format("csv")
    .option("header", "true")
    .schema(schema)
    .load(CSV_FILE)
)

print(f"\nFilas cargadas: {df_raw.count():,}")


# ─────────────────────────────────────────────
# 4. TRANSFORMACIONES Y COLUMNAS DERIVADAS
# ─────────────────────────────────────────────
df = (
    df_raw
    .select("InvoiceNo", "StockCode", "Description",
            "Quantity", "InvoiceDate", "UnitPrice",
            "CustomerID", "Country")
    .withColumn("InvoiceDate", F.to_timestamp("InvoiceDate", "yyyy-MM-dd HH:mm:ss"))
    .withColumn("Revenue",     F.col("Quantity") * F.col("UnitPrice"))
    .withColumn("Year",        F.year("InvoiceDate"))
    .withColumn("Month",       F.month("InvoiceDate"))
    .withColumn("YearMonth",   F.date_format("InvoiceDate", "yyyy-MM"))
)

# Facturas válidas (sin cancelaciones ni precios negativos)
df_ventas = df.filter(
    (F.col("Quantity")  > 0) &
    (F.col("UnitPrice") > 0) &
    (~F.col("InvoiceNo").startswith("C"))
)

# Solo devoluciones
df_devoluciones = df.filter(F.col("Quantity") < 0)


# ═════════════════════════════════════════════
# 5. PREGUNTAS DEL TALLER
# ═════════════════════════════════════════════

# P1 – ¿Cuántas facturas únicas hay?
total_facturas = df.select("InvoiceNo").distinct().count()
print(f"\nP1 | Total facturas únicas: {total_facturas:,}")

pd.DataFrame(
    [("Total facturas únicas", total_facturas)], columns=["Métrica", "Valor"]
).to_csv(f"{OUTPUT}/p1_total_facturas.csv", index=False)


# P2 – ¿Cuántos clientes únicos hay?
clientes_unicos = (
    df.filter(F.col("CustomerID").isNotNull())
    .select("CustomerID").distinct().count()
)
print(f"P2 | Clientes únicos: {clientes_unicos:,}")

pd.DataFrame(
    [("Clientes únicos", clientes_unicos)], columns=["Métrica", "Valor"]
).to_csv(f"{OUTPUT}/p2_clientes_unicos.csv", index=False)


# P3 – Ingreso total (Quantity × UnitPrice)
ingreso_total = df_ventas.agg(
    F.round(F.sum("Revenue"), 2).alias("IngresoTotal")
)
ingreso_total.show()
ingreso_total.toPandas().to_csv(f"{OUTPUT}/p3_ingreso_total.csv", index=False)


# P4 – Producto más vendido en cantidad
producto_top = (
    df_ventas
    .groupBy("StockCode", "Description")
    .agg(F.sum("Quantity").alias("TotalVendido"))
    .orderBy(F.col("TotalVendido").desc())
)
producto_top.show(10, truncate=False)
producto_top.toPandas().to_csv(f"{OUTPUT}/p4_producto_mas_vendido.csv", index=False)


# P5 – Cliente con mayor volumen de compra en dinero
cliente_top = (
    df_ventas
    .filter(F.col("CustomerID").isNotNull())
    .groupBy("CustomerID")
    .agg(F.round(F.sum("Revenue"), 2).alias("TotalGastado"))
    .orderBy(F.col("TotalGastado").desc())
)
cliente_top.show(10)
cliente_top.toPandas().to_csv(f"{OUTPUT}/p5_cliente_top.csv", index=False)


# P6 – Top 5 países que más compran (sin Reino Unido)
top_paises = (
    df_ventas
    .filter(F.col("Country") != "United Kingdom")
    .groupBy("Country")
    .agg(F.round(F.sum("Revenue"), 2).alias("IngresoTotal"))
    .orderBy(F.col("IngresoTotal").desc())
    .limit(5)
)
top_paises.show()
top_paises.toPandas().to_csv(f"{OUTPUT}/p6_top5_paises.csv", index=False)


# P7 – Ticket promedio por factura
ticket_promedio = (
    df_ventas
    .groupBy("InvoiceNo")
    .agg(F.sum("Revenue").alias("TotalFactura"))
    .agg(
        F.round(F.avg("TotalFactura"), 2).alias("TicketPromedio"),
        F.round(F.min("TotalFactura"), 2).alias("TicketMin"),
        F.round(F.max("TotalFactura"), 2).alias("TicketMax"),
    )
)
ticket_promedio.show()
ticket_promedio.toPandas().to_csv(f"{OUTPUT}/p7_ticket_promedio.csv", index=False)


# P8 – Min, max y promedio de productos por factura
stats_productos = (
    df_ventas
    .groupBy("InvoiceNo")
    .agg(F.sum("Quantity").alias("TotalProductos"))
    .agg(
        F.min("TotalProductos").alias("Min"),
        F.max("TotalProductos").alias("Max"),
        F.round(F.avg("TotalProductos"), 2).alias("Promedio"),
    )
)
stats_productos.show()
stats_productos.toPandas().to_csv(f"{OUTPUT}/p8_stats_productos.csv", index=False)


# P9 – Mes con más ventas
ventas_por_mes = (
    df_ventas
    .groupBy("YearMonth")
    .agg(
        F.round(F.sum("Revenue"), 2).alias("IngresoTotal"),
        F.sum("Quantity").alias("CantidadTotal")
    )
    .orderBy(F.col("IngresoTotal").desc())
)
ventas_por_mes.show(15)
ventas_por_mes.toPandas().to_csv(f"{OUTPUT}/p9_ventas_por_mes.csv", index=False)


# P10 – Porcentaje de facturas con devoluciones
total_inv      = df.select("InvoiceNo").distinct().count()
facturas_devol = df_devoluciones.select("InvoiceNo").distinct().count()
pct_devol      = round((facturas_devol / total_inv) * 100, 2)

print(f"\nP10 | Facturas con devolución: {facturas_devol:,} de {total_inv:,} ({pct_devol}%)")

pd.DataFrame(
    [(total_inv, facturas_devol, pct_devol)],
    columns=["TotalFacturas", "FacturasConDevolucion", "Porcentaje_pct"]
).to_csv(f"{OUTPUT}/p10_pct_devoluciones.csv", index=False)


# ─────────────────────────────────────────────
# 6. JOIN – Resumen enriquecido por cliente
# ─────────────────────────────────────────────

# DataFrame A: métricas financieras por cliente
df_resumen = (
    df_ventas
    .filter(F.col("CustomerID").isNotNull())
    .groupBy("CustomerID")
    .agg(
        F.round(F.sum("Revenue"), 2).alias("TotalGastado"),
        F.countDistinct("InvoiceNo").alias("NumFacturas"),
        F.sum("Quantity").alias("TotalProductos")
    )
)

# DataFrame B: país por cliente
df_pais = (
    df_ventas
    .filter(F.col("CustomerID").isNotNull())
    .groupBy("CustomerID")
    .agg(F.first("Country").alias("Pais"))
)

# Join entre A y B por CustomerID
df_clientes = (
    df_resumen
    .join(df_pais, on="CustomerID", how="left")
    .orderBy(F.col("TotalGastado").desc())
)
df_clientes.show(10)
df_clientes.toPandas().to_csv(f"{OUTPUT}/join_clientes.csv", index=False)


# ─────────────────────────────────────────────
# 7. FUNCIONES DE VENTANA – Top 3 clientes por país
# ─────────────────────────────────────────────
windowSpec = Window.partitionBy("Pais").orderBy(F.col("TotalGastado").desc())

df_ranking = (
    df_clientes
    .withColumn("Rank",   F.rank().over(windowSpec))
    .withColumn("RowNum", F.row_number().over(windowSpec))
    .filter(F.col("Rank") <= 3)
    .orderBy("Pais", "Rank")
)
df_ranking.show(20, truncate=False)
df_ranking.toPandas().to_csv(f"{OUTPUT}/window_ranking_pais.csv", index=False)


# ─────────────────────────────────────────────
# 8. EXPORTAR DATASET LIMPIO COMPLETO
# ─────────────────────────────────────────────
df_ventas.toPandas().to_csv(f"{OUTPUT}/dataset_limpio.csv", index=False)

print("\n✓ Taller completado. Resultados en:", OUTPUT)
spark.stop()