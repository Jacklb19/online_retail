# Taller 1 – ETL con PySpark: Online Retail Dataset

Análisis de transacciones de ventas usando PySpark sobre el dataset **Online Retail** de la UCI Machine Learning Repository.

---

## Requisitos

- Python 3.9+
- Java 8 o 11 (requerido por Spark)

Instalar dependencias:

```bash
pip install pyspark pandas openpyxl requests
```

---

## Estructura del proyecto

```
Online_retail/
├── pyspark_etl.py          ← Script principal
├── README.md               ← Este archivo
├── online_retail.xlsx      ← Generado automáticamente al correr el script
├── online_retail.csv       ← Generado automáticamente al correr el script
└── output_results/
    ├── p1_total_facturas.csv
    ├── p2_clientes_unicos.csv
    ├── p3_ingreso_total.csv
    ├── p4_producto_mas_vendido.csv
    ├── p5_cliente_top.csv
    ├── p6_top5_paises.csv
    ├── p7_ticket_promedio.csv
    ├── p8_stats_productos.csv
    ├── p9_ventas_por_mes.csv
    ├── p10_pct_devoluciones.csv
    ├── join_clientes.csv
    ├── window_ranking_pais.csv
    └── dataset_limpio.csv
```

---

## Cómo ejecutar

```bash
python pyspark_etl.py
```

El script descarga el dataset automáticamente si no existe. Las siguientes ejecuciones detectan que el archivo ya está y lo omiten.

---

## Dataset

- **Nombre:** Online Retail Dataset
- **Fuente:** UCI Machine Learning Repository
- **URL:** https://archive.ics.uci.edu/ml/datasets/Online+Retail
- **Registros:** ~541.000 transacciones (2010–2011)
- **Columnas:** InvoiceNo, StockCode, Description, Quantity, InvoiceDate, UnitPrice, CustomerID, Country

---

## Operaciones PySpark aplicadas

| Operación | Función |
|-----------|---------|
| Lectura de datos | `spark.read.format("csv")` |
| Selección de columnas | `select()` |
| Filtrado | `filter()` |
| Ordenamiento | `orderBy()` |
| Agregaciones | `sum()`, `avg()`, `min()`, `max()`, `count()` |
| Agrupación | `groupBy()` + `agg()` |
| Columnas derivadas | `withColumn()` |
| Uniones | `join()` |
| Funciones de ventana | `rank()`, `row_number()` |
| Exportación | `toPandas().to_csv()` |

---

## Preguntas respondidas

| # | Pregunta | Resultado |
|---|----------|-----------|
| 1 | Total de facturas únicas | 25.900 |
| 2 | Clientes únicos | 4.372 |
| 3 | Ingreso total | ~$9.74 millones |
| 4 | Producto más vendido | WHITE HANGING HEART T-LIGHT HOLDER |
| 5 | Cliente con mayor gasto | CustomerID 14646 |
| 6 | Top 5 países (sin UK) | Netherlands, EIRE, Germany, France, Australia |
| 7 | Ticket promedio por factura | ~$372 |
| 8 | Min / Max / Avg productos por factura | 1 / 80.995 / 190 |
| 9 | Mes con más ventas | Noviembre 2011 |
| 10 | % facturas con devoluciones | ~17% |

---

## Notas

- En Windows no se requiere instalar `winutils` ni configurar `HADOOP_HOME` porque la exportación se hace con pandas en lugar del writer nativo de Spark.
- El formato de fecha en el CSV generado por pandas es `yyyy-MM-dd HH:mm:ss`, que difiere del formato original del xlsx (`M/d/yyyy H:mm`).
