import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    split,
    trim,
    lit,
    count,
    sum as spark_sum,
    desc,
    coalesce,
    format_number
)
from pyspark.storagelevel import StorageLevel


def create_spark():
    spark = (
        SparkSession.builder
        .appName("PageRank-Spark")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    return spark


def read_graph(spark, path):
    """
    Lee el fichero links.txt
    formato:
        origen destino
    """

    raw = spark.read.text(path)

    edges = (
        raw.select(trim(col("value")).alias("value"))
        .filter(col("value") != "")
        .select(
            split(col("value"), r"\s+").getItem(0).alias("src"),
            split(col("value"), r"\s+").getItem(1).alias("dst")
        )
        .filter(col("src").isNotNull() & col("dst").isNotNull())
        .dropDuplicates()
    )

    return edges


def main():

    # -------------------------------
    # parámetros
    # -------------------------------

    input_path = sys.argv[1] if len(sys.argv) > 1 else "/data/links.txt"
    iterations = int(sys.argv[2]) if len(sys.argv) > 2 else 10
    damping = float(sys.argv[3]) if len(sys.argv) > 3 else 0.85

    spark = create_spark()

    print("\n======================")
    print("PAGE RANK CON SPARK")
    print("======================\n")

    print(f"Input: {input_path}")
    print(f"Iteraciones: {iterations}")
    print(f"Damping: {damping}\n")

    # -------------------------------
    # 1 leer enlaces
    # -------------------------------

    edges = read_graph(spark, input_path)

    edges = edges.repartition(4, "src").persist(StorageLevel.MEMORY_AND_DISK)

    print("=== GRAFO ===")
    edges.show()

    # -------------------------------
    # 2 páginas
    # -------------------------------

    pages = (
        edges.select(col("src").alias("page"))
        .union(edges.select(col("dst").alias("page")))
        .distinct()
        .repartition(4, "page")
        .persist(StorageLevel.MEMORY_AND_DISK)
    )

    N = pages.count()

    print(f"Numero total paginas: {N}")

    # -------------------------------
    # 3 grado saliente
    # -------------------------------

    out_degree = (
        edges.groupBy("src")
        .agg(count("*").alias("out_links"))
        .persist(StorageLevel.MEMORY_AND_DISK)
    )

    # -------------------------------
    # 4 rank inicial
    # -------------------------------

    ranks = (
        pages.withColumn("rank", lit(1.0))
        .persist(StorageLevel.MEMORY_AND_DISK)
    )

    base_rank = (1 - damping) / N

    # -------------------------------
    # iteraciones
    # -------------------------------

    for i in range(iterations):

        prev = ranks

        # join distribuido edges + ranks

        contribs = (
            edges.join(
                prev.withColumnRenamed("page", "src_page")
                    .withColumnRenamed("rank", "src_rank"),
                edges["src"] == col("src_page")
            )
            .join(out_degree, "src")
            .select(
                edges["dst"].alias("page"),
                (col("src_rank") / col("out_links")).alias("contrib")
            )
        )

        incoming = (
            contribs.groupBy("page")
            .agg(coalesce(spark_sum("contrib"), lit(0.0)).alias("sum_contrib"))
        )

        ranks = (
            pages.join(incoming, "page", "left")
            .fillna(0.0, subset=["sum_contrib"])
            .withColumn(
                "rank",
                lit(base_rank) + lit(damping) * col("sum_contrib")
            )
            .select("page", "rank")
            .repartition(4, "page")
            .persist(StorageLevel.MEMORY_AND_DISK)
        )

        prev.unpersist()

        print(f"\nITERACION {i+1}")
        ranks.orderBy(desc("rank")).show()

    # -------------------------------
    # resultado final
    # -------------------------------

    final = ranks.orderBy(desc("rank"))

    print("\n=== RESULTADO FINAL ===")

    final.select(
        "page",
        format_number("rank", 6).alias("rank")
    ).show()

    # -------------------------------
    # guardar resultado
    # -------------------------------

    output = "/output/pagerank"

    (
        final.coalesce(1)
        .write.mode("overwrite")
        .option("header", True)
        .csv(output)
    )

    print(f"\nResultado guardado en {output}")

    spark.stop()


if __name__ == "__main__":
    main()