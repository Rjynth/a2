
from __future__ import annotations
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

def product_category_pairs(
    products: DataFrame,
    categories: DataFrame,
    product_category: DataFrame,
) -> DataFrame:
    """
    Вернуть датафрейм с колонками:
      - product_name: string
      - category_name: string | null

    Включает все пары продукт–категория и продукты без категорий (category_name == null).
    Дубликаты удаляются.
    """
    p = products.alias("p")
    pc = product_category.alias("pc")
    c = categories.alias("c")

    # LEFT JOIN от продуктов к связям и к категориям — так мы сохраняем продукты без категорий
    joined = (
        p.join(pc, F.col("p.id") == F.col("pc.product_id"), how="left")
         .join(c, F.col("pc.category_id") == F.col("c.id"), how="left")
    )

    result = (
        joined
        .select(
            F.col("p.name").alias("product_name"),
            F.col("c.name").alias("category_name"),
        )
        .dropDuplicates()
    )
    return result
