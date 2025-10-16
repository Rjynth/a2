
from pyspark.sql import Row
from pyspark.sql import functions as F
from pyspark_tasks.pairs import product_category_pairs

def rows_as_set(df):
    return {tuple(r) for r in df.collect()}

def test_pairs_basic(spark):
    products = spark.createDataFrame([(1,"Milk"),(2,"Bread"),(3,"Eggs"),(4,"Water")], ["id","name"])
    categories = spark.createDataFrame([(10,"Dairy"),(11,"Bakery")], ["id","name"])
    product_category = spark.createDataFrame([(1,10),(2,11),(3,10),(3,11)], ["product_id","category_id"])

    out = product_category_pairs(products, categories, product_category)
    expected = {
        ("Bread","Bakery"),
        ("Eggs","Bakery"),
        ("Eggs","Dairy"),
        ("Milk","Dairy"),
        ("Water", None),
    }
    assert rows_as_set(out) == expected

def test_products_without_categories_all_null(spark):
    products = spark.createDataFrame([(1,"A"),(2,"B")], ["id","name"])
    categories = spark.createDataFrame([], "id INT, name STRING")
    product_category = spark.createDataFrame([], "product_id INT, category_id INT")

    out = product_category_pairs(products, categories, product_category)
    expected = {("A", None), ("B", None)}
    assert rows_as_set(out) == expected

def test_duplicate_links_are_deduped(spark):
    products = spark.createDataFrame([(1,"X")], ["id","name"])
    categories = spark.createDataFrame([(10,"Cat")], ["id","name"])
    product_category = spark.createDataFrame([(1,10),(1,10)], ["product_id","category_id"])  # дубликаты

    out = product_category_pairs(products, categories, product_category)
    assert rows_as_set(out) == {("X","Cat")}
