
# PySpark: пары «Имя продукта – Имя категории» + продукты без категорий

## Задача
Даны датафреймы `products`, `categories`, `product_category`. Нужно вернуть один датафрейм со всеми парами
`(product_name, category_name)` и **всеми продуктами без категорий** (в этом случае `category_name = null`).

## Формат входных датафреймов
- `products`: колонки `id`, `name`
- `categories`: колонки `id`, `name`
- `product_category`: колонки `product_id`, `category_id`

## Решение
Функция `product_category_pairs(products, categories, product_category)` выполняет
`LEFT JOIN` от продуктов к связям и к категориям и возвращает колонки:
- `product_name: string`
- `category_name: string | null`

Дубликаты удаляются.

## Установка и запуск тестов
```bash
python -m venv .venv && source .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install -U pip
pip install pyspark pytest
pytest -q
```

## Пример использования
```python
from pyspark.sql import SparkSession
from pyspark_tasks.pairs import product_category_pairs

spark = SparkSession.builder.master("local[1]").appName("demo").getOrCreate()

products = spark.createDataFrame([(1,"Milk"),(2,"Bread"),(3,"Eggs"),(4,"Water")], ["id","name"])
categories = spark.createDataFrame([(10,"Dairy"),(11,"Bakery")], ["id","name"])
product_category = spark.createDataFrame([(1,10),(2,11),(3,10),(3,11)], ["product_id","category_id"])

df = product_category_pairs(products, categories, product_category)
df.orderBy("product_name","category_name").show()
```

Ожидаемые строки:
```
('Bread', 'Bakery')
('Eggs',  'Bakery')
('Eggs',  'Dairy')
('Milk',  'Dairy')
('Water', None)
```
