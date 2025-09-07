from pyspark.sql import SparkSession
from pyspark.sql.functions import col

# Создаем SparkSession
spark = SparkSession.builder.appName("ProductsCategories").getOrCreate()


# Определяем метод для решения задачи
def get_product_category_pairs(products_df, categories_df, relations_df):

    # Присоединяем отношения к продуктам с помощью left join, чтобы включить продукты без категорий
    product_relations = products_df.join(relations_df, "product_id", "left")

    # Присоединяем категории к отношениям с помощью left join, чтобы включить категории без продуктов (если нужно, но по заданию это не требуется)
    product_category_pairs = product_relations.join(categories_df, "category_id", "left")

    # Выбираем только необходимые столбцы
    result = product_category_pairs.select("product_name", "category_name")

    return result


# Пример использования в Jupyter Notebook
# Предположим, у нас есть следующие датафреймы:

# Создаем датафрейм продуктов
products_data = [(1, "Product A"), (2, "Product B"), (3, "Product C"), (4, "Product D")]
products_df = spark.createDataFrame(products_data, ["product_id", "product_name"])

# Создаем датафрейм категорий
categories_data = [(1, "Category X"), (2, "Category Y"), (3, "Category Z")]
categories_df = spark.createDataFrame(categories_data, ["category_id", "category_name"])

# Создаем датафрейм связей
relations_data = [(1, 1), (1, 2), (2, 1), (3, 3)]
relations_df = spark.createDataFrame(relations_data, ["product_id", "category_id"])

# Вызываем метод
result_df = get_product_category_pairs(products_df, categories_df, relations_df)

# Показываем результат
result_df.show()