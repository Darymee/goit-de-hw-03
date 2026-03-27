from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum, round
import os

os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"

spark = (
    SparkSession.builder.appName("HW")
    .master("local[*]")
    .config("spark.driver.bindAddress", "127.0.0.1")
    .config("spark.driver.host", "127.0.0.1")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

# 1. Завантаження даних
users = spark.read.csv("users.csv", header=True, inferSchema=True)
purchases = spark.read.csv("purchases.csv", header=True, inferSchema=True)
products = spark.read.csv("products.csv", header=True, inferSchema=True)

# Перевірка даних - вивід перших 10 рядків для кожного DataFrame
users.show(10)
purchases.show(10)
products.show(10)

# 2. Очищення даних
users_clean = users.dropna()
purchases_clean = purchases.dropna()
products_clean = products.dropna()

# Перевірка очищених даних - вивід перших 10 рядків для кожного DataFrame
users_clean.show(10)
purchases_clean.show(10)
products_clean.show(10)

# 3. Загальна сума покупок за кожною категорією продуктів
df = purchases_clean.join(products_clean, "product_id").withColumn(
    "total", col("quantity") * col("price")
)

category_total = df.groupBy("category").agg(sum("total").alias("total_spent"))
print("3. Загальна сума покупок за категоріями:")
category_total.show()

# 4. Сума покупок за категоріями для віку 18–25
df_users = df.join(users_clean, "user_id")
young_users = df_users.filter((col("age") >= 18) & (col("age") <= 25))

category_young = young_users.groupBy("category").agg(sum("total").alias("total_spent"))
print("4. Сума покупок за категоріями для віку 18–25:")
category_young.show()

# 5. Частка витрат по категоріях для віку 18–25
total_young_sum = category_young.agg(sum("total_spent")).collect()[0][0]

category_share = category_young.withColumn(
    "percentage", round((col("total_spent") / total_young_sum) * 100, 2)
)

print("5. Частка витрат по категоріях для віку 18–25:")
category_share.show()

# 6. ТОП-3 категорії
top3 = category_share.orderBy(col("percentage").desc()).limit(3)
print("6. ТОП-3 категорії:")
top3.show()

spark.stop()
