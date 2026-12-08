"""PizzaByte: аналітика попиту Citi Bike на гексагональній сітці H3 у Databricks.

Модулі:
- config    назви таблиць, шляхи, пороги (єдине місце для налаштувань)
- ingest    розпакування місячних zip у Unity Catalog Volume
- pipeline  Bronze -> Silver -> Gold і перевірки цілісності
- eda       часовий аналіз (notebooks/eda_temporal)
- spatial   просторовий аналіз і Gold-аналітика (notebooks/eda_spatial_gold)
"""
__version__ = "1.0.0"
