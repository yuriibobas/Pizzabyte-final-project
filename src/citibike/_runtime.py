"""Доступ до spark, display і displayHTML з будь-якого модуля пакета.

У ноутбуці Databricks ці об'єкти існують лише як глобальні змінні ноутбука, тому модулі не можуть їх просто імпортувати.
Тут ми беремо їх «ліниво» в момент виклику:
- spark: активна SparkSession (у ноутбуці, Job-скрипті й локальних тестах);
- display / displayHTML: з простору імен ноутбука Databricks, а поза ним (Job-скрипт, тести) друкуємо текстом.
"""
from pyspark.sql import SparkSession


def _get_spark() -> SparkSession:
    return SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()


class _SparkProxy:
    """Поводиться як SparkSession, але сесію знаходить лише при першому зверненні (не під час імпорту)."""

    def __getattr__(self, name):
        return getattr(_get_spark(), name)


spark = _SparkProxy()


def _notebook_namespace() -> dict:
    try:
        import IPython
        ip = IPython.get_ipython()
        return ip.user_ns if ip is not None else {}
    except Exception:
        return {}


def display(obj, *args, **kwargs):
    fn = _notebook_namespace().get("display")
    if fn is not None and fn is not display:
        return fn(obj, *args, **kwargs)
    try:  # запасний шлях у Databricks, якщо ім'я display у ноутбуці перекрили
        from databricks.sdk.runtime import display as dbx_display
        return dbx_display(obj, *args, **kwargs)
    except Exception:
        pass
    if hasattr(obj, "to_string"):          # pandas
        print(obj.to_string())
    elif hasattr(obj, "show"):             # Spark DataFrame
        obj.show(50, truncate=False)
    else:
        print(obj)


def displayHTML(html: str):
    fn = _notebook_namespace().get("displayHTML")
    if fn is not None and fn is not displayHTML:
        return fn(html)
    try:
        from databricks.sdk.runtime import displayHTML as dbx_display_html
        return dbx_display_html(html)
    except Exception:
        pass
    print(f"[HTML, {len(html)} символів: відображається лише в ноутбуці Databricks]")
