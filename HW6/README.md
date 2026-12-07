# ДЗ 6 — PySpark и Iceberg

Муртазалиев М. А., J3310, ИСУ 466797. Вариант 9 — мобильные разработчики.

## Запуск

Нужны Python 3.11 и Java 17. Команды из корня репозитория:

```sh
python3.11 -m venv HW6/.venv
HW6/.venv/bin/python -m pip install -r HW6/requirements.txt
export JAVA_HOME=/путь/к/java17
sh HW6/scripts/run.sh > HW6/logs/run.log 2> HW6/logs/spark.log
```

Исходный файл — `HW3/it_vacancies_2024.csv`. Фильтр варианта берётся из `HW3/scripts/common.py`, эталонные результаты — из `HW3/results/skills_1.csv`, `skills_2.csv`, `skills_3.csv`. При отсутствии `JAVA_HOME` скрипт ищет Java из локального ДЗ 4, затем установленную Java 17 через macOS java_home. Модуль Iceberg 1.7.2 загружается с Maven Central в `.runtime/jars/`.

Расчёт создаёт три таблицы Iceberg через Spark SQL. Silver разбит по месяцу публикации, Gold содержит отдельные навыки, пары и тройки. В Gold сохранены версия с порогом 30 зарплат и меткой `hw3`, затем версия с порогом 10. SQLite-каталог PyIceberg регистрируется после завершения записей Spark и читает те же таблицы.

Для нового расчёта нужны пустые каталоги. Пример повторного запуска:

```sh
sh HW6/scripts/run.sh --warehouse HW6/.runtime/repeat/warehouse \
  --catalog-db HW6/.runtime/repeat/catalog.db --output-dir HW6/.runtime/repeat/results
```

## Результаты

Отчёт — `HW6_report.docx`. В `results/` сохранены проверки данных, топ-10 в трёх разрезах, сверка с ДЗ 3, история снимков и сравнение версий. Полный вывод запуска — `logs/run.log`, технический журнал Spark — `logs/spark.log`.

В ДЗ 3 зарплата считалась только для RUB/RUR с `gross=false`, без порога количества зарплат. В ДЗ 6 рублёвые зарплаты `gross=true` пересчитываются с учебным допущением удержания 13%. Данных о совокупном годовом доходе нет. Иностранная валюта и неизвестный признак налога остаются без зарплаты, сама вакансия участвует в частотах навыков. Для проверки прежнего результата в Spark отдельно воспроизведено правило ДЗ 3.

## Архив таблиц

`tables.zip` содержит SQLite-каталог, данные и метаданные Silver/Gold, включая обе версии витрины. Восстановление в другую пустую папку:

```sh
HW6/.venv/bin/python HW6/scripts/archive_tables.py restore \
  --archive HW6/tables.zip --destination /tmp/hw6-review
```

Скрипт переносит пути в метаданных, создаёт каталог `/tmp/hw6-review/catalog.db` и проверяет чтение всех сохранённых версий. Исходные таблицы остаются в `.runtime/warehouse/`. Чтение восстановленной витрины:

```python
from pyiceberg.catalog import load_catalog

catalog = load_catalog('hw6', type='sql', uri='sqlite:////tmp/hw6-review/catalog.db')
table = catalog.load_table('gold.skill_stacks')
old = table.scan(snapshot_id=table.refs()['hw3'].snapshot_id).to_arrow()
new = table.scan().to_arrow()
```

Сборка отдельного архива после повторного расчёта из примера выше:

```sh
HW6/.venv/bin/python HW6/scripts/archive_tables.py pack \
  --warehouse HW6/.runtime/repeat/warehouse \
  --catalog HW6/.runtime/repeat/catalog.db --output HW6/.runtime/tables-repeat.zip
```
