# dag_id в пути временных файлов (airflow-provider-avito)

## Overview
- `AvitoCallsOperator` пишет файлы в `{base_dir}/[{account_id}/]{safe_run_id}/{date}.{ext}`. Имени DAG в пути нет.
- `run_id` уникален только внутри одного DAG. Два DAG с одним расписанием, `base_dir` и `account_id` получают одну папку.
- Следствие: если один такой DAG удаляет папку, пока другой ещё загружает файлы, загрузка падает с `FileNotFoundError`, а файлы с одинаковой датой перезаписываются.
- Новый путь: `{base_dir}/{safe_dag_id}/[{account_id}/]{safe_run_id}/{date}.{ext}`.
- Ключи в S3/GCS, таблицы BigQuery и содержимое файлов не меняются. Меняются только локальный путь и значение `path` в XCom.

## Context (from discovery)
- `airflow_provider_avito/operators/calls.py` — `_build_path` (единственное место построения пути), docstring/`execute`
- `examples/bq_and_s3_multi_account_dag.py` — `cleanup` сам собирает `BASE_DIR/account_id/safe_id(run_id)`; docstring в начале (строка ~21) описывает раскладку
- `tests/test_operator.py`, `tests/test_example_dag_multi_account.py`
- `README.md`, `README_RU.md` (строки ~47 и ~71; на ~71 раскладка уже устарела: нет сегмента кабинета), `CHANGELOG.md` (на русском)
- Версия берётся из git-тегов (setuptools-scm); последний тег `v0.6.0`
- Открытый план `20260702-reliability-hardening.md` упоминает `base_dir` только в документации — по сути не пересекается

## Development Approach
- **testing approach**: Regular (код, затем тесты)
- каждая задача завершается тестами; следующая не начинается, пока тесты не проходят
- при изменении объёма работ обновлять этот файл
- окружение: `python3 -m venv .venv` (если нет), `.venv/bin/pip install -e ".[dev]"` (в текущем `.venv` нет pytest)
- команда тестов (как в CI): `.venv/bin/pytest tests/ -v`

## Testing Strategy
- unit-тесты обязательны в каждой задаче; e2e-тестов в проекте нет
- перед началом прогнать тесты и зафиксировать исходное состояние

## Progress Tracking
- `[x]` — сделано, ➕ — новая задача, ⚠️ — блокер

## Solution Overview
- `dag_id` берётся из `self.dag_id` (как уже сделано для Loki в `_build_loki_client`), а не из контекста. Тестам без `dag`/`ti` в контексте это не мешает: у оператора вне DAG `dag_id` равен `adhoc_<owner>`.
- Точки в `dag_id` **сохраняются**: `re.sub(r"[^\w.-]", "_", self.dag_id)`. Airflow разрешает в `dag_id` только `[\w.-]`, поэтому для настоящих DAG строка не меняется и `a.b` / `a_b` остаются разными папками; замена нужна лишь для запасного `adhoc_<owner>`. Для `run_id` выражение прежнее.
- `.` и `..` проходят проверку Airflow, но выводят за пределы `base_dir`: на них `_build_path` поднимает `ValueError`.
- Сегмент стоит сразу после `base_dir` в обеих ветках (с кабинетом и без).
- Сигнатура `_build_path` не меняется.
- `cleanup` в примере берёт папки из путей, которые вернул `collect`. Формула пути остаётся только в провайдере, а такой `cleanup` работает и со старой, и с новой раскладкой.

## Technical Details
```python
@task(trigger_rule="all_done")
def cleanup(results: list[dict] | None) -> None:
    for run_dir in {os.path.dirname(r["path"]) for r in results or []}:
        if os.path.isdir(run_dir):
            shutil.rmtree(run_dir)
```
- `safe_id`, `re`, `BASE_DIR` в примере остаются: они нужны для GCS-путей и для `base_dir` оператора.
- Известные ограничения (не решаются здесь): две `collect`-таски одного DAG с одинаковым `account_id` по-прежнему делят папку; если `collect` упал на середине записи, он ничего не вернул и частичные файлы остаются (так же, как сейчас).

## What Goes Where
- **Implementation Steps** — изменения в этом репозитории
- **Post-Completion** — действия вне репозитория

## Implementation Steps

### Task 1: dag_id в `_build_path`

**Files:**
- Modify: `airflow_provider_avito/operators/calls.py`
- Modify: `tests/test_operator.py`

- [x] добавить в `_build_path` `self.dag_id` сразу после `base_dir` в обеих ветках (правила из Solution Overview: точки сохраняются, `.` и `..` отклоняются)
- [x] поправить `test_operator_path_without_account_id`: `len(parts) == 2` станет `3`
- [x] там же переписать комментарии (строки ~239–242: `base_dir/safe_run_id/date.ext`, «2 parts, not 3») под раскладку `dag_id / run_id / date`: 3 части без кабинета, 4 с кабинетом
- [x] тест: первый сегмент после `base_dir` — `dag_id`, с кабинетом и без него
- [x] тест: DAG `a.b` и `a_b` получают разные папки
- [x] тест: `dag_id` `.` и `..` дают `ValueError`
- [x] регрессионный тест: два оператора из разных DAG с одинаковыми `base_dir`, `account_id` и `run_id` получают разные папки
- [x] прогнать тесты — должны пройти до Task 2

### Task 2: `cleanup` в примере берёт папки из XCom

**Files:**
- Modify: `examples/bq_and_s3_multi_account_dag.py`
- Modify: `tests/test_example_dag_multi_account.py`

- [x] заменить `cleanup` на вариант из Technical Details и вызов на `cleanup(results)`
- [x] обновить описание раскладки в docstring в начале файла (локальный путь с `dag_id`; GCS-путь не меняется)
- [x] тест: `cleanup` удаляет папку, взятую из `path` (callable таски брать из объекта DAG; тестов `cleanup` здесь пока нет)
- [x] тест: две папки запусков (`{tmp}/dag_a/aa/run` и `{tmp}/dag_b/aa/run`), `cleanup` получает пути только из первой — вторая и её файлы остаются
- [x] DAG в этих тестах импортировать с непустым списком кабинетов (`[Account(id="aa")]`), иначе таски `cabinet_*.cleanup` нет
- [x] тест: `cleanup(None)` и `cleanup([])` не падают; несуществующая папка не вызывает ошибку
- [x] прогнать тесты — должны пройти до Task 3

### Task 3: Документация

**Files:**
- Modify: `README.md`, `README_RU.md`, `CHANGELOG.md`
- Modify: `CONTEXT.md` (только если там описана раскладка)

- [x] README (оба): описать `{base_dir}/{dag_id}/[{account_id}/]{run_id}/{date}.{ext}`, исправить устаревшие строки ~47 и ~71
- [x] README (оба): добавить пример `cleanup` на путях из XCom
- [x] CHANGELOG, `## [0.7.0]`, на русском, с пометкой **Breaking change**: `cleanup`, собирающий путь вручную, перестаёт работать. С проверкой `isdir` (или `ignore_errors`) он молча пропускает новые папки, и файлы копятся в `/tmp`; без проверки `rmtree` падает с `FileNotFoundError`, а с ним и запуск DAG. Приложить код миграции для обоих случаев
- [x] прогнать тесты

### Task 4: Проверка критериев приёмки
- [x] все пункты Overview выполнены; ключи S3/GCS в примере не изменились
- [x] `rg -n "BASE_DIR, account_id" airflow_provider_avito examples tests README.md README_RU.md` не находит ручной сборки локального пути
- [x] полный прогон: `.venv/bin/pytest tests/ -v`

### Task 5: Завершение
- [x] перенести этот план в `docs/plans/completed/` (выполняет оркестратор после ревью)

## Post-Completion
*Действия вне репозитория*

1. Релиз: тег `v0.7.0` и публикация — вручную, по решению владельца.
2. Потребителям: код, который сам собирает локальный путь, нужно перевести на значения `path` из XCom.
3. Вне объёма плана: временный GCS-путь в примере (`{GCS_PREFIX}/{account_id}/{run_id}/…`) тоже не содержит `dag_id`.

➕ После выполнения плана: из записи CHANGELOG убраны раздел миграции и всё о примере DAG — очистка файлов не входит в провайдер.
