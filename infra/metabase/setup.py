"""Провижининг Metabase: первичная настройка, подключение БД, дашборды.

Зачем скриптом, а не кликами: H2-база Metabase живёт в томе, и после
`docker compose down -v` настройка исчезает вместе с ней. Скрипт делает
её воспроизводимой — как и остальная инфраструктура.

Идемпотентен: повторный запуск находит уже созданные объекты по имени
и не плодит дубли.

Запросы карточек лежат в cards/*.sql отдельными файлами, а не строками
здесь, чтобы их проверял sqlfluff: цифры на дашборде — это SQL, который
должен ревьюиться как код.
"""

import os
import sys
from pathlib import Path
from typing import Any, Final

import httpx

CARDS_DIR: Final[Path] = Path(__file__).parent / "cards"
DB_NAME: Final[str] = "NeoBank (berka)"

# Карточки: файл запроса, подпись, тип визуализации, место на сетке
# (сетка Metabase — 24 колонки) и настройки осей для графиков.
# Имена карточек уникальны на всех дашбордах: по ним скрипт находит
# уже созданные.
PORTFOLIO_CARDS: Final[list[dict[str, Any]]] = [
    {
        "file": "portfolio_summary.sql",
        "name": "Портфель в цифрах",
        "display": "table",
        "layout": {"col": 0, "row": 0, "size_x": 24, "size_y": 3},
        "settings": {},
    },
    {
        "file": "transactions_monthly.sql",
        "name": "Операции и оборот по месяцам",
        "display": "line",
        "layout": {"col": 0, "row": 3, "size_x": 12, "size_y": 7},
        "settings": {
            "graph.dimensions": ["Месяц"],
            "graph.metrics": ["Операций"],
        },
    },
    {
        "file": "loans_by_status.sql",
        "name": "Кредиты по исходу",
        "display": "bar",
        "layout": {"col": 12, "row": 3, "size_x": 12, "size_y": 7},
        "settings": {
            "graph.dimensions": ["Статус"],
            "graph.metrics": ["Кредитов"],
        },
    },
    {
        "file": "clients_by_district.sql",
        "name": "Топ районов по числу клиентов",
        "display": "table",
        "layout": {"col": 0, "row": 10, "size_x": 24, "size_y": 7},
        "settings": {},
    },
]

# Операционный дашборд дата-инженера: жив ли конвейер, где водяные знаки,
# что упало и почему. Источник — журнал meta.ingestion_* (спецификация
# загрузчика, раздел 5), роль bi_readonly читает его.
MONITORING_CARDS: Final[list[dict[str, Any]]] = [
    {
        "file": "ingestion_hours_since_commit.sql",
        "name": "Часов с последней фиксации",
        "display": "scalar",
        "layout": {"col": 0, "row": 0, "size_x": 8, "size_y": 3},
        "settings": {},
    },
    {
        "file": "ingestion_failed_7d.sql",
        "name": "Упавших запусков за 7 дней",
        "display": "scalar",
        "layout": {"col": 8, "row": 0, "size_x": 8, "size_y": 3},
        "settings": {},
    },
    {
        "file": "ingestion_running.sql",
        "name": "Запусков в работе",
        "display": "scalar",
        "layout": {"col": 16, "row": 0, "size_x": 8, "size_y": 3},
        "settings": {},
    },
    {
        "file": "ingestion_state.sql",
        "name": "Водяные знаки по таблицам",
        "display": "table",
        "layout": {"col": 0, "row": 3, "size_x": 24, "size_y": 5},
        "settings": {},
    },
    {
        "file": "ingestion_runs_daily.sql",
        "name": "Запуски по дням",
        "display": "bar",
        "layout": {"col": 0, "row": 8, "size_x": 12, "size_y": 7},
        "settings": {
            "graph.dimensions": ["День", "Статус"],
            "graph.metrics": ["Запусков"],
            "stackable.stack_type": "stacked",
        },
    },
    {
        "file": "ingestion_lake_by_table.sql",
        "name": "Озеро по манифесту: зафиксировано и сироты",
        "display": "table",
        "layout": {"col": 12, "row": 8, "size_x": 12, "size_y": 7},
        "settings": {},
    },
    {
        "file": "ingestion_runs_recent.sql",
        "name": "Последние запуски",
        "display": "table",
        "layout": {"col": 0, "row": 15, "size_x": 24, "size_y": 8},
        "settings": {},
    },
    {
        "file": "ingestion_failures.sql",
        "name": "Упавшие запуски и причины",
        "display": "table",
        "layout": {"col": 0, "row": 23, "size_x": 24, "size_y": 6},
        "settings": {},
    },
]

DASHBOARDS: Final[list[dict[str, Any]]] = [
    {"name": "NeoBank — обзор портфеля", "cards": PORTFOLIO_CARDS},
    {"name": "Загрузчик — мониторинг", "cards": MONITORING_CARDS},
]


class Metabase:
    """Минимальный клиент API Metabase на время провижининга."""

    def __init__(self, base_url: str) -> None:
        self.base_url = base_url.rstrip("/")
        self.client = httpx.Client(base_url=self.base_url, timeout=60.0)

    def close(self) -> None:
        self.client.close()

    def _json(self, response: httpx.Response) -> dict[str, Any]:
        response.raise_for_status()
        payload: Any = response.json()
        if not isinstance(payload, dict):
            message = f"Ожидался объект, получено {type(payload).__name__}"
            raise TypeError(message)
        return payload

    def properties(self) -> dict[str, Any]:
        return self._json(self.client.get("/api/session/properties"))

    def setup(self, email: str, password: str, token: str) -> None:
        body = {
            "token": token,
            "user": {
                "first_name": "Admin",
                "last_name": "Local",
                "email": email,
                "password": password,
            },
            "prefs": {"site_name": "NeoBank Data Platform", "allow_tracking": False},
        }
        session = self._json(self.client.post("/api/setup", json=body))
        self._use_session(str(session["id"]))

    def login(self, email: str, password: str) -> None:
        body = {"username": email, "password": password}
        session = self._json(self.client.post("/api/session", json=body))
        self._use_session(str(session["id"]))

    def _use_session(self, session_id: str) -> None:
        self.client.headers["X-Metabase-Session"] = session_id

    def get_list(self, path: str) -> list[dict[str, Any]]:
        response = self.client.get(path)
        response.raise_for_status()
        payload: Any = response.json()
        if isinstance(payload, dict):
            payload = payload.get("data", [])
        if not isinstance(payload, list):
            message = f"Ожидался список, получено {type(payload).__name__}"
            raise TypeError(message)
        return [item for item in payload if isinstance(item, dict)]

    def post(self, path: str, body: dict[str, Any]) -> dict[str, Any]:
        return self._json(self.client.post(path, json=body))

    def put(self, path: str, body: dict[str, Any]) -> dict[str, Any]:
        return self._json(self.client.put(path, json=body))


def find_by_name(items: list[dict[str, Any]], name: str) -> dict[str, Any] | None:
    return next((item for item in items if item.get("name") == name), None)


def native_query(card: dict[str, Any]) -> str | None:
    """Текст SQL карточки в любом из форматов API.

    Metabase принимает старый формат (dataset_query.native.query), а с
    версии 0.57 отдаёт новый, MBQL 5 (dataset_query.stages[0].native).
    Сравнение по одному пути видело бы разницу всегда и обновляло бы все
    карточки на каждом запуске — проверено.
    """
    query = card.get("dataset_query") or {}
    legacy = (query.get("native") or {}).get("query")
    if isinstance(legacy, str):
        return legacy
    stages = query.get("stages") or [{}]
    native = stages[0].get("native")
    return native if isinstance(native, str) else None


def ensure_database(mb: Metabase) -> int:
    """Подключение к Postgres ролью bi_readonly."""
    existing = find_by_name(mb.get_list("/api/database"), DB_NAME)
    if existing is not None:
        print(f"  база уже подключена, id={existing['id']}")
        return int(existing["id"])

    created = mb.post(
        "/api/database",
        {
            "name": DB_NAME,
            "engine": "postgres",
            "details": {
                "host": os.environ.get("METABASE_DB_HOST", "postgres"),
                "port": int(os.environ.get("POSTGRES_PORT", "5432")),
                "dbname": os.environ.get("POSTGRES_DB", "neobank"),
                "user": os.environ.get("BI_DB_USER", "bi_readonly"),
                "password": os.environ.get("BI_DB_PASSWORD", "bi_readonly_local_only"),
                "ssl": False,
            },
            "is_full_sync": True,
        },
    )
    print(f"  база подключена, id={created['id']}")
    return int(created["id"])


def ensure_cards(
    mb: Metabase, database_id: int, cards: list[dict[str, Any]]
) -> list[tuple[int, dict[str, Any]]]:
    existing = mb.get_list("/api/card")
    result: list[tuple[int, dict[str, Any]]] = []

    for spec in cards:
        name = str(spec["name"])
        body = {
            "name": name,
            "display": spec["display"],
            "visualization_settings": spec["settings"],
            "dataset_query": {
                "database": database_id,
                "type": "native",
                "native": {"query": (CARDS_DIR / str(spec["file"])).read_text(encoding="utf-8")},
            },
        }
        found = find_by_name(existing, name)
        if found is None:
            created = mb.post("/api/card", body)
            print(f"  карточка создана: {name}")
            result.append((int(created["id"]), spec))
            continue

        # Источник правды — файл в репозитории. Без обновления правка SQL
        # не доходила бы до Metabase, и дашборд молча расходился бы с кодом.
        current = native_query(found)
        if (current, found.get("display"), found.get("visualization_settings")) != (
            body["dataset_query"]["native"]["query"],
            body["display"],
            body["visualization_settings"],
        ):
            mb.put(f"/api/card/{found['id']}", body)
            print(f"  карточка обновлена из файла: {name}")
        else:
            print(f"  карточка актуальна: {name}")
        result.append((int(found["id"]), spec))

    return result


def ensure_dashboard(mb: Metabase, name: str, cards: list[tuple[int, dict[str, Any]]]) -> int:
    existing = find_by_name(mb.get_list("/api/dashboard"), name)
    if existing is not None:
        print(f"  дашборд уже есть, id={existing['id']}")
        return int(existing["id"])

    dashboard = mb.post("/api/dashboard", {"name": name})
    dashboard_id = int(dashboard["id"])

    # Отрицательные id — соглашение Metabase для ещё не созданных
    # размещений карточки на дашборде.
    dashcards = [
        {"id": -(index + 1), "card_id": card_id, **spec["layout"]}
        for index, (card_id, spec) in enumerate(cards)
    ]
    mb.put(f"/api/dashboard/{dashboard_id}", {"dashcards": dashcards})
    print(f"  дашборд создан, id={dashboard_id}, карточек: {len(dashcards)}")
    return dashboard_id


def main() -> int:
    base_url = os.environ.get("METABASE_URL", "http://localhost:3000")
    email = os.environ.get("METABASE_ADMIN_EMAIL", "admin@example.com")
    password = os.environ.get("METABASE_ADMIN_PASSWORD", "neobank_local_2026")

    mb = Metabase(base_url)
    try:
        props = mb.properties()
        if props.get("has-user-setup"):
            print("Metabase уже настроен, вхожу")
            mb.login(email, password)
        else:
            token = props.get("setup-token")
            if not token:
                print("Нет setup-token и нет пользователя — состояние неясно", file=sys.stderr)
                return 1
            print("Первичная настройка Metabase")
            mb.setup(email, password, str(token))

        database_id = ensure_database(mb)
        urls = []
        for dashboard in DASHBOARDS:
            print(f"Дашборд «{dashboard['name']}»")
            cards = ensure_cards(mb, database_id, dashboard["cards"])
            dashboard_id = ensure_dashboard(mb, dashboard["name"], cards)
            urls.append(f"{dashboard['name']}: {base_url}/dashboard/{dashboard_id}")
    finally:
        mb.close()

    print("\nГотово:\n  " + "\n  ".join(urls))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
