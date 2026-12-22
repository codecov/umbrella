"""Read-only queryset over the notification health snapshot in Redis.

Pages are served straight from the snapshot's sorted sets (``ZREVRANGE`` +
``HMGET``), so a changelist request costs two Redis calls regardless of how
many repos or owners are in the window.
"""

from __future__ import annotations

from collections.abc import Iterator
from typing import Any

from shared.helpers.redis import get_redis_connection
from shared.notification_health import (
    SORT_FIELDS,
    EntityKind,
    count_entities,
    get_entities,
    page_entities,
)

from .filter_compat import kwargs_from_filter_args

DEFAULT_ORDERING = ("-unsuccessful",)
_ITER_PAGE_SIZE = 1000


def _int_or_none(value: Any) -> int | None:
    if value in (None, ""):
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


class NotificationHealthQuerySet:
    """Quacks like a Django QuerySet for the notification health changelists."""

    def __init__(
        self,
        model: type,
        *,
        kind: EntityKind,
        ids: list[int] | None = None,
        ordering: tuple[str, ...] = DEFAULT_ORDERING,
    ) -> None:
        self.model = model
        self.kind = kind
        self.ids = ids
        self._ordering = ordering
        self._result_cache: list[Any] | None = None

    def _clone(self, **overrides: Any) -> NotificationHealthQuerySet:
        params = {"kind": self.kind, "ids": self.ids, "ordering": self._ordering}
        params.update(overrides)
        return NotificationHealthQuerySet(self.model, **params)

    @property
    def _sort(self) -> tuple[str, bool]:
        for field in self._ordering:
            name = field.lstrip("-")
            if name in SORT_FIELDS:
                return name, field.startswith("-")
        name = DEFAULT_ORDERING[0]
        return name.lstrip("-"), name.startswith("-")

    def all(self) -> NotificationHealthQuerySet:
        return self._clone()

    def none(self) -> NotificationHealthQuerySet:
        return self._clone(ids=[])

    def using(self, alias) -> NotificationHealthQuerySet:
        return self

    def order_by(self, *fields: str) -> NotificationHealthQuerySet:
        return self._clone(ordering=fields or self._ordering)

    def filter(self, *args, **kwargs: Any) -> NotificationHealthQuerySet:
        if args:
            kwargs = {**kwargs_from_filter_args(args), **kwargs}
        if not kwargs:
            return self._clone()
        pk_field = self.model._meta.pk.name
        ids = self.ids
        for key in (pk_field, f"{pk_field}__exact", "pk", "pk__exact"):
            if key in kwargs:
                value = _int_or_none(kwargs[key])
                ids = [value] if value is not None else []
        for key in ("ownerid", "ownerid__exact"):
            if key in kwargs and self.kind == "repos":
                ids = self._repos_for_owner(_int_or_none(kwargs[key]), ids)
        if "id__in" in kwargs:
            ids = [i for i in (_int_or_none(v) for v in kwargs["id__in"]) if i]
        return self._clone(ids=ids)

    def _repos_for_owner(self, ownerid: int | None, current: list[int] | None):
        if ownerid is None:
            return []
        owner = get_entities(get_redis_connection(), "owners", [ownerid])
        repos = owner[0][1].get("repos", []) if owner else []
        if current is not None:
            repos = [r for r in repos if r in set(current)]
        return repos

    def _rows(self, entities) -> list[Any]:
        return [self.model.from_stats(i, stats) for i, stats in entities]

    def _explicit(self) -> list[Any]:
        if self._result_cache is None:
            rows = self._rows(get_entities(get_redis_connection(), self.kind, self.ids))
            name, descending = self._sort
            rows.sort(key=lambda r: getattr(r, name) or 0, reverse=descending)
            self._result_cache = rows
        return self._result_cache

    def _page(self, start: int, stop: int) -> list[Any]:
        name, descending = self._sort
        return self._rows(
            page_entities(
                get_redis_connection(),
                self.kind,
                sort_field=name,
                descending=descending,
                start=start,
                stop=stop,
            )
        )

    def count(self) -> int:
        if self.ids is not None:
            return len(self._explicit())
        return count_entities(get_redis_connection(), self.kind)

    def __len__(self) -> int:
        return self.count()

    def __getitem__(self, item):
        if self.ids is not None:
            return self._explicit()[item]
        if isinstance(item, slice):
            if item.step not in (None, 1):
                raise ValueError("Stepped slices are not supported")
            start = item.start or 0
            stop = item.stop if item.stop is not None else self.count()
            return self._page(start, stop)
        rows = self._page(item, item + 1)
        if not rows:
            raise IndexError(item)
        return rows[0]

    def __iter__(self) -> Iterator:
        if self.ids is not None:
            return iter(self._explicit())
        if self._result_cache is None:
            rows: list[Any] = []
            while True:
                page = self._page(len(rows), len(rows) + _ITER_PAGE_SIZE)
                rows.extend(page)
                if len(page) < _ITER_PAGE_SIZE:
                    break
            self._result_cache = rows
        return iter(self._result_cache)

    def iterator(self, chunk_size: int | None = None) -> Iterator:
        return iter(self)

    def __bool__(self) -> bool:
        return self.count() > 0

    @property
    def verbose_name(self):
        return self.model._meta.verbose_name

    @property
    def verbose_name_plural(self):
        return self.model._meta.verbose_name_plural

    @property
    def query(self):
        ordering = self._ordering

        class _Query:
            order_by = ordering
            select_related = False
            distinct = False

        return _Query()

    @property
    def ordered(self) -> bool:
        return True

    @property
    def db(self) -> str:
        return "default"
