"""Positive cache contracts checked by tests/test_types.py and project pyright."""

from typing import Never, assert_type

from peffect import Effect, Tag, fail, gen, succeed
from peffect.cache import Cache
from peffect.option import Option


class NotFound(Exception): ...


class Db(Tag[dict[str, int]], key="typetests/cache/Db"): ...


def fetch(key: str) -> Effect[int, NotFound, Never]:
    return fail(NotFound()) if key == "" else succeed(len(key))


def from_db(key: str) -> Effect[int, Never, Db]:
    return Db().use().map(lambda rows: rows[key])


# Parametrize the class: pyright binds an unspecialized class's parameters to Unknown before it
# solves the call, so a bare ``Cache.make`` is rejected under strict mode instead of inferred.
assert_type(
    Cache[str, int, NotFound].make(lookup=fetch, capacity=16),
    Effect[Cache[str, int, NotFound], Never, Never],
)

# A lambda lookup is typed by parametrizing the class; E defaults to Never.
assert_type(
    Cache[str, int].make(lookup=lambda key: succeed(len(key)), capacity=16),
    Effect[Cache[str, int], Never, Never],
)

# The lookup's R is required where the cache is made, and only there.
made_with_db = Cache[str, int].make(lookup=from_db, capacity=16, time_to_live="5 minutes")
assert_type(made_with_db, Effect[Cache[str, int, Never], Never, Db])


@gen
def use_cache():
    cache = yield from Cache[str, int, NotFound].make(lookup=fetch, capacity=16)
    value = yield from cache.get("a")
    found = yield from cache.get_option("a")
    success = yield from cache.get_success("a")
    present = yield from cache.has("a")
    keys = yield from cache.keys()
    yield from cache.set("b", 2)
    yield from cache.invalidate("b")
    yield from cache.invalidate_all()
    return value, found, success, present, keys


assert_type(
    use_cache(),
    Effect[tuple[int, Option[int], Option[int], bool, list[str]], NotFound, Never],
)


def get_after_make(cache: Cache[str, int, NotFound]) -> None:
    # get and get_option fail with the lookup's E; get_success never fails; none needs R.
    assert_type(cache.get("a"), Effect[int, NotFound, Never])
    assert_type(cache.get_option("a"), Effect[Option[int], NotFound, Never])
    assert_type(cache.get_success("a"), Effect[Option[int], Never, Never])
