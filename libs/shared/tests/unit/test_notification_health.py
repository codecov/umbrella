import fakeredis
import pytest

from shared.notification_health import (
    SNAPSHOT_TTL_SECONDS,
    SUMMARY_KEY,
    NotificationStats,
    Outcome,
    count_entities,
    entity_key,
    get_entities,
    page_entities,
    quantile,
    quantiles,
    read_buckets,
    read_summary,
    sort_key,
    write_bucket,
    write_snapshot,
)


@pytest.fixture
def redis():
    return fakeredis.FakeStrictRedis()


def test_quantile_matches_percentile_cont():
    values = [10.0, 20.0, 30.0, 40.0]
    assert quantile(values, 0.5) == 25.0
    assert quantile(values, 0.95) == pytest.approx(38.5)
    assert quantile([7.0], 0.99) == 7.0
    assert quantile([], 0.5) is None
    assert quantiles([3, 1, 2]) == pytest.approx(
        {"0.5": 2, "0.9": 2.8, "0.95": 2.9, "0.99": 2.98}
    )


def test_stats_add_merge_and_summary():
    stats = NotificationStats()
    stats.add(Outcome.SENT, None, 30.0)
    stats.add(Outcome.SENT, "gce", 60.0)
    stats.add(Outcome.FAILED, "gce", None)
    stats.add(Outcome.NOT_NOTIFIED, None, None)
    stats.add(Outcome.SKIPPED, "sn", None)
    stats.add(Outcome.NOT_TRIGGERED, None, None)

    other = NotificationStats.from_bucket(stats.to_bucket())
    other.add(Outcome.FAILED, "rmb", None)
    stats.merge(other)

    summary = stats.to_summary()
    assert summary["commits"] == 13
    assert summary["not_triggered"] == 2
    assert summary["sent"] == 4
    assert summary["failed"] == 3
    assert summary["not_notified"] == 2
    assert summary["skipped"] == 2
    assert summary["attempted"] == 9
    assert summary["unsuccessful"] == 5
    assert summary["success_rate"] == pytest.approx(4 / 9)
    assert summary["errors"] == {"gce": 2, "rmb": 1}
    assert summary["p50"] == 45.0
    assert summary["p95"] == pytest.approx(60.0)


def test_empty_stats_summary_has_no_rate_or_latency():
    summary = NotificationStats().to_summary()
    assert summary["success_rate"] is None
    assert summary["p95"] is None
    assert summary["commits"] == 0


def test_buckets_round_trip_and_skip_missing(redis):
    write_bucket(redis, 300, {"start": 300, "repos": {}})
    assert read_buckets(redis, [0, 300]) == {300: {"start": 300, "repos": {}}}
    assert read_buckets(redis, []) == {}


def _stats(commits, unsuccessful, p95):
    return {"commits": commits, "unsuccessful": unsuccessful, "p95": p95}


def test_write_snapshot_pages_and_lookups(redis):
    repos = {
        1: {**_stats(10, 0, 30.0), "ownerid": 7},
        2: {**_stats(5, 4, None), "ownerid": 7},
        3: {**_stats(8, 1, 600.0), "ownerid": 8},
    }
    owners = {7: _stats(15, 4, 30.0), 8: _stats(8, 1, 600.0)}
    write_snapshot(
        redis, {"generated_at": 1}, repos, owners, generation="g1", chunk_size=2
    )

    assert read_summary(redis) == {"generated_at": 1}
    assert count_entities(redis, "repos") == 3
    assert count_entities(redis, "owners") == 2

    by_unsuccessful = page_entities(
        redis, "repos", sort_field="unsuccessful", descending=True, start=0, stop=2
    )
    assert [i for i, _ in by_unsuccessful] == [2, 3]
    by_p95 = page_entities(
        redis, "repos", sort_field="p95", descending=False, start=0, stop=3
    )
    assert [i for i, _ in by_p95] == [2, 1, 3]
    assert (
        page_entities(
            redis, "repos", sort_field="commits", descending=True, start=2, stop=2
        )
        == []
    )

    assert get_entities(redis, "owners", [8, 99]) == [(8, owners[8])]
    assert get_entities(redis, "owners", []) == []

    for key in (SUMMARY_KEY, entity_key("repos"), sort_key("owners", "p95")):
        assert 0 < redis.ttl(key) <= SNAPSHOT_TTL_SECONDS
    assert not [k for k in redis.keys("*") if b":tmp:" in k]


def test_write_snapshot_replaces_previous_generation(redis):
    write_snapshot(
        redis,
        {"generated_at": 1},
        {1: _stats(1, 0, 1.0), 2: _stats(1, 0, 1.0)},
        {7: _stats(2, 0, 1.0)},
        generation="g1",
    )
    write_snapshot(
        redis, {"generated_at": 2}, {3: _stats(1, 1, None)}, {}, generation="g2"
    )

    assert [i for i, _ in get_entities(redis, "repos", [1, 2, 3])] == [3]
    assert count_entities(redis, "owners") == 0
    assert redis.zcard(sort_key("owners", "commits")) == 0
    assert read_summary(redis) == {"generated_at": 2}


def test_page_entities_rejects_unknown_sort_field(redis):
    with pytest.raises(ValueError):
        page_entities(
            redis, "repos", sort_field="name", descending=True, start=0, stop=1
        )
