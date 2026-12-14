"""Sales usage snapshot for an owner or a billing account.

Looks back six calendar months. The scan starts at the beginning of the month
six months ago: user_measurements is partitioned by month, so that is the same
partition a rolling six-month filter already opens, and the oldest month is
complete for a 3-month comparison.
"""

import logging
from datetime import UTC, datetime, timedelta

from django.db import connection, transaction

from shared.django_apps.codecov_auth.models import SalesUsageReport

log = logging.getLogger(__name__)

HISTORY_MONTHS = 6
DIRECTION_PCT = 10
SENTRY_MERGE_PLAN = "sentry-merge"
PRODUCTS = ("coverage", "test_results", "bundle_analysis")
PRODUCT_LABELS = {
    "coverage": "coverage",
    "test_results": "test results",
    "bundle_analysis": "bundle analysis",
    "unspecified": "unspecified",
}


class SalesUsageError(Exception):
    pass


class OwnerNotFound(SalesUsageError):
    pass


class AccountNotFound(SalesUsageError):
    pass


MONTHLY_SQL = """
SELECT owner_id,
       month,
       private_repo,
       report_type,
       GROUPING(report_type) AS rolled_up,
       COUNT(*) AS uploads,
       COUNT(DISTINCT repo_id) AS repos
FROM (
    SELECT owner_id,
           date_trunc('month', created_at AT TIME ZONE 'UTC') AS month,
           private_repo,
           report_type,
           repo_id
    FROM user_measurements
    WHERE owner_id = ANY(%(owner_ids)s)
      AND created_at >= %(since)s
      AND created_at < %(as_of)s
) measurements
GROUP BY GROUPING SETS (
    (owner_id, month, private_repo, report_type),
    (owner_id, month)
)
"""

RECENT_SQL = """
SELECT owner_id,
       repo_id,
       COALESCE(report_type, 'unspecified') AS report_type,
       COUNT(*) FILTER (WHERE created_at >= %(start_30)s) AS uploads_30,
       COUNT(*) FILTER (WHERE created_at < %(start_30)s) AS uploads_prev_30,
       COUNT(*) FILTER (
           WHERE created_at >= %(start_30)s AND private_repo IS TRUE
       ) AS private_uploads_30,
       COUNT(*) FILTER (
           WHERE created_at >= %(start_30)s
             AND private_repo IS TRUE
             AND created_at > %(trial_start)s
             AND created_at < %(trial_end)s
       ) AS private_uploads_30_in_trial
FROM user_measurements
WHERE owner_id = ANY(%(owner_ids)s)
  AND created_at >= %(start_60)s
  AND created_at < %(as_of)s
GROUP BY owner_id, repo_id, COALESCE(report_type, 'unspecified')
"""

OWNER_SQL = """
SELECT ownerid,
       service::text AS service,
       username::text AS username,
       name,
       createstamp,
       plan,
       plan_provider::text AS plan_provider,
       plan_user_count,
       free,
       plan_activated_users,
       uses_invoice,
       delinquent,
       trial_status,
       trial_start_date,
       trial_end_date,
       account_id,
       parent_service_id,
       root_parent_service_id,
       organizations,
       service_id,
       (stripe_subscription_id IS NOT NULL) AS has_stripe_subscription
FROM owners
WHERE ownerid = %(owner_id)s
"""

ROOT_SQL = """
SELECT ownerid,
       service::text AS service,
       username::text AS username,
       plan,
       plan_provider::text AS plan_provider,
       plan_user_count,
       free,
       plan_activated_users,
       uses_invoice,
       delinquent,
       trial_status,
       trial_start_date,
       trial_end_date,
       account_id,
       (stripe_subscription_id IS NOT NULL) AS has_stripe_subscription
FROM owners
WHERE service = %(service)s
  AND service_id = %(service_id)s
"""

PLAN_SQL = """
SELECT p.name,
       p.marketing_name,
       p.billing_rate,
       p.paid_plan,
       p.monthly_uploads_limit,
       t.tier_name
FROM codecov_auth_plan p
LEFT JOIN codecov_auth_tier t ON t.id = p.tier_id
WHERE p.name = %(name)s
"""

ACCOUNT_SQL = """
SELECT a.id,
       a.name,
       a.plan,
       a.plan_seat_count,
       a.free_seat_count,
       a.is_delinquent,
       a.is_active,
       EXISTS (
           SELECT 1 FROM codecov_auth_stripebilling s
           WHERE s.account_id = a.id AND s.is_active
       ) AS stripe_active,
       EXISTS (
           SELECT 1 FROM codecov_auth_invoicebilling i
           WHERE i.account_id = a.id AND i.is_active
       ) AS invoice_active
FROM codecov_auth_account a
WHERE a.id = %(account_id)s
"""

ACCOUNT_SEATS_SQL = """
SELECT COUNT(*) FILTER (WHERE student_owners = 0) AS activated,
       COUNT(*) FILTER (WHERE student_owners > 0) AS students
FROM (
    SELECT au.user_id,
           COUNT(o.ownerid) FILTER (WHERE o.student IS TRUE) AS student_owners
    FROM codecov_auth_accountsusers au
    LEFT JOIN owners o ON o.user_id = au.user_id
    WHERE au.account_id = %(account_id)s
    GROUP BY au.user_id
) seats
"""

ACTIVATED_SQL = """
SELECT COUNT(*) FILTER (WHERE student IS NOT TRUE) AS activated,
       COUNT(*) FILTER (WHERE student IS TRUE) AS students
FROM owners
WHERE ownerid = ANY(%(owner_ids)s)
"""

ORG_SQL = """
SELECT ownerid, service::text AS service, username::text AS username, plan
FROM owners
WHERE ownerid = ANY(%(owner_ids)s)
ORDER BY ownerid
"""

SIBLING_SQL = """
SELECT ownerid, service::text AS service, username::text AS username
FROM owners
WHERE account_id = %(account_id)s
  AND ownerid <> %(owner_id)s
ORDER BY ownerid
LIMIT 11
"""

REPO_SQL = """
SELECT ownerid,
       COUNT(*) FILTER (WHERE private IS TRUE AND deleted IS NOT TRUE) AS private_repos,
       COUNT(*) FILTER (WHERE private IS NOT TRUE AND deleted IS NOT TRUE) AS public_repos,
       COUNT(*) FILTER (
           WHERE private IS TRUE AND activated IS TRUE AND deleted IS NOT TRUE
       ) AS private_activated,
       COUNT(*) FILTER (WHERE deleted IS TRUE) AS deleted,
       COUNT(*) FILTER (
           WHERE private IS TRUE AND deleted IS NOT TRUE AND coverage_enabled IS TRUE
       ) AS coverage_enabled,
       COUNT(*) FILTER (
           WHERE private IS TRUE AND deleted IS NOT TRUE AND test_analytics_enabled IS TRUE
       ) AS test_analytics_enabled,
       COUNT(*) FILTER (
           WHERE private IS TRUE AND deleted IS NOT TRUE AND bundle_analysis_enabled IS TRUE
       ) AS bundle_analysis_enabled
FROM repos
WHERE ownerid = ANY(%(owner_ids)s)
GROUP BY ownerid
"""

QUIET_SQL = """
SELECT ownerid, COUNT(*) AS quiet
FROM repos
WHERE ownerid = ANY(%(owner_ids)s)
  AND private IS TRUE
  AND activated IS TRUE
  AND deleted IS NOT TRUE
  AND NOT (repoid = ANY(%(repo_ids)s))
GROUP BY ownerid
"""

ACCOUNT_ORGS_SQL = """
SELECT ownerid,
       service::text AS service,
       username::text AS username,
       name,
       createstamp,
       plan_activated_users
FROM owners
WHERE account_id = %(account_id)s
ORDER BY ownerid
"""

MEMBER_SQL = """
SELECT ownerid, student
FROM owners
WHERE ownerid = ANY(%(owner_ids)s)
"""

REPO_NAME_SQL = """
SELECT repoid, name::text AS name
FROM repos
WHERE repoid = ANY(%(repo_ids)s)
"""


def history_start(as_of):
    month = as_of.astimezone(UTC).replace(
        day=1, hour=0, minute=0, second=0, microsecond=0
    )
    return add_months(month, -HISTORY_MONTHS)


def add_months(dt, months):
    month_index = dt.month - 1 + months
    year = dt.year + month_index // 12
    month = month_index % 12 + 1
    return dt.replace(year=year, month=month, day=1)


def month_starts(since, as_of):
    months = []
    cursor = since
    while cursor < as_of:
        nxt = add_months(cursor, 1)
        months.append({"start": cursor, "partial": nxt > as_of})
        cursor = nxt
    return months


def change_pct(recent, prior):
    if prior == 0:
        return None
    return round((recent - prior) / prior * 100)


def direction(recent, prior):
    if prior == 0:
        return "flat" if recent == 0 else "expanding"
    pct = (recent - prior) / prior * 100
    if pct > DIRECTION_PCT:
        return "expanding"
    if pct < -DIRECTION_PCT:
        return "contracting"
    return "flat"


def _month_key(value):
    if isinstance(value, datetime):
        return value.date().replace(day=1).isoformat()
    return str(value)[:10]


def _ids(values):
    return [v for v in (values or []) if v is not None]


def _product_series(months, uploads_by_month):
    complete = [m for m in months if not m["partial"]]
    series = {
        "mom_pct": None,
        "recent_month": None,
        "prior_month": None,
        "recent_3": None,
        "prior_3": None,
        "change_pct": None,
        "direction": None,
    }
    if len(complete) >= 2:
        recent_m = complete[-1]
        prior_m = complete[-2]
        recent = uploads_by_month.get(recent_m["start"].date().isoformat(), 0)
        prior = uploads_by_month.get(prior_m["start"].date().isoformat(), 0)
        series["recent_month"] = _month_label(recent_m["start"])
        series["prior_month"] = _month_label(prior_m["start"])
        series["recent_month_uploads"] = recent
        series["prior_month_uploads"] = prior
        series["mom_pct"] = change_pct(recent, prior)
    if len(complete) >= 6:
        recent_months = complete[-3:]
        prior_months = complete[-6:-3]
        recent = sum(
            uploads_by_month.get(m["start"].date().isoformat(), 0)
            for m in recent_months
        )
        prior = sum(
            uploads_by_month.get(m["start"].date().isoformat(), 0) for m in prior_months
        )
        series["recent_3_label"] = _span_label(recent_months)
        series["prior_3_label"] = _span_label(prior_months)
        series["recent_3"] = recent
        series["prior_3"] = prior
        series["change_pct"] = change_pct(recent, prior)
        series["direction"] = direction(recent, prior)
    return series


def _month_label(start):
    return start.strftime("%Y-%m")


def _span_label(months):
    return f"{_month_label(months[0]['start'])}–{_month_label(months[-1]['start'])}"


def build_trend(monthly_rows, since, as_of):
    months = month_starts(since, as_of)
    uploads = {name: {} for name in PRODUCTS}
    repos = {}

    for row in monthly_rows:
        key = _month_key(row["month"])
        if row["rolled_up"]:
            repos[key] = repos.get(key, 0) + int(row["repos"])
            continue
        product = row["report_type"] or "unspecified"
        uploads.setdefault(product, {})
        uploads[product][key] = uploads[product].get(key, 0) + int(row["uploads"])

    extra_products = [
        name
        for name, counts in uploads.items()
        if name not in PRODUCTS and any(counts.values())
    ]
    month_rows = []
    for month in months:
        key = month["start"].date().isoformat()
        entry = {
            "month": _month_label(month["start"]),
            "partial": month["partial"],
            "repos": repos.get(key, 0),
        }
        for product in PRODUCTS:
            entry[product] = uploads[product].get(key, 0)
        for product in extra_products:
            entry[product] = uploads[product].get(key, 0)
        month_rows.append(entry)

    products = {
        name: _product_series(months, uploads[name])
        for name in list(PRODUCTS) + extra_products
    }
    return {
        "since": since.date().isoformat(),
        "through": as_of.date().isoformat(),
        "months": month_rows,
        "products": products,
    }


def build_recent(recent_rows, trial_status, trial_start, trial_end):
    totals = {
        product: {"uploads_30": 0, "uploads_prev_30": 0}
        for product in list(PRODUCTS) + ["unspecified"]
    }
    by_repo = {}
    for row in recent_rows:
        product = row["report_type"] or "unspecified"
        bucket = totals.setdefault(product, {"uploads_30": 0, "uploads_prev_30": 0})
        uploads_30 = int(row["uploads_30"])
        uploads_prev = int(row["uploads_prev_30"])
        bucket["uploads_30"] += uploads_30
        bucket["uploads_prev_30"] += uploads_prev
        if product == "coverage":
            bucket["private_30"] = bucket.get("private_30", 0) + int(
                row["private_uploads_30"]
            )
            bucket["private_in_trial_30"] = bucket.get("private_in_trial_30", 0) + int(
                row["private_uploads_30_in_trial"]
            )
        repo = by_repo.setdefault(row["repo_id"], 0)
        by_repo[row["repo_id"]] = repo + uploads_30

    coverage = totals["coverage"]
    exclude_trial = (
        trial_status == "expired" and trial_start is not None and trial_end is not None
    )
    private_coverage = coverage.get("private_30", 0)
    billing = (
        private_coverage - coverage.get("private_in_trial_30", 0)
        if exclude_trial
        else private_coverage
    )
    uploading = [repo_id for repo_id, count in by_repo.items() if count > 0]
    return {
        "totals": totals,
        "billing_private_coverage": billing,
        "trial_uploads_excluded": exclude_trial
        and coverage.get("private_in_trial_30", 0) > 0,
        "by_repo": by_repo,
        "uploading_repo_ids": uploading,
    }


def seats_open(purchased, activated):
    if purchased is None:
        return None
    return purchased - activated


def collection_method(uses_invoice, plan, plan_provider, has_stripe, account):
    if account and account.get("invoice_active"):
        return "invoice"
    if account and account.get("stripe_active"):
        return "stripe"
    if uses_invoice:
        return "invoice"
    if has_stripe:
        return "stripe"
    if plan_provider == "github" and plan == "users":
        return "github_marketplace"
    return None


def build_report(fetched, as_of, top_n):
    owner = fetched["owner"]
    billing = fetched["billing_owner"]
    account = fetched["account"]
    has_account = account is not None and (
        fetched.get("force_billing_account") or account["plan"] != SENTRY_MERGE_PLAN
    )
    plan = fetched["plan"] or {}
    since = history_start(as_of)
    trend = build_trend(fetched["monthly_rows"], since, as_of)
    recent = build_recent(
        fetched["recent_rows"],
        billing.get("trial_status"),
        billing.get("trial_start_date"),
        billing.get("trial_end_date"),
    )

    if has_account:
        purchased = int(account["plan_seat_count"] or 0) + int(
            account["free_seat_count"] or 0
        )
        activated = int(fetched["account_seats"]["activated"])
        students = int(fetched["account_seats"]["students"])
        source = "account"
    else:
        plan_users = billing.get("plan_user_count")
        free = int(billing.get("free") or 0)
        purchased = free if plan_users is None else int(plan_users) + free
        activated = int(fetched["owner_seats"]["activated"])
        students = int(fetched["owner_seats"]["students"])
        source = "gitlab_root" if billing["ownerid"] != owner["ownerid"] else "owner"

    org_activated = int(fetched["this_org_seats"]["activated"])
    limit = plan.get("monthly_uploads_limit") if fetched["plan"] else None
    coverage_30 = recent["totals"].get("coverage", {}).get("uploads_30", 0)
    coverage_prev = recent["totals"].get("coverage", {}).get("uploads_prev_30", 0)
    billing_count = recent["billing_private_coverage"]
    limit_pct = round(billing_count / limit * 100) if limit else None

    ranked = sorted(recent["by_repo"].items(), key=lambda item: item[1], reverse=True)
    total_30 = sum(count for _, count in ranked)
    names = fetched["repo_names"]
    top = []
    for repo_id, uploads in ranked:
        if uploads <= 0:
            continue
        top.append(
            {
                "repoid": repo_id,
                "name": names.get(repo_id),
                "org": fetched.get("repo_org", {}).get(repo_id),
                "uploads": uploads,
                "share_pct": round(uploads / total_30 * 100) if total_30 else 0,
            }
        )
        if len(top) >= top_n:
            break

    repos = fetched["repos"]
    report = {
        "as_of": as_of.isoformat(),
        "owner": {
            "ownerid": owner["ownerid"],
            "service": owner["service"],
            "username": owner["username"],
            "name": owner["name"],
            "created": _date(owner.get("createstamp")),
        },
        "member_of": fetched["member_of"],
        "gitlab_subgroup": bool(owner.get("parent_service_id")),
        "billing": {
            "source": source,
            "root_owner": (
                {
                    "ownerid": billing["ownerid"],
                    "service": billing["service"],
                    "username": billing["username"],
                }
                if billing["ownerid"] != owner["ownerid"]
                else None
            ),
            "account": (
                {
                    "id": account["id"],
                    "name": account["name"],
                    "other_orgs": fetched["sibling_orgs"],
                    "other_orgs_truncated": fetched["sibling_truncated"],
                }
                if has_account
                else None
            ),
            "linked_sentry_merge_account": (
                account["id"]
                if account and account["plan"] == SENTRY_MERGE_PLAN
                else None
            ),
            "plan": billing.get("plan"),
            "in_catalog": fetched["plan"] is not None,
            "marketing_name": plan.get("marketing_name"),
            "tier": plan.get("tier_name"),
            "paid": plan.get("paid_plan"),
            "billing_rate": plan.get("billing_rate"),
            "collection": collection_method(
                billing.get("uses_invoice"),
                billing.get("plan"),
                billing.get("plan_provider"),
                billing.get("has_stripe_subscription"),
                account if has_account else None,
            ),
            "monthly_uploads_limit": limit,
            "delinquent": (
                bool(account["is_delinquent"])
                if has_account
                else bool(billing.get("delinquent"))
            ),
            "trial_status": billing.get("trial_status"),
            "trial_start": _date(billing.get("trial_start_date")),
            "trial_end": _date(billing.get("trial_end_date")),
            "seats_purchased": purchased,
            "seats_activated": activated,
            "student_seats": students,
            "seats_open": seats_open(purchased, activated),
            "seats_activated_on_this_org": org_activated,
        },
        "org_activated_members": org_activated,
        "org_student_members": int(fetched["this_org_seats"]["students"]),
        "usage_30d": {
            "coverage": coverage_30,
            "coverage_prior": coverage_prev,
            "coverage_change_pct": change_pct(coverage_30, coverage_prev),
            "billing_private_coverage": billing_count,
            "trial_uploads_excluded": recent["trial_uploads_excluded"],
            "limit": limit,
            "limit_pct": limit_pct,
            "test_results": recent["totals"]
            .get("test_results", {})
            .get("uploads_30", 0),
            "test_results_prior": recent["totals"]
            .get("test_results", {})
            .get("uploads_prev_30", 0),
            "bundle_analysis": recent["totals"]
            .get("bundle_analysis", {})
            .get("uploads_30", 0),
            "bundle_analysis_prior": recent["totals"]
            .get("bundle_analysis", {})
            .get("uploads_prev_30", 0),
        },
        "repos": {
            "private": int(repos["private_repos"]),
            "public": int(repos["public_repos"]),
            "private_activated": int(repos["private_activated"]),
            "uploaded_30d": len(recent["uploading_repo_ids"]),
            "private_activated_quiet_30d": int(fetched["quiet"]),
            "deleted": int(repos["deleted"]),
            "coverage_enabled": int(repos["coverage_enabled"]),
            "test_analytics_enabled": int(repos["test_analytics_enabled"]),
            "bundle_analysis_enabled": int(repos["bundle_analysis_enabled"]),
        },
        "top_repos": top,
        "trend": trend,
    }
    return report


def _date(value):
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.date().isoformat()
    return str(value)[:10]


def _columns(rows, left=1):
    text = [[str(cell) for cell in row] for row in rows]
    width_count = max(len(row) for row in text)
    widths = [0] * width_count
    for row in text:
        for index, cell in enumerate(row):
            widths[index] = max(widths[index], len(cell))

    def line(cells):
        padded = []
        for index in range(width_count):
            cell = cells[index] if index < len(cells) else ""
            if index < left:
                padded.append(cell.ljust(widths[index]))
            else:
                padded.append(cell.rjust(widths[index]))
        return "  ".join(padded).rstrip()

    return [line(row) for row in text]


def _change_cell(current, prior):
    pct = change_pct(current, prior)
    if pct is None:
        return "from 0" if current else "0%"
    sign = "+" if pct > 0 else ""
    return f"{sign}{pct}%"


def _section(title):
    return ["", f"── {title} ──"]


def _owner_label(owner):
    username = owner.get("username") or str(owner.get("ownerid"))
    return f"{owner.get('service')}/{username}"


def _column_labels(reports):
    labels = [_owner_label(report["owner"]) for report in reports]
    if len(labels) == len(set(labels)):
        return labels
    return [
        f"{label} ({report['owner']['ownerid']})"
        for label, report in zip(labels, reports)
    ]


def render(report, header=True, usage=True, members=True):
    lines = []
    if header:
        lines.extend(_render_header(report, members))
    if usage:
        lines.extend(_render_usage(report))
    return "\n".join(lines)


def render_account(reports, total):
    account = total["billing"]["account"]
    labels = _column_labels(reports)
    rows = [*reports, total]
    row_labels = [*labels, "total"]
    products = _products_with_usage(
        [month for report in rows for month in report["trend"]["months"]]
    )
    lines = [f"account {account['name']}  {account['id']}"]
    lines.extend(_render_header(total, members=False, identity=False))

    lines.extend(_section("orgs"))
    org_rows = [["org", "owner", "created", "activated members"]]
    for report in reports:
        owner = report["owner"]
        org_rows.append(
            [
                _owner_label(owner),
                str(owner["ownerid"]),
                owner.get("created") or "",
                _member_text(report),
            ]
        )
    lines.extend(_columns(org_rows, left=1))
    if any(report["owner"]["service"] == "gitlab" for report in reports):
        lines.append(
            "GitLab subgroup repos are counted on the subgroup owner, not the root"
        )

    for product in products:
        title = (
            "trailing 30 days"
            if len(products) == 1
            else f"trailing 30 days, {PRODUCT_LABELS[product]}"
        )
        lines.extend(_section(title))
        window = [["org", "30 days", "prior 30 days", "change"]]
        for label, report in zip(row_labels, rows):
            current, prior = _usage_window(report["usage_30d"], product)
            window.append(
                [label, f"{current:,}", f"{prior:,}", _change_cell(current, prior)]
            )
        lines.extend(_columns(window))
    limit_line = _limit_line(total["usage_30d"])
    if limit_line:
        lines.append(limit_line.strip())

    lines.extend(_section("repos"))
    repo_header = ["org", "private", "activated", "no upload", "uploaded", "public"]
    extra_repo = []
    if any(report["repos"]["deleted"] for report in rows):
        extra_repo.append(("deleted", "deleted"))
    for key, heading in (
        ("coverage_enabled", "coverage on"),
        ("test_analytics_enabled", "test analytics on"),
        ("bundle_analysis_enabled", "bundle analysis on"),
    ):
        if any(report["repos"][key] for report in rows):
            extra_repo.append((key, heading))
    repo_header.extend(heading for _, heading in extra_repo)
    repo_table = [repo_header]
    for label, report in zip(row_labels, rows):
        repos = report["repos"]
        repo_table.append(
            [
                label,
                f"{repos['private']:,}",
                f"{repos['private_activated']:,}",
                f"{repos['private_activated_quiet_30d']:,}",
                f"{repos['uploaded_30d']:,}",
                f"{repos['public']:,}",
                *[f"{repos[key]:,}" for key, _ in extra_repo],
            ]
        )
    lines.extend(_columns(repo_table))

    lines.extend(
        _section(
            f"uploads by month  {total['trend']['since']} through {total['trend']['through']}"
        )
    )
    for product in products:
        if len(products) > 1:
            lines.append(PRODUCT_LABELS[product])
        month_table = [["month", *labels, "total"]]
        for index, month in enumerate(total["trend"]["months"]):
            label = month["month"] + (" partial" if month["partial"] else "")
            month_table.append(
                [
                    label,
                    *[
                        f"{report['trend']['months'][index].get(product, 0):,}"
                        for report in reports
                    ],
                    f"{month.get(product, 0):,}",
                ]
            )
        lines.extend(_columns(month_table))
        if product != products[-1]:
            lines.append("")
    lines.append("")
    lines.append("repos uploading")
    repo_month = [["month", *labels, "total"]]
    for index, month in enumerate(total["trend"]["months"]):
        label = month["month"] + (" partial" if month["partial"] else "")
        repo_month.append(
            [
                label,
                *[
                    f"{report['trend']['months'][index]['repos']:,}"
                    for report in reports
                ],
                f"{month['repos']:,}",
            ]
        )
    lines.extend(_columns(repo_month))

    for product in products:
        title = "trend" if len(products) == 1 else f"trend, {PRODUCT_LABELS[product]}"
        lines.extend(_section(title))
        trend_table = [["org", "month", "3 months", "direction"]]
        for label, report in zip(row_labels, rows):
            series = report["trend"]["products"][product]
            trend_table.append(
                [
                    label,
                    _month_vs(series),
                    _quarter_vs(series),
                    series.get("direction") or "",
                ]
            )
        lines.extend(_columns(trend_table, left=4))

    if total["top_repos"]:
        lines.extend(_section("top repos, last 30 days"))
        top_table = [["repo", "org", "uploads", "share"]]
        top_table.extend(
            [
                repo["name"] or str(repo["repoid"]),
                repo.get("org") or "",
                f"{repo['uploads']:,}",
                f"{repo['share_pct']}%",
            ]
            for repo in total["top_repos"]
        )
        lines.extend(_columns(top_table, left=2))
    return "\n".join(lines)


def _render_header(report, members, identity=True):
    owner = report["owner"]
    billing = report["billing"]
    lines = []
    if identity:
        lines.append(
            f"{owner['service']}/{owner['username'] or '(no username)'}  owner {owner['ownerid']}"
        )
        if owner.get("name"):
            lines.append(owner["name"])
        if owner.get("created"):
            lines.append(f"created {owner['created']}")
    if identity and report["member_of"]:
        lines.append("")
        lines.append("member of")
        lines.extend(
            f"  {org['ownerid']}  {org['service']}/{org['username']}  {org['plan']}"
            for org in report["member_of"]
        )
    lines.append("")

    facts = [("plan", _plan_text(billing))]
    if not billing["in_catalog"]:
        facts.append(
            ("catalog", "legacy plan; monthly upload cap is not in the plan catalog")
        )
    if billing["root_owner"]:
        root = billing["root_owner"]
        facts.append(
            (
                "billed on",
                f"GitLab root {root['service']}/{root['username']} (owner {root['ownerid']})",
            )
        )
    elif report["gitlab_subgroup"]:
        facts.append(("billed on", "this group; GitLab root org is not cached"))
    if billing["account"]:
        account = billing["account"]
        facts.append(("account", f"{account['id']}  {account['name']}"))
    elif billing["source"] == "owner":
        facts.append(("billed on", "this owner"))
    if billing.get("collection"):
        facts.append(("collection", billing["collection"].replace("_", " ")))
    facts.append(("seats", _seat_text(billing)))
    if members and billing["account"]:
        facts.append(("activated members", _member_text(report)))
    facts.append(("delinquent", "yes" if billing["delinquent"] else "no"))
    lines.extend(_columns(facts, left=2))

    if billing["account"] and billing["account"]["other_orgs"]:
        lines.append("")
        lines.append("other orgs on this account")
        org_rows = [
            [str(org["ownerid"]), f"{org['service']}/{org['username']}"]
            for org in billing["account"]["other_orgs"]
        ]
        if billing["account"]["other_orgs_truncated"]:
            org_rows.append(["…", ""])
        lines.extend(_columns([["owner", "org"], *org_rows], left=2))
    return lines


def _render_usage(report):
    owner = report["owner"]
    usage = report["usage_30d"]
    repos = report["repos"]
    trend = report["trend"]
    lines = []
    products = _products_with_usage(trend["months"])
    lines.extend(_section("trailing 30 days"))
    window_rows = []
    for product in products:
        current, prior = _usage_window(usage, product)
        window_rows.append(
            [
                PRODUCT_LABELS[product],
                f"{current:,}",
                f"{prior:,}",
                _change_cell(current, prior),
            ]
        )
    lines.extend(
        _columns([["product", "30 days", "prior 30 days", "change"], *window_rows])
    )
    limit_line = _limit_line(usage)
    if limit_line:
        lines.append(limit_line)

    lines.extend(_section("repos"))
    repo_rows = [
        ["private", f"{repos['private']:,}"],
        ["private activated", f"{repos['private_activated']:,}"],
        [
            "activated, no upload in 30 days",
            f"{repos['private_activated_quiet_30d']:,}",
        ],
        ["public", f"{repos['public']:,}"],
        ["uploaded in 30 days", f"{repos['uploaded_30d']:,}"],
    ]
    if repos["deleted"]:
        repo_rows.append(["deleted", f"{repos['deleted']:,}"])
    repo_rows.extend(
        [
            ["coverage enabled", f"{repos['coverage_enabled']:,}"],
            ["test analytics enabled", f"{repos['test_analytics_enabled']:,}"],
            ["bundle analysis enabled", f"{repos['bundle_analysis_enabled']:,}"],
        ]
    )
    lines.extend(_columns(repo_rows))

    if report["top_repos"]:
        lines.extend(_section("top repos, last 30 days"))
        lines.extend(
            _columns(
                [
                    ["repo", "uploads", "share"],
                    *[
                        [
                            repo["name"] or str(repo["repoid"]),
                            f"{repo['uploads']:,}",
                            f"{repo['share_pct']}%",
                        ]
                        for repo in report["top_repos"]
                    ],
                ]
            )
        )

    lines.extend(
        _section(f"uploads by month  {trend['since']} through {trend['through']}")
    )
    if owner["service"] == "gitlab":
        lines.append(
            "GitLab subgroup repos are counted on the subgroup owner, not the root"
        )
    month_rows = [
        [
            "month",
            *[PRODUCT_LABELS[product] for product in products],
            "repos",
        ]
    ]
    for month in trend["months"]:
        label = month["month"] + (" partial" if month["partial"] else "")
        month_rows.append(
            [
                label,
                *[f"{month.get(product, 0):,}" for product in products],
                f"{month['repos']:,}",
            ]
        )
    lines.extend(_columns(month_rows))

    lines.extend(_section("trend"))
    trend_rows = []
    for product in products:
        series = trend["products"][product]
        trend_rows.append(
            [
                PRODUCT_LABELS[product],
                _month_vs(series),
                _quarter_vs(series),
                series.get("direction") or "",
            ]
        )
    lines.extend(
        _columns([["product", "month", "3 months", "direction"], *trend_rows], left=4)
    )
    return lines


def _plan_text(billing):
    bits = [billing.get("marketing_name") or billing.get("plan") or "(no plan)"]
    if billing.get("plan") and billing.get("marketing_name"):
        bits.append(f"({billing['plan']})")
    if billing.get("tier"):
        bits.append(billing["tier"])
    if billing.get("paid") is True:
        bits.append("paid")
    elif billing.get("paid") is False:
        bits.append("free")
    if billing.get("billing_rate"):
        bits.append(billing["billing_rate"])
    return "  ".join(str(bit) for bit in bits if bit)


def _seat_text(billing):
    used = "in use" if billing["account"] else "activated"
    text = (
        f"{billing['seats_purchased']} purchased, {billing['seats_activated']} {used}"
    )
    if billing["student_seats"]:
        text += f", {billing['student_seats']} students"
    open_seats = billing["seats_open"]
    if open_seats is None:
        return text
    if open_seats >= 0:
        return text + f", {open_seats} open"
    return text + f", {-open_seats} over"


def _member_text(report):
    text = f"{report['org_activated_members']:,}"
    students = report["org_student_members"]
    if students:
        text += f", {students:,} students"
    return text


def _usage_window(usage, product):
    if product == "coverage":
        return usage["coverage"], usage["coverage_prior"]
    if product == "test_results":
        return usage["test_results"], usage["test_results_prior"]
    if product == "bundle_analysis":
        return usage["bundle_analysis"], usage["bundle_analysis_prior"]
    return 0, 0


def _month_vs(series):
    if not series.get("recent_month"):
        return ""
    return (
        f"{series['recent_month']} vs {series['prior_month']}: "
        f"{series['recent_month_uploads']:,} vs {series['prior_month_uploads']:,} "
        f"({_change_cell(series['recent_month_uploads'], series['prior_month_uploads'])})"
    )


def _quarter_vs(series):
    if not series.get("direction"):
        return ""
    return (
        f"{series['recent_3_label']} vs {series['prior_3_label']}: "
        f"{series['recent_3']:,} vs {series['prior_3']:,} "
        f"({_change_cell(series['recent_3'], series['prior_3'])})"
    )


def _products_with_usage(months):
    products = ["coverage"]
    products.extend(
        product
        for product in ("test_results", "bundle_analysis", "unspecified")
        if any(month.get(product, 0) for month in months)
    )
    return products


def _limit_line(usage):
    if not usage["limit"]:
        return None
    note = ""
    if usage["trial_uploads_excluded"]:
        note = ", trial uploads excluded"
    return (
        f"  {usage['billing_private_coverage']:,} private coverage uploads "
        f"count toward the {usage['limit']:,} monthly limit "
        f"({usage['limit_pct']}%{note})"
    )


def _coerce_as_of(as_of):
    if as_of is None:
        return datetime.now(UTC)
    if as_of.tzinfo is None:
        return as_of.replace(tzinfo=UTC)
    return as_of.astimezone(UTC)


def render_loaded(fetched, as_of, top_n):
    if fetched.get("empty_account"):
        account = fetched["empty_account"]
        return f"account {account['name']}  {account['id']}\n\nno organizations"
    if fetched.get("org_slices"):
        reports = [build_report(item, as_of, top_n) for item in fetched["org_slices"]]
        total = build_report(fetched["total_slice"], as_of, top_n)
        return render_account(reports, total)
    return render(build_report(fetched, as_of, top_n))


def report_for_owner(owner_id, *, as_of=None, top_n=8):
    as_of = _coerce_as_of(as_of)
    fetched = load(owner_id, as_of, top_n)
    return render_loaded(fetched, as_of, top_n)


def report_for_account(account_id, *, as_of=None, top_n=8):
    as_of = _coerce_as_of(as_of)
    fetched = load(None, as_of, top_n, account_id=account_id)
    return render_loaded(fetched, as_of, top_n)


def _requester_line(user):
    if user is None:
        return "requested by unknown"
    if user.name and user.email:
        who = f"{user.name} ({user.email})"
    else:
        who = user.name or user.email or str(user.pk)
    return f"requested by {who}"


def _with_requester(body, user):
    return f"{_requester_line(user)}\n\n{body}"


def generate_stored_report(report_id):
    """Fill one SalesUsageReport. Safe to run again while it is still in progress."""
    report = SalesUsageReport.objects.select_related("created_by").get(pk=report_id)
    if report.status == SalesUsageReport.Status.COMPLETED:
        return
    report.status = SalesUsageReport.Status.IN_PROGRESS
    report.save(update_fields=["status", "updated_at"])
    try:
        if report.owner_id is not None:
            body = report_for_owner(report.owner_id)
        elif report.account_id is not None:
            body = report_for_account(report.account_id)
        else:
            raise SalesUsageError("report has no owner or account")
    except Exception as exc:
        log.exception(
            "Sales usage report failed",
            extra={"report_id": report_id, "created_by_id": report.created_by_id},
        )
        report.status = SalesUsageReport.Status.FAILED
        report.error_message = str(exc)[:500]
        report.save(update_fields=["status", "error_message", "updated_at"])
        return
    report.body = _with_requester(body, report.created_by)
    report.status = SalesUsageReport.Status.COMPLETED
    report.error_message = None
    report.save(update_fields=["body", "status", "error_message", "updated_at"])


def load(owner_id, as_of, top_n, *, account_id=None):
    since = history_start(as_of)
    start_30 = as_of - timedelta(days=30)
    start_60 = as_of - timedelta(days=60)
    with transaction.atomic(), connection.cursor() as cur:
        cur.execute("SET LOCAL statement_timeout = 120000")
        cur.execute("SET LOCAL TIME ZONE 'UTC'")
        force_billing_account = account_id is not None
        if force_billing_account and owner_id is None:
            account = fetch_one(cur, ACCOUNT_SQL, {"account_id": account_id})
            if account is None:
                raise AccountNotFound(account_id)
            account_orgs = fetch_all(cur, ACCOUNT_ORGS_SQL, {"account_id": account_id})
            if not account_orgs:
                return {"empty_account": account}
            owner_id = account_orgs[0]["ownerid"]

        owner = fetch_one(cur, OWNER_SQL, {"owner_id": owner_id})
        if owner is None:
            raise OwnerNotFound(owner_id)

        billing = owner
        if (
            owner["service"] == "gitlab"
            and owner["root_parent_service_id"]
            and owner["root_parent_service_id"] != owner["service_id"]
        ):
            root = fetch_one(
                cur,
                ROOT_SQL,
                {
                    "service": owner["service"],
                    "service_id": owner["root_parent_service_id"],
                },
            )
            if root:
                billing = root

        account = None
        account_seats = {"activated": 0, "students": 0}
        account_orgs = []
        sibling_orgs = []
        sibling_truncated = False
        account_lookup_id = (
            account_id if account_id is not None else billing.get("account_id")
        )
        if account_lookup_id:
            account = fetch_one(cur, ACCOUNT_SQL, {"account_id": account_lookup_id})
            if account is None and account_id is not None:
                raise AccountNotFound(account_id)
            expand = account and (
                account["plan"] != SENTRY_MERGE_PLAN or force_billing_account
            )
            if expand:
                seats = fetch_one(cur, ACCOUNT_SEATS_SQL, {"account_id": account["id"]})
                account_seats = seats or account_seats
                account_orgs = fetch_all(
                    cur, ACCOUNT_ORGS_SQL, {"account_id": account["id"]}
                )
                sibling_orgs = [
                    org for org in account_orgs if org["ownerid"] != owner["ownerid"]
                ]
                sibling_truncated = False

        plan = None
        if billing.get("plan"):
            plan = fetch_one(cur, PLAN_SQL, {"name": billing["plan"]})

        usage_orgs = account_orgs or [owner]
        owner_ids = [org["ownerid"] for org in usage_orgs]
        student_by_id = _student_flags(
            cur,
            [
                member
                for org in usage_orgs
                for member in _ids(org.get("plan_activated_users"))
            ],
        )
        seat_by_org = {
            org["ownerid"]: _count_members(
                _ids(org.get("plan_activated_users")), student_by_id
            )
            for org in usage_orgs
        }
        billing_activated_ids = _ids(billing.get("plan_activated_users"))
        if billing["ownerid"] in seat_by_org:
            owner_seats = seat_by_org[billing["ownerid"]]
        elif billing_activated_ids:
            extra_flags = _student_flags(cur, billing_activated_ids)
            owner_seats = _count_members(billing_activated_ids, extra_flags)
        else:
            owner_seats = {"activated": 0, "students": 0}
        this_org_seats = seat_by_org.get(
            owner["ownerid"], {"activated": 0, "students": 0}
        )

        member_ids = [
            org_id
            for org_id in _ids(owner.get("organizations"))
            if org_id != owner["ownerid"]
        ][:50]
        member_of = (
            fetch_all(cur, ORG_SQL, {"owner_ids": member_ids}) if member_ids else []
        )

        repo_rows = fetch_all(cur, REPO_SQL, {"owner_ids": owner_ids})
        monthly_rows = fetch_all(
            cur,
            MONTHLY_SQL,
            {"owner_ids": owner_ids, "since": since, "as_of": as_of},
        )
        recent_rows = fetch_all(
            cur,
            RECENT_SQL,
            {
                "owner_ids": owner_ids,
                "as_of": as_of,
                "start_30": start_30,
                "start_60": start_60,
                "trial_start": billing.get("trial_start_date"),
                "trial_end": billing.get("trial_end_date"),
            },
        )
        repos_by = {row["ownerid"]: row for row in repo_rows}
        monthly_by = {}
        for row in monthly_rows:
            monthly_by.setdefault(row["owner_id"], []).append(row)
        recent_by = {}
        for row in recent_rows:
            recent_by.setdefault(row["owner_id"], []).append(row)
        uploading = [
            row["repo_id"] for row in recent_rows if int(row["uploads_30"]) > 0
        ]
        if uploading:
            quiet_by = {
                row["ownerid"]: row["quiet"]
                for row in fetch_all(
                    cur, QUIET_SQL, {"owner_ids": owner_ids, "repo_ids": uploading}
                )
            }
        else:
            quiet_by = {
                oid: int(repos_by.get(oid, empty_repos())["private_activated"] or 0)
                for oid in owner_ids
            }
        top_ids = _top_repo_ids(recent_rows, top_n)
        for rows in recent_by.values():
            top_ids.extend(_top_repo_ids(rows, top_n))
        repo_names = {}
        if top_ids:
            for row in fetch_all(cur, REPO_NAME_SQL, {"repo_ids": list(set(top_ids))}):
                repo_names[row["repoid"]] = row["name"]

        base = {
            "billing_owner": billing,
            "account": account,
            "account_seats": account_seats,
            "sibling_orgs": sibling_orgs,
            "sibling_truncated": sibling_truncated,
            "plan": plan,
            "owner_seats": owner_seats or {"activated": 0, "students": 0},
            "member_of": member_of,
            "repo_names": repo_names,
            "force_billing_account": force_billing_account,
        }
        slices = [
            _org_slice(
                base,
                owner,
                org,
                monthly_by.get(org["ownerid"], []),
                recent_by.get(org["ownerid"], []),
                repos_by.get(org["ownerid"], empty_repos()),
                quiet_by.get(org["ownerid"], 0),
                seat_by_org.get(org["ownerid"], {"activated": 0, "students": 0}),
            )
            for org in usage_orgs
        ]
        primary = next(item for item in slices if item["owner"]["ownerid"] == owner_id)
        others = [item for item in slices if item["owner"]["ownerid"] != owner_id]

    result = primary
    if account_orgs and len(slices) > 1:
        ordered = [primary, *others]
        result = dict(primary)
        result["org_slices"] = ordered
        result["total_slice"] = _total_slice(base, owner, ordered)
    return result


def fetch_one(cur, sql, params):
    cur.execute(sql, params)
    row = cur.fetchone()
    if row is None:
        return None
    cols = [desc.name for desc in cur.description]
    return dict(zip(cols, row))


def fetch_all(cur, sql, params):
    cur.execute(sql, params)
    cols = [desc.name for desc in cur.description]
    return [dict(zip(cols, row)) for row in cur.fetchall()]


def empty_repos():
    return {
        "private_repos": 0,
        "public_repos": 0,
        "private_activated": 0,
        "deleted": 0,
        "coverage_enabled": 0,
        "test_analytics_enabled": 0,
        "bundle_analysis_enabled": 0,
    }


def _student_flags(cur, member_ids):
    unique = list({member_id for member_id in member_ids if member_id is not None})
    if not unique:
        return {}
    return {
        row["ownerid"]: row["student"]
        for row in fetch_all(cur, MEMBER_SQL, {"owner_ids": unique})
    }


def _count_members(member_ids, student_by_id):
    activated = 0
    students = 0
    for member_id in member_ids:
        if member_id not in student_by_id:
            continue
        if student_by_id[member_id]:
            students += 1
        else:
            activated += 1
    return {"activated": activated, "students": students}


def _top_repo_ids(rows, top_n):
    totals = {}
    for row in rows:
        totals[row["repo_id"]] = totals.get(row["repo_id"], 0) + int(row["uploads_30"])
    ranked = sorted(totals.items(), key=lambda item: item[1], reverse=True)
    return [repo_id for repo_id, count in ranked if count > 0][:top_n]


def _org_slice(base, requested, org, monthly_rows, recent_rows, repos, quiet, seats):
    display = dict(requested)
    display.update(
        {
            "ownerid": org["ownerid"],
            "service": org["service"],
            "username": org["username"],
            "name": org.get("name"),
            "createstamp": org.get("createstamp", requested.get("createstamp")),
            "plan_activated_users": org.get("plan_activated_users"),
        }
    )
    fetched = dict(base)
    fetched.update(
        {
            "owner": display,
            "monthly_rows": monthly_rows,
            "recent_rows": recent_rows,
            "repos": repos,
            "quiet": quiet,
            "this_org_seats": seats,
            "sibling_orgs": [],
            "sibling_truncated": False,
        }
    )
    return fetched


def _total_slice(base, requested, slices):
    repos = empty_repos()
    quiet = 0
    monthly_rows = []
    recent_rows = []
    repo_org = {}
    for item in slices:
        for field, value in repos.items():
            repos[field] = value + int(item["repos"].get(field) or 0)
        quiet += int(item["quiet"] or 0)
        monthly_rows.extend(item["monthly_rows"])
        recent_rows.extend(item["recent_rows"])
        label = _owner_label(item["owner"])
        for row in item["recent_rows"]:
            repo_org[row["repo_id"]] = label
    fetched = dict(base)
    fetched.update(
        {
            "owner": requested,
            "monthly_rows": monthly_rows,
            "recent_rows": recent_rows,
            "repos": repos,
            "quiet": quiet,
            "this_org_seats": {"activated": 0, "students": 0},
            "sibling_orgs": [],
            "sibling_truncated": False,
            "repo_org": repo_org,
        }
    )
    return fetched
