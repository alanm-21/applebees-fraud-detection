"""
GOLD LAYER (part 2) — remaining fraud signals + risk ranking (Phase 4).

Fraud-signal tables (one per signal family promised in Phase 3)
---------------------------------------------------------------
- gold_void_activity:            voids per employee x location: volume, $ per 100 checks
                                 handled, high-risk categories (walkout / server error /
                                 no-show), cash voids by the same person who collected the
                                 cash, self-approved voids, and void-after-payment proxy.
- gold_void_after_payment_checks: checks where the customer paid MORE than the reconciled
                                 total by exactly the voided amount -> the item was charged,
                                 paid, and voided afterwards.
- gold_approval_concentration:   manager -> employee approval pairs (discounts and voids).
                                 Flags a manager who concentrates approvals on one employee
                                 far above an even split (possible collusion).
- gold_tip_anomalies:            per employee: tips taken on payments of checks where they
                                 were NOT the primary server (not observed in this dataset),
                                 plus the tip-rate z-score.
- gold_timing_signals:           per employee: share of discounts/voids at late night
                                 (22:00-03:59) and during solo shifts (only employee ringing
                                 items at that location in that hour).

Ranking tables (deliverable "which employees and locations to audit first")
--------------------------------------------------------------------------
- gold_employee_risk_score:      0-100 composite score per employee x location. Every
                                 continuous signal is a PERCENTILE vs peers at the SAME
                                 location (rates per 100 checks handled, so busy employees
                                 are not penalized). Employees with < MIN_CHECKS handled
                                 are not scored (fairness). Tiers by global rank:
                                 Critical top 1%, High next 4%, Moderate next 10%.
                                 top_reasons explains every score.
- gold_location_risk:            0-100 location score from location-level rates.
- gold_audit_priority:           final audit list (Critical + High) with reasons, dollar
                                 exposure and a suggested review. These are LEADS for human
                                 review, never accusations.

Published to: applebees.gold
"""

import dlt
from pyspark.sql import functions as F
from pyspark.sql.window import Window

CATALOG = "applebees"
SILVER = f"{CATALOG}.silver"
GOLD = f"{CATALOG}.gold"

CASH_CATEGORIES = ["CASH"]
HIGH_RISK_VOID_PATTERN = "WALK|SERVER ?ERR|NO ?SHOW"
LATE_HOURS = [22, 23, 0, 1, 2, 3]
MIN_CHECKS = 50            # fairness: minimum checks handled to be scored
MIN_EVENTS_TIMING = 10     # minimum discount/void events for timing shares
COLLUSION_MIN_PAIR = 50    # minimum approvals in a manager->employee pair
COLLUSION_MIN_EMPLOYEES = 5
COLLUSION_CONCENTRATION = 6.0  # pair share >= 6x an even split across the manager's employees
COLLUSION_MIN_EMP_SHARE = 0.5  # AND >= 50% of the employee's approvals come from that manager
UNDERPAID_MIXES = ["CASH_ONLY", "CARD_ONLY", "MIXED"]  # excludes third-party/catering settlements

KEYS = ["check_id", "location_id", "business_date"]


def _is_cash(col="pay_cat_name"):
    return F.upper(F.trim(F.col(col))).isin(CASH_CATEGORIES)


def _emp_names():
    return spark.read.table(f"{SILVER}.silver_employees").select(
        F.col("employee_id").alias("_emp_id"), "employee_name"
    )


def _loc_names():
    return spark.read.table(f"{SILVER}.silver_locations").select("location_id", "location_name")


def _with_names(df, emp_col="employee_id"):
    return (
        df.join(_emp_names(), F.col(emp_col) == F.col("_emp_id"), "left")
        .drop("_emp_id")
        .join(_loc_names(), "location_id", "left")
    )


# ----------------------------------------------------------------------------------
# Internal shared views
# ----------------------------------------------------------------------------------


@dlt.view(comment="Internal: primary server per check (modal EmployeeId among sold items).")
def risk_primary_server():
    item_emps = (
        spark.read.table(f"{SILVER}.silver_check_items")
        .filter(F.col("employee_id").isNotNull() & (F.col("employee_id") > 0))
        .groupBy(*KEYS, "employee_id")
        .agg(F.count("*").alias("n_lines"))
    )
    w = Window.partitionBy(*KEYS).orderBy(F.col("n_lines").desc(), F.col("employee_id").asc())
    return (
        item_emps.withColumn("_rn", F.row_number().over(w))
        .filter(F.col("_rn") == 1)
        .select(*KEYS, F.col("employee_id").alias("primary_employee_id"))
    )


@dlt.view(comment="Internal: checks handled per employee x location (primary server OR took a payment).")
def risk_checks_handled():
    served = spark.read.table("risk_primary_server").select(
        *KEYS, F.col("primary_employee_id").alias("employee_id")
    )
    paid = (
        spark.read.table(f"{SILVER}.silver_payments")
        .filter(F.col("employee_id") > 0)
        .select(*KEYS, "employee_id")
    )
    return (
        served.unionByName(paid)
        .distinct()
        .groupBy("location_id", "employee_id")
        .agg(F.count("*").alias("n_checks_handled"))
    )


@dlt.view(comment="Internal: every discount and void event with the employee who did it and the check close time.")
def risk_events():
    cols = ["check_id", "location_id", "business_date", "approver_employee_id", "manager_id",
            "discount_amount", "self_approved"]
    disc = (
        spark.read.table(f"{SILVER}.silver_item_discounts").select(*cols)
        .unionByName(spark.read.table(f"{SILVER}.silver_check_discounts").select(*cols))
        .select(
            *KEYS,
            F.lit("DISCOUNT").alias("event_type"),
            F.col("approver_employee_id").alias("employee_id"),
            "manager_id",
            F.col("discount_amount").alias("amount"),
            F.col("self_approved").cast("boolean").alias("self_approved"),
            F.lit(None).cast("string").alias("void_category_name"),
        )
    )
    voids = spark.read.table(f"{SILVER}.silver_voids").select(
        *KEYS,
        F.lit("VOID").alias("event_type"),
        F.col("void_employee_id").alias("employee_id"),
        F.col("void_manager_id").alias("manager_id"),
        F.col("void_amount").alias("amount"),
        (F.col("void_employee_id") == F.col("void_manager_id")).alias("self_approved"),
        "void_category_name",
    )
    times = spark.read.table(f"{SILVER}.silver_checks").select(*KEYS, "close_time")
    return (
        disc.unionByName(voids)
        .filter(F.col("employee_id").isNotNull() & (F.col("employee_id") > 0))
        .join(times, KEYS, "left")
        .withColumn("event_hour", F.hour("close_time"))
    )


# ----------------------------------------------------------------------------------
# Signal tables
# ----------------------------------------------------------------------------------


@dlt.table(
    name=f"{GOLD}.gold_void_after_payment_checks",
    comment=(
        "Checks with voids where the customer paid MORE than the reconciled check total by "
        "exactly the voided amount (+/- $0.01): the item was charged and paid, then voided. "
        "Classic skimming signature when paid in cash."
    ),
    table_properties={"quality": "gold"},
)
def gold_void_after_payment_checks():
    disc = spark.read.table(f"{GOLD}.gold_payment_discrepancies").filter(
        (F.col("void_total") > 0)
        & (F.col("reconciled_diff") > 0)
        & (F.abs(F.col("reconciled_diff") - F.col("void_total")) <= 0.01)
    )
    void_emp = (
        spark.read.table(f"{SILVER}.silver_voids")
        .filter(F.col("void_employee_id") > 0)
        .groupBy(*KEYS)
        .agg(
            F.max_by("void_employee_id", "void_amount").alias("void_employee_id"),
            F.concat_ws(", ", F.collect_set("void_category_name")).alias("void_categories"),
        )
    )
    return _with_names(
        disc.select(*KEYS, "void_total", "reconciled_diff", "payment_mix", "primary_employee_id")
        .join(void_emp, KEYS, "left"),
        emp_col="void_employee_id",
    )


@dlt.table(
    name=f"{GOLD}.gold_void_activity",
    comment=(
        "Voids per employee x location: count, $, $ per 100 checks handled, high-risk "
        "categories (walkout/server error/no-show), voids on cash checks the same employee "
        "collected, self-approved voids, void-after-payment proxy count."
    ),
    table_properties={"quality": "gold"},
)
def gold_void_activity():
    ev = spark.read.table("risk_events").filter(F.col("event_type") == "VOID")
    cash_emp = (
        spark.read.table(f"{SILVER}.silver_payments")
        .filter(_is_cash() & (F.col("employee_id") > 0))
        .select(*KEYS, F.col("employee_id").alias("_cash_emp"))
        .distinct()
    )
    ev = ev.join(
        cash_emp,
        [ev.check_id == cash_emp.check_id, ev.location_id == cash_emp.location_id,
         ev.business_date == cash_emp.business_date, ev.employee_id == cash_emp._cash_emp],
        "left",
    ).select(ev["*"], F.col("_cash_emp").isNotNull().alias("same_emp_cash"))
    vap = (
        spark.read.table(f"{GOLD}.gold_void_after_payment_checks")
        .groupBy("location_id", F.col("void_employee_id").alias("employee_id"))
        .agg(F.count("*").alias("n_void_after_payment"))
    )
    hr = F.upper(F.coalesce(F.col("void_category_name"), F.lit(""))).rlike(HIGH_RISK_VOID_PATTERN)
    agg = ev.groupBy("location_id", "employee_id").agg(
        F.count("*").alias("n_voids"),
        F.round(F.sum("amount"), 2).alias("void_amt"),
        F.round(F.sum(F.when(hr, F.col("amount")).otherwise(0.0)), 2).alias("high_risk_void_amt"),
        F.sum(hr.cast("int")).alias("n_high_risk_voids"),
        F.round(F.sum(F.when(F.col("same_emp_cash"), F.col("amount")).otherwise(0.0)), 2).alias("cash_void_same_emp_amt"),
        F.sum(F.col("same_emp_cash").cast("int")).alias("n_cash_void_same_emp"),
        F.sum(F.col("self_approved").cast("int")).alias("n_self_approved_voids"),
    )
    handled = spark.read.table("risk_checks_handled")
    out = (
        agg.join(handled, ["location_id", "employee_id"], "left")
        .join(vap, ["location_id", "employee_id"], "left")
        .fillna({"n_void_after_payment": 0, "n_checks_handled": 0})
        .withColumn(
            "void_amt_per_100_checks",
            F.round(F.col("void_amt") / F.greatest(F.col("n_checks_handled"), F.lit(1)) * 100, 2),
        )
    )
    return _with_names(out)


@dlt.table(
    name=f"{GOLD}.gold_approval_concentration",
    comment=(
        "Manager -> employee approval pairs for discounts and voids (manager != employee). "
        "concentration = pair share of the manager's approvals / even split (1 / n employees "
        "the manager approved). possible_collusion = n_pair >= 50, manager approved >= 5 "
        "employees, concentration >= 6 AND >= 50% of the employee's approvals come from that manager."
    ),
    table_properties={"quality": "gold"},
)
def gold_approval_concentration():
    ev = spark.read.table("risk_events").filter(
        F.col("manager_id").isNotNull() & (F.col("manager_id") > 0)
        & (F.col("manager_id") != F.col("employee_id"))
    )
    pair = ev.groupBy("location_id", "manager_id", "employee_id").agg(
        F.count("*").alias("n_pair"),
        F.round(F.sum("amount"), 2).alias("pair_amt"),
        F.sum((F.col("event_type") == "VOID").cast("int")).alias("n_pair_voids"),
    )
    wm = Window.partitionBy("location_id", "manager_id")
    we = Window.partitionBy("location_id", "employee_id")
    out = (
        pair.withColumn("manager_total", F.sum("n_pair").over(wm))
        .withColumn("manager_n_employees", F.count("*").over(wm))
        .withColumn("employee_total", F.sum("n_pair").over(we))
        .withColumn("share_of_manager", F.round(F.col("n_pair") / F.col("manager_total"), 4))
        .withColumn("share_of_employee", F.round(F.col("n_pair") / F.col("employee_total"), 4))
        .withColumn("concentration", F.round(F.col("share_of_manager") * F.col("manager_n_employees"), 2))
        .withColumn(
            "possible_collusion",
            (F.col("n_pair") >= COLLUSION_MIN_PAIR)
            & (F.col("manager_n_employees") >= COLLUSION_MIN_EMPLOYEES)
            & (F.col("concentration") >= COLLUSION_CONCENTRATION)
            & (F.col("share_of_employee") >= COLLUSION_MIN_EMP_SHARE),
        )
    )
    mgr = _emp_names().select(F.col("_emp_id").alias("_mgr_id"), F.col("employee_name").alias("manager_name"))
    return _with_names(out).join(mgr, F.col("manager_id") == F.col("_mgr_id"), "left").drop("_mgr_id")


@dlt.table(
    name=f"{GOLD}.gold_tip_anomalies",
    comment=(
        "Per employee x location: tipped payments taken on checks where the employee was NOT "
        "the primary server (tip redirection signal), plus the tip-rate z-score vs peers "
        "from gold_tip_outliers."
    ),
    table_properties={"quality": "gold"},
)
def gold_tip_anomalies():
    pays = (
        spark.read.table(f"{SILVER}.silver_payments")
        .withColumn("_grat", F.abs(F.coalesce(F.col("gratuity"), F.lit(0.0))))
        .filter((F.col("_grat") > 0) & (F.col("employee_id") > 0))
        .join(spark.read.table("risk_primary_server"), KEYS, "left")
        .withColumn(
            "_other",
            F.col("primary_employee_id").isNotNull() & (F.col("primary_employee_id") != F.col("employee_id")),
        )
    )
    agg = pays.groupBy("location_id", "employee_id").agg(
        F.count("*").alias("n_tipped_payments"),
        F.sum(F.col("_other").cast("int")).alias("n_tips_on_others_checks"),
        F.round(F.sum(F.when(F.col("_other"), F.col("_grat")).otherwise(0.0)), 2).alias("tips_on_others_amt"),
        F.round(F.sum("_grat"), 2).alias("total_tips"),
    ).withColumn(
        "share_tips_on_others", F.round(F.col("n_tips_on_others_checks") / F.col("n_tipped_payments"), 4)
    )
    z = spark.read.table(f"{GOLD}.gold_tip_outliers").select(
        "location_id", "employee_id", "avg_tip_pct", "z_avg_tip_pct", "flag_avg_tip_pct"
    )
    return _with_names(agg.join(z, ["location_id", "employee_id"], "left"))


@dlt.table(
    name=f"{GOLD}.gold_timing_signals",
    comment=(
        "Per employee x location: share of their discount/void events at late night "
        "(22:00-03:59) and during SOLO shifts (they were the only employee ringing items at "
        "that location in that hour). Shares are null below 10 events."
    ),
    table_properties={"quality": "gold"},
)
def gold_timing_signals():
    staff = (
        spark.read.table(f"{SILVER}.silver_check_items")
        .filter((F.col("employee_id") > 0) & F.col("order_time").isNotNull())
        .select("location_id", "business_date", F.hour("order_time").alias("event_hour"), "employee_id")
        .distinct()
        .groupBy("location_id", "business_date", "event_hour")
        .agg(F.count("*").alias("n_staff"), F.min("employee_id").alias("_solo_emp"))
    )
    ev = (
        spark.read.table("risk_events")
        .join(staff, ["location_id", "business_date", "event_hour"], "left")
        .withColumn("_late", F.col("event_hour").isin(LATE_HOURS))
        .withColumn("_solo", (F.col("n_staff") == 1) & (F.col("_solo_emp") == F.col("employee_id")))
    )
    agg = ev.groupBy("location_id", "employee_id").agg(
        F.count("*").alias("n_events"),
        F.sum(F.col("_late").cast("int")).alias("n_late_events"),
        F.sum(F.coalesce(F.col("_solo"), F.lit(False)).cast("int")).alias("n_solo_events"),
        F.round(F.sum(F.when(F.col("_solo"), F.col("amount")).otherwise(0.0)), 2).alias("solo_amt"),
    )
    enough = F.col("n_events") >= MIN_EVENTS_TIMING
    return _with_names(
        agg.withColumn("late_share", F.when(enough, F.round(F.col("n_late_events") / F.col("n_events"), 4)))
        .withColumn("solo_share", F.when(enough, F.round(F.col("n_solo_events") / F.col("n_events"), 4)))
    )


# ----------------------------------------------------------------------------------
# Ranking
# ----------------------------------------------------------------------------------

# (column, weight, reason label). Continuous metrics: weight * percentile vs same-location peers.
CONTINUOUS = [
    ("fc_amt_per100", 17, "Discounts/voids on cash checks they collected"),
    ("cash_void_per100", 10, "Voids on cash checks they collected"),
    ("n_void_after_payment", 5, "Voids after the customer paid"),
    ("disc_amt_per100", 8, "High discount $ vs peers"),
    ("void_amt_per100", 7, "High void $ vs peers"),
    ("hr_void_per100", 8, "Walkout / server-error / no-show voids"),
    ("underpaid_amt", 10, "Checks paid less than the reconciled total"),
    ("late_share", 5, "Discounts/voids concentrated late at night"),
    ("solo_share", 5, "Discounts/voids while working alone"),
    ("tip_z_pos", 5, "Tip rate above peers"),
    ("self_approved_per100", 12, "Self-approved discounts/voids"),
]
# Binary: possible collusion pair (8). Total = 100.


@dlt.table(
    name=f"{GOLD}.gold_employee_risk_score",
    comment=(
        "0-100 composite fraud-risk score per employee x location. Continuous signals are "
        "percentiles vs same-location peers (rates per 100 checks handled), incl. self-approvals; "
        "binary: possible collusion (8 pts). Only employees with >= 50 "
        "checks handled are scored. Tiers by global rank: Critical top 1%, High next 4%, "
        "Moderate next 10%, Low rest. Leads for review, not accusations."
    ),
    table_properties={"quality": "gold"},
)
def gold_employee_risk_score():
    base = spark.read.table("risk_checks_handled")
    ev = spark.read.table("risk_events")
    disc = ev.filter(F.col("event_type") == "DISCOUNT").groupBy("location_id", "employee_id").agg(
        F.round(F.sum("amount"), 2).alias("disc_amt"),
        F.count("*").alias("n_discounts"),
        F.sum(F.col("self_approved").cast("int")).alias("n_self_approved_discounts"),
    )
    fc = (
        spark.read.table(f"{GOLD}.gold_full_control_checks")
        .groupBy("location_id", "employee_id")
        .agg(
            F.count("*").alias("n_full_control_checks"),
            F.round(F.sum(F.col("discount_amount_by_emp") + F.col("void_amount_by_emp")), 2).alias("fc_amt"),
            F.round(F.sum("void_amount_by_emp"), 2).alias("cash_void_amt"),
        )
    )
    voids = spark.read.table(f"{GOLD}.gold_void_activity").select(
        "location_id", "employee_id", "n_voids", "void_amt", "high_risk_void_amt",
        "n_self_approved_voids", "n_void_after_payment",
    )
    under = (
        spark.read.table(f"{GOLD}.gold_payment_discrepancies")
        .filter(F.col("is_material") & (F.col("reconciled_type") == "UNDERPAID") & F.col("primary_employee_id").isNotNull()
                & F.col("payment_mix").isin(UNDERPAID_MIXES))
        .groupBy("location_id", F.col("primary_employee_id").alias("employee_id"))
        .agg(F.count("*").alias("n_underpaid_checks"), F.round(F.sum(-F.col("reconciled_diff")), 2).alias("underpaid_amt"))
    )
    timing = spark.read.table(f"{GOLD}.gold_timing_signals").select(
        "location_id", "employee_id", "late_share", "solo_share"
    )
    tips = spark.read.table(f"{GOLD}.gold_tip_anomalies").select(
        "location_id", "employee_id", "share_tips_on_others", "z_avg_tip_pct"
    )
    coll = spark.read.table(f"{GOLD}.gold_approval_concentration").filter("possible_collusion")
    coll_emp = (
        coll.select("location_id", "employee_id")
        .unionByName(coll.select("location_id", F.col("manager_id").alias("employee_id")))
        .distinct()
        .withColumn("collusion_flag", F.lit(True))
    )

    k = ["location_id", "employee_id"]
    df = base
    for t in [disc, fc, voids, under, timing, tips, coll_emp]:
        df = df.join(t, k, "left")
    zero_cols = ["disc_amt", "n_discounts", "n_self_approved_discounts", "n_full_control_checks", "fc_amt",
                 "cash_void_amt", "n_voids", "void_amt", "high_risk_void_amt", "n_self_approved_voids",
                 "n_void_after_payment", "n_underpaid_checks", "underpaid_amt"]
    df = df.fillna(0, subset=zero_cols).fillna(False, subset=["collusion_flag"])
    per100 = lambda c: F.col(c) / F.greatest(F.col("n_checks_handled"), F.lit(1)) * 100
    df = (
        df.withColumn("fc_amt_per100", per100("fc_amt"))
        .withColumn("cash_void_per100", per100("cash_void_amt"))
        .withColumn("disc_amt_per100", per100("disc_amt"))
        .withColumn("void_amt_per100", per100("void_amt"))
        .withColumn("hr_void_per100", per100("high_risk_void_amt"))
        .withColumn("tip_z_pos", F.greatest(F.coalesce(F.col("z_avg_tip_pct"), F.lit(0.0)), F.lit(0.0)))
        .withColumn("n_self_approved", F.col("n_self_approved_discounts") + F.col("n_self_approved_voids"))
        .withColumn("self_approved_per100", per100("n_self_approved"))
        .withColumn("eligible", F.col("n_checks_handled") >= MIN_CHECKS)
    )

    elig = df.filter("eligible")
    wl = Window.partitionBy("location_id")
    pts_cols, reason_structs = [], []
    for col, wt, label in CONTINUOUS:
        val = F.coalesce(F.col(col), F.lit(0.0))
        pr = F.percent_rank().over(wl.orderBy(val))
        p = F.when(val > 0, F.round(pr * wt, 2)).otherwise(F.lit(0.0))
        elig = elig.withColumn(f"pts_{col}", p)
        pts_cols.append(f"pts_{col}")
        reason_structs.append(F.struct(F.col(f"pts_{col}").alias("pts"), F.lit(label).alias("reason")))
    elig = elig.withColumn("pts_collusion", F.when(F.col("collusion_flag"), 8.0).otherwise(0.0))
    pts_cols += ["pts_collusion"]
    reason_structs += [
        F.struct(F.col("pts_collusion").alias("pts"), F.lit("Approval concentration with one manager").alias("reason")),
    ]
    score = sum([F.col(c) for c in pts_cols[1:]], F.col(pts_cols[0]))
    elig = elig.withColumn("risk_score", F.round(score, 1))
    elig = elig.withColumn(
        "top_reasons",
        F.transform(
            F.slice(F.filter(F.reverse(F.array_sort(F.array(*reason_structs))), lambda x: x["pts"] > 0), 1, 3),
            lambda x: x["reason"],
        ),
    )
    wg = Window.orderBy(F.col("risk_score").desc(), F.col("fc_amt").desc())
    elig = (
        elig.withColumn("global_rank", F.row_number().over(wg))
        .withColumn("global_pct", F.percent_rank().over(wg))
        .withColumn(
            "risk_tier",
            F.when(F.col("global_pct") < 0.01, "Critical")
            .when(F.col("global_pct") < 0.05, "High")
            .when(F.col("global_pct") < 0.15, "Moderate")
            .otherwise("Low"),
        )
        .withColumn("location_rank", F.row_number().over(wl.orderBy(F.col("risk_score").desc())))
        .drop("global_pct")
    )
    not_elig = df.filter(~F.col("eligible")).withColumn("risk_tier", F.lit("Not scored (low volume)"))
    out = elig.unionByName(not_elig, allowMissingColumns=True).withColumn(
        "dollar_exposure", F.round(F.col("fc_amt") + F.col("underpaid_amt"), 2)
    )
    return _with_names(out)


@dlt.table(
    name=f"{GOLD}.gold_location_risk",
    comment=(
        "0-100 location risk score = mean percentile across locations of: discount/void $ on "
        "same-employee cash checks per 100 checks, void $ per 100 checks, high-risk void $ "
        "per 100 checks, discount rate, underpaid $ per 100 checks, share of High/Critical "
        "employees, solo-shift event share, self-approvals per 100 checks."
    ),
    table_properties={"quality": "gold"},
)
def gold_location_risk():
    emp = spark.read.table(f"{GOLD}.gold_employee_risk_score")
    e = emp.groupBy("location_id").agg(
        F.sum(F.col("eligible").cast("int")).alias("n_employees_scored"),
        F.sum((F.col("risk_tier") == "Critical").cast("int")).alias("n_critical"),
        F.sum((F.col("risk_tier") == "High").cast("int")).alias("n_high"),
        F.round(F.sum("fc_amt"), 2).alias("fc_amt"),
        F.round(F.sum("void_amt"), 2).alias("void_amt"),
        F.round(F.sum("high_risk_void_amt"), 2).alias("high_risk_void_amt"),
        F.round(F.sum("underpaid_amt"), 2).alias("underpaid_amt"),
        F.sum("n_self_approved").alias("n_self_approved"),
        F.round(F.sum("dollar_exposure"), 2).alias("dollar_exposure"),
    )
    t = spark.read.table(f"{GOLD}.gold_timing_signals").groupBy("location_id").agg(
        F.round(F.sum("n_solo_events") / F.sum("n_events"), 4).alias("solo_share"),
        F.round(F.sum("n_late_events") / F.sum("n_events"), 4).alias("late_share"),
    )
    s = spark.read.table(f"{GOLD}.gold_location_summary").select(
        "location_id", "n_checks", "net_sales", "discount_total", "discount_rate",
        "n_material_discrepancy_checks",
    )
    df = s.join(e, "location_id", "left").join(t, "location_id", "left").fillna(0)
    per100 = lambda c: F.col(c) / F.greatest(F.col("n_checks"), F.lit(1)) * 100
    df = (
        df.withColumn("fc_amt_per100", F.round(per100("fc_amt"), 2))
        .withColumn("void_amt_per100", F.round(per100("void_amt"), 2))
        .withColumn("hr_void_per100", F.round(per100("high_risk_void_amt"), 2))
        .withColumn("underpaid_per100", F.round(per100("underpaid_amt"), 2))
        .withColumn("self_approved_per100", F.round(per100("n_self_approved"), 2))
        .withColumn(
            "share_high_critical",
            F.round((F.col("n_critical") + F.col("n_high")) / F.greatest(F.col("n_employees_scored"), F.lit(1)), 4),
        )
    )
    metrics = ["fc_amt_per100", "void_amt_per100", "hr_void_per100", "discount_rate",
               "underpaid_per100", "share_high_critical", "solo_share", "self_approved_per100"]
    prs = [F.percent_rank().over(Window.orderBy(F.col(m))) for m in metrics]
    df = df.withColumn("location_risk_score", F.round(sum(prs[1:], prs[0]) / len(prs) * 100, 1))
    df = df.withColumn("location_risk_rank", F.row_number().over(Window.orderBy(F.col("location_risk_score").desc())))
    return df.join(_loc_names(), "location_id", "left")


@dlt.table(
    name=f"{GOLD}.gold_audit_priority",
    comment=(
        "Final audit list: Critical and High employees ordered by risk score and dollar "
        "exposure, with their location's risk rank, the top reasons behind the score and a "
        "suggested review. Leads for human review, NOT accusations."
    ),
    table_properties={"quality": "gold"},
)
def gold_audit_priority():
    emp = spark.read.table(f"{GOLD}.gold_employee_risk_score").filter(
        F.col("risk_tier").isin("Critical", "High")
    )
    loc = spark.read.table(f"{GOLD}.gold_location_risk").select(
        "location_id", "location_risk_score", "location_risk_rank"
    )
    first = F.element_at(F.col("top_reasons"), 1)
    suggestion = (
        F.when(first.contains("cash"), "Pull cash checks with discounts/voids; compare receipts and cash drawer counts")
        .when(first.contains("after the customer paid"), "Review voided items on already-paid checks with the shift manager")
        .when(first.contains("Walkout"), "Review walkout/no-show voids against camera footage and table logs")
        .when(first.contains("paid less"), "Reconcile underpaid checks against payment records and the cash drawer")
        .when(first.contains("Self-approved"), "Enforce second approver; review all self-approved items")
        .when(first.contains("manager"), "Review the manager-employee approval pair; rotate approvers")
        .when(first.contains("alone"), "Check staffing on solo shifts; require manager sign-off for discounts")
        .when(first.contains("night"), "Spot-audit late-night discounts and voids")
        .when(first.contains("Tip"), "Compare tip entries with card settlement and server assignment")
        .otherwise("Review discount and void history with the location manager")
    )
    out = emp.join(loc, "location_id", "left").withColumn("suggested_review", suggestion)
    out = out.withColumn(
        "audit_rank",
        F.row_number().over(Window.orderBy(F.col("risk_score").desc(), F.col("dollar_exposure").desc())),
    )
    return out.select(
        "audit_rank", "risk_tier", "risk_score", "employee_id", "employee_name", "location_id",
        "location_name", "location_rank", "location_risk_rank", "location_risk_score",
        "dollar_exposure", "n_checks_handled", "n_full_control_checks", "fc_amt", "disc_amt",
        "void_amt", "high_risk_void_amt", "underpaid_amt", "n_self_approved", "collusion_flag",
        "late_share", "solo_share", "top_reasons", "suggested_review",
    )
