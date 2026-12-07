"""
GOLD LAYER — business aggregates + fraud analytics (ported from EDA).

Tables
------
- gold_daily_sales:            per business_date x location: volume, traffic, sales,
                               tax, discounts, avg check.
- gold_location_summary:       lifetime rollup per location (incl. discrepancy counts).
- gold_payment_discrepancies:  checks where sum(SoldPrice*Qty) != sum(Payments.Amount)
                               beyond a $0.01 rounding tolerance, with the responsible
                               (primary server) employee. Pure measurement, no filtering.
- gold_employee_risk:          per employee x location z-scores vs same-location peers
                               across discount/discrepancy metrics; flag z > 2;
                               composite risk score = number of flagged metrics.
- gold_discount_abuse:         discount usage per employee incl. SELF-APPROVED
                               discounts (approver == manager) and per-location ranking.
- gold_tip_outliers:           employees whose gratuity rate is > 2 sigma above their
                               location's mean.
- gold_cash_void_discount_checks: cash-paid checks with a discount or void, plus WHO
                               discounted / voided / collected the cash and whether ONE
                               employee controlled the whole transaction (full_control).
- gold_full_control_checks:    one row per (check, employee) where the same employee
                               applied a discount or void AND collected cash on that check.

Payment reconciliation (official formula, v2 — Phase 4):
    expected_total = items_total - check_discount_total + tax_total + service_charge
        (SoldPrice is already net of item-level discounts)
    paid_net       = payments_total - |gratuity|   (Payments.Amount includes the tip;
                                                     Gratuity is stored as a negative number)
    reconciled_diff = paid_net - expected_total

All gold tables are materialized views; fraud methodology matches the EDA notebook
(Phase 1-5 red flags) but is computed with native Spark (window z-scores).

Published to: applebees.gold
"""

import dlt
from pyspark.sql import functions as F
from pyspark.sql.window import Window

CATALOG = "applebees"
SILVER = f"{CATALOG}.silver"
GOLD = f"{CATALOG}.gold"

PAYMENT_TOLERANCE = 0.01  # USD; below this, items vs payments is considered rounding
Z_FLAG_THRESHOLD = 2.0
MATERIAL_THRESHOLD = 1.00  # USD; reconciled gaps above this are "material"
PAYMENTS_NET_OF_TIPS = True  # Payments.Amount includes the tip (validated in Phase 4 diagnostics)
CASH_CATEGORIES = ["CASH"]  # silver_payments.pay_cat_name values treated as cash


def _is_cash(col="pay_cat_name"):
    return F.upper(F.trim(F.col(col))).isin(CASH_CATEGORIES)


def _primary_server():
    """Primary server per check = modal EmployeeId among the check's sold items."""
    item_emps = (
        spark.read.table(f"{SILVER}.silver_check_items")
        .filter(F.col("employee_id").isNotNull() & (F.col("employee_id") > 0))
        .groupBy("check_id", "location_id", "business_date", "employee_id")
        .agg(F.count("*").alias("n_lines"))
    )
    w = Window.partitionBy("check_id", "location_id", "business_date").orderBy(
        F.col("n_lines").desc(), F.col("employee_id").asc()
    )
    return (
        item_emps.withColumn("_rn", F.row_number().over(w))
        .filter(F.col("_rn") == 1)
        .select(
            "check_id",
            "location_id",
            "business_date",
            F.col("employee_id").alias("primary_employee_id"),
        )
    )


# ----------------------------------------------------------------------------------
# Business aggregates
# ----------------------------------------------------------------------------------


@dlt.table(
    name=f"{GOLD}.gold_daily_sales",
    comment=(
        "Daily sales per location: check count, traffic, gross/net sales, tax, "
        "discounts, voids, avg check. Core reporting table."
    ),
    table_properties={"quality": "gold"},
    cluster_by=["business_date"],
)
def gold_daily_sales():
    checks = spark.read.table(f"{SILVER}.silver_checks")
    return (
        checks.groupBy("business_date", "location_id")
        .agg(
            F.count("*").alias("n_checks"),
            F.sum("traffic_count").alias("traffic_count"),
            F.sum("items_total").alias("gross_sales"),
            F.sum("service_charge").alias("service_charge"),
            F.sum("tax_total").alias("tax_total"),
            (F.sum("check_discount_total") + F.sum("item_discount_total")).alias("discount_total"),
            F.sum("void_total").alias("void_total"),
            F.sum("payments_total").alias("payments_total"),
        )
        .withColumn(
            "net_sales", F.col("gross_sales") + F.coalesce(F.col("service_charge"), F.lit(0.0))
        )
        .withColumn("avg_check", F.round(F.col("net_sales") / F.col("n_checks"), 2))
    )


@dlt.table(
    name=f"{GOLD}.gold_payment_discrepancies",
    comment=(
        "Checks whose payments do not reconcile with the check total. OFFICIAL formula (v2): "
        "reconciled_diff = (payments_total - |gratuity|) - (items_total - check_discount_total "
        "+ tax_total + service_charge); rows kept when |reconciled_diff| > $0.01. "
        "is_material = |reconciled_diff| > $1.00. Legacy columns diff/discrepancy_type keep the "
        "old raw comparison (items_total - payments_total) for traceability. Measurement only."
    ),
    table_properties={"quality": "gold"},
    cluster_by=["business_date", "location_id"],
)
def gold_payment_discrepancies():
    pays = (
        spark.read.table(f"{SILVER}.silver_payments")
        .groupBy("check_id", "location_id", "business_date")
        .agg(
            F.sum(F.abs(F.coalesce(F.col("gratuity"), F.lit(0.0)))).alias("gratuity_total"),
            F.max(_is_cash().cast("int")).alias("_has_cash"),
            F.max(F.col("is_credit_card").cast("int")).alias("_has_card"),
            F.max((~_is_cash() & ~F.col("is_credit_card")).cast("int")).alias("_has_other"),
        )
    )
    tips = F.col("gratuity_total") if PAYMENTS_NET_OF_TIPS else F.lit(0.0)
    expected = (
        F.coalesce(F.col("items_total"), F.lit(0.0))
        - F.coalesce(F.col("check_discount_total"), F.lit(0.0))
        + F.coalesce(F.col("tax_total"), F.lit(0.0))
        + F.coalesce(F.col("service_charge"), F.lit(0.0))
    )
    checks = (
        spark.read.table(f"{SILVER}.silver_checks")
        .join(pays, ["check_id", "location_id", "business_date"], "left")
        .withColumn("gratuity_total", F.round(F.coalesce(F.col("gratuity_total"), F.lit(0.0)), 2))
        .withColumn("diff", F.round(F.col("items_total") - F.col("payments_total"), 2))
        .withColumn("expected_total", F.round(expected, 2))
        .withColumn(
            "reconciled_diff",
            F.round(F.coalesce(F.col("payments_total"), F.lit(0.0)) - tips - expected, 2),
        )
        .filter(F.abs(F.col("reconciled_diff")) > PAYMENT_TOLERANCE)
        .withColumn(
            "payment_mix",
            F.when((F.col("_has_cash") == 1) & (F.col("_has_card") == 0) & (F.col("_has_other") == 0), "CASH_ONLY")
            .when((F.col("_has_card") == 1) & (F.col("_has_cash") == 0) & (F.col("_has_other") == 0), "CARD_ONLY")
            .when(F.col("_has_cash").isNull(), "NO_PAYMENT")
            .when((F.col("_has_cash") == 0) & (F.col("_has_card") == 0), "OTHER_ONLY")
            .otherwise("MIXED"),
        )
    )

    return checks.join(
        _primary_server(), ["check_id", "location_id", "business_date"], "left"
    ).select(
        "check_id",
        "location_id",
        "business_date",
        "table_name",
        "items_total",
        "payments_total",
        "diff",
        F.when(F.col("diff") > 0, F.lit("UNDERPAID")).otherwise(F.lit("OVERPAID")).alias("discrepancy_type"),
        "n_items",
        "n_payments",
        "primary_employee_id",
        # --- v2 official reconciliation ---
        "tax_total",
        "service_charge",
        "check_discount_total",
        "item_discount_total",
        "void_total",
        "gratuity_total",
        "expected_total",
        "reconciled_diff",
        (F.abs(F.col("reconciled_diff")) > MATERIAL_THRESHOLD).alias("is_material"),
        F.when(F.col("reconciled_diff") > 0, F.lit("OVERPAID")).otherwise(F.lit("UNDERPAID")).alias("reconciled_type"),
        "payment_mix",
    )


@dlt.table(
    name=f"{GOLD}.gold_location_summary",
    comment="Lifetime rollup per location: activity window, volume, sales, discounts, discrepancies.",
    table_properties={"quality": "gold"},
)
def gold_location_summary():
    daily = spark.read.table(f"{GOLD}.gold_daily_sales")
    discrepancies = (
        spark.read.table(f"{GOLD}.gold_payment_discrepancies")
        .groupBy("location_id")
        .agg(
            F.count("*").alias("n_discrepancy_checks"),
            F.sum(F.abs("reconciled_diff")).alias("discrepancy_abs_total"),
            F.sum(F.col("is_material").cast("int")).alias("n_material_discrepancy_checks"),
        )
    )
    locations = spark.read.table(f"{SILVER}.silver_locations").select(
        "location_id", "location_name", "timezone_name"
    )
    rollup = (
        daily.groupBy("location_id")
        .agg(
            F.min("business_date").alias("first_business_date"),
            F.max("business_date").alias("last_business_date"),
            F.countDistinct("business_date").alias("n_days"),
            F.sum("n_checks").alias("n_checks"),
            F.sum("traffic_count").alias("traffic_count"),
            F.sum("net_sales").alias("net_sales"),
            F.sum("tax_total").alias("tax_total"),
            F.sum("discount_total").alias("discount_total"),
            F.sum("void_total").alias("void_total"),
        )
        .join(discrepancies, "location_id", "left")
        .join(locations, "location_id", "left")
        .withColumn(
            "discount_rate",
            F.round(
                F.col("discount_total")
                / (F.col("net_sales") + F.col("discount_total")),
                4,
            ),
        )
    )
    return rollup


# ----------------------------------------------------------------------------------
# Fraud analytics
# ----------------------------------------------------------------------------------


def _discount_events():
    """All discounts (item + check level) with the employee who applied them."""
    cols = ["check_id", "location_id", "business_date", "approver_employee_id", "discount_amount", "self_approved"]
    return (
        spark.read.table(f"{SILVER}.silver_item_discounts").select(*cols)
        .unionByName(spark.read.table(f"{SILVER}.silver_check_discounts").select(*cols))
        .filter(F.col("approver_employee_id").isNotNull() & (F.col("approver_employee_id") > 0))
    )


def _cash_payments():
    return spark.read.table(f"{SILVER}.silver_payments").filter(_is_cash())


@dlt.table(
    name=f"{GOLD}.gold_cash_void_discount_checks",
    comment=(
        "EDA FOCUS TABLE: checks that contain voids or discounts AND were paid "
        "(at least partly) in CASH — the manual cash-handling fraud pattern. "
        "One row per matching check, with the responsible primary server, WHO applied "
        "discounts/voids and WHO collected the cash. full_control = the same employee "
        "applied a discount or void AND collected cash on the check."
    ),
    table_properties={"quality": "gold"},
    cluster_by=["business_date", "location_id"],
)
def gold_cash_void_discount_checks():
    keys = ["check_id", "location_id", "business_date"]
    checks = (
        spark.read.table(f"{SILVER}.silver_checks")
        .filter(
            (F.col("void_total") > 0)
            | (F.col("check_discount_total") > 0)
            | (F.col("item_discount_total") > 0)
        )
        .select(
            *keys,
            "items_total",
            "check_discount_total",
            "item_discount_total",
            "void_total",
            "payments_total",
        )
    )

    cash = (
        _cash_payments()
        .groupBy(*keys)
        .agg(
            F.count("*").alias("n_cash_payments"),
            F.round(F.sum("amount"), 2).alias("cash_total"),
            F.collect_set(F.when(F.col("employee_id") > 0, F.col("employee_id"))).alias("cash_employee_ids"),
        )
    )
    disc_emps = _discount_events().groupBy(*keys).agg(
        F.collect_set("approver_employee_id").alias("discount_employee_ids")
    )
    void_emps = (
        spark.read.table(f"{SILVER}.silver_voids")
        .filter(F.col("void_employee_id").isNotNull() & (F.col("void_employee_id") > 0))
        .groupBy(*keys)
        .agg(F.collect_set("void_employee_id").alias("void_employee_ids"))
    )

    employees = spark.read.table(f"{SILVER}.silver_employees").select(
        F.col("employee_id").alias("_emp_id"), "employee_name"
    )
    locations = spark.read.table(f"{SILVER}.silver_locations").select(
        "location_id", "location_name"
    )
    empty = F.array().cast("array<bigint>")

    return (
        checks.join(cash, keys, "inner")
        .join(_primary_server(), keys, "left")
        .join(disc_emps, keys, "left")
        .join(void_emps, keys, "left")
        .join(employees, F.col("primary_employee_id") == F.col("_emp_id"), "left")
        .drop("_emp_id")
        .join(locations, "location_id", "left")
        .withColumn("has_void", F.col("void_total") > 0)
        .withColumn(
            "discount_total", F.col("check_discount_total") + F.col("item_discount_total")
        )
        .withColumn("discount_employee_ids", F.coalesce("discount_employee_ids", empty))
        .withColumn("void_employee_ids", F.coalesce("void_employee_ids", empty))
        .withColumn(
            "same_emp_discount_cash",
            F.size(F.array_intersect("discount_employee_ids", "cash_employee_ids")) > 0,
        )
        .withColumn(
            "same_emp_void_cash",
            F.size(F.array_intersect("void_employee_ids", "cash_employee_ids")) > 0,
        )
        .withColumn("full_control", F.col("same_emp_discount_cash") | F.col("same_emp_void_cash"))
        .select(
            "check_id",
            "location_id",
            "location_name",
            "business_date",
            "primary_employee_id",
            "employee_name",
            "items_total",
            "check_discount_total",
            "item_discount_total",
            "discount_total",
            "void_total",
            "has_void",
            "payments_total",
            "cash_total",
            "n_cash_payments",
            "discount_employee_ids",
            "void_employee_ids",
            "cash_employee_ids",
            "same_emp_discount_cash",
            "same_emp_void_cash",
            "full_control",
        )
    )


@dlt.table(
    name=f"{GOLD}.gold_full_control_checks",
    comment=(
        "Core hypothesis table: one row per (check, employee) where that SAME employee "
        "applied a discount or a void AND collected a cash payment on the check — full "
        "control of the transaction (discount on the POS, charge full price in cash, "
        "keep the difference). Amounts are only the ones attributable to that employee."
    ),
    table_properties={"quality": "gold"},
    cluster_by=["business_date", "location_id"],
)
def gold_full_control_checks():
    keys = ["check_id", "location_id", "business_date"]
    cash = (
        _cash_payments()
        .filter(F.col("employee_id") > 0)
        .groupBy(*keys, "employee_id")
        .agg(F.round(F.sum("amount"), 2).alias("cash_collected_by_emp"))
    )
    disc = (
        _discount_events()
        .groupBy(*keys, F.col("approver_employee_id").alias("employee_id"))
        .agg(
            F.round(F.sum("discount_amount"), 2).alias("discount_amount_by_emp"),
            F.count("*").alias("n_discounts_by_emp"),
            F.max(F.col("self_approved").cast("int")).alias("_sa_disc"),
        )
    )
    voids = (
        spark.read.table(f"{SILVER}.silver_voids")
        .filter(F.col("void_employee_id").isNotNull() & (F.col("void_employee_id") > 0))
        .groupBy(*keys, F.col("void_employee_id").alias("employee_id"))
        .agg(
            F.round(F.sum("void_amount"), 2).alias("void_amount_by_emp"),
            F.count("*").alias("n_voids_by_emp"),
            F.max((F.col("void_employee_id") == F.col("void_manager_id")).cast("int")).alias("_sa_void"),
        )
    )
    k = keys + ["employee_id"]
    times = spark.read.table(f"{SILVER}.silver_checks").select(*keys, "open_time", "close_time")
    employees = spark.read.table(f"{SILVER}.silver_employees").select(
        F.col("employee_id").alias("_emp_id"), "employee_name"
    )
    locations = spark.read.table(f"{SILVER}.silver_locations").select(
        "location_id", "location_name"
    )

    return (
        cash.join(disc, k, "left")
        .join(voids, k, "left")
        .filter(F.col("n_discounts_by_emp").isNotNull() | F.col("n_voids_by_emp").isNotNull())
        .join(times, keys, "left")
        .join(employees, F.col("employee_id") == F.col("_emp_id"), "left")
        .drop("_emp_id")
        .join(locations, "location_id", "left")
        .select(
            "check_id",
            "location_id",
            "location_name",
            "business_date",
            "employee_id",
            "employee_name",
            F.coalesce("discount_amount_by_emp", F.lit(0.0)).alias("discount_amount_by_emp"),
            F.coalesce("void_amount_by_emp", F.lit(0.0)).alias("void_amount_by_emp"),
            F.coalesce("n_discounts_by_emp", F.lit(0)).alias("n_discounts_by_emp"),
            F.coalesce("n_voids_by_emp", F.lit(0)).alias("n_voids_by_emp"),
            "cash_collected_by_emp",
            (F.coalesce("_sa_disc", F.lit(0)) == 1).alias("self_approved_discount"),
            (F.coalesce("_sa_void", F.lit(0)) == 1).alias("self_approved_void"),
            "open_time",
            "close_time",
            F.hour("close_time").alias("hour_of_day"),
        )
    )


def _zscore(df, metric_cols, partition="location_id"):
    """Add z_<metric> and flag_<metric> columns; z computed vs same-location peers."""
    w = Window.partitionBy(partition)
    out = df
    for m in metric_cols:
        avg = F.avg(F.col(m)).over(w)
        std = F.stddev_samp(F.col(m)).over(w)
        z = F.when(std > 0, (F.col(m) - avg) / std).otherwise(F.lit(0.0))
        out = out.withColumn(f"z_{m}", F.round(z, 3)).withColumn(
            f"flag_{m}", (z > Z_FLAG_THRESHOLD) & (F.col(m) > 0)
        )
    return out


@dlt.table(
    name=f"{GOLD}.gold_employee_risk",
    comment=(
        "Per employee x location z-scores vs same-location peers across discount "
        "and payment-discrepancy metrics. flag_* = z > 2 (top ~2.5% of peers); "
        "composite_risk_score = number of flagged metrics (0-6)."
    ),
    table_properties={"quality": "gold"},
)
def gold_employee_risk():
    item_disc = (
        spark.read.table(f"{SILVER}.silver_item_discounts")
        .filter(F.col("approver_employee_id").isNotNull() & (F.col("approver_employee_id") > 0))
        .groupBy("location_id", F.col("approver_employee_id").alias("employee_id"))
        .agg(
            F.count("*").alias("item_disc_count"),
            F.sum("discount_amount").alias("item_disc_amt"),
        )
    )
    check_disc = (
        spark.read.table(f"{SILVER}.silver_check_discounts")
        .filter(F.col("approver_employee_id").isNotNull() & (F.col("approver_employee_id") > 0))
        .groupBy("location_id", F.col("approver_employee_id").alias("employee_id"))
        .agg(
            F.count("*").alias("check_disc_count"),
            F.sum("discount_amount").alias("check_disc_amt"),
        )
    )
    mismatch = (
        spark.read.table(f"{GOLD}.gold_payment_discrepancies")
        .filter(F.col("primary_employee_id").isNotNull() & F.col("is_material"))
        .groupBy("location_id", F.col("primary_employee_id").alias("employee_id"))
        .agg(
            F.count("*").alias("mismatch_count"),
            F.sum(F.abs("reconciled_diff")).alias("mismatch_amt"),
        )
    )

    base = (
        item_disc.join(check_disc, ["location_id", "employee_id"], "full_outer")
        .join(mismatch, ["location_id", "employee_id"], "full_outer")
    )
    metric_cols = [
        "item_disc_count",
        "item_disc_amt",
        "check_disc_count",
        "check_disc_amt",
        "mismatch_count",
        "mismatch_amt",
    ]
    base = base.fillna(0.0, subset=metric_cols)
    # keep only employees with at least one tracked activity
    base = base.filter(
        (F.col("item_disc_count") > 0)
        | (F.col("check_disc_count") > 0)
        | (F.col("mismatch_count") > 0)
    )

    scored = _zscore(base, metric_cols)
    flag_cols = [F.col(f"flag_{m}").cast("int") for m in metric_cols]
    composite = sum(flag_cols[1:], flag_cols[0])

    employees = spark.read.table(f"{SILVER}.silver_employees").select(
        F.col("employee_id").alias("_emp_id"), "employee_name"
    )

    return (
        scored.withColumn("composite_risk_score", composite)
        .withColumn(
            "risk_tier",
            F.when(composite >= 4, F.lit("HIGH"))
            .when(composite >= 2, F.lit("MEDIUM"))
            .when(composite == 1, F.lit("WATCH"))
            .otherwise(F.lit("NONE")),
        )
        .join(employees, F.col("employee_id") == F.col("_emp_id"), "left")
        .drop("_emp_id")
    )


@dlt.table(
    name=f"{GOLD}.gold_discount_abuse",
    comment=(
        "Per employee x location discount usage across BOTH channels, with "
        "self-approved discounts (approver == manager) isolated and a per-location "
        "rank by total discount amount."
    ),
    table_properties={"quality": "gold"},
)
def gold_discount_abuse():
    item_disc = (
        spark.read.table(f"{SILVER}.silver_item_discounts")
        .filter(F.col("approver_employee_id").isNotNull() & (F.col("approver_employee_id") > 0))
        .groupBy("location_id", F.col("approver_employee_id").alias("employee_id"))
        .agg(
            F.count("*").alias("item_disc_count"),
            F.sum("discount_amount").alias("item_disc_amt"),
            F.sum(F.col("self_approved").cast("int")).alias("self_approved_count"),
            F.sum(F.when(F.col("self_approved"), F.col("discount_amount"))).alias("self_approved_amt"),
            F.countDistinct("check_id").alias("item_disc_checks"),
        )
    )
    check_disc = (
        spark.read.table(f"{SILVER}.silver_check_discounts")
        .filter(F.col("approver_employee_id").isNotNull() & (F.col("approver_employee_id") > 0))
        .groupBy("location_id", F.col("approver_employee_id").alias("employee_id"))
        .agg(
            F.count("*").alias("check_disc_count"),
            F.sum("discount_amount").alias("check_disc_amt"),
            F.sum(F.col("self_approved").cast("int")).alias("self_approved_count_check"),
            F.sum(F.when(F.col("self_approved"), F.col("discount_amount"))).alias("self_approved_amt_check"),
        )
    )

    base = (
        item_disc.join(check_disc, ["location_id", "employee_id"], "full_outer")
        .fillna(
            0.0,
            subset=[
                "item_disc_count",
                "item_disc_amt",
                "self_approved_count",
                "self_approved_amt",
                "item_disc_checks",
                "check_disc_count",
                "check_disc_amt",
                "self_approved_count_check",
                "self_approved_amt_check",
            ],
        )
        .withColumn("total_disc_count", F.col("item_disc_count") + F.col("check_disc_count"))
        .withColumn("total_disc_amt", F.col("item_disc_amt") + F.col("check_disc_amt"))
        .withColumn(
            "self_approved_total",
            F.col("self_approved_count") + F.col("self_approved_count_check"),
        )
        .withColumn(
            "self_approved_amt_total",
            F.coalesce(F.col("self_approved_amt"), F.lit(0.0))
            + F.coalesce(F.col("self_approved_amt_check"), F.lit(0.0)),
        )
    )

    w = Window.partitionBy("location_id").orderBy(F.col("total_disc_amt").desc())
    ranked = base.withColumn("rank_in_location", F.row_number().over(w))

    employees = spark.read.table(f"{SILVER}.silver_employees").select(
        F.col("employee_id").alias("_emp_id"), "employee_name"
    )
    locations = spark.read.table(f"{SILVER}.silver_locations").select(
        "location_id", "location_name"
    )

    return (
        ranked.join(employees, F.col("employee_id") == F.col("_emp_id"), "left")
        .drop("_emp_id")
        .join(locations, "location_id", "left")
        .filter(F.col("total_disc_count") > 0)
    )


@dlt.table(
    name=f"{GOLD}.gold_tip_outliers",
    comment=(
        "Employees whose gratuity rate (gratuity / pre-tip payment) is more than "
        f"{Z_FLAG_THRESHOLD:.0f} sigma above their location's mean."
    ),
    table_properties={"quality": "gold"},
)
def gold_tip_outliers():
    # NOTE: Gratuity is stored as a NEGATIVE amount in the source POS export
    # (the EDA used abs(Gratuity)); normalize to positive here.
    pays = (
        spark.read.table(f"{SILVER}.silver_payments")
        .withColumn("_grat", F.abs(F.col("gratuity")))
        .filter(
            (F.col("_grat") > 0)
            & F.col("employee_id").isNotNull()
            & (F.col("employee_id") > 0)
            & (F.col("amount") > F.col("_grat"))
        )
        .withColumn("tip_pct", F.col("_grat") / (F.col("amount") - F.col("_grat")))
    )
    per_emp = pays.groupBy("location_id", "employee_id").agg(
        F.count("*").alias("n_tipped_payments"),
        F.avg("tip_pct").alias("avg_tip_pct"),
        F.sum("_grat").alias("total_gratuity"),
    )
    scored = _zscore(per_emp, ["avg_tip_pct"])

    employees = spark.read.table(f"{SILVER}.silver_employees").select(
        F.col("employee_id").alias("_emp_id"), "employee_name"
    )
    locations = spark.read.table(f"{SILVER}.silver_locations").select(
        "location_id", "location_name"
    )

    return (
        scored.join(employees, F.col("employee_id") == F.col("_emp_id"), "left")
        .drop("_emp_id")
        .join(locations, "location_id", "left")
    )
