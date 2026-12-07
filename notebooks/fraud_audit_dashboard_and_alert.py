# Databricks notebook source
# MAGIC %md
# MAGIC # Paso 5 — Dashboard "Fraud Audit Center" + alerta diaria
# MAGIC Crea un **dashboard NUEVO** (no toca el que ya tienen) con 3 páginas:
# MAGIC 1. **Audit Priority**: KPIs, lista de auditoría, sucursales de mayor riesgo
# MAGIC 2. **Fraud Signals**: razones, colusión, turnos solos, lista vs resto
# MAGIC 3. **POS Errors vs Fraud**: conciliación de pagos y actividad reciente de la lista
# MAGIC
# MAGIC Además intenta crear una **alerta SQL diaria** (2:30 AM, después del job) que te avisa por correo si alguien de la lista hizo descuentos/voids en efectivo el último día.
# MAGIC Solo lectura sobre las tablas; si se corre otra vez, **actualiza** el mismo dashboard.

# COMMAND ----------

import json, traceback
from databricks.sdk import WorkspaceClient
w = WorkspaceClient()
me = w.current_user.me().user_name
G = "applebees.gold"
DASH_NAME = "Applebee's Fraud Audit Center"
REPORT = []
def out(t, x):
    REPORT.append(f"\n### {t}\n{x}"); print(REPORT[-1])

# Warehouse: preferir serverless
whs = list(w.warehouses.list())
out("Warehouses", "\n".join(f"{x.id} | {x.name} | serverless={x.enable_serverless_compute} | {x.state}" for x in whs))
wh = sorted(whs, key=lambda x: (not bool(x.enable_serverless_compute), x.name))[0]
WH_ID = wh.id

# COMMAND ----------

# MAGIC %md ## Datasets

# COMMAND ----------

DS = {
"kpi": f"""SELECT
  (SELECT SUM(CAST(eligible AS INT)) FROM {G}.gold_employee_risk_score) AS employees_scored,
  (SELECT COUNT(*) FROM {G}.gold_audit_priority WHERE risk_tier = 'Critical') AS n_critical,
  (SELECT COUNT(*) FROM {G}.gold_audit_priority WHERE risk_tier = 'High') AS n_high,
  (SELECT ROUND(SUM(dollar_exposure), 0) FROM {G}.gold_audit_priority) AS usd_at_risk_audit_list,
  (SELECT COUNT(*) FROM {G}.gold_approval_concentration WHERE possible_collusion) AS collusion_pairs""",
"audit": f"""SELECT audit_rank, risk_tier, risk_score, employee_name, location_name, location_risk_rank,
  dollar_exposure, n_checks_handled, n_full_control_checks, fc_amt, void_amt, n_self_approved,
  collusion_flag, ROUND(solo_share * 100, 1) AS solo_pct, array_join(top_reasons, ' | ') AS reasons, suggested_review
FROM {G}.gold_audit_priority ORDER BY audit_rank""",
"locations": f"""SELECT location_risk_rank, location_name, location_risk_score, n_critical, n_high, fc_amt_per100,
  void_amt_per100, hr_void_per100, ROUND(discount_rate * 100, 2) AS disc_rate_pct, self_approved_per100,
  ROUND(solo_share * 100, 2) AS solo_pct, dollar_exposure
FROM {G}.gold_location_risk ORDER BY location_risk_rank LIMIT 20""",
"reasons": f"""SELECT reason, COUNT(*) AS n_employees FROM (
  SELECT explode(top_reasons) AS reason FROM {G}.gold_employee_risk_score WHERE risk_tier IN ('Critical', 'High'))
GROUP BY reason ORDER BY n_employees DESC""",
"collusion": f"""SELECT location_name, manager_name, employee_name, n_pair, manager_n_employees, concentration,
  ROUND(share_of_employee * 100, 1) AS pct_of_employee_approvals, n_pair_voids, pair_amt
FROM {G}.gold_approval_concentration WHERE possible_collusion ORDER BY concentration DESC""",
"solo": f"""SELECT employee_name, location_name, n_events, n_solo_events, ROUND(solo_share * 100, 1) AS solo_pct, solo_amt
FROM {G}.gold_timing_signals WHERE solo_share IS NOT NULL ORDER BY solo_share DESC, n_events DESC LIMIT 15""",
"compare": f"""SELECT CASE WHEN risk_tier IN ('Critical', 'High') THEN 'Audit list' ELSE 'Other employees' END AS grp,
  COUNT(*) AS n, ROUND(AVG(fc_amt_per100), 1) AS cash_disc_void_per100, ROUND(AVG(void_amt_per100), 1) AS void_per100,
  ROUND(AVG(disc_amt_per100), 1) AS disc_per100, ROUND(AVG(self_approved_per100), 2) AS self_approved_per100,
  ROUND(AVG(solo_share) * 100, 2) AS solo_pct
FROM {G}.gold_employee_risk_score WHERE eligible GROUP BY 1""",
"recon": f"""WITH t AS (SELECT COUNT(*) AS total FROM applebees.silver.silver_checks)
SELECT t.total AS total_checks,
  ROUND((1 - COUNT(d.check_id) / t.total) * 100, 2) AS pct_balanced,
  SUM(CAST(d.is_material AS INT)) AS material_checks,
  ROUND(SUM(CASE WHEN d.is_material AND d.reconciled_type = 'UNDERPAID' THEN -d.reconciled_diff END), 0) AS usd_underpaid,
  ROUND(SUM(CASE WHEN d.is_material AND d.reconciled_type = 'OVERPAID' THEN d.reconciled_diff END), 0) AS usd_overpaid
FROM t CROSS JOIN {G}.gold_payment_discrepancies d GROUP BY t.total""",
"recon_mix": f"""SELECT payment_mix, reconciled_type, COUNT(*) AS n_checks, ROUND(SUM(ABS(reconciled_diff)), 0) AS usd
FROM {G}.gold_payment_discrepancies WHERE is_material GROUP BY ALL ORDER BY n_checks DESC""",
"recent": f"""WITH d AS (SELECT MAX(business_date) AS last_day FROM {G}.gold_full_control_checks)
SELECT f.business_date, a.audit_rank, a.risk_tier, f.employee_name, f.location_name, COUNT(*) AS n_cash_checks,
  ROUND(SUM(f.discount_amount_by_emp + f.void_amount_by_emp), 2) AS usd_disc_void, ROUND(SUM(f.cash_collected_by_emp), 2) AS usd_cash
FROM {G}.gold_full_control_checks f
JOIN {G}.gold_audit_priority a ON a.employee_id = f.employee_id AND a.location_id = f.location_id
CROSS JOIN d WHERE f.business_date >= date_sub(d.last_day, 6)
GROUP BY ALL ORDER BY f.business_date DESC, usd_disc_void DESC""",
}

# Validar cada dataset antes de crear el dashboard
for k, sql in DS.items():
    try:
        n = spark.sql(sql).count()
        out(f"dataset {k}", f"OK ({n} filas)")
    except Exception as e:
        out(f"dataset {k}", f"ERROR {str(e)[:400]}")
        raise

# COMMAND ----------

# MAGIC %md ## Layout

# COMMAND ----------

def cols_of(k):
    return spark.sql(DS[k]).columns

def q(ds, fields):
    return [{"name": "main_query", "query": {"datasetName": ds, "fields": [{"name": f, "expression": f"`{f}`"} for f in fields], "disaggregated": True}}]

_i = [0]
def nm(p):
    _i[0] += 1
    return f"{p}_{_i[0]}"

def text(lines, x, y, wd, h):
    return {"widget": {"name": nm("txt"), "multilineTextboxSpec": {"lines": lines}}, "position": {"x": x, "y": y, "width": wd, "height": h}}

def counter(ds, field, title, x, y, wd=1, h=2):
    return {"widget": {"name": nm("ctr"), "queries": q(ds, [field]),
            "spec": {"version": 2, "widgetType": "counter", "encodings": {"value": {"fieldName": field, "displayName": title}},
                     "frame": {"showTitle": True, "title": title}}},
            "position": {"x": x, "y": y, "width": wd, "height": h}}

def table(ds, title, x, y, wd, h):
    cs = cols_of(ds)
    return {"widget": {"name": nm("tbl"), "queries": q(ds, cs),
            "spec": {"version": 2, "widgetType": "table",
                     "encodings": {"columns": [{"fieldName": c, "displayName": c.replace("_", " ")} for c in cs]},
                     "frame": {"showTitle": True, "title": title}}},
            "position": {"x": x, "y": y, "width": wd, "height": h}}

def bar(ds, xf, yf, title, x, y, wd, h, color=None, horizontal=True):
    enc = {"x": {"fieldName": yf if horizontal else xf, "scale": {"type": "quantitative" if horizontal else "categorical"}, "displayName": yf if horizontal else xf},
           "y": {"fieldName": xf if horizontal else yf, "scale": {"type": "categorical" if horizontal else "quantitative"}, "displayName": xf if horizontal else yf}}
    fields = [xf, yf]
    if color:
        enc["color"] = {"fieldName": color, "scale": {"type": "categorical"}, "displayName": color}
        fields.append(color)
    return {"widget": {"name": nm("bar"), "queries": q(ds, fields),
            "spec": {"version": 3, "widgetType": "bar", "encodings": enc, "frame": {"showTitle": True, "title": title}}},
            "position": {"x": x, "y": y, "width": wd, "height": h}}

pages = [
  {"name": "audit_priority", "displayName": "Audit Priority", "layout": [
    text(["## Who and where to audit first", "Composite 0-100 risk score per employee vs peers at the same location. These are **leads for human review, not accusations**. Employees with < 50 checks are not scored."], 0, 0, 6, 2),
    counter("kpi", "employees_scored", "Employees scored", 0, 2),
    counter("kpi", "n_critical", "Critical (top 1%)", 1, 2),
    counter("kpi", "n_high", "High (next 4%)", 2, 2),
    counter("kpi", "usd_at_risk_audit_list", "$ at risk on audit list", 3, 2, 2),
    counter("kpi", "collusion_pairs", "Manager-employee pairs flagged", 5, 2),
    table("audit", "Audit priority list (Critical + High)", 0, 4, 6, 9),
    bar("locations", "location_name", "location_risk_score", "Top 20 locations by risk score", 0, 13, 3, 8),
    table("locations", "Location risk detail", 3, 13, 3, 8),
  ]},
  {"name": "fraud_signals", "displayName": "Fraud Signals", "layout": [
    text(["## Why they were flagged", "Every score is explainable: top 3 reasons per employee. The audit list is compared against all other scored employees (rates per 100 checks handled)."], 0, 0, 6, 2),
    bar("reasons", "reason", "n_employees", "Most common reasons (Critical + High)", 0, 2, 3, 6),
    table("compare", "Audit list vs other employees (per 100 checks)", 3, 2, 3, 6),
    table("collusion", "Possible collusion: manager concentrates approvals on one employee", 0, 8, 6, 6),
    table("solo", "Discounts/voids while working alone (top 15)", 0, 14, 6, 6),
  ]},
  {"name": "pos_vs_fraud", "displayName": "POS Errors vs Fraud", "layout": [
    text(["## Payment reconciliation: POS recording vs real loss", "Official formula: paid - |tip| = items - check discounts + tax + service charge. Tips explained 99% of the old 'discrepancies'."], 0, 0, 6, 2),
    counter("recon", "pct_balanced", "% checks balanced", 0, 2),
    counter("recon", "material_checks", "Checks with gap > $1", 1, 2),
    counter("recon", "usd_underpaid", "$ underpaid (possible loss)", 2, 2, 2),
    counter("recon", "usd_overpaid", "$ overpaid (recording errors)", 4, 2, 2),
    bar("recon_mix", "payment_mix", "n_checks", "Material gaps by payment type", 0, 4, 3, 6, color="reconciled_type"),
    table("recon_mix", "Material gaps detail", 3, 4, 3, 6),
    table("recent", "Last 7 days: cash discounts/voids by audit-list employees", 0, 10, 6, 7),
  ]},
]
datasets = [{"name": k, "displayName": k, "queryLines": [l + "\n" for l in v.split("\n")]} for k, v in DS.items()]
serialized = json.dumps({"datasets": datasets, "pages": pages})

# COMMAND ----------

# MAGIC %md ## Crear o actualizar el dashboard

# COMMAND ----------

from databricks.sdk.service.dashboards import Dashboard
existing = None
for d in w.lakeview.list():
    if d.display_name == DASH_NAME:
        existing = d; break

def _create():
    try:
        return w.lakeview.create(dashboard=Dashboard(display_name=DASH_NAME, serialized_dashboard=serialized, warehouse_id=WH_ID, parent_path=f"/Users/{me}"))
    except TypeError:
        return w.lakeview.create(display_name=DASH_NAME, serialized_dashboard=serialized, warehouse_id=WH_ID, parent_path=f"/Users/{me}")

def _update(did):
    try:
        return w.lakeview.update(dashboard_id=did, dashboard=Dashboard(display_name=DASH_NAME, serialized_dashboard=serialized, warehouse_id=WH_ID))
    except TypeError:
        return w.lakeview.update(dashboard_id=did, display_name=DASH_NAME, serialized_dashboard=serialized, warehouse_id=WH_ID)

dash = _update(existing.dashboard_id) if existing else _create()
DID = dash.dashboard_id
try:
    w.lakeview.publish(dashboard_id=DID, warehouse_id=WH_ID, embed_credentials=True)
    pub = "publicado"
except Exception as e:
    pub = f"no se pudo publicar ({str(e)[:200]}); ábrelo y da Publish"
host = w.config.host.rstrip("/")
out("Dashboard", f"{'actualizado' if existing else 'creado'} y {pub}\nURL: {host}/dashboardsv3/{DID}/published\nBorrador: {host}/dashboardsv3/{DID}")

# COMMAND ----------

# MAGIC %md ## Alerta diaria (opcional; si falla, el dashboard ya quedó)

# COMMAND ----------

ALERT_SQL = f"""WITH d AS (SELECT MAX(business_date) AS last_day FROM {G}.gold_full_control_checks)
SELECT COUNT(*) AS n_events
FROM {G}.gold_full_control_checks f
JOIN {G}.gold_audit_priority a ON a.employee_id = f.employee_id AND a.location_id = f.location_id
CROSS JOIN d WHERE f.business_date = d.last_day"""
out("Valor actual de la alerta", str(spark.sql(ALERT_SQL).collect()[0]["n_events"]) + " eventos en el último día")

alert_msg = None
try:
    from databricks.sdk.service import sql as sqlsvc
    a = sqlsvc.AlertV2(
        display_name="Fraud audit: cash discounts/voids by audit-list employees (last day)",
        query_text=ALERT_SQL, warehouse_id=WH_ID,
        evaluation=sqlsvc.AlertV2Evaluation(
            source=sqlsvc.AlertV2OperandColumn(name="n_events"),
            comparison_operator=sqlsvc.ComparisonOperator.GREATER_THAN,
            threshold=sqlsvc.AlertV2Operand(value=sqlsvc.AlertV2OperandValue(double_value=0)),
            notification=sqlsvc.AlertV2Notification(subscriptions=[sqlsvc.AlertV2Subscription(user_email=me)]),
        ),
        schedule=sqlsvc.CronSchedule(quartz_cron_schedule="0 30 2 * * ?", timezone_id="America/Mexico_City"),
    )
    try:
        r = w.alerts_v2.create_alert(alert=a)
    except TypeError:
        r = w.alerts_v2.create_alert(a)
    alert_msg = f"Alerta creada (v2): id={r.id}, diaria 2:30 AM, correo a {me}"
except Exception as e:
    alert_msg = f"No se pudo crear la alerta automáticamente: {str(e)[:400]}\nSe puede crear a mano en SQL > Alerts con el query de arriba (condición n_events > 0)."
out("Alerta", alert_msg)
print("\n".join(REPORT))
