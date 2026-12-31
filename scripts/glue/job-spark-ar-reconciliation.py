import sys
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql import functions as F

args = getResolvedOptions(sys.argv, ["JOB_NAME"])

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args["JOB_NAME"], args)

trusted_path = "s3://aws-ar-reconciliation-batch-rmd/trusted"
processed_path = "s3://aws-ar-reconciliation-batch-rmd/processed"
cutoff_date = F.to_date(F.lit("2025-12-31"))
valid_vat_rates = [0.0, 0.04, 0.10, 0.19, 0.21, 0.23, 0.25]

invoices = spark.read.parquet(f"{trusted_path}/business_invoice/")
bank = spark.read.parquet(f"{trusted_path}/bank_transaction/")
docs = spark.read.parquet(f"{trusted_path}/accounting_document/")
payments = spark.read.parquet(f"{trusted_path}/payment/")
counterparties = spark.read.parquet(f"{trusted_path}/counterparty/")
clients = spark.read.parquet(f"{trusted_path}/client_company/")

invoices = invoices.filter(F.col("invoice_direction") == "AR")
invoices = invoices.dropDuplicates(["invoice_id"])
invoices = invoices.withColumn("issue_date", F.to_date(F.col("issue_date"), "yyyy-MM-dd"))
invoices = invoices.withColumn("due_date", F.to_date(F.col("due_date"), "yyyy-MM-dd"))
invoices = invoices.withColumn("vat_rate", F.col("vat_rate").cast("double"))
invoices = invoices.withColumn("gross_amount_eur", F.col("gross_amount_eur").cast("double"))
invoices = invoices.withColumn("issue_month", F.date_format(F.col("issue_date"), "yyyy-MM"))
invoices = invoices.withColumn("due_month", F.date_format(F.col("due_date"), "yyyy-MM"))
invoices = invoices.withColumn("dq_invalid_vat_rate", ~F.col("vat_rate").isin(valid_vat_rates))

doc_counts = docs.groupBy("external_reference").count()
docs = docs.select("document_id", "external_reference").dropDuplicates(["document_id"])
docs = docs.join(doc_counts, on="external_reference", how="left")
docs = docs.withColumn("dq_duplicate_doc_ref", F.col("count") > 1)
docs = docs.select("document_id", "dq_duplicate_doc_ref")

clients = clients.select(
    "client_id",
    "company_name",
    F.col("risk_category").alias("client_risk_category"),
    "vat_registered",
    "vat_id",
).dropDuplicates(["client_id"])
clients = clients.withColumn(
    "dq_missing_vat_id",
    (F.col("vat_registered") == True) & (F.col("vat_id").isNull() | (F.col("vat_id") == "")),
)

counterparties = counterparties.select(
    "counterparty_id",
    "counterparty_name",
    "country_code",
    F.col("risk_category").alias("counterparty_risk_category"),
).dropDuplicates(["counterparty_id"])

bank_by_ref = bank.filter(F.col("reference_text").isNotNull())
bank_by_ref = bank_by_ref.groupBy("reference_text").agg(
    F.round(F.sum(F.col("transaction_amount_eur").cast("double")), 2).alias("bank_amount_eur")
)

payments_by_inv = payments.withColumn("payment_date", F.to_date(F.col("payment_date"), "yyyy-MM-dd"))
payments_by_inv = payments_by_inv.groupBy("invoice_id").agg(
    F.round(F.sum(F.col("payment_amount_eur").cast("double")), 2).alias("paid_amount_eur"),
    F.max("payment_date").alias("last_payment_date"),
)

df = invoices.join(bank_by_ref, invoices["invoice_number"] == bank_by_ref["reference_text"], how="left")
df = df.drop("reference_text")
df = df.join(payments_by_inv, on="invoice_id", how="left")
df = df.join(docs, on="document_id", how="left")
df = df.join(counterparties, on="counterparty_id", how="left")
df = df.join(clients, on="client_id", how="left")

df = df.fillna(0.0, subset=["bank_amount_eur", "paid_amount_eur"])
df = df.fillna(False, subset=["dq_duplicate_doc_ref", "dq_missing_vat_id"])

df = df.withColumn("collected_eur", F.greatest(F.col("paid_amount_eur"), F.col("bank_amount_eur")))
df = df.withColumn("outstanding_eur", F.round(F.greatest(F.col("gross_amount_eur") - F.col("collected_eur"), F.lit(0.0)), 2))

df = df.withColumn(
    "reconciliation_status",
    F.when(F.col("collected_eur") >= F.col("gross_amount_eur") - 0.05, "MATCHED")
    .when(F.col("collected_eur") > 0, "PARTIAL_OR_DIFF")
    .otherwise("UNPAID"),
)

df = df.withColumn(
    "days_overdue",
    F.when(F.col("reconciliation_status") == "MATCHED", 0)
    .otherwise(F.datediff(cutoff_date, F.col("due_date"))),
)

df = df.withColumn(
    "aging_bucket",
    F.when(F.col("reconciliation_status") == "MATCHED", "PAID")
    .when(F.col("days_overdue") <= 0, "CURRENT")
    .when(F.col("days_overdue") <= 30, "0-30 days")
    .when(F.col("days_overdue") <= 60, "31-60 days")
    .when(F.col("days_overdue") <= 90, "61-90 days")
    .otherwise(">90 days"),
)

df = df.withColumn("dso_days", F.datediff(F.col("last_payment_date"), F.col("issue_date")))

ar_reconciliation = df.select(
    "invoice_id",
    "invoice_number",
    "client_id",
    "company_name",
    "counterparty_id",
    "counterparty_name",
    "country_code",
    "counterparty_risk_category",
    "issue_date",
    "due_date",
    "issue_month",
    "due_month",
    "currency_code",
    "vat_rate",
    "gross_amount_eur",
    "bank_amount_eur",
    "paid_amount_eur",
    "collected_eur",
    "outstanding_eur",
    "last_payment_date",
    "reconciliation_status",
    "days_overdue",
    "aging_bucket",
    "dso_days",
    "dq_invalid_vat_rate",
    "dq_duplicate_doc_ref",
    "dq_missing_vat_id",
)

ar_aging_summary = ar_reconciliation.groupBy(
    "issue_month",
    "company_name",
    "counterparty_name",
    "country_code",
    "counterparty_risk_category",
    "reconciliation_status",
    "aging_bucket",
).agg(
    F.count("*").alias("invoice_count"),
    F.round(F.sum("gross_amount_eur"), 2).alias("total_invoiced_eur"),
    F.round(F.sum("collected_eur"), 2).alias("total_collected_eur"),
    F.round(F.sum("outstanding_eur"), 2).alias("total_outstanding_eur"),
    F.round(F.avg("dso_days"), 2).alias("avg_dso_days"),
)

expected_monthly = ar_reconciliation.groupBy(F.col("due_month").alias("month")).agg(
    F.round(F.sum("gross_amount_eur"), 2).alias("expected_cash_in_eur")
)

actual_monthly = (
    ar_reconciliation.filter(F.col("last_payment_date").isNotNull())
    .groupBy(F.date_format(F.col("last_payment_date"), "yyyy-MM").alias("month"))
    .agg(
        F.round(F.sum("paid_amount_eur"), 2).alias("actual_cash_in_eur"),
        F.round(F.avg("dso_days"), 2).alias("avg_dso_days"),
    )
)

cash_flow_monthly = expected_monthly.join(actual_monthly, on="month", how="left")
cash_flow_monthly = cash_flow_monthly.fillna(0.0, subset=["expected_cash_in_eur", "actual_cash_in_eur"])
cash_flow_monthly = cash_flow_monthly.withColumn(
    "cash_variance_eur",
    F.round(F.col("actual_cash_in_eur") - F.col("expected_cash_in_eur"), 2),
)
cash_flow_monthly = cash_flow_monthly.orderBy("month")

ar_reconciliation.write.mode("overwrite").parquet(f"{processed_path}/ar_reconciliation/")
ar_aging_summary.write.mode("overwrite").parquet(f"{processed_path}/ar_aging_summary/")
cash_flow_monthly.write.mode("overwrite").parquet(f"{processed_path}/cash_flow_monthly/")

job.commit()