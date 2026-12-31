import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from awsgluedq.transforms import EvaluateDataQuality

args = getResolvedOptions(sys.argv, ['JOB_NAME'])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# Default ruleset used by all target nodes with data quality enabled
DEFAULT_DATA_QUALITY_RULESET = """
    Rules = [
        ColumnCount > 0
    ]
"""

# Script generated for node Source - payment
Sourcepayment_node1798367607559 = glueContext.create_dynamic_frame.from_catalog(database="ar_reconciliation_db", table_name="payment", transformation_ctx="Sourcepayment_node1798367607559")

# Script generated for node Source - counterparty
Sourcecounterparty_node1798367788415 = glueContext.create_dynamic_frame.from_options(format_options={"quoteChar": "\"", "withHeader": True, "separator": ",", "optimizePerformance": False}, connection_type="s3", format="csv", connection_options={"paths": ["s3://aws-ar-reconciliation-batch-rmd/raw/counterparty/"], "recurse": True}, transformation_ctx="Sourcecounterparty_node1798367788415")

# Script generated for node Source - client_company
Sourceclient_company_node1798368058328 = glueContext.create_dynamic_frame.from_catalog(database="ar_reconciliation_db", table_name="client_company", transformation_ctx="Sourceclient_company_node1798368058328")

# Script generated for node Schema - payment
Schemapayment_node1798367699607 = ApplyMapping.apply(frame=Sourcepayment_node1798367607559, mappings=[("payment_id", "string", "payment_id", "string"), ("invoice_id", "string", "invoice_id", "string"), ("client_id", "string", "client_id", "string"), ("payment_date", "string", "payment_date", "string"), ("currency_code", "string", "currency_code", "string"), ("payment_amount", "double", "payment_amount", "double"), ("payment_amount_eur", "double", "payment_amount_eur", "double"), ("payment_method", "string", "payment_method", "string"), ("is_partial", "boolean", "is_partial", "boolean")], transformation_ctx="Schemapayment_node1798367699607")

# Script generated for node Schema - counterparty
Schemacounterparty_node1798367950130 = ApplyMapping.apply(frame=Sourcecounterparty_node1798367788415, mappings=[("counterparty_id", "string", "counterparty_id", "string"), ("client_id", "string", "client_id", "string"), ("counterparty_name", "string", "counterparty_name", "string"), ("counterparty_type", "string", "counterparty_type", "string"), ("country_code", "string", "country_code", "string"), ("currency_code", "string", "currency_code", "string"), ("risk_category", "string", "risk_category", "string")], transformation_ctx="Schemacounterparty_node1798367950130")

# Script generated for node Schema - client_company
Schemaclient_company_node1798368117245 = ApplyMapping.apply(frame=Sourceclient_company_node1798368058328, mappings=[("client_id", "string", "client_id", "string"), ("firm_id", "string", "firm_id", "string"), ("primary_office_id", "string", "primary_office_id", "string"), ("company_name", "string", "company_name", "string"), ("legal_form_code", "string", "legal_form_code", "string"), ("industry_code", "string", "industry_code", "string"), ("city_code", "string", "city_code", "string"), ("incorporation_date", "string", "incorporation_date", "string"), ("employee_count", "long", "employee_count", "long"), ("annual_revenue_estimate_eur", "double", "annual_revenue_estimate_eur", "double"), ("transaction_volume_band", "string", "transaction_volume_band", "string"), ("vat_registered", "boolean", "vat_registered", "boolean"), ("vat_id", "string", "vat_id", "string"), ("accounting_complexity", "string", "accounting_complexity", "string"), ("risk_category", "string", "risk_category", "string"), ("digital_maturity", "string", "digital_maturity", "string"), ("preferred_channel", "string", "preferred_channel", "string"), ("lifecycle_status", "string", "lifecycle_status", "string"), ("onboarding_date", "string", "onboarding_date", "string"), ("termination_date", "string", "termination_date", "string"), ("base_currency", "string", "base_currency", "string"), ("foreign_trade_flag", "boolean", "foreign_trade_flag", "boolean")], transformation_ctx="Schemaclient_company_node1798368117245")

# Script generated for node Evaluate Data Quality
EvaluateDataQuality_node1798706196677_ruleset = """
    Rules = [
        Completeness "client_id" = 1.0,
        IsUnique "client_id",
        Completeness "vat_id" = 1.0,
        CustomSql "SELECT COUNT(*) FROM primary WHERE vat_registered = true AND (vat_id IS NULL OR vat_id = '')" = 0
    ]
"""

EvaluateDataQuality_node1798706196677 = EvaluateDataQuality().process_rows(frame=Schemaclient_company_node1798368117245, ruleset=EvaluateDataQuality_node1798706196677_ruleset, publishing_options={"dataQualityEvaluationContext": "EvaluateDataQuality_node1798706196677", "enableDataQualityCloudWatchMetrics": True, "enableDataQualityResultsPublishing": True}, additional_options={"performanceTuning.caching":"CACHE_NOTHING"})

# Script generated for node Target - payment
EvaluateDataQuality().process_rows(frame=Schemapayment_node1798367699607, ruleset=DEFAULT_DATA_QUALITY_RULESET, publishing_options={"dataQualityEvaluationContext": "EvaluateDataQuality_node1798367594849", "enableDataQualityResultsPublishing": True}, additional_options={"dataQualityResultsPublishing.strategy": "BEST_EFFORT", "observations.scope": "ALL"})
Targetpayment_node1798367743785 = glueContext.write_dynamic_frame.from_options(frame=Schemapayment_node1798367699607, connection_type="s3", format="glueparquet", connection_options={"path": "s3://aws-ar-reconciliation-batch-rmd/trusted/payment/", "partitionKeys": []}, format_options={"compression": "snappy"}, transformation_ctx="Targetpayment_node1798367743785")

# Script generated for node Target - counterparty
EvaluateDataQuality().process_rows(frame=Schemacounterparty_node1798367950130, ruleset=DEFAULT_DATA_QUALITY_RULESET, publishing_options={"dataQualityEvaluationContext": "EvaluateDataQuality_node1798367594849", "enableDataQualityResultsPublishing": True}, additional_options={"dataQualityResultsPublishing.strategy": "BEST_EFFORT", "observations.scope": "ALL"})
Targetcounterparty_node1798368019561 = glueContext.write_dynamic_frame.from_options(frame=Schemacounterparty_node1798367950130, connection_type="s3", format="glueparquet", connection_options={"path": "s3://aws-ar-reconciliation-batch-rmd/trusted/counterparty/", "partitionKeys": []}, format_options={"compression": "snappy"}, transformation_ctx="Targetcounterparty_node1798368019561")

# Script generated for node Target - client_company
EvaluateDataQuality().process_rows(frame=Schemaclient_company_node1798368117245, ruleset=DEFAULT_DATA_QUALITY_RULESET, publishing_options={"dataQualityEvaluationContext": "EvaluateDataQuality_node1798367594849", "enableDataQualityResultsPublishing": True}, additional_options={"dataQualityResultsPublishing.strategy": "BEST_EFFORT", "observations.scope": "ALL"})
Targetclient_company_node1798368161184 = glueContext.write_dynamic_frame.from_options(frame=Schemaclient_company_node1798368117245, connection_type="s3", format="glueparquet", connection_options={"path": "s3://aws-ar-reconciliation-batch-rmd/trusted/client_company/", "partitionKeys": []}, format_options={"compression": "snappy"}, transformation_ctx="Targetclient_company_node1798368161184")

job.commit()