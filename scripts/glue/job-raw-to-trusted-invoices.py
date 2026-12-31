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

# Script generated for node Amazon S3
AmazonS3_node1798366011370 = glueContext.create_dynamic_frame.from_catalog(database="ar_reconciliation_db", table_name="business_invoice", transformation_ctx="AmazonS3_node1798366011370")

# Script generated for node Change Schema
ChangeSchema_node1798366159680 = ApplyMapping.apply(frame=AmazonS3_node1798366011370, mappings=[("invoice_id", "string", "invoice_id", "string"), ("document_id", "string", "document_id", "string"), ("client_id", "string", "client_id", "string"), ("counterparty_id", "string", "counterparty_id", "string"), ("invoice_direction", "string", "invoice_direction", "string"), ("invoice_number", "string", "invoice_number", "string"), ("issue_date", "string", "issue_date", "string"), ("due_date", "string", "due_date", "string"), ("currency_code", "string", "currency_code", "string"), ("net_amount", "double", "net_amount", "double"), ("vat_rate", "double", "vat_rate", "double"), ("vat_amount", "double", "vat_amount", "double"), ("gross_amount", "double", "gross_amount", "double"), ("gross_amount_eur", "double", "gross_amount_eur", "double"), ("payment_status", "string", "payment_status", "string")], transformation_ctx="ChangeSchema_node1798366159680")

# Script generated for node Evaluate Data Quality
EvaluateDataQuality_node1798704434269_ruleset = """
    Rules = [
        Completeness "invoice_id" = 1.0,
        Completeness "issue_date" = 1.0,
        Completeness "due_date" = 1.0,
        Completeness "gross_amount_eur" = 1.0,
        IsUnique "invoice_id",
        ColumnValues "vat_rate" in [0.0, 0.04, 0.10, 0.19, 0.21, 0.23, 0.25],
        CustomSql "SELECT COUNT(*) FROM primary WHERE due_date < issue_date" = 0,
        RowCount > 100000
    ]
"""

EvaluateDataQuality_node1798704434269 = EvaluateDataQuality().process_rows(frame=ChangeSchema_node1798366159680, ruleset=EvaluateDataQuality_node1798704434269_ruleset, publishing_options={"dataQualityEvaluationContext": "EvaluateDataQuality_node1798704434269", "enableDataQualityCloudWatchMetrics": True, "enableDataQualityResultsPublishing": True}, additional_options={"performanceTuning.caching":"CACHE_NOTHING"})

# Script generated for node Amazon S3
EvaluateDataQuality().process_rows(frame=ChangeSchema_node1798366159680, ruleset=DEFAULT_DATA_QUALITY_RULESET, publishing_options={"dataQualityEvaluationContext": "EvaluateDataQuality_node1798365960218", "enableDataQualityResultsPublishing": True}, additional_options={"dataQualityResultsPublishing.strategy": "BEST_EFFORT", "observations.scope": "ALL"})
AmazonS3_node1798366210102 = glueContext.write_dynamic_frame.from_options(frame=ChangeSchema_node1798366159680, connection_type="s3", format="glueparquet", connection_options={"path": "s3://aws-ar-reconciliation-batch-rmd/trusted/business_invoice/", "partitionKeys": []}, format_options={"compression": "snappy"}, transformation_ctx="AmazonS3_node1798366210102")

job.commit()