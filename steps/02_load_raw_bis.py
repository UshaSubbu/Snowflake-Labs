import time
from snowflake import connector
import snowflake.snowpark as snowpark
from snowflake.snowpark import Session

## ==========================
## Constants:

POS_TABLES = ['country', 'franchise', 'location', 'menu', 'truck', 'order_header', 'order_detail']
CUSTOMER_TABLES = ['customer_loyalty']
TABLE_DICT = {
    "pos": {"schema": "RAW_POS", "tables": POS_TABLES},
    "customer": {"schema": "RAW_CUSTOMER", "tables": CUSTOMER_TABLES}
}



## =======================
## Functions:


# Schema detection
# Data Ingestion with COPY
# Snowflake Tables
def load_raw_table(session, tname=None, s3dir=None, year=None, schema=None):
    session.use_schema(schema)
    if year is None:
        location = "@external.frostbyte_raw_stage/{}/{}".format(s3dir, tname)
    else:
        print(f"\tLocation year {year}")
        location = "@external.frostbyte_raw_stage/{}/{}/year={}".format(s3dir, tname, year)

    # infer scehma using the parquet read option
    df = session.read.option("compression", "snappy") \
                            .parquet(location)
    df.copy_into_table("{}".format(tname))

    comment_text = '''{"origin":"sf_sit-is","name":"snowpark_101_de","version":{"major":1, "minor":0},"attributes":{"is_quickstart":1, "source":"sql"}}'''
    sql_command = f"""COMMENT ON TABLE {tname} IS '{comment_text}';"""
    session.sql(sql_command).collect()


# Warehouse elasticity
def load_all_raw_tables(session):
    _ = session.sql("ALTER WAREHOUSE HOL_WH SET WAREHOUSE_SIZE = XLARGE WAIT_FOR_COMPLETION = TRUE").collect()

    for s3dir, data in TABLE_DICT.items():
        tnames = data["tables"]
        schema = data["schema"]

        for tname in tnames:
            print(f"Loading {tname}")
            # Only load the first 3 years of data for the order tables
            if tname in ["order_hearder", "order_detail"]:
                for year in ["2019", "2020", "2021"]:
                    load_raw_table(session, tname=tname, s3dir=s3dir, year=year, schema=schema)
            else:
                load_raw_table(session, tname=tname, s3dir=s3dir, schema=schema)

    _ = session.sql("ALTER WAREHOUSE HOL_WH SET WAREHOUSE_SIZE = XSMALL").collect()


def validate_raw_tables(session):
    # check column names from the inferred schema
    for tname in POS_TABLES:
        print('{}: \n\t{}\n'.format(tname, session.table(f'RAW_POS.{tname}').columns))

    for tname in CUSTOMER_TABLES:
        print('{}: \n\t{}\n'.format(tname, session.table(f'RAW_CUSTOMER.{tname}').columns))

    

## Local debugging
if __name__ == "__main__":
    # connection = connector.connect(connection_name='dev')
    # session = snowpark.Session.builder.configs({'connection': connection}).create()
    
    #load_all_raw_tables(session)
    with Session.builder.getOrCreate() as session:
        validate_raw_tables(session)
    # session.close()