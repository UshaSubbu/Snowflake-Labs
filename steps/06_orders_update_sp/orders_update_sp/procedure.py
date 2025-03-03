

import time
from snowflake.snowpark import Session
import snowflake.snowpark.functions as F


def table_exists(session, schema='', name=''):
    exists = session.sql("""
                            SELECT EXISTS (
                                SELECT * FROM INFORMATION_SCHEMA.TABLES 
                                WHERE TABLE_SCHEMA = '{}' 
                                AND TABLE_NAME = '{}') AS TABLE_EXISTS""".format(schema, name)).collect()[0]['TABLE_EXISTS']


    return exists

def create_orders_table(session):
    _ = session.sql("CREATE TABLE HARMONIZED.ORDERS LIKE HARMONIZED.POS_FLATTENED_V").collect()
    _ = session.sql("ALTER TABLE HARMONIZED.ORDERS ADD COLUMN META_UPDATED_AT TIMESTAMP").collect()


def create_orders_stream(session):
    _ = session.sql("CREATE STREAM HARMONIZED.ORDERS_STREAM ON TABLE HARMONIZED.ORDERS").collect()

def merge_order_updates(session):

    _ = session.sql("ALTER WAREHOUSE HOL_WH SET WAREHOUSE_SIZE = XLARGE WAIT_FOR_COMPLETION = TRUE").collect()

    source = session.table("HARMONIZED.POS_FLATTENED_V_STREAM")
    target = session.table("HARMONIZED.ORDERS")

    cols_to_update = {c: source[c] for c in source.schema.names if "METADATA" not in c}
    metadata_col_to_update = {"META_UPDATED_AT": F.current_timestamp()}
    updates = {**cols_to_update, **metadata_col_to_update}

    # merge into DIM_CUSTOMER
    target.merge(source, target['ORDER_DETAIL_ID'] == source['ORDER_DETAIL_ID'], \
                        [F.when_matched().update(updates), F.when_not_matched().insert(updates)])
    

    _ = session.sql("ALTER WAREHOUSE HOL_WH SET WAREHOUSE_SIZE = XSMALL").collect()


def main(session: Session) -> str:
    """Create the ORDERS and ORDERS_STREAM stream if they don't exist"""

    if not table_exists(session, schema='HARMONIZED', name='ORDERS'):
        create_orders_table(session)
        create_orders_stream(session)

    # process data incrementally
    merge_order_updates(session)

    return "Successfully processed ORDERS"


# Local debugging
if __name__ == "__main__":
    with Session.builder.getOrCreate() as session:
        import sys
        if len(sys.argv) > 1:
            print(main(session, *sys.argv[1:]))
        else:
            print(main(session)) 
