
from datetime import datetime

from airflow.decorators import dag, task
from airflow.models import Variable
from kubernetes import client as k8s


@dag(
    dag_id="snowflake_to_oracle_customer",
    start_date=datetime(2026, 11, 24),
    schedule_interval=None,
    catchup=False,
    default_args={
        "executor_config": {
            "pod_override": k8s.V1Pod(
                metadata=k8s.V1ObjectMeta(
                    annotations={
                        "allowlist": "34.141.231.182, dmv11-scan.adeo.no:1521"
                    }
                ),
                spec=k8s.V1PodSpec(
                    containers=[
                        k8s.V1Container(name="base")
                    ]
                ),
            )
        }
    },
)
def snowflake_to_oracle_customer():

    @task
    def transfer_customer_data():

        import oracledb
        import snowflake.connector

        from felles_metoder.felles_metoder import oracle_secrets

        # --------------------------------------------------
        # 1. Snowflake configuration
        # --------------------------------------------------

        sf_config = Variable.get("conn_snowflake_wif", deserialize_json=True,)

        # --------------------------------------------------
        # 2. Fetch 100 rows from Snowflake
        # --------------------------------------------------

        query = """
            SELECT
                C_CUSTKEY,
                C_NAME,
                C_ADDRESS,
                C_NATIONKEY,
                C_PHONE,
                C_ACCTBAL,
                C_MKTSEGMENT,
                C_COMMENT
            FROM SNOWFLAKE_SAMPLE_DATA.TPCH_SF1.CUSTOMER
            LIMIT 100
        """

        with snowflake.connector.connect(
            account=sf_config["account"],
            user=sf_config["user"],
            authenticator="WORKLOAD_IDENTITY",
            workload_identity_provider="GCP",
            login_timeout=30,
            network_timeout=30,
        ) as sf_connection:

            with sf_connection.cursor() as sf_cursor:

                sf_cursor.execute(query, timeout=30)
                rows = sf_cursor.fetchall()

                print(f"Fetched {len(rows)} rows from Snowflake")

        if not rows:
            print("No rows found in Snowflake")
            return

        # --------------------------------------------------
        # 3. Oracle secrets and connection
        # --------------------------------------------------

        secrets = oracle_secrets()

        dsn_tns = oracledb.makedsn(
            secrets["host"],
            1521,
            service_name=secrets["service"],
        )

        oracle_user = secrets["user"] + "[dvh_fam_hm]"

        print("Oracle user:", repr(oracle_user))
        print("Oracle host:", secrets["host"])
        print("Oracle service:", secrets["service"])

        send_context_sql = """
            begin
                dbms_application_info.set_client_info(
                    client_info => 'Klient_info Familie-Airflow'
                );

                dbms_application_info.set_module(
                    module_name =>
                        'Kjører Team-familie Airflow applikasjon',
                    action_name =>
                        'Overfører Snowflake CUSTOMER til Oracle'
                );
            end;
        """

        with oracledb.connect(user=oracle_user, password=secrets["password"], dsn=dsn_tns) as connection:

            try:

                with connection.cursor() as cursor:

                    # --------------------------------------------------
                    # 4. Test Oracle connection
                    # --------------------------------------------------

                    cursor.execute("SELECT 1 FROM DUAL")

                    print("Oracle connection successful:", cursor.fetchone())

                    # --------------------------------------------------
                    # 5. Set Oracle application context
                    # --------------------------------------------------

                    cursor.execute(send_context_sql)

                    # --------------------------------------------------
                    # 6. Insert data into Oracle
                    # --------------------------------------------------

                    insert_sql = """
                        INSERT INTO SF_CUSTOMER_SAMPLE (
                            C_CUSTKEY,
                            C_NAME,
                            C_ADDRESS,
                            C_NATIONKEY,
                            C_PHONE,
                            C_ACCTBAL,
                            C_MKTSEGMENT,
                            C_COMMENT
                        )
                        VALUES (
                            :1,
                            :2,
                            :3,
                            :4,
                            :5,
                            :6,
                            :7,
                            :8
                        )
                    """

                    cursor.executemany(insert_sql, rows)

                    inserted_rows = cursor.rowcount

                    print(f"Inserted {inserted_rows} rows into Oracle")

                # --------------------------------------------------
                # 7. Commit transaction
                # --------------------------------------------------

                connection.commit()

                print("Oracle transaction committed successfully")

            except Exception:
                connection.rollback()
                print("Oracle transaction rolled back")

                raise

    transfer_customer_data()

snowflake_to_oracle_customer()
