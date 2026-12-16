from airflow.models import DAG, Variable
from airflow.utils.dates import datetime, timedelta
from operators.dbt_operator import create_dbt_operator
from operators.slack_operator import slack_info, slack_error
from airflow.decorators import task
from kubernetes import client
from dataverk_airflow import notebook_operator
from felles_metoder.felles_metoder import get_periode, get_siste_dag_i_forrige_maaned
from allowlists.allowlist import slack_allowlist, prod_oracle_conn_id, nb_api

miljo = Variable.get('miljo')

allowlist = prod_oracle_conn_id + nb_api

default_args = {
    'owner': 'Team-Familie', 
    'retries': 2, 
    'retry_delay': timedelta(minutes=1),
    'on_failure_callback': slack_error
    }

# Bygger parameter med logging, modeller og miljø
settings = Variable.get("bb_bidrag_variabler", deserialize_json=True)
v_periode_fom = settings["periode_fom"]
v_periode_tom = settings["periode_tom"]
v_max_vedtaksdato = settings["max_vedtaksdato"]
v_periode_type = settings["periode_type"]
v_gyldig_flagg = settings["gyldig_flagg"]

periode_fom, periode_tom, max_vedtaksdato, periode_type, gyldig_flagg  = None, None, None, None, None

# Hvis veriabel er tom, sett til standard verdi, ellers bruk verdien fra variabelen
periode_fom = get_periode() if v_periode_fom == '' else v_periode_fom
periode_tom = get_periode() if v_periode_tom == '' else v_periode_tom
max_vedtaksdato = get_siste_dag_i_forrige_maaned() if v_max_vedtaksdato == '' else v_max_vedtaksdato
periode_type = 'M' if v_periode_type == '' else v_periode_type
gyldig_flagg = 1 if v_gyldig_flagg == '' else v_gyldig_flagg

# Bygger parameter med logging, modeller og miljø
settings = Variable.get("dbt_bb_schema", deserialize_json=True)
v_branch = settings["branch"]
v_schema = settings["schema"]

with DAG(
    dag_id = 'bidrag_maanedsprosessering', 
    description = 'Automatiserer månedlig prosessering av bidragsdata ved å kjøre dbt-prosjektet bb_bidrag_maanedsprosessering og oppdatere relevante perioder i databasen.',
    default_args = default_args,
    start_date = datetime(2025, 9, 30), # start date for the dag
    schedule_interval = '0 0 1 * *' , #timedelta(days=1), schedule_interval='*/5 * * * *',
    catchup = False # makes only the latest non-triggered dag runs by airflow (avoid having all dags between start_date and current date running
) as dag:

    # @task(
    #     executor_config={
    #         "pod_override": client.V1Pod(
    #             metadata=client.V1ObjectMeta(annotations={"allowlist": ",".join(slack_allowlist)})
    #         )
    #     }
    # )
    # def notification_start():
    #     periode_status = f"perioden {periode_fom}" if periode_fom == periode_tom else f"periodene {periode_fom} til og med {periode_tom}" # Ønsker å gjøre meldingen mer lesbar ved én periode
    #     slack_info(
    #         message = f"Starter månedlig prosessering av bidrag for {periode_status}. Max vedtaksdato={max_vedtaksdato}, Gyldig flagg={gyldig_flagg} :rocket:"
    #     )

    # start_alert = notification_start()

    nb_valuta = notebook_operator(
    dag = dag,
    name = 'Henting_av_valuta_nb',
    repo = 'navikt/dvh-fam-notebooks',
    nb_path = 'BB/hent_valuta_nb.ipynb',
    allowlist=allowlist,
    branch = v_branch,
    resources=client.V1ResourceRequirements(
        requests={'memory': '4G'},
        limits={'memory': '4G'}),
    slack_channel = Variable.get('slack_error_channel'),
    requirements_path="requirements.txt",
    log_output=False
    )

    dbt_run_stonad_arena = create_dbt_operator(
        dag=dag,
        name="dbt-run_bidrag_maanedsprosessering",
        repo='navikt/dvh_fam_bb',
        script_path = 'airflow/dbt_run.py',
        branch=v_branch,
        dbt_command=f"""run --select BB_ord_maanedsprosessering.*  --vars '{{"periode_fom":{periode_fom}, "periode_tom":{periode_tom}, "max_vedtaksdato":{max_vedtaksdato}, "periode_type":{periode_type}, "gyldig_flagg":{gyldig_flagg}}}' """,
        allowlist=prod_oracle_conn_id, 
        db_schema=v_schema
    )

    # @task(
    #     executor_config={
    #         "pod_override": client.V1Pod(
    #             metadata=client.V1ObjectMeta(annotations={"allowlist": ",".join(slack_allowlist)})
    #         )
    #     }
    # )
    # def notification_end():
    #     slack_info(
    #         message = "Data er ferdig lastet! :tada: :tada:"
    #     )

    # slutt_alert = notification_end()
   
nb_valuta >> dbt_run_stonad_arena 
