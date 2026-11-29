from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from datetime import datetime
from packages.uk import uk_propertypal_extr as extractor
from packages._helpers.targets import apply_targets

# Locations come from the admin's ScrapeTarget rows, not from the dict in the
# extractor. apply_targets returns "db" when the snapshot was applied and
# "fallback" when it used the hardcoded dict - printed so a run says which.
# A ScrapeTarget value here is the propertypal place slug ("belfast",
# "lisburn", "londonderry") or a whole search URL; a new NI city is a new row
# and no code change.
TARGETS_SOURCE = apply_targets(extractor, "UK_PROPERTYPAL")

locations = extractor.settings.locations
fixed_start_date = datetime(2026, 11, 29)

dag_name = extractor.settings.prefix + ""
dag_name = dag_name.replace(" ", "_")
dag = DAG(
    dag_name,
    default_args={'start_date': fixed_start_date},
    schedule=extractor.settings.interval,
    tags=extractor.settings.tags,
    catchup=False,
    # One city at a time: Belfast alone is ~69 pages at one fetch every
    # DELAY_SECONDS, and propertypal should see one page at a time from us in
    # total rather than per city. It is weekly, so a slow run is fine.
    max_active_tasks=1,
)

for location_ENG in locations:
    location_var = location_ENG.replace(" ", "_")

    extractTask = PythonOperator(
        task_id=f'py_extract_data_{location_var}',
        python_callable=extractor.extract,
        op_kwargs={'location_ENG': location_ENG},
        dag=dag,
        retries=4,
        retry_exponential_backoff=True,
        pool=extractor.settings.extraction_pool,
    )

    transformTask = PythonOperator(
        task_id=f'py_transform_{location_var}',
        python_callable=extractor.transform,
        op_kwargs={'location_ENG': location_ENG},
        dag=dag,
        retries=2,
        pool=extractor.settings.maintenance_pool,
    )

    loadTask = PythonOperator(
        task_id=f'py_load_{location_var}',
        python_callable=extractor.load,
        op_kwargs={'location_ENG': location_ENG},
        dag=dag,
        retries=2,
        pool=extractor.settings.maintenance_pool,
    )

    extractTask >> transformTask >> loadTask
