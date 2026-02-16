import requests
import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql.types import *
from pyspark.sql.functions import col
from datetime import date,datetime, timedelta
from datetime import time as dt_time
import sempy.fabric as fabric
import pyspark.sql.functions as F
import concurrent.futures
import re
import time
from urllib.parse import quote
from concurrent.futures import ThreadPoolExecutor, as_completed
import xml.etree.ElementTree as ET
from pyspark.sql.utils import AnalysisException
from functools import reduce
from pyspark.sql.types import StructType
import json
from typing import Iterable, Generator, List, TypeVar

T = TypeVar("T")

def chunk_list(lst: List[T], chunk_size: int) -> Generator[List[T], None, None]:
    """
    Split a list into successive chunks of a given size.

    Parameters
    ----------
    lst : list
        The input list to split.
    chunk_size : int
        The maximum size of each chunk. Must be a positive integer.

    Yields
    ------
    list
        Consecutive sublists of `lst`, each with length up to `chunk_size`.

    Raises
    ------
    ValueError
        If `chunk_size` is less than or equal to 0.

    Examples
    --------
    >>> list(chunk_list([1, 2, 3, 4, 5], 2))
    [[1, 2], [3, 4], [5]]
    """
    if chunk_size <= 0:
        raise ValueError("chunk_size must be a positive integer")

    for i in range(0, len(lst), chunk_size):
        yield lst[i:i + chunk_size]

def get_max_deletion_date_per_table(df):
    """
    Compute the latest deletion timestamp per table, company and environment.

    This function aggregates a delete log DataFrame to retrieve the maximum
    `deletedDatetime` for each combination of:
    - tableID
    - company_key
    - environment
    - source_table

    Parameters
    ----------
    df : pyspark.sql.DataFrame
        The delete logs DataFrame (e.g. df_deletelogs_all).
        Expected columns:
            - tableID
            - company_key
            - environment
            - source_table
            - deletedDatetime

    Returns
    -------
    pyspark.sql.DataFrame
        A grouped DataFrame containing:
            - tableID
            - company_key
            - environment
            - source_table
            - max_deletedDatetime (maximum deletedDatetime per group)

        If the input DataFrame is None or has no columns, an empty
        DataFrame with the expected schema is returned.

    Notes
    -----
    The function assumes that `deletedDatetime` is of type TIMESTAMP.
    """

    """
    Returns a DataFrame with the latest deletedDatetime per table/company/environment.

    Parameters
    ----------
    df : pyspark.sql.DataFrame
        The delete logs DataFrame (df_deletelogs_all)

    Returns
    -------
    pyspark.sql.DataFrame
        Columns: tableName_clean, company_key, environment, max_deletedDatetime
    """

    if df is None or len(df.columns) == 0:
        # Return empty DataFrame with expected schema
        return spark.createDataFrame([], schema="""
            tableID DOUBLE,
            company_key STRING,
            environment STRING,
            max_deletedDatetime TIMESTAMP
            source_table STRING,

        """)

    df_max_deletion_dates = (
        df.groupBy(
            "tableID",
            "company_key",
            "environment",
            "source_table"
        )
        .agg(
            F.max("deletedDatetime").alias("max_deletedDatetime")
        )
    )

    return df_max_deletion_dates

def create_df_delete_logs():
    """
    Load and consolidate all delete log tables from the CONFIG_BC_LH schema.

    This function:
    - Retrieves all tables in CONFIG_BC_LH matching the pattern 'deleteLogs_%'
    - Reads each table into a Spark DataFrame
    - Enriches each DataFrame with metadata extracted from the table name
      (table_type, company_key, environment)
    - Adds a derived `LandingName` column based on the company_key
    - Unions all delete log tables into a single consolidated DataFrame

    Returns
    -------
    pyspark.sql.DataFrame
        A unified Spark DataFrame containing all delete log records
        with additional metadata columns:
            - source_table
            - table_type
            - company_key
            - environment
            - LandingName

        If no matching tables are found, an empty DataFrame with an empty
        schema is returned.

    Notes
    -----
    The function assumes that delete log tables follow the naming convention:
        deleteLogs_<company_key>_<environment>

    The LandingName mapping is hardcoded based on known company keys.
    """

    # Get all delete log tables
    tables_df = (
        spark.sql("SHOW TABLES IN CONFIG_BC_LH")
        .filter("tableName LIKE 'deleteLogs_%'")
    )
    dfs = []
    for row in tables_df.collect():
        table_name = row.tableName
        df = (
            spark.read
            .table(f"CONFIG_BC_LH.{table_name}")
            .withColumn("source_table", F.lit(table_name))

            # Split table name parts
            .withColumn("parts", F.split(F.col("source_table"), "_"))
            # Extract metadata
            .withColumn("table_type", F.col("parts").getItem(0))  # deletelogs
            .withColumn("company_key", F.col("parts").getItem(1))
            .withColumn("environment", F.col("parts").getItem(2))
            # Landing mapping
            .withColumn(
                "LandingName",
                F.when(F.col("company_key") == "CARBOBOIS", "LANDING_BC_LH_CARBOBOIS")
                 .when(F.col("company_key") == "ESSEGE", "LANDING_BC_LH_ESSEGE")
                 .when(F.col("company_key") == "GREENCHARCOALNAMIBIA", "LANDING_BC_LH_GREENCHARCOALNAMIBIA")
                 .when(F.col("company_key") == "LIGNEPLUS", "LANDING_BC_LH_LIGNEPLUS")
                 .when(F.col("company_key") == "TECNOAIRSYSTEM", "LANDING_BC_LH_TECNOAIRSYSTEM")
                 .otherwise("UNKNOWN")
            )
            .drop("parts")
        )
        dfs.append(df)
    # If tables exist → union all
    if dfs:
        df_deletelogs_all = reduce(
            lambda a, b: a.unionByName(b, allowMissingColumns=True),
            dfs
        )
    else:
        # Fully safe empty dataframe (no schema inference issue)
        df_deletelogs_all = spark.createDataFrame(
            spark.sparkContext.emptyRDD(),
            StructType([])
        )
    return df_deletelogs_all
  
def create_df_modify_logs():
    """
    Load and consolidate all modify log tables from the CONFIG_BC_LH schema.

    This function:
    - Retrieves all tables in CONFIG_BC_LH matching the pattern 'modifylogs_%'
    - Reads each table into a Spark DataFrame
    - Enriches each DataFrame with metadata extracted from the table name
      (table_type, company_key, environment)
    - Cleans the `tableName` column by removing spaces
    - Adds a derived `LandingName` column based on the company_key
    - Unions all modify log tables into a single consolidated DataFrame
      using schema-drift tolerant union (unionByName with allowMissingColumns=True)

    Returns
    -------
    pyspark.sql.DataFrame
        A unified Spark DataFrame containing all modify log records
        with additional metadata columns:
            - source_table
            - table_type
            - tableName_clean
            - company_key
            - environment
            - LandingName

        If no matching tables are found, an empty DataFrame is returned.

    Notes
    -----
    The function assumes that modify log tables follow the naming convention:
        modifylogs_<company_key>_<environment>

    The LandingName mapping is hardcoded based on known company keys.
    """
    tables_df = spark.sql(""" SHOW TABLES IN CONFIG_BC_LH """).filter("tableName LIKE 'modifylogs_%'") 
    dfs = []

    for row in tables_df.collect():
        table_name = row.tableName
        df = (
            spark.read
            .table(f"CONFIG_BC_LH.{table_name}")
            .withColumn("source_table", F.lit(table_name))
            # Split source_table by "_"
            .withColumn("parts", F.split(F.col("source_table"), "_"))
            # Extract columns from the array
            .withColumn("table_type", F.col("parts").getItem(0))      # modifylogs
            .withColumn("tableName_clean", F.regexp_replace(F.col("tableName"), " ", ""))
            .withColumn("company_key", F.col("parts").getItem(1))     # LIGNEPLUS
            .withColumn("environment", F.col("parts").getItem(2))     # Sandbox
            .withColumn( "LandingName", 
                F.when(F.col("company_key") == "CARBOBOIS", "LANDING_BC_LH_CARBOBOIS") 
                .when(F.col("company_key") == "ESSEGE", "LANDING_BC_LH_ESSEGE") 
                .when(F.col("company_key") == "GREENCHARCOALNAMIBIA", "LANDING_BC_LH_GREENCHARCOALNAMIBIA") 
                .when(F.col("company_key") == "LIGNEPLUS", "LANDING_BC_LH_LIGNEPLUS") 
                .when(F.col("company_key") == "TECNOAIRSYSTEM", "LANDING_BC_LH_TECNOAIRSYSTEM") 
                .otherwise("UNKNOWN")
            ).drop("parts")
        )
        dfs.append(df)

    # Union de tous les DataFrames (tolérant au schema drift)
    if dfs:
        df_modifylogs_all = reduce(
            lambda a, b: a.unionByName(b, allowMissingColumns=True),
            dfs
        )
    else:
        df_modifylogs_all = spark.createDataFrame([], schema=None)

    return df_modifylogs_all

def get_latest_monitored_activity(logs=False):
    """
    Retrieve the latest monitoring activity per table, company, and environment.

    This function queries the CONFIG_BC_LH.monitoring table and returns
    the most recent record (based on MAX(end_time)) for each combination of:
        - table_name
        - company_name
        - environment

    The behavior depends on the `logs` parameter:

    Parameters
    ----------
    logs : bool, default=False
        If True:
            Only tables related to delete and modify logs are considered
            (table_name LIKE 'deleteLogs_%' OR 'modifylogs_%').

        If False:
            All other tables are considered
            (excluding deleteLogs_% and modifylogs_%).

    Returns
    -------
    pyspark.sql.DataFrame
        A Spark DataFrame containing:
            - All columns from CONFIG_BC_LH.monitoring (latest record only)
            - company_name_without_space (company_name with spaces removed)

        One row per table_name, company_name, and environment
        corresponding to the most recent end_time.

    Notes
    -----
    The function relies on a Common Table Expression (CTE) to compute
    the latest end_time per group before joining back to the monitoring table.
    """
    if logs:
        df = spark.sql("""
        With LatestActivity as (
        SELECT 
             table_name
            ,company_name
            ,environment
            ,MAX(end_time) AS end_time
        FROM CONFIG_BC_LH.monitoring 
        WHERE table_name LIKE ('deleteLogs_%') 
        OR table_name LIKE ('modifylogs_%')
        GROUP BY table_name,company_name,environment
        )
        SELECT M.*
        ,REPLACE(M.company_name," ","")  AS company_name_without_space
        FROM CONFIG_BC_LH.monitoring M
        INNER JOIN LatestActivity L
        ON L.table_name=M.table_name
        AND L.company_name=M.company_name
        AND L.end_time=M.end_time
        """)        
    else:
        df = spark.sql("""
        With LatestActivity as (
        SELECT 
             table_name
            ,company_name
            ,environment
            ,MAX(end_time) AS end_time
        FROM CONFIG_BC_LH.monitoring 
        WHERE table_name NOT LIKE ('deleteLogs_%') 
        AND table_name NOT LIKE ('modifylogs_%')
        GROUP BY table_name,company_name,environment
        )
        SELECT M.*
        ,REPLACE(M.company_name," ","")  AS company_name_without_space
        FROM CONFIG_BC_LH.monitoring M
        INNER JOIN LatestActivity L
        ON L.table_name=M.table_name
        AND L.company_name=M.company_name
        AND L.end_time=M.end_time
        """)
    return df

def get_table_count_in_lakehouse(lakehouse: str) -> int:
    """
    Count the number of tables in a given Lakehouse schema.

    Parameters
    ----------
    lakehouse : str
        The name of the Lakehouse schema to inspect.

    Returns
    -------
    int
        The total number of tables found in the specified Lakehouse
        using the `SHOW TABLES` command.

    Notes
    -----
    This function executes a Spark SQL query:
        SHOW TABLES IN <lakehouse>

    The result is counted on the driver using `.count()`.
    """
    tables_df = spark.sql(f"""
        SHOW TABLES IN {lakehouse}
    """)
    
    return tables_df.count()
    
def create_activities_dictionary(df_input):
    """
    Convert a Spark DataFrame into a list of activity dictionaries.

    Each row of the input DataFrame is transformed into a dictionary
    representing a staging activity configuration. The resulting structure
    is typically used for orchestrating dynamic pipeline or notebook executions.

    Parameters
    ----------
    df_input : pyspark.sql.DataFrame
        The Spark DataFrame to transform. Each row is expected to contain
        at least:
            - table_name
            - company_name
        Additional columns are passed as activity arguments.

    Returns
    -------
    list of dict
        A list of dictionaries, one per row, with the following structure:
            - name : str
                Generated activity name
            - path : str
                Target execution path (hardcoded)
            - timeoutPerCellInSeconds : int
                Timeout configuration (1 hour)
            - args : dict
                All original row fields passed as arguments

    Notes
    -----
    The DataFrame is collected to the driver using `.collect()`,
    which may not be suitable for very large datasets.
    """

    rows = df_input.collect()  # collecte côté driver
    activities = []

    for row in rows:
        row_dict = row.asDict()
        activities.append({
            "name": f"Stage {row_dict.get('table_name', 'unknown')} from {row_dict.get('company_name', 'unknown')}",
            "path": "perform_staging_BC_monitored",
            "timeoutPerCellInSeconds": 60*60,
            "args": {**row_dict}  # tous les champs de la ligne en arguments
        })
    
    return activities

def get_lakehouse_abfss(lakehouse_name):
    """
    Retrieve the ABFSS path of a specified Lakehouse in the current Fabric workspace.

    This function:
    - Retrieves the ID of the current workspace where the notebook is running
    - Calls the Fabric Lakehouse API
    - Extracts and returns the ABFSS path of the specified Lakehouse

    Parameters
    ----------
    lakehouse_name : str
        The name of the target Lakehouse.

    Returns
    -------
    str
        The full ABFSS path of the Lakehouse, typically used for
        reading from or writing to the Lakehouse storage.

    Notes
    -----
    The function relies on:
        - fabric.get_notebook_workspace_id()
        - mssparkutils.lakehouse.get()

    It assumes that the specified Lakehouse exists in the current workspace
    and that the caller has sufficient permissions to access it.
    """
    # Récupère l'ID du workspace actuel dans lequel s'exécute le notebook
    current_workspace_id = fabric.get_notebook_workspace_id()  

    # Appelle l'API Fabric pour obtenir les propriétés du lakehouse spécifié,
    # en ciblant le bon workspace
    abfss = mssparkutils.lakehouse.get(
        name=lakehouse_name,               # Nom du lakehouse cible
        workspaceId=current_workspace_id  # ID du workspace actuel
    )['properties']['abfsPath']           # Extrait le chemin ABFSS du lakehouse

    # Retourne le chemin ABFSS complet (utilisé pour lire/écrire dans le lakehouse)
    return abfss

def read_config_api_webservice( lakehouse: str = "CONFIG_BC_LH",
                                config_table_name: str = "config_api_webservice",
                                load_type: str = "Full"   # "Full" | "Upsert"
                              ):
    """
    Load and filter the API webservice configuration table from a Lakehouse.

    This function reads a Delta configuration table from the specified
    Lakehouse and applies a loading strategy based on the `load_type`
    parameter.

    Parameters
    ----------
    lakehouse : str, default="CONFIG_BC_LH"
        Name of the Lakehouse containing the configuration table.

    config_table_name : str, default="config_api_webservice"
        Name of the Delta table storing API webservice configuration.

    load_type : str, default="Full"
        Loading strategy to apply. Supported values:

        - "Full":
            Returns all enabled configuration records.

        - "Upsert":
            Currently behaves the same as "Full".
            (Upsert logic not yet implemented due to delete log constraints.)

        - "full_load_for_changes":
            Returns only configuration entries where:
                - No previous monitored activity exists, OR
                - A modification occurred after the last monitored activity, OR
                - A deletion occurred after the last monitored activity.

    Returns
    -------
    pyspark.sql.DataFrame
        A Spark DataFrame containing filtered configuration records.
        For "full_load_for_changes", additional columns may include:
            - max_deletedDatetime
            - lastModifyDatetime

    Raises
    ------
    ValueError
        If `load_type` is not a supported value.

    Notes
    -----
    - Only rows where `enabled = true` are considered.
    - The function relies on:
        - get_lakehouse_abfss
        - get_latest_monitored_activity
        - create_df_modify_logs
        - create_df_delete_logs
        - get_max_deletion_date_per_table
    - Data is read using the Delta format from the Lakehouse ABFSS path.
    """

    config_lh_abfss = get_lakehouse_abfss(lakehouse)
    source_table_abfss = f"{config_lh_abfss}/Tables/{config_table_name}"
    df_config = (
        spark.read
        .format("delta")
        .load(source_table_abfss)
        .filter("enabled = true")

    )
    # ---------- LOAD STRATEGY ----------
    if load_type.lower() == "full":
        return df_config

    if load_type.lower() == "Upsert": #for now impossible to do upsert because of delete logs. 
        return df_config

    elif load_type.lower() == "full_load_for_changes":
        df_last_stage = get_latest_monitored_activity(logs=False)
        df_modifylogs = create_df_modify_logs() 
        df_deletelogs=get_max_deletion_date_per_table(create_df_delete_logs())

        # --- Join on table_name and filter only modified tables ---
        df_joined = (
            df_config.alias("cfg")
            .join(
                df_modifylogs.alias("ml"),
                (F.col("cfg.table_ID") == F.col("ml.tableID")) &
                (F.col("cfg.environment_name") == F.col("ml.environment")) &
                (F.col("cfg.landing_name") == F.col("ml.LandingName")),
                "left"
            )
            .join(
                df_last_stage.alias("ls"),
                (F.col("cfg.table_name") == F.col("ls.table_name")) &
                (F.col("cfg.environment_name") == F.col("ls.environment")) &
                (F.col("cfg.company_name") == F.col("ls.company_name")),
                "left"
            )
            .join(
                df_deletelogs.alias("dl"),
                (F.col("cfg.table_ID") == F.col("dl.tableID")) &
                (F.col("cfg.environment_name") == F.col("dl.environment")) &
                (F.col("cfg.company_name") == F.col("dl.company_key")),
                "left"                
            )
        )

        df_config = (
            df_joined
                .filter(
                    (F.col("ls.end_time").isNull()) |
                    (F.col("ml.lastModifyDatetime") > F.col("ls.end_time")) |
                    (F.col("dl.max_deletedDatetime") > F.col("ls.end_time"))
                )  # ← CLOSE FILTER HERE
                .select(
                    "cfg.*",
                    "dl.max_deletedDatetime",
                    "ml.lastModifyDatetime"
                )
        )
        return df_config

    else:
        raise ValueError(f"Unknown load_type: {load_type}")

def log_monitoring_activity(lakehouse="CONFIG_BC_LH"):
    """
    Log the current notebook activity into the monitoring_activity table in the Lakehouse.

    This function records the notebook's activity ID and the current timestamp,
    and appends it as a new row in the Delta table `monitoring_activity`.

    Parameters
    ----------
    lakehouse : str, default="CONFIG_BC_LH"
        Name of the Lakehouse where the monitoring table is stored.

    Returns
    -------
    pyspark.sql.DataFrame
        A Spark DataFrame containing the logged activity with columns:
            - activityId : str
            - time : timestamp

    Notes
    -----
    - The activity ID is retrieved from `notebookutils.runtime.context["activityId"]`.
    - The timestamp is generated using `datetime.now()`.
    - Data is written in append mode to ensure existing monitoring records are preserved.
    - The table is stored in Delta format under:
        <lakehouse ABFSS path>/Tables/monitoring_activity
    """

    config_lh_abfss=get_lakehouse_abfss(lakehouse)
    df_monitoring = {
        "activityId": notebookutils.runtime.context["activityId"],
        "time": datetime.now()
    }
    monitoring_schema = StructType([
            StructField("activityId", StringType(), True),
            StructField("time", TimestampType(), True),
    ])  
    df = spark.createDataFrame([df_monitoring], schema=monitoring_schema)   
    (
            df
            .write
            .format("delta")
            .mode("append")
            .save(config_lh_abfss + "/Tables/" + "monitoring_activity")
    )
    return df

def is_daytime(start_hour: int, end_hour: int) -> bool:
    """
    Determine whether the current time falls within a specified hour interval.

    Parameters
    ----------
    start_hour : int
        The starting hour of the interval (0–23, inclusive).

    end_hour : int
        The ending hour of the interval (0–23, inclusive).

    Returns
    -------
    bool
        True if the current local time is within the interval [start_hour, end_hour].
        False otherwise.

    Notes
    -----
    - Supports intervals that cross midnight. For example:
        - is_daytime(20, 8) returns True if the current time is between 20:00 and 08:00.
        - is_daytime(8, 20) returns True if the current time is between 08:00 and 20:00.
    - Minutes and seconds are assumed to be zero at interval boundaries.
    """
    now = datetime.now().time()
    start_time = dt_time(start_hour, 0, 0)
    end_time = dt_time(end_hour, 0, 0)

    # Case where the interval does NOT cross midnight (e.g. 08 → 20)
    if start_time <= end_time:
        return start_time <= now <= end_time

    # Case where the interval crosses midnight (e.g. 20 → 08)
    return now >= start_time or now <= end_time

def years_calculation(Comparison_year=2020):
    """
    Calculate the number of years elapsed since a given comparison year.

    Parameters
    ----------
    Comparison_year : int, default=2020
        The year from which to calculate the elapsed time.

    Returns
    -------
    tuple
        A tuple containing:
            - current_year : int
                The current calendar year.
            - number_of_years : int
                The number of years elapsed since `Comparison_year`.
            - years_calculation_str : str
                A human-readable string summarizing the calculation.

    Notes
    -----
    - The function uses the current system year obtained from `datetime.now().year`.
    - Example:
        >>> years_calculation(2015)
        (2026, 11, 'Current year: 2026, number of years since 2015: 11')
    """

    current_year = datetime.now().year
    # Calcule le nombre d'années écoulées depuis Comparaision_year
    number_of_years = current_year - Comparison_year
    years_calculation_str=f'Current year: {current_year}, number of years since {Comparison_year}: {number_of_years}'
    return current_year,number_of_years,years_calculation_str

def build_base_url(config: dict, env: str, resource: str = "modifylogs") -> str:
    """
    Dynamically construct the base URL for a Business Central API endpoint.

    Parameters
    ----------
    config : dict
        The company configuration dictionary, expected to contain:
            - 'environments' : mapping of environment names (e.g., 'sandbox', 'production')
            - 'company_id' : the ID of the company
    env : str
        The target environment ('sandbox' or 'production').
    resource : str, default="modifylogs"
        The API resource name (e.g., 'modifylogs', 'deleteLogs').

    Returns
    -------
    str
        The complete URL for the specified Business Central API endpoint.

    Notes
    -----
    - The URL is built following the format:
      https://api.businesscentral.dynamics.com/v2.0/<tenant_id>/<environment>/api/delaware/fabric/v1.0/companies(<company_id>)/<resource>
    - This function assumes that `config` contains valid keys for the given environment.
    """

    environment_name = config["environments"][env]
    company_id = config["company_id"]

    return (
        f"https://api.businesscentral.dynamics.com/v2.0/"
        f"8012006e-2636-41eb-96f1-7c4a89d15c0d/"
        f"{environment_name}/"
        f"api/delaware/fabric/v1.0/"
        f"companies({company_id})/"
        f"{resource}"
    )

def fetch_and_log(api_url, headers):
    """
    Perform a GET request to the specified API URL and log timing and response size.

    Parameters
    ----------
    api_url : str
        The full URL of the API endpoint to fetch.
    headers : dict
        HTTP headers to include in the request.

    Returns
    -------
    dict or requests.Response
        The parsed JSON content of the response if possible; otherwise, the raw
        `requests.Response` object.

    Notes
    -----
    - The request has a timeout of 50 minutes (3000 seconds).
    - An HTTP error (status code 4xx or 5xx) will raise an exception via `raise_for_status()`.
    - Logs the duration of the request and the size of the response in kilobytes.
    - The function attempts to parse the response as JSON; if parsing fails,
      the raw response object is returned.
    """
    #print(f"📡 Fetching: {api_url}")
    start = time.time()  # Démarre le chrono
    # Effectue l'appel GET avec un timeout de 50 minutes
    response = requests.get(api_url, headers=headers, timeout=60*50)

    duration = time.time() - start  # Temps de réponse de l'API

    # Déclenche une exception si le code de retour HTTP est une erreur (ex: 4xx ou 5xx)
    response.raise_for_status()

    # Calcule la taille de la réponse en kilo-octets
    size_kb = len(response.content) / 1024

    # Log détaillé avec taille, durée et timestamp de la requête
    from datetime import datetime
    #print(f"✅ Received {size_kb:.2f} KB in {duration:.2f} seconds using {api_url} at {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")

    # Retourne le corps JSON de la réponse
    try:
        return response.json()
    except ValueError:
        return response

def normalize_record_types(records):
    """
    Normalize data types in a list of dictionaries by converting integers to floats.

    Parameters
    ----------
    records : list of dict
        A list of dictionaries representing records, where each key-value pair
        may contain values of various types.

    Returns
    -------
    list of dict
        The same list of dictionaries with all integer values converted to floats.

    Notes
    -----
    - Useful for ensuring type consistency, e.g., when combining data with
      Spark DataFrames or other systems that expect float types.
    - Only values of type `int` are converted; other types are left unchanged.
    """

    for record in records:  # Parcours chaque dictionnaire (record) dans la liste
        for key, value in record.items():  # Parcours chaque paire clé-valeur dans le record
            # Si la valeur est un entier (int), elle est convertie en flottant (float)
            # Utile pour uniformiser les types (ex : cohérence avec des colonnes de type float)
            if isinstance(value, int):
                record[key] = float(value)
    return records  # Renvoie la liste modifiée avec les types normalisés

def drop_odata_columns(df):
    """
    Remove all columns from a Spark DataFrame whose names contain '@odata'.

    Parameters
    ----------
    df : pyspark.sql.DataFrame
        The input Spark DataFrame potentially containing '@odata' columns.

    Returns
    -------
    pyspark.sql.DataFrame
        A new DataFrame with all '@odata' columns removed.

    Notes
    -----
    - Only columns whose names include the substring '@odata' are dropped.
    - The original DataFrame is not modified; a new DataFrame is returned.
    """

    # Crée une liste des colonnes dont le nom contient '@odata'
    columns_to_drop = [col for col in df.columns if "@odata" in col]

    # Supprime ces colonnes du DataFrame
    df_dropped = df.drop(*columns_to_drop)

    # Retourne le DataFrame nettoyé
    return df_dropped

def create_empty_dict_from_schema(schema_list):
    """
    Create an empty dictionary with keys derived from a schema list.

    Parameters
    ----------
    schema_list : list of dict
        A list of dictionaries representing a schema, where each dictionary
        contains at least a 'Name' key.

    Returns
    -------
    dict
        A dictionary with keys from `entry['Name']` of each schema entry
        and all values initialized to None.

    Notes
    -----
    - Useful for initializing records or rows before populating them with actual data.
    - Assumes that every entry in `schema_list` has a 'Name' key.
    """
    return {entry['Name']: None for entry in schema_list}

def create_empty_spark_dataframe_from_list(schema_list):
    """
    Create an empty Spark DataFrame based on a provided schema list.

    Parameters
    ----------
    schema_list : list of dict
        A list of dictionaries representing a schema, where each dictionary
        should contain:
            - 'Name' : str, the column name
            - 'Type' : str, the Edm type (e.g., 'Edm.Int32', 'Edm.Decimal',
                       'Edm.String', 'Edm.Date', 'Edm.Boolean')

    Returns
    -------
    pyspark.sql.DataFrame
        An empty Spark DataFrame with columns and types corresponding
        to the provided schema.

    Notes
    -----
    - Edm types are mapped to Spark SQL types as follows:
        - 'Edm.Int32' -> IntegerType
        - 'Edm.Decimal' -> FloatType
        - 'Edm.String' -> StringType
        - 'Edm.Date' -> DateType
        - 'Edm.Boolean' -> BooleanType
        - Any unrecognized type defaults to StringType
    - The function initializes a Spark session if one does not exist.
    - The resulting DataFrame contains no rows (empty RDD).
    """
    # Map Edm types to Spark SQL types
    type_mapping = {
        'Edm.Int32': IntegerType(),
        'Edm.Decimal': FloatType(),
        'Edm.String': StringType(),
        'Edm.Date': DateType(),
        "Edm.Boolean": BooleanType()
    }

    # Build the Spark schema
    fields = [
        StructField(entry['Name'], type_mapping.get(entry['Type'], StringType()), True)
        for entry in schema_list
    ]
    schema = StructType(fields)

    # Initialize Spark session
    spark = SparkSession.builder.appName("CreateEmptySparkDF").getOrCreate()

    # Create empty RDD and DataFrame
    empty_rdd = spark.sparkContext.emptyRDD()
    spark_df = spark.createDataFrame(empty_rdd, schema)

    return spark_df

def extract_entity_schema_from_string(metadata_xml_str, entity_name):
    """
    Extract the schema (properties) of an OData entity from a metadata XML string.

    Parameters
    ----------
    metadata_xml_str : str
        A string containing the OData metadata XML.
    entity_name : str
        The name of the EntityType to extract.

    Returns
    -------
    list of dict
        A list of dictionaries, each representing a property of the entity with keys:
            - 'Name' : str, the property name
            - 'Type' : str, the OData type (e.g., 'Edm.String', 'Edm.Int32')

        Returns an empty list if the specified EntityType is not found.

    Notes
    -----
    - The function uses XML namespaces according to the OData standard:
        - 'edmx' : http://docs.oasis-open.org/odata/ns/edmx
        - 'edm'  : http://docs.oasis-open.org/odata/ns/edm
    - Only direct properties of the EntityType are extracted; navigation properties
      or complex types are not included.
    - Prints a warning message if the entity is not found.
    """
    # Define namespaces used in the metadata XML
    namespaces = {
        'edmx': 'http://docs.oasis-open.org/odata/ns/edmx',
        'edm': 'http://docs.oasis-open.org/odata/ns/edm'
    }

    # Parse the XML string
    root = ET.fromstring(metadata_xml_str)

    # Find the EntityType with the given name
    entity_type = root.find(f".//edm:EntityType[@Name='{entity_name}']", namespaces)

    if entity_type is None:
        print(f"❌ EntityType '{entity_name}' not found.")
        return []

    # Extract properties
    properties = []
    for prop in entity_type.findall('edm:Property', namespaces):
        properties.append({
            'Name': prop.get('Name'),
            'Type': prop.get('Type')
        })

    return properties

def get_api_date(url):
    """
    Fetch data from a Business Central OData API endpoint and return a Spark DataFrame.

    This function handles:
    - Authentication via Bearer token
    - Pagination using '@odata.nextLink'
    - Optional partitioning to return raw records as a list
    - Normalization of integer types to float
    - Creation of a Spark DataFrame from the fetched records
    - Handling of empty datasets by generating an empty DataFrame with schema

    Parameters
    ----------
    url : str
        The OData API endpoint URL to fetch data from.

    Returns
    -------
    pyspark.sql.DataFrame or list
        - A Spark DataFrame containing the API data with normalized types.
        - If partitioning is enabled (`use_partitioning=True`), returns a list of records instead.

    Raises
    ------
    ValueError, AnalysisException
        If fetching or DataFrame creation fails for reasons other than an empty dataset.

    Notes
    -----
    - Relies on the global variables:
        - `access_token` for authentication
        - `use_partitioning` to control return type
        - `environment_name` and `table_name` for schema fallback
    - Uses helper functions:
        - `fetch_and_log` for HTTP requests
        - `normalize_record_types` for type consistency
        - `extract_entity_schema_from_string` and `create_empty_spark_dataframe_from_list`
          to handle empty responses
    - Handles OData pagination automatically and aggregates all records.
    """

    headers = {
        "Authorization": f"Bearer {access_token}",
        "Content-Type": "application/json"
    }

    # Liste pour stocker tous les enregistrements récupérés
    all_records = []

    print(url)

    try:

        # Requête initiale à l'URL fournie (sans $top ou pagination)
        json_data = fetch_and_log(url,headers)

        # Extrait les enregistrements du champ "value" (s'il existe) et les ajoute à la liste
        all_records.extend(json_data.get("value", []))

        # Boucle de pagination tant que @odata.nextLink est présent dans la réponse
        while '@odata.nextLink' in json_data:
            next_link = json_data['@odata.nextLink']
            json_data = fetch_and_log(next_link, headers)
            all_records.extend(json_data.get("value", []))

        # Si partitionnement activé, renvoie directement les enregistrements (sous forme de liste)
        if use_partitioning:
            return all_records

        # Normalise les types de données (ex: int → float) avant création du DataFrame
        normalized_records = normalize_record_types(all_records)

        # Crée un DataFrame Spark à partir des enregistrements normalisés
        df = spark.createDataFrame(normalized_records)

    except (ValueError, AnalysisException) as e:
        if "CANNOT_INFER_EMPTY_SCHEMA" in str(e) or "Empty dataset" in str(e):
            metadata_url = f"https://api.businesscentral.dynamics.com/v2.0/8012006e-2636-41eb-96f1-7c4a89d15c0d/{environment_name}/ODataV4/$metadata"
            xml_metadata = fetch_and_log(metadata_url,headers).text
            schema_list = extract_entity_schema_from_string(xml_metadata, table_name)
            empty_df = create_empty_spark_dataframe_from_list(schema_list)

            return(empty_df)
        else:
            raise # Re-raise other exceptions
    # Retourne le DataFrame final
    return df

def Get_Token():
    """
    Retrieve an OAuth 2.0 access token for Microsoft Business Central.

    This function performs a client credentials flow against the Microsoft
    identity platform (Entra / Azure AD) to obtain an access token for API calls.

    Returns
    -------
    str
        A Bearer access token that can be used in HTTP Authorization headers.

    Raises
    ------
    Exception
        If the authentication request fails (i.e., the HTTP status code is not 200).

    Notes
    -----
    - Uses the following fixed parameters:
        - tenant_id: The Azure tenant ID
        - client_id: The Application (client) ID from App registrations
        - client_secret: The client secret associated with the app
        - scope: https://api.businesscentral.dynamics.com/.default
    - The token is retrieved by sending a POST request to:
        https://login.microsoftonline.com/<tenant_id>/oauth2/v2.0/token
    - Prints a confirmation message when the token is successfully retrieved.
    """
    tenant_id = "8012006e-2636-41eb-96f1-7c4a89d15c0d" 

    #This is the Application (client) ID from the Entra App registrations overview page.
    app_name = ""
    client_id = "e466ee08-daf6-4281-a42f-80f0476422c3" 
    client_secret = "DuZ8Q~pd4RX1kJXTjTwhsPNn.2ETsDrn3-skWaCt" 

    token_url = f"https://login.microsoftonline.com/{tenant_id}/oauth2/v2.0/token"

    token_params = {
        "grant_type": "client_credentials",
        "client_id": client_id,
        "client_secret": client_secret,
        "scope": "https://api.businesscentral.dynamics.com/.default"
    }

    # 🔐 Récupération du token OAuth 2.0

    response = requests.post(token_url, data=token_params)

    if response.status_code != 200:
        raise Exception(f"❌ Authentification échouée : {response.text}")

    access_token = response.json().get("access_token")
    print("✅ Token récupéré.")

    return access_token

def write_df_to_target(df, abfss, table_name):
    """
    Write a Spark DataFrame to a Delta Lake table on ABFSS (Azure Data Lake Storage).

    Parameters
    ----------
    df : pyspark.sql.DataFrame
        The Spark DataFrame to write.
    abfss : str
        The ABFSS path of the target Lakehouse storage (e.g., from `get_lakehouse_abfss`).
    table_name : str
        The name of the target table/directory under the ABFSS path.

    Returns
    -------
    None
        The function writes the DataFrame to the specified location; no value is returned.

    Notes
    -----
    - Writes the DataFrame in Delta Lake format.
    - Uses "overwrite" mode, which replaces any existing data in the target path.
    - The `overwriteSchema` option allows the schema to be updated if it differs.
    - Ensure caution in production environments, as existing data will be completely replaced.
    - Target path format: <abfss>/Tables/<table_name>
    """
    # Écriture du DataFrame Spark dans un dossier Delta Lake sur le stockage ABFSS (Azure)
    (
        df
        .write
        .mode("overwrite")                    # Écrase complètement le contenu existant (attention en prod)
        .format("delta")                      # Spécifie le format Delta Lake
        .option("overwriteSchema", "true")    # Autorise l'écrasement du schéma si nécessaire
        .save(f"{abfss}/Tables/{table_name}") # Définit le chemin cible d’écriture (construit dynamiquement)
    )

def get_lakehouse_abfss(lakehouse_name):
    """
    Retrieve the ABFSS (Azure Blob File System) path of a specified Lakehouse in Fabric.

    Parameters
    ----------
    lakehouse_name : str
        The name of the target Lakehouse.

    Returns
    -------
    str
        The full ABFSS path of the Lakehouse, used for reading from or writing to
        its storage.

    Notes
    -----
    - The function obtains the current notebook's workspace ID using `fabric.get_notebook_workspace_id()`.
    - Uses `mssparkutils.lakehouse.get()` to fetch Lakehouse properties from Fabric.
    - Extracts the 'abfsPath' property, which provides the storage location in ABFSS.
    - Assumes that the specified Lakehouse exists in the current workspace and that
      the user has access permissions.
    """
    # Récupère l'ID du workspace actuel dans lequel s'exécute le notebook
    current_workspace_id = fabric.get_notebook_workspace_id()  

    # Appelle l'API Fabric pour obtenir les propriétés du lakehouse spécifié,
    # en ciblant le bon workspace
    abfss = mssparkutils.lakehouse.get(
        name=lakehouse_name,               # Nom du lakehouse cible
        workspaceId=current_workspace_id  # ID du workspace actuel
    )['properties']['abfsPath']           # Extrait le chemin ABFSS du lakehouse

    # Retourne le chemin ABFSS complet (utilisé pour lire/écrire dans le lakehouse)
    return abfss

def generate_monthly_date_filters(partition_col, number_of_years):
    """
    Generate monthly date filters for a partition column over a given number of years.

    Parameters
    ----------
    partition_col : str
        The name of the column to apply the date filters on.
    number_of_years : int
        The number of past years to cover for generating monthly filters.

    Returns
    -------
    list of str
        A list of string filters in the format:
            "<partition_col> ge YYYY-MM-DD and <partition_col> lt YYYY-MM-DD"
        representing each month from the oldest date to the beginning of the current month.
        An additional filter is added for all dates earlier than the oldest covered month.

    Notes
    -----
    - The function generates filters starting from January of the oldest year
      (current year minus `number_of_years` plus 1) up to the first day of the
      current month.
    - Useful for incremental or partitioned data extraction in Spark or APIs.
    - Dates are formatted as "YYYY-MM-DD".
    """
    # Récupère la date actuelle
    current_date = datetime.today()

    # Initialise une liste pour stocker les filtres mensuels
    filters = []

    # Calcule la date de début pour le mois le plus ancien à couvrir
    oldest_year = current_date.year - number_of_years + 1
    oldest_date = datetime(oldest_year, 1, 1)

    # Génère des filtres mensuels depuis oldest_date jusqu'au début du mois courant
    date_pointer = oldest_date
    while date_pointer < current_date.replace(day=1):
        start = date_pointer.strftime("%Y-%m-%d")  # Début du mois courant
        # Passe au premier jour du mois suivant
        next_month = (date_pointer.replace(day=28) + timedelta(days=4)).replace(day=1)
        end = next_month.strftime("%Y-%m-%d")      # Début du mois suivant

        # Ajoute un filtre au format : partition_col ge YYYY-MM-DD and partition_col lt YYYY-MM-DD
        filters.append(f"{partition_col} ge {start} and {partition_col} lt {end}")

        # Avance d’un mois
        date_pointer = next_month

    # Ajoute un filtre pour les dates antérieures à la période couverte
    filters.append(f"{partition_col} lt {oldest_date.strftime('%Y-%m-%d')}")

    # Retourne la liste complète des filtres
    return filters

def generate_weekly_date_filters(partition_col, number_of_years):
    """
    Generate weekly date filters for a partition column over a given number of years.

    Parameters
    ----------
    partition_col : str
        The name of the column to apply the date filters on.
    number_of_years : int
        The number of past years to cover for generating weekly filters.

    Returns
    -------
    list of str
        A list of string filters in the format:
            "<partition_col> ge YYYY-MM-DD and <partition_col> lt YYYY-MM-DD"
        representing consecutive 7-day intervals from the start date
        (current date minus `number_of_years`) up to today.

    Notes
    -----
    - Useful for incremental or partitioned data extraction in Spark or APIs.
    - The function generates filters for full weeks (7-day periods).
    - Dates are formatted as ISO strings "YYYY-MM-DD".
    """
    filters = []

    end_date = date.today()
    start_date = end_date.replace(year=end_date.year - number_of_years)

    current = start_date

    while current < end_date:
        next_week = current + timedelta(days=7)

        filt = (
            f"{partition_col} ge {current.isoformat()} "
            f"and {partition_col} lt {next_week.isoformat()}"
        )
        filters.append(filt)

        current = next_week

    return filters

def generate_filtered_urls(base_url, partition_col, number_of_years, partition_granularity=None):
    """
    Generate a list of OData URLs with date filters applied for incremental data extraction.

    Parameters
    ----------
    base_url : str
        The base URL of the OData API endpoint.
    partition_col : str
        The name of the date/partition column to filter on.
    number_of_years : int
        The number of past years to cover for generating the filters.
    partition_granularity : str, optional
        The granularity of the partitioning, either:
            - 'week' : generate weekly filters
            - None or other : generate monthly filters
        Default is None.

    Returns
    -------
    list of str
        A list of URLs with `$filter` query parameters appended, where each URL
        corresponds to a specific week or month interval.
        Filters are URL-encoded for safe inclusion in the query string.

    Notes
    -----
    - Uses `generate_weekly_date_filters` or `generate_monthly_date_filters`
      depending on `partition_granularity`.
    - Each filter is formatted as:
        "<partition_col> ge YYYY-MM-DD and <partition_col> lt YYYY-MM-DD"
      and properly URL-encoded using `urllib.parse.quote`.
    - Useful for iterating over time-partitioned API endpoints in OData.
    """
    # Génère une liste de filtres mensuels basés sur la colonne de partition et la période demandée
    if partition_granularity=='week':
        filters = generate_weekly_date_filters(partition_col, number_of_years)
    else:
        filters = generate_monthly_date_filters(partition_col, number_of_years)

    # Construit une liste d'URLs filtrées, en encodant correctement chaque filtre pour l'intégrer dans une URL OData
    return [
        f"{base_url}?$filter={quote(filt)}"  # Utilise urllib.parse.quote pour encoder les caractères spéciaux
        for filt in filters
    ]

def write_monitoring_dict_to_lakehouse(monitoring_dict):
    """
    Write a single monitoring record (dictionary) to the Delta Lake monitoring table in the Lakehouse.

    Parameters
    ----------
    monitoring_dict : dict
        A dictionary containing monitoring information with keys:
            - table_name : str
            - company_name : str
            - currentRunId : str
            - activityId : str
            - record_count : int or None
            - duration_minutes : int or None
            - duration_seconds : int or None
            - status : str
            - error : str or None
            - end_time : datetime or None
            - environment : str

    Returns
    -------
    None
        The function writes the record to the monitoring Delta table; no value is returned.

    Notes
    -----
    - Converts the dictionary into a Spark DataFrame with a defined schema to ensure type consistency.
    - Appends the record to the Delta table located at:
      abfss://<storage>/Tables/monitoring
    - Useful for logging pipeline or notebook execution metrics, durations, status, and errors.
    - The `status` field is required and should generally not be None.
    - Numeric fields use `LongType` or `IntegerType` to accommodate optional None values.
    """

    monitoring_schema = StructType([
        StructField("table_name", StringType(), True),
        StructField("company_name", StringType(), True),
        StructField("currentRunId", StringType(), True),
        StructField("activityId", StringType(), True),
        StructField("record_count", LongType(), True), # Use LongType for counts that can be None
        StructField("duration_minutes", IntegerType(), True), # Use IntegerType for durations that can be None
        StructField("duration_seconds", IntegerType(), True), # Use IntegerType for durations that can be None
        StructField("status", StringType(), False), # Status should generally not be None
        StructField("error", StringType(), True), # Error can be None or a string
        StructField("end_time", TimestampType(), True),# Error can be None or a string
        StructField("environment", StringType(), True)
    ])

    # Convert the dictionary to a list containing a single dictionary, applying the defined schema.
    # By wrapping it in a list, we treat the dictionary as a single row.
    df = spark.createDataFrame([monitoring_dict], schema=monitoring_schema)
    
    (
        df
        .write
        .format("delta")
        .mode("append")
        .save("abfss://1f6703fc-302c-47a5-8c62-8687058ca243@onelake.dfs.fabric.microsoft.com/e24b8d3e-c2d3-49ce-bce9-994dc236a1ae" + "/Tables/" + "monitoring")
    )

    #print("monitoring dataframe written to target")

def get_api_date_parallel(base_url):
    """
    Fetch data from a Business Central OData API in parallel and return a Spark DataFrame.

    This function:
    - Generates time-partitioned URLs using `generate_filtered_urls`.
    - Fetches data concurrently using a ThreadPoolExecutor.
    - Flattens and normalizes the records.
    - Creates a Spark DataFrame from the combined results.
    - Handles empty datasets by generating an empty DataFrame with schema from metadata.

    Parameters
    ----------
    base_url : str
        The base URL of the OData API endpoint.

    Returns
    -------
    pyspark.sql.DataFrame
        A Spark DataFrame containing all normalized records from the API,
        or an empty DataFrame with correct schema if no records were returned.

    Notes
    -----
    - Relies on global variables:
        - `partition_column` and `number_of_years` for URL generation
        - `access_token`, `environment_name`, and `table_name` for fallback schema
    - Uses helper functions:
        - `generate_filtered_urls` for partitioned URLs
        - `get_api_date` for individual API calls
        - `normalize_record_types` for type consistency
        - `extract_entity_schema_from_string` and `create_empty_spark_dataframe_from_list` for empty responses
    - ThreadPoolExecutor is configured with 10 workers to fetch data in parallel.
    - Useful for efficiently retrieving large, time-partitioned OData datasets.
    """
    urls = generate_filtered_urls(base_url, partition_column, number_of_years)

    with ThreadPoolExecutor(max_workers=10) as executor:
        results = list(executor.map(get_api_date, urls))

    # Flatten the list of lists of dicts
    all_records = [record for partition in results for record in partition]

    # Normalize and create a DataFrame just once
    #print(f"api's done, ready for dataframe conversion at {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    normalized = normalize_record_types(all_records)

    if len(normalized) > 0:
        return spark.createDataFrame(normalized)
    else:
        headers = {
        "Authorization": f"Bearer {access_token}",
        "Content-Type": "application/json"
        }

        metadata_url = f"https://api.businesscentral.dynamics.com/v2.0/8012006e-2636-41eb-96f1-7c4a89d15c0d/{environment_name}/ODataV4/$metadata"
        xml_metadata = fetch_and_log(metadata_url,headers).text
        schema_list = extract_entity_schema_from_string(xml_metadata, table_name)
        empty_df = create_empty_spark_dataframe_from_list(schema_list)

        return(empty_df)

def perform_staging():
    """
    Perform the full staging process for a Business Central table.

    This function:
    - Fetches data from the API (optionally in parallel if partitioning is enabled).
    - Cleans the DataFrame by removing technical '@odata' columns.
    - Writes the processed DataFrame to a target Lakehouse in Delta format.
    - Measures and logs the number of records and elapsed time.
    - Creates a monitoring record and writes it to the monitoring Delta table.

    Parameters
    ----------
    None

    Returns
    -------
    None
        The function writes data to the Lakehouse and logs monitoring information; 
        no value is returned.

    Notes
    -----
    - Uses global variables such as:
        - `base_url`, `use_partitioning`, `landing_name`, `table_name`, `company_name`, `environment_name`
    - Fetching:
        - If `use_partitioning` is True, uses `get_api_date_parallel` for concurrent API calls.
        - Otherwise, uses `get_api_date` for a single API call.
    - Data cleaning:
        - Removes columns containing '@odata' using `drop_odata_columns`.
    - Writing:
        - Uses `write_df_to_target` to store the DataFrame in Delta format at the Lakehouse path.
    - Monitoring:
        - Logs the table name, record count, execution duration, status, and errors.
        - Writes monitoring info with `write_monitoring_dict_to_lakehouse`.
    - Timing:
        - Calculates elapsed time in minutes and seconds for reporting.
    - Exceptions:
        - Any raised exceptions are propagated after monitoring logging.
    """
    try:
        # Démarre le chronométrage global du processus de staging
        start_time = time.time()

        # Choisit la méthode de récupération des données selon que le partitionnement est activé ou non
        if use_partitioning:
            df = get_api_date_parallel(base_url)  # Appels API parallélisés par période
        else: 
            df = get_api_date(base_url)  # Appel unique sans partitionnement

        # Nettoie le DataFrame en supprimant les colonnes techniques de type '@odata'
        df_odata_dropped = drop_odata_columns(df)

        # Récupère le chemin ABFSS du lakehouse cible (zone de destination)
        lakehouse_abfss = get_lakehouse_abfss(landing_name)

        # Log de début d'écriture
        #print(f"{datetime.now().strftime('%Y-%m-%d %H:%M:%S')} writing to target...")

        # Compte les enregistrements avant écriture (utile pour log ou vérification)
        record_count = df.count()

        # Écrit les données nettoyées dans le Lakehouse au format Delta
        write_df_to_target(df_odata_dropped, lakehouse_abfss, table_name)

        # Log de fin d'écriture
        #print(f"{datetime.now().strftime('%Y-%m-%d %H:%M:%S')} writen to target")

        # Mesure du temps écoulé pour tout le processus
        end_time = time.time()
        elapsed_time = end_time - start_time

        # Convertit la durée en minutes et secondes pour un affichage lisible
        minutes = int(elapsed_time // 60)
        seconds = int(elapsed_time % 60)

        # Message final de succès avec infos sur la durée et le volume traité
        print(f"table {table_name} staged to {landing_name} holding {record_count} records. This took {minutes} minutes and {seconds} seconds")

        monitoring_dict = {
            "table_name": table_name,
            "company_name": company_name,
            "currentRunId": notebookutils.runtime.context["currentRunId"],
            "activityId": notebookutils.runtime.context["activityId"],
            "record_count": record_count,
            "duration_minutes": minutes,
            "duration_seconds": seconds,
            "status": "Success",
            "error": None,
            "end_time": datetime.now(),
            "environment": environment_name
        }

        write_monitoring_dict_to_lakehouse(monitoring_dict)

    except Exception as e:
        # Capture toute erreur survenue pendant le processus de staging et l'affiche
        print(f"❌ Error staging {table_name} to {landing_name}: {type(e).__name__}: {e}")

        error_string_for_monitoring = f"{type(e).__name__}: {str(e)}"

        monitoring_dict = {
            "table_name": table_name,
            "company_name": company_name,
            "currentRunId": notebookutils.runtime.context["currentRunId"],
            "activityId": notebookutils.runtime.context["activityId"],
            "record_count": None,
            "duration_minutes": None,
            "duration_seconds": None,
            "status": "Failed",
            "error": error_string_for_monitoring,
            "end_time": datetime.now(),
            "environment": environment_name
        }

        write_monitoring_dict_to_lakehouse(monitoring_dict)


        raise  # Relance l'exception pour que l'environnement de gestion des erreurs puisse la traiter

def perform_staging_with_retry(
    max_retries: int = 1,
    retry_sleep_seconds: int = 60,
):
    """
    Perform the staging process with retry logic in case of failure.

    This function attempts to run `perform_staging()` up to a maximum number
    of retries. If a failure occurs, it waits for a specified interval before
    retrying.

    Parameters
    ----------
    max_retries : int, default=1
        The maximum number of attempts to perform staging before giving up.
    retry_sleep_seconds : int, default=60
        The number of seconds to wait between retry attempts.

    Returns
    -------
    None
        The function executes staging and exits successfully if completed. 
        If all attempts fail, the exception is raised.

    Notes
    -----
    - Logs each attempt and the exception message if a failure occurs.
    - Uses `perform_staging()` internally for the actual staging process.
    - On final failure (after all retries), the exception is propagated to allow
      external error handling (e.g., DAG failure marking).
    - Default behavior attempts staging only once (no retries).
    """

    attempt = 0

    while attempt < max_retries:
        try:
            perform_staging()
            #print("✅ Staging succeeded")
            return  # success → exit

        except Exception as e:
            attempt += 1
            print(f"⚠️ Attempt {attempt}/{max_retries} failed: {e}")

            if attempt >= max_retries:
                print("❌ Max retries reached")
                raise  # let DAG mark activity as failed

            dt_time.sleep(retry_sleep_seconds)





