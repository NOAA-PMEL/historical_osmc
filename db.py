import pandas as pd
import numpy as np
from google.cloud import bigquery
import os

import time
from cryptography.fernet import Fernet

with open('google.key', 'rb') as file:
    secret = file.read()

if not os.path.isfile('aw-8a5d408d-02e1-4907-9163-b4d-ed487f09f36b.json'):
    key = os.environ.get('GOOGLE_KEY')
    fernet = Fernet(key)

    secret_json = fernet.decrypt(secret)
    key_file = os.environ.get('GOOGLE_APPLICATION_CREDENTIALS')
    with open(key_file, 'w') as json_file:
        json_file.write(secret_json.decode())

def get_storm_track(sid):
    client = bigquery.Client()
    storm_query = f'''
        SELECT 
            *  
        FROM 
            `aw-8a5d408d-02e1-4907-9163-b4d.IBTRACS.storms`
        WHERE
            SID=@s_id
        ORDER BY 
            ISO_TIME
    '''
    jobconfig = bigquery.QueryJobConfig(query_parameters=[
        bigquery.ScalarQueryParameter("s_id","STRING",sid),
        ])
    try: 
        df = client.query(storm_query,job_config=jobconfig).to_dataframe()
        return df
    except Exception as e:
        print(e)
        return pd.DataFrame()




def get_storms_by_year(year):
    client = bigquery.Client()
    storm_query = f'''
        SELECT 
            min(ISO_TIME) as MIN_ISO_TIME, max(ISO_TIME) as MAX_ISO_TIME, NAME, SID  
        FROM 
            `aw-8a5d408d-02e1-4907-9163-b4d.IBTRACS.storms`
        WHERE
            ISO_TIME>=@start and ISO_TIME<=@end
        GROUP BY
            SID, NAME 
        ORDER BY 
            MIN_ISO_TIME,NAME,SID
    '''
    jobconfig = bigquery.QueryJobConfig(query_parameters=[
        bigquery.ScalarQueryParameter("start","STRING",year+"-01-01"),
        bigquery.ScalarQueryParameter("end","STRING",year+"-12-31")
        ])
    try: 
        df = client.query(storm_query,job_config=jobconfig).to_dataframe()
        return df
    except Exception as e:
        print(e)
        return pd.DataFrame()

def get_platforms(p_start_time, p_end_time):
    # See get_platform_data
    client = bigquery.Client()
    platform_query = '''
        SELECT 
            DISTINCT platform_code
        FROM
            `aw-8a5d408d-02e1-4907-9163-b4d.OSMC.observations`
        WHERE
            observation_date>=@pstart and observation_date<=@pend
        ORDER BY
            platform_code
    '''#.format(p_start_time, p_end_time)
    jobconfig = bigquery.QueryJobConfig(query_parameters=[
        bigquery.ScalarQueryParameter("pstart","STRING",p_start_time),
        bigquery.ScalarQueryParameter("pend","STRING",p_end_time)
        ])
    try: 
        df = client.query(platform_query,job_config=jobconfig).to_dataframe()
        return df
    except Exception as e:
        print(e)
        return pd.DataFrame()


def get_platform_locations(p_start_time, p_end_time):
    client = bigquery.Client()
    # https://stackoverflow.com/questions/19432913/select-info-from-table-where-row-has-max-date
    location_query = f'''
        SELECT t.platform_code,max_date,*
            FROM `aw-8a5d408d-02e1-4907-9163-b4d.OSMC.observations` t
            INNER JOIN 
            (SELECT platform_code,MAX(observation_date) AS max_date, MIN(observation_depth) AS min_depth
            FROM `aw-8a5d408d-02e1-4907-9163-b4d.OSMC.observations`
            WHERE observation_date>=@pstart AND observation_date<=@pend
            GROUP BY platform_code) a
            ON a.platform_code = t.platform_code AND a.min_depth = observation_depth AND a.max_date = observation_date
    '''
    jobconfig = bigquery.QueryJobConfig(query_parameters=[
        bigquery.ScalarQueryParameter("pstart","STRING",p_start_time),
        bigquery.ScalarQueryParameter("pend","STRING",p_end_time)
        ])
    try: 
        df = client.query(location_query,job_config=jobconfig).to_dataframe()
        # Get the last entry for variables with multiple depths (couldn't quite figure it out with sql)
        df = df.groupby('platform_code', as_index=False).last()
        return df
    except Exception as e:
        print(e)
        return pd.DataFrame()




def get_platform_data(in_platform_code):

    # I used to reuse the client, but in certain situations, the second call failed with:
    # 404 GET https://bigquery.googleapis.com/bigquery/v2/projects/aw-8a5d408d-02e1-4907-9163-b4d/jobs/5f872090-dd9d-40d6-96b8-b60c05fb05c3?projection=full&prettyPrint=false: Not found: Job aw-8a5d408d-02e1-4907-9163-b4d:5f872090-dd9d-40d6-96b8-b60c05fb05c3
    #
    # Rebuilding the client before every call fixed that issue.
    
    client = bigquery.Client()

    # Ensure it's a list of strings (even if a single code is passed)
    codes = in_platform_code if isinstance(in_platform_code, list) else [in_platform_code]

    jobconfig = bigquery.QueryJobConfig(
        query_parameters=[
            bigquery.ArrayQueryParameter("pcon", "STRING", codes),
        ]
    )   
    platform_data = f'''
        SELECT
            *
        FROM
            `aw-8a5d408d-02e1-4907-9163-b4d.OSMC.observations`
        WHERE platform_code IN UNNEST(@pcon)
    '''
    jobconfig = bigquery.QueryJobConfig(query_parameters=[
        bigquery.ArrayQueryParameter("pcon","STRING", codes),
        ])
    try:
        df = client.query(platform_data,job_config=jobconfig).to_dataframe()
        df['platform_code'] = df['platform_code'].astype(str)
        return df
    except Exception as e:
        print(e)
        return None
     
        
def get_summary_for_platform(start_time, end_time, in_platform_code):
    # See comment in get_platform_data
    client = bigquery.Client()
    platform_constraint = '("' + '","'.join(in_platform_code) + '")'
    platform_summary = '''
        SELECT
            geo_id AS gid,
            ST_X(ST_CENTROID(ANY_VALUE(geometry))) AS longitude,
            ST_Y(ST_CENTROID(ANY_VALUE(geometry))) AS latitude,
            ANY_VALUE(geometry) as cell,
            COUNT(*) AS obs
        FROM
            `aw-8a5d408d-02e1-4907-9163-b4d.OSMC.observations` AS obs,
            `aw-8a5d408d-02e1-4907-9163-b4d.OSMC.grid-5-by-5` AS grid_cells
        WHERE ST_CONTAINS(
            grid_cells.geometry,
            ST_GeogPoint(obs.longitude, obs.latitude)
        ) AND obs.observation_date>=@start AND obs.observation_date<=@end AND platform_code IN UNNEST(@pcon)
        GROUP BY gid
        ORDER BY gid
    '''#.format(start_time, end_time, platform_constraint)
    jobconfig = bigquery.QueryJobConfig(query_parameters=[
        bigquery.ScalarQueryParameter("start","STRING",start_time),
        bigquery.ScalarQueryParameter("end","STRING",end_time),
        bigquery.ArrayQueryParameter("pcon","STRING",platform_constraint)
        ])
    try:
        df = client.query(platform_summary,job_config=jobconfig).to_dataframe()
        return df
    except Exception as e:
        print(e)
        return None


def counts_by_week(start_time, end_time, parameter):
    # See comment in get_platform_data
    client = bigquery.Client()
    week_count = """
        SELECT
            geo_id AS gid,
            ST_X(ST_CENTROID(ANY_VALUE(geometry))) AS longitude,
            ST_Y(ST_CENTROID(ANY_VALUE(geometry))) AS latitude,
            platform_type,
            COUNT(*) AS obs,
            EXTRACT(WEEK FROM observation_date) AS obsweek,
            EXTRACT(YEAR FROM observation_date) AS obsyear
        FROM
            `aw-8a5d408d-02e1-4907-9163-b4d.OSMC.observations` AS nobs,
            `aw-8a5d408d-02e1-4907-9163-b4d.OSMC.grid-5-by-5` AS grid_cells
        WHERE ST_CONTAINS(
            grid_cells.geometry,
            ST_GeogPoint(nobs.longitude, nobs.latitude)
        ) 
        AND nobs.observation_date >= @start_time 
        AND nobs.observation_date < @end_time
        AND EXTRACT(WEEK FROM observation_date) > 0 
        AND EXTRACT(YEAR FROM observation_date) > 0 
        AND CASE @param
            WHEN 'platform_id' THEN nobs.platform_id IS NOT NULL
            WHEN 'platform_code' THEN nobs.platform_code IS NOT NULL
            WHEN 'platform_type' THEN nobs.platform_type IS NOT NULL
            WHEN 'country' THEN nobs.country IS NOT NULL
            WHEN 'observation_date' THEN nobs.observation_date IS NOT NULL
            WHEN 'observation_depth' THEN nobs.observation_depth IS NOT NULL
            WHEN 'sst' THEN nobs.sst IS NOT NULL
            WHEN 'atmp' THEN nobs.atmp IS NOT NULL
            WHEN 'precip' THEN nobs.precip IS NOT NULL
            WHEN 'ztmp' THEN nobs.ztmp IS NOT NULL
            WHEN 'zsal' THEN nobs.zsal IS NOT NULL
            WHEN 'sss' THEN nobs.sss IS NOT NULL
            WHEN 'slp' THEN nobs.slp IS NOT NULL
            WHEN 'windspd' THEN nobs.windspd IS NOT NULL
            WHEN 'winddir' THEN nobs.winddir IS NOT NULL
            WHEN 'wvht' THEN nobs.wvht IS NOT NULL
            WHEN 'waterlevel' THEN nobs.waterlevel IS NOT NULL
            WHEN 'clouds' THEN nobs.clouds IS NOT NULL
            WHEN 'dewpoint' THEN nobs.dewpoint IS NOT NULL
            WHEN 'eastward_sea_water_velocity' THEN nobs.eastward_sea_water_velocity IS NOT NULL
            WHEN 'northward_sea_water_velocity' THEN nobs.northward_sea_water_velocity IS NOT NULL
            WHEN 'upward_sea_water_velocity' THEN nobs.upward_sea_water_velocity IS NOT NULL
            WHEN 'rainfall_rate' THEN nobs.rainfall_rate IS NOT NULL
            WHEN 'relative_humidity' THEN nobs.relative_humidity IS NOT NULL
            WHEN 'sea_water_elec_conductivity' THEN nobs.sea_water_elec_conductivity IS NOT NULL
            WHEN 'sea_water_pressure' THEN nobs.sea_water_pressure IS NOT NULL
            WHEN 'sf_dnwelling_lngwv_flux_in_air' THEN nobs.sf_dnwelling_lngwv_flux_in_air IS NOT NULL
            WHEN 'sf_dnwelling_shtwv_flux_in_air' THEN nobs.sf_dnwelling_shtwv_flux_in_air IS NOT NULL
            WHEN 'waterlevel_met_res' THEN nobs.waterlevel_met_res IS NOT NULL
            WHEN 'waterlevel_wrt_lcd' THEN nobs.waterlevel_wrt_lcd IS NOT NULL
            WHEN 'water_col_ht' THEN nobs.water_col_ht IS NOT NULL
            WHEN 'wind_to_direction' THEN nobs.wind_to_direction IS NOT NULL
            WHEN 'longitude' THEN nobs.longitude IS NOT NULL
            WHEN 'longitude360' THEN nobs.longitude360 IS NOT NULL
            WHEN 'latitude' THEN nobs.latitude IS NOT NULL
            ELSE FALSE
        END
        GROUP BY gid, platform_type, obsweek, obsyear
        ORDER BY gid
    """

    job_config = bigquery.QueryJobConfig(
        query_parameters=[
            bigquery.ScalarQueryParameter("param", "STRING", parameter),
            bigquery.ScalarQueryParameter("start_time", "TIMESTAMP", start_time),  # or "DATE" / "DATETIME" depending on schema
            bigquery.ScalarQueryParameter("end_time", "TIMESTAMP", end_time),      # or "DATE" / "DATETIME"
        ]
    )

    try:
        df = client.query(week_count, job_config=job_config).to_dataframe()
        return df
    except Exception as e:
        print(e)
        return None


def get_summary(start_time, end_time):
    # See comment in get_platform_data
    client = bigquery.Client()
    summary = '''
        SELECT
            geo_id AS gid,
            ST_X(ST_CENTROID(ANY_VALUE(geometry))) AS longitude,
            ST_Y(ST_CENTROID(ANY_VALUE(geometry))) AS latitude,
            ANY_VALUE(geometry) as cell,
            platform_type,
            COUNT(*) AS obs
        FROM
            `aw-8a5d408d-02e1-4907-9163-b4d.OSMC.observations` AS obs,
            `aw-8a5d408d-02e1-4907-9163-b4d.OSMC.grid-5-by-5` AS grid_cells
        WHERE ST_CONTAINS(
            grid_cells.geometry,
            ST_GeogPoint(obs.longitude, obs.latitude)
        ) and obs.observation_date>=@start and obs.observation_date<=@end
        GROUP BY gid, platform_type
        ORDER BY gid
    '''#.format(start_time, end_time)
    jobconfig = bigquery.QueryJobConfig(query_parameters=[
        bigquery.ScalarQueryParameter("start","STRING",start_time),
        bigquery.ScalarQueryParameter("end","STRING",end_time),
        ])
    try: 
        df = client.query(summary,job_config=jobconfig).to_dataframe()
        tdf = df.groupby(['gid', 'latitude', 'longitude'], as_index=False).sum()
        return df, tdf
    except Exception as e:
        print(e)
        return None, None


def get_data_from_bq(platform, time0, time1):
    # See get_platform_data
    client = bigquery.Client()
    try:
        t0 = time.time()
        sql = 'SELECT * FROM `aw-8a5d408d-02e1-4907-9163-b4d.OSMC.observations` WHERE platform_code="' + platform + '" AND observation_date>="' + time0 + '" AND observation_date<"' + time1 +'" ORDER BY `observation_date`'
        df = client.query(sql).to_dataframe()
        t1 = time.time()
        df.loc[:,'millis'] = pd.to_datetime(df['observation_date']).astype(np.int64)
        df.loc[:,'text_time'] = df['observation_date'].astype(str)
        df.loc[:,'trace_text'] = df['text_time'] + "<br>" + df['platform_type'] + "<br>" + df['country'] + "<br>" + df['platform_code']
        t2 = time.time()
        # print ("Read to DataFrame: %.4f | Add columns: %.4f | Rows %d " % (t1-t0, t2-t1, df.shape[0]))
        return df
    except Exception as e:
        print(e)
        return None
    


def get_platform_info(platform):
    # See get_platform_data
    client = bigquery.Client()
    sql = '''SELECT * FROM `aw-8a5d408d-02e1-4907-9163-b4d.OSMC.metadata` WHERE WMO=@plat 
             and observation_date=(SELECT max(observation_date) from `aw-8a5d408d-02e1-4907-9163-b4d.OSMC.metadata` where WMO=@plat)
          '''
    jobconfig = bigquery.QueryJobConfig(query_parameters=[
        bigquery.ScalarQueryParameter("plat","STRING",platform),
        ])
    # sql = sql.format(platform, platform)
    df = client.query(sql,job_config=jobconfig).to_dataframe()
    df = df.dropna(axis=1)
    if df.empty:
        return df
    columns = list(df.columns)
    columns.remove('WMO')
    columns.remove('observation_date')
    df_combo = df.groupby('WMO')[columns].agg(lambda col: '; '.join(col.unique())).reset_index()
    df_cols = pd.DataFrame(columns=['Parameter', 'Value'])
    df_cols['Parameter'] = list(df_combo.columns)
    df_cols['Value'] = df_combo.iloc[0].values
    return df_cols


def get_time_range_locations_from_bq(time0, time1):
    # See get_platform_data
    client = bigquery.Client()
    sql="""
    SELECT * FROM 
    `aw-8a5d408d-02e1-4907-9163-b4d.OSMC.observations`
    INNER JOIN
    (SELECT DISTINCT platform_code, max(`observation_date`) as maxt, min(observation_depth) as minod FROM `aw-8a5d408d-02e1-4907-9163-b4d.OSMC.observations`  WHERE observation_date>"{}" AND time<"{}" GROUP BY platform_code) as findme
    on
    `aw-8a5d408d-02e1-4907-9163-b4d.OSMC.observations`.platform_code=findme.platform_code and
    `aw-8a5d408d-02e1-4907-9163-b4d.OSMC.observations`.observation_date=findme.maxt and
    `aw-8a5d408d-02e1-4907-9163-b4d.OSMC.observations`.observation_depth=findme.minod
    """
    tr_q = sql.format(time0, time1)
    df = client.query(tr_q).to_dataframe()
    df = df.dropna(subset=['latitude','longitude'], how='any')
    df.query('-90.0 <= latitude <= 90', inplace=True)
    df.loc[:,'millis'] = pd.to_datetime(df['observation_date']).view(np.int64)
    df.loc[:,'text_time'] = df['observation_date'].astype(str)
    df.loc[:,'trace_text'] = df['text_time'] + "<br>" + df['platform_type'] + "<br>" + df['country'] + "<br>" + df['platform_code']
    return df
