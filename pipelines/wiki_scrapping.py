import pandas as pd
import requests
from bs4 import BeautifulSoup
import json
import geopy
from geopy.geocoders import Nominatim
from geopy.extra.rate_limiter import RateLimiter
from functools import lru_cache
from datetime import datetime
import os
import pickle
# from sqlalchemy import create_engine

# import logging
# logger = logging.getLogger("airflow.task")

geolocator = Nominatim(user_agent="geoapiExercises")
geocode = RateLimiter(geolocator.geocode, min_delay_seconds=1, max_retries=3)
# Local cache file
CACHE_FILE = "geocode_cache.pkl"
if os.path.exists(CACHE_FILE):
    with open(CACHE_FILE, "rb") as f:
        geo_cache = pickle.load(f)
else:
    geo_cache = {}

headers = {
        "User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
                      "(KHTML, like Gecko) Chrome/140.0.0.0 Safari/537.36",
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,"
                  "image/avif,image/webp,image/apng,*/*;q=0.8",
        "Accept-Encoding": "gzip, deflate, br",
        "Accept-Language": "en-US,en;q=0.9",
        "Cache-Control": "max-age=0",
        "Upgrade-Insecure-Requests": "1",
    }

def get_wiki_page(url: str,**kwargs):
    response = requests.get(url, timeout=10, headers=headers)
    if response.status_code != 200:
        raise Exception(f"Failed to load page {url}")
    soup = BeautifulSoup(response.text, 'html.parser')
    table = soup.find_all('table', class_='wikitable')[1] # wikitable sortable sticky-header jquery-tablesorter

    for sup in table.find_all('sup'):
        sup.decompose()

    table_rows = table.find_all('tr')
    table_data = []
    for i, tr in enumerate(table_rows[1:], start=1):
        td = tr.find_all('td')
        row = {
            'Rank': i,
            'Stadium': td[0].get_text(strip=True).replace('♦',"") if len(td) > 0 else None,
            'Seating capacity': td[1].get_text(strip=True).replace(",","") if len(td) > 1 else None,
            'Region': td[2].get_text(strip=True) if len(td) > 2 else None,
            'Country': td[3].get_text(strip=True) if len(td) > 3 else None,
            'City': td[4].get_text(strip=True) if len(td) > 4 else None,
            'Image': f"https:{td[5].find('img').get('src')}" if len(td) > 5 and td[5].find('img') else None,
            'Home team(s)': td[6].get_text(strip=True) if len(td) > 6 else None,
        }
        table_data.append(row)

    # logger.info(table_data)
    # df_data = pd.DataFrame(table_data)
    # df_data.to_csv('/opt/airflow/data/football_stadiums.csv', index=False)

    json_table_data = json.dumps(table_data, indent=4)
    # kwargs['ti'].xcom_push(key='wiki_data', value=json_data)

    return json_table_data


def get_lan_Long_cached(query):
    # Return from cache if available
    if query in geo_cache:
        return geo_cache[query]
    
    try:
        location = geocode(query)
        if location:
            result = (location.latitude, location.longitude)
        else:
            result = (None, None)
    except:
        result = (None, None)
    
    geo_cache[query] = result
    return result

def transform_data(**kwargs):
    no_url="https://upload.wikimedia.org/wikipedia/commons/thumb/0/0f/N-space-available.png/400px-N-space-available.png"
    wiki_data = kwargs['ti'].xcom_pull(task_ids='extract_data_from_wiki')
    data = json.loads(wiki_data)

    wiki_df = pd.DataFrame(data)

    wiki_df['Image'] = wiki_df['Image'].apply(lambda x: no_url if x in [None,""," ",'\n'] else x)
    # wiki_df['location'] = wiki_df.apply(lambda row: get_lan_Long(row['Country'], row['City'], row['Stadium']), axis=1)
    locations = []
    for row in wiki_df.itertuples(index=False):
        query = f"{row.City}, {row.Country}, {row.Stadium}"
        locations.append(get_lan_Long_cached(query))
    wiki_df['location'] = locations

    wiki_df['Capacity'] = pd.to_numeric(wiki_df['Seating capacity'], errors='coerce').fillna(0).astype(int)

    transformed_json_data = wiki_df.to_json(orient="records", indent=4)

    # kwargs['ti'].xcom_push(key='transformed_wiki_data', value=transformed_json_data)
    return transformed_json_data

def upload_to_db(**kwargs):
    wiki_data = kwargs['ti'].xcom_pull(task_ids='transform_data_wiki')
    data = json.loads(wiki_data)
    wiki_df = pd.DataFrame(data)
    filename = f"stadium_data_{datetime.now().strftime('%Y-%m-%d_%H-%M-%S')}.csv"
    wiki_df.to_csv(f'/opt/airflow/data/{filename}', index=False)
    return "OK"
    # db_connection_string = 'postgresql://postgres:123%40Qwer@localhost:5432/trialanderror'
    # engine = create_engine(db_connection_string)

    # Step 2: Load data into PostgreSQL
    # engine = create_engine(db_connection_string)
    # with engine.connect() as connection:
    #     df.to_sql('football_stadiums', con=connection, if_exists='replace', index=False)    
    # print("Data loaded successfully into the database.")

