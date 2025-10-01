import pandas as pd
import requests
from bs4 import BeautifulSoup
import json
import geopy
# from sqlalchemy import create_engine

# import logging
# logger = logging.getLogger("airflow.task")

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

    json_data = json.dumps(table_data, indent=4)
    kwargs['ti'].xcom_push(key='wiki_data', value=json_data)

    return "OK"

def get_lan_Long(country, city, stadium):
    try:
        geolocator = geopy.Nominatim(user_agent="geoapiExercises")
        location = geolocator.geocode(f"{city}, {country}, {stadium}")
        if location:
            return location.latitude, location.longitude
        else:
            return None, None
    except Exception as e:
        return None, None

def transform_data(**kwargs):
    no_url="https://upload.wikimedia.org/wikipedia/commons/thumb/0/0f/N-space-available.png/400px-N-space-available.png"
    wiki_data = kwargs['ti'].xcom_pull(key='wiki_data', task_ids='extract_data_from_wiki')
    data = json.loads(wiki_data)

    wiki_df = pd.DataFrame(data)

    wiki_df['Image'] = wiki_df['Image'].apply(lambda x: no_url if x in [None,""," ",'\n'] else x)
    wiki_df['location'] = wiki_df.apply(lambda row: get_lan_Long(row['Country'], row['City'], row['Stadium']), axis=1)

    transformed_json_data = json.dumps(data, indent=4)
    kwargs['ti'].xcom_push(key='transformed_wiki_data', value=transformed_json_data)
    return "OK"

# if __name__ == "__main__":
#     url upload.wikimedia.org/wikipedia/commons/thumb/b/b4/MCG_Panorama_24_July_2015.jpg/250px-MCG_Panorama_24_July_2015.jpg= "https://en.wikipedia.org/wiki/List_of_association_football_stadiums_by_capacity"
#     # db_connection_string = 'postgresql://postgres:123%40Qwer@localhost:5432/trialanderror'

#     get_wiki_page(url)

#     text = get_wiki_page(url)
#     print(text)

    # Step 2: Load data into PostgreSQL
    # engine = create_engine(db_connection_string)
    # with engine.connect() as connection:
    #     df.to_sql('football_stadiums', con=connection, if_exists='replace', index=False)    
    # print("Data loaded successfully into the database.")

