
# from airflow import DAG
# from airflow.sdk import task
# from datetime import datetime, timedelta
# import logging

# import pandas as pd
# import requests
# import os
# import json
# from dotenv import load_dotenv
# import sqlite3

# logging.basicConfig(level=logging.INFO)

# load_dotenv()
# CLE_API = os.getenv("API_KEY")

# default_args = {
#     "owner": "airflow",
#     "retries": 3,
#     "retry_delay": timedelta(minutes=5)
# }

# with DAG(
#     dag_id="weather_etl",
#     default_args=default_args,
#     description="Simple etl",
#     schedule="@daily",
#     start_date=datetime(2026, 12, 15),
#     catchup=False
# ) as dag:

#     @task
#     def extract_data():
#         Villes = [
#             "Dakar",
#             "Saint-Louis",
#             "Kaolack",
#             "Sédhiou",
#             "Kolda",
#             "Matam"
#         ]

#         weather_data = []

#         for city in Villes:

#             # URL de l'API OpenWeatherMap
#             try:
#                 city_urls = f"https://api.openweathermap.org/data/2.5/weather?q={city}&appid={CLE_API}"

#                 # Envoyer la requête
#                 response = requests.get(city_urls)
#                 response.raise_for_status()

#                 # Récupérer les données JSON
#                 data = response.json()

#                 weather_data.append(data)
#                 logging.info(f"Données collectées pour {city}")

#             except requests.exceptions.RequestException as e:
#                 logging.error(f"Erreur pour {city}: {e}")

#         return weather_data

#     @task
#     def transform_data(data):

#         weather_list = []

#         for city_data in data:

#             dic = {
#                 "City": city_data["name"],
#                 "Temperature": city_data["main"]["temp"] - 273.15,
#                 "Humidity": city_data["main"]["humidity"],
#                 "Pressure": city_data["main"]["pressure"],
#                 "sea_level": city_data["main"].get("sea_level", None)
#             }

#             weather_list.append(dic)

#         df = pd.DataFrame(weather_list)
#         logging.info("Transformation terminée")

#         return df.to_dict(orient="records")

#     @task
#     def load(weather):
#         df = pd.DataFrame(weather)
#         db_path = "./weather_data.db"

#         try:
#             conn = sqlite3.connect(db_path)
#             logging.info("Connexion à la base de données SQLite établie avec succès.")

#             logging.info("Connexion à la base de données SQLite.")
#             df.to_sql("weather", conn, if_exists="replace", index=False)

#             logging.info("Données insérées avec succès dans la table 'weather'.")
#             conn.commit()
#             conn.close()

#             logging.info("Chargement des données dans SQLite")

#         except sqlite3.Error as e:
#             logging.error(f"Erreur SQLite : {e}")

#     # Orchestration du pipeline ETL
#     extract = extract_data()

#     transform = transform_data(extract)

#     loader = load(transform)
# # {"admin": "cxa2DXhqVawv7eTM"}

from airflow import DAG
from airflow.sdk import task
from datetime import datetime, timedelta
import logging

import pandas as pd
import requests
import os
import json
from dotenv import load_dotenv
import sqlite3

logging.basicConfig(level=logging.INFO)

load_dotenv("/workspaces/Projet_ETL_Pipeline/.env")
CLE_API = os.getenv("API_KEY")

default_args = {
    "owner": "airflow",
    "retries": 3,
    "retry_delay": timedelta(minutes=5)
}

with DAG(
    dag_id="weather_etl",
    default_args=default_args,
    description="Simple etl",
    schedule="@daily",
    start_date=datetime(2026, 12, 15),
    catchup=False
) as dag:

    @task
    def extract_data():
        Villes = [
            "Dakar",
            "Saint-Louis",
            "Kaolack",
            "Sédhiou",
            "Kolda",
            "Matam"
        ]

        weather_data = []

        for city in Villes:

            # URL de l'API OpenWeatherMap
            try:
                city_urls = f"https://api.openweathermap.org/data/2.5/weather?q={city}&appid={CLE_API}"

                # Envoyer la requête
                response = requests.get(city_urls)
                response.raise_for_status()

                # Récupérer les données JSON
                data = response.json()

                weather_data.append(data)
                logging.info(f"Données collectées pour {city}")

            except requests.exceptions.RequestException as e:
                logging.error(f"Erreur pour {city}: {e}")
                raise

        return weather_data

    @task
    def transform_data(data):

        weather_list = []

        for city_data in data:

            dic = {
                "City": city_data["name"],
                "Temperature": city_data["main"]["temp"] - 273.15,
                "Humidity": city_data["main"]["humidity"],
                "Pressure": city_data["main"]["pressure"],
                "sea_level": city_data["main"].get("sea_level", None)
            }

            weather_list.append(dic)

        df = pd.DataFrame(weather_list)
        logging.info("Transformation terminée")

        return df.to_dict(orient="records")

    @task
    def load(weather):
        df = pd.DataFrame(weather)
        db_path = "/workspaces/Projet_ETL_Pipeline/weather_data.db"

        try:
            conn = sqlite3.connect(db_path)
            logging.info("Connexion à la base de données SQLite établie avec succès.")

            logging.info("Connexion à la base de données SQLite.")
            df.to_sql("weather", conn, if_exists="replace", index=False)

            logging.info("Données insérées avec succès dans la table 'weather'.")
            conn.commit()
            conn.close()

            logging.info("Chargement des données dans SQLite")

        except sqlite3.Error as e:
            logging.error(f"Erreur SQLite : {e}")
            raise

    # Orchestration du pipeline ETL
    extract = extract_data()

    transform = transform_data(extract)

    loader = load(transform)
