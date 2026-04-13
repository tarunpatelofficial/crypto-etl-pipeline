from airflow.decorators import dag, task
import pendulum
import json
from datetime import datetime
import requests
import psycopg2
from dotenv import load_dotenv
import os 
import great_expectations as gx
import pandas as pd
import pytz
import urllib3
import subprocess
urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

load_dotenv()
API_KEY = os.getenv("API_KEY")

ist = pytz.timezone('Asia/Kolkata')

def run_data_quality_checks(output_list):
    df = pd.DataFrame(output_list)
    df['fetched_at'] = pd.to_datetime(df['fetched_at'], utc=True) 
    context = gx.get_context()
    
    try:
        data_source = context.data_sources.add_pandas("crypto_source")
    except:
        data_source = context.data_sources.get("crypto_source")
        
    try:
        data_asset = data_source.get_asset("crypto_asset")
    except:
        data_asset = data_source.add_dataframe_asset("crypto_asset")
        
    try:
        batch_definition = data_asset.get_batch_definition("crypto_batch")
    except:
        batch_definition = data_asset.add_batch_definition_whole_dataframe("crypto_batch")
        
    try:
        context.suites.delete("crypto_suite")
    except:
        pass    
    
    suite = context.suites.add(gx.ExpectationSuite(name="crypto_suite"))

    
    # symbol
    suite.add_expectation(gx.expectations.ExpectColumnValuesToNotBeNull(column="symbol"))
    suite.add_expectation(gx.expectations.ExpectColumnValuesToBeInSet(
        column="symbol", value_set=['BTC','ETH','SOL','DOGE','ADA','XRP']
    ))
    
    # price_usd
    suite.add_expectation(gx.expectations.ExpectColumnValuesToNotBeNull(column="price_usd"))
    suite.add_expectation(gx.expectations.ExpectColumnValuesToBeBetween(column="price_usd", min_value=0))
    suite.add_expectation(gx.expectations.ExpectColumnValuesToBeOfType(column="price_usd", type_="float"))
    
    # fetched_at
    suite.add_expectation(gx.expectations.ExpectColumnValuesToNotBeNull(column="fetched_at"))
    suite.add_expectation(gx.expectations.ExpectColumnValuesToBeOfType(column="fetched_at", type_="Timestamp"))

    # volume_24h_usd
    suite.add_expectation(gx.expectations.ExpectColumnValuesToNotBeNull(column="volume_24h_usd"))
    suite.add_expectation(gx.expectations.ExpectColumnValuesToBeOfType(column="volume_24h_usd", type_="float"))
    suite.add_expectation(gx.expectations.ExpectColumnValuesToBeBetween(column="volume_24h_usd", min_value=0))
        
    # try:
    #     checkpoint = context.checkpoints.get("crypto_checkpoint")
    # except:
    #     checkpoint = context.checkpoints.add(name="crypto_checkpoint")
        
    batch = batch_definition.get_batch(batch_parameters={"dataframe": df})
    validation_result = batch.validate(suite)
    context.build_data_docs()
    context.open_data_docs()
    
    for result in validation_result.results:
        if not result.success:
            print("FAILED:", result.expectation_config)
            print("OBSERVED:", result.result)
        
    print("Validation success:", validation_result.success)
    
    
    return validation_result.success
        

@dag(schedule="@hourly", start_date=pendulum.datetime(2025, 1, 1, tz="UTC"), catchup=False, tags=["Prices"])
def crypto_etl_pipeline():

    @task()
    def extract_crypto_prices():

        url = "https://min-api.cryptocompare.com/data/pricemultifull"
        params = {
            "fsyms": "BTC,ETH,SOL,DOGE,ADA,XRP",  
            "tsyms": "USD"
        }

        headers = {"authorization": f"Apikey {API_KEY}"}

        response = requests.get(url, params=params, headers=headers, verify=False)
        response.raise_for_status()
        return response.json()

    @task()
    def transform(raw_json):
        output_list = []
        now = datetime.now(ist)
        
        for item in raw_json['RAW']:
            temp_json = {}
            temp_json['symbol'] = item
            temp_json['price_usd'] = raw_json['RAW'][item]['USD']['PRICE']
            temp_json['fetched_at'] = now.isoformat()
            temp_json['volume_24h_usd'] = raw_json['RAW'][item]['USD']['VOLUME24HOURTO']
            output_list.append(temp_json)

        return output_list
    
    @task()
    def validate_data(output_list):
        success = run_data_quality_checks(output_list)

        if not success:
            raise ValueError("Data validation failed ❌")

        return output_list

    @task()
    def load(raw_list):
        
        conn = None
        
        try:
            conn = psycopg2.connect(
                    host=os.getenv("DB_HOST"),
                    database=os.getenv("DB_NAME"),
                    user=os.getenv("DB_USER"),
                    password=os.getenv("DB_PASSWORD")
                )
        except psycopg2.OperationalError as e:
            print(f"Connection failed: {e}")
        
        except psycopg2.ProgrammingError as e:
            print(f"Invalid credentials or database name: {e}")
        
        if conn:
            cursor = conn.cursor()
            
            for record in raw_list:
                record['fetched_at'] = datetime.fromisoformat(record['fetched_at'])
                cursor.execute(
                    "INSERT INTO crypto_prices (symbol,price_usd,fetched_at,volume_24h_usd) VALUES (%s,%s,%s,%s) ON CONFLICT (symbol, fetched_at) DO UPDATE SET price_usd = EXCLUDED.price_usd, volume_24h_usd = EXCLUDED.volume_24h_usd ", (record['symbol'], record['price_usd'], record['fetched_at'], record['volume_24h_usd'])
                            )
                
            conn.commit()
            print("Data inserted sucessfully!")
            conn.close()
            
            return True
        
        else:
            raise ConnectionError("Database server is unreachable.")
            
    @task()
    def run_dbt(flag):
        result = subprocess.run(['dbt', 'run'], cwd='/home/lenovo/crypto-airflow/crypto_dbt', check=True)
            
        
    raw = extract_crypto_prices()
    cleaned = transform(raw)
    validated = validate_data(cleaned)
    flag = load(validated)
    run_dbt(flag)
    
crypto_etl_pipeline()
