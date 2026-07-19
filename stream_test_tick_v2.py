from alpaca.data.historical import StockHistoricalDataClient
from alpaca.data.requests import StockTradesRequest 
from alpaca.data.timeframe import TimeFrame
import requests
import pandas as pd
import os
import json
from dotenv import load_dotenv
from datetime import datetime, timedelta, timezone
import pandas_market_calendars as mcal
import logging
import boto3

s3_client = boto3.client('s3', region_name = 'ap-south-2')
BUCKET_NAME = 'alpaca-market-tick-data'

load_dotenv()

API_KEY = os.getenv("APCA_API_KEY_ID")
API_SECRET =os.getenv("APCA_API_SECRET_KEY")

# get trading days from market calendar
nyse =mcal.get_calendar('NYSE')
today = datetime.today().date()
start = today - timedelta(days= 15)
schedule = nyse.schedule(start_date = start, end_date= today)

# alpaca API expects 'YYYY-MM-DD'
trading_days = schedule.tail(15).index
trading_days = [td.strftime('%Y-%m-%d') for td in trading_days]
print(f'We are trying to get raw ticks for these days: {trading_days}')
#------ Creating required folders to store the raw ticks

HEADERS = {
    "APCA-API-KEY-ID": API_KEY,
    "APCA-API-SECRET-KEY": API_SECRET,
    "accept" : "application/json"
}
symbol = 'AAPL'
url = "https://data.alpaca.markets/v2/stocks/AAPL/trades"
for day in trading_days:
    if not os.path.exists(f'data/{day}'):
        os.makedirs(f'data/{day}')
    #setting logger for day wise logging
    logging.basicConfig(
    level = logging.INFO,
    format= "%(asctime)s [%(levelname)s] %(message)s",
    handlers=[
        logging.FileHandler(f"data/{day}/pipeline.log"),
        logging.StreamHandler()

    ]
    )
    logger = logging.getLogger(__name__)
    
    logger.info(f'\n---- Fetching data for {day} ----')
    
    checkpoint_path = f"data/{day}/checkpoint.json"

    if not os.path.exists(checkpoint_path):
        with open(checkpoint_path, 'w') as f:
            json.dump({"page_token": None, "page_num": 1}, f)

    with open(checkpoint_path, 'r') as f:
        checkpoint = json.load(f)
        page_token = checkpoint.get("page_token")
        page_num = checkpoint.get("page_num", 1)
    total_ticks_for_day = 0
    all_raw_ticks = []
    while True:
        # API params
        params = {"start": f"{day}T00:00:00Z",  # RFC3339 format start of day
                  "end": f"{day}T23:59:59Z",    # RFC3339 format end of day
                  }
        if page_token:
            params['page_token'] = page_token
            
        response = requests.get(url,
                                headers=HEADERS, 
                                params=params )
        
        if response.status_code != 200:
            logger.error(f'Error: {response.status_code} : {response.text}')
            break
        response_data = response.json()
        
        #extractinng list of trades
        trades = response_data.get("trades", [])
        logger.info( trades[:1])
        if not trades:
            logger.warning(f"No trades found for {day}.")
            break
        
        pd.DataFrame(trades).to_parquet(f"data/{day}/{day}_page{page_num}.parquet")
        
        #Simultaneously upload to s3
        try:
            s3_client.upload_file(Filename =f"data/{day}/{day}_page{page_num}.parquet",
                                Bucket= BUCKET_NAME,
                                Key=f'{day}/{day}_page{page_num}.parquet')
            logger.info(f'Uploading Page {page_num} to S3')
        except Exception as e:
            logger.error(f'S3 upload failed for page {page_num}: {e}')

        
        # Getting the raw ticks
        all_raw_ticks.extend(trades)
        total_ticks_for_day += len(trades)

        # the next page token
        page_token = response_data.get("next_page_token")
        page_num += 1
        logger.info(f'Retrieved {len(trades)} ticks. Total so far {total_ticks_for_day}')
        
        # updating page token and count
        with open(checkpoint_path, 'w') as f:
            json.dump({"page_token": page_token, "page_num": page_num}, f)
        
        # if next_page token is empty ot None we have fetched all the data for current date

        if not page_token:
            logger.info(f'Reached the end of data for {day}')
            break
    
    logger.info(f"Completed {day}. Total raw ticks collected: {len(all_raw_ticks)}")
    if all_raw_ticks:
        print(f"Sample Tick: {all_raw_ticks[0]}")
    