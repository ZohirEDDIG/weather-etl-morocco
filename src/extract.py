import argparse
import json
import logging
import time
import unicodedata
from datetime import date, timedelta
from pathlib import Path

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from src.config import ARCHIVE_URL, CITIES, HOURLY_VARIABLES, RAW_DIR

logger = logging.getLogger(__name__)


def build_session() -> requests.Session:
    '''HTTP session that automatically retries on temporary failures.'''
    retry = Retry(
        total=5,
        backoff_factor=2,  # waits 2s, 4s, 8s... between attempts
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=['GET'],
    )
    session = requests.Session()
    session.mount('https://', HTTPAdapter(max_retries=retry))
    return session


def slugify(name: str) -> str:
    ''''Béni Mellal' -> 'beni_mellal' (safe for file names).'''
    ascii_name = unicodedata.normalize('NFKD', name).encode('ascii', 'ignore').decode()
    return ascii_name.lower().replace(' ', '_')


def fetch_city(session, city, lat, lon, start_date, end_date) -> dict:
    '''Download hourly data for one city and return the JSON payload.'''
    params = {
        'latitude': lat,
        'longitude': lon,
        'start_date': start_date,
        'end_date': end_date,
        'hourly': ','.join(HOURLY_VARIABLES),
        'timezone': 'Africa/Casablanca',
    }
    response = session.get(ARCHIVE_URL, params=params, timeout=60)
    response.raise_for_status()
    payload = response.json()
    payload['city'] = city  # tag the data so later steps know where it came from
    return payload


def save_raw(payload: dict, city: str, start_date: str, end_date: str, out_dir: Path) -> Path:
    '''Write the untouched payload to data/raw/<city>_<start>_<end>.json.'''
    out_dir.mkdir(parents=True, exist_ok=True)
    path = out_dir / f'{slugify(city)}_{start_date}_{end_date}.json'
    path.write_text(json.dumps(payload), encoding='utf-8')
    return path


def extract_all(start_date: str, end_date: str, out_dir: Path = RAW_DIR) -> list[Path]:
    '''Extract every city. One failing city does not stop the others.'''
    session = build_session()
    saved, failed = [], []

    for city, (lat, lon) in CITIES.items():
        try:
            logger.info('Fetching %s (%s -> %s)', city, start_date, end_date)
            payload = fetch_city(session, city, lat, lon, start_date, end_date)
            saved.append(save_raw(payload, city, start_date, end_date, out_dir))
        except requests.RequestException as exc:
            logger.error('Failed for %s: %s', city, exc)
            failed.append(city)
        time.sleep(1)  # be polite to the free API

    logger.info('Done: %d succeeded, %d failed %s', len(saved), len(failed), failed)
    return saved


def main() -> None:
    logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')
    default_end = (date.today() - timedelta(days=6)).isoformat()

    parser = argparse.ArgumentParser(description='Extract hourly weather data from Open-Meteo.')
    parser.add_argument('--start', required=True, help='Start date, YYYY-MM-DD')
    parser.add_argument('--end', default=default_end, help='End date, YYYY-MM-DD')
    args = parser.parse_args()

    extract_all(args.start, args.end)


if __name__ == '__main__':
    main()