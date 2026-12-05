from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
RAW_DIR = PROJECT_ROOT / 'data' / 'raw'
PROCESSED_DIR = PROJECT_ROOT / 'data' / 'processed'

ARCHIVE_URL = 'https://archive-api.open-meteo.com/v1/archive'

HOURLY_VARIABLES = [
    'temperature_2m',
    'relative_humidity_2m',
    'precipitation',
    'wind_speed_10m',
    'surface_pressure',
    'cloud_cover',
]


HOURLY_VARIABLES = [
    'temperature_2m',
    'relative_humidity_2m',
    'precipitation',
    'wind_speed_10m',
    'surface_pressure',
    'cloud_cover',
]

CITIES = {
    'Casablanca': (33.5731, -7.5898),
    'Rabat': (34.0209, -6.8416),
    'Marrakech': (31.6295, -7.9811),
    'Fès': (34.0181, -5.0078),
    'Tanger': (35.7595, -5.8340),
    'Agadir': (30.4278, -9.5981),
    'Meknès': (33.8935, -5.5473),
    'Oujda': (34.6867, -1.9114),
    'Kénitra': (34.2610, -6.5802),
    'Tétouan': (35.5785, -5.3684),
    'Laâyoune': (27.1253, -13.1625),
    'Béni Mellal': (32.3373, -6.3498),
}