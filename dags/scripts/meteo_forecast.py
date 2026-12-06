import requests
import sys
import json

latitude = sys.argv[1]
longitude = sys.argv[2]
location = sys.argv[3]

WEATHER_API_URL = "https://api.open-meteo.com/v1/forecast"


def extract_weather():
    params = {
        "latitude": latitude,
        "longitude": longitude,
        "current": (
            "temperature_2m,"
            "relative_humidity_2m,"
            "apparent_temperature,"
            "is_day,"
            "precipitation,"
            "weather_code,"
            "wind_speed_10m"
        ),
        "timezone": "auto",
    }

    response = requests.get(
        WEATHER_API_URL,
        params=params,
        timeout=30,
    )

    response.raise_for_status()

    data = response.json()

    return {
        "location": location,
        "observed_at": data["current"]["time"],
        "temperature": data["current"]["temperature_2m"],
        "humidity": data["current"]["relative_humidity_2m"],
        "apparent_temperature": data["current"]["apparent_temperature"],
        "is_day": data["current"]["is_day"],
        "precipitation": data["current"]["precipitation"],
        "weather_code": data["current"]["weather_code"],
        "wind_speed": data["current"]["wind_speed_10m"],
    }

sys.stdout.write(json.dumps(extract_weather())+'\n');
