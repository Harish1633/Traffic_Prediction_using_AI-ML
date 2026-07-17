"""
Kafka Producer - Fetches REAL live traffic from TomTom API
Covers Karnataka and Maharashtra cities/towns.
Run: python kafka/traffic_producer.py
"""
import json
import time
import os
import requests
from datetime import datetime
from confluent_kafka import Producer
from dotenv import load_dotenv

load_dotenv(os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), '.env'))

KAFKA_TOPIC = 'traffic_updates'
KAFKA_BROKER = 'localhost:9092'
TOMTOM_API_KEY = os.environ.get('TOMTOM_API_KEY')

# Free tier = 2500 calls/day. With ~120 routes, refresh every 5 min = 576 calls/day. Safe.
REFRESH_INTERVAL = 300  # 5 minutes

ROUTES = [
    # ============ KARNATAKA ============
    # Bangalore
    {"route_id": "KA001", "source": "MG Road",           "destination": "Kempegowda Airport", "distance_km": 35, "point": "12.9716,77.5946"},
    {"route_id": "KA002", "source": "MG Road",           "destination": "Kempegowda Airport", "distance_km": 42, "point": "13.1986,77.7066"},
    {"route_id": "KA003", "source": "Koramangala",       "destination": "Whitefield",         "distance_km": 18, "point": "12.9352,77.6245"},
    {"route_id": "KA004", "source": "Koramangala",       "destination": "Whitefield",         "distance_km": 22, "point": "12.9698,77.7500"},
    {"route_id": "KA005", "source": "Electronic City",   "destination": "Hebbal",             "distance_km": 25, "point": "12.8458,77.6603"},
    {"route_id": "KA006", "source": "Electronic City",   "destination": "Hebbal",             "distance_km": 30, "point": "13.0358,77.5970"},
    {"route_id": "KA007", "source": "Jayanagar",         "destination": "Yeshwanthpur",       "distance_km": 14, "point": "12.9250,77.5938"},
    {"route_id": "KA008", "source": "Indiranagar",       "destination": "Banashankari",       "distance_km": 16, "point": "12.9784,77.6408"},
    {"route_id": "KA009", "source": "Marathahalli",      "destination": "Silk Board",         "distance_km": 12, "point": "12.9591,77.6974"},
    {"route_id": "KA010", "source": "Yelahanka",         "destination": "Bannerghatta Road",  "distance_km": 28, "point": "13.1005,77.5963"},
    # Mysuru
    {"route_id": "KA011", "source": "Mysuru City",       "destination": "Mysuru Airport",     "distance_km": 12, "point": "12.2958,76.6394"},
    {"route_id": "KA012", "source": "Mysuru City",       "destination": "Bangalore",          "distance_km": 145,"point": "12.5266,76.9898"},
    {"route_id": "KA013", "source": "Mysuru Palace",     "destination": "Chamundi Hill",      "distance_km": 13, "point": "12.3052,76.6552"},
    # Mangaluru
    {"route_id": "KA014", "source": "Mangaluru City",    "destination": "Mangaluru Airport",  "distance_km": 15, "point": "12.9141,74.8560"},
    {"route_id": "KA015", "source": "Mangaluru City",    "destination": "Udupi",              "distance_km": 58, "point": "13.1007,74.7288"},
    # Hubli-Dharwad
    {"route_id": "KA016", "source": "Hubli",             "destination": "Dharwad",            "distance_km": 22, "point": "15.3647,75.1240"},
    {"route_id": "KA017", "source": "Hubli",             "destination": "Hubli Airport",      "distance_km": 8,  "point": "15.3647,75.1240"},
    {"route_id": "KA018", "source": "Dharwad",           "destination": "Gadag",              "distance_km": 60, "point": "15.4589,75.0078"},
    # Belagavi (Belgaum)
    {"route_id": "KA019", "source": "Belagavi",          "destination": "Belagavi Airport",   "distance_km": 10, "point": "15.8497,74.4977"},
    {"route_id": "KA020", "source": "Belagavi",          "destination": "Kolhapur",           "distance_km": 55, "point": "16.0833,74.5167"},
    # Kalaburagi (Gulbarga)
    {"route_id": "KA021", "source": "Kalaburagi",        "destination": "Bidar",              "distance_km": 90, "point": "17.3297,76.8343"},
    {"route_id": "KA022", "source": "Kalaburagi",        "destination": "Yadgir",             "distance_km": 80, "point": "17.1000,76.9000"},
    # Ballari (Bellary)
    {"route_id": "KA023", "source": "Ballari",           "destination": "Hospet",             "distance_km": 12, "point": "15.1394,76.9214"},
    {"route_id": "KA024", "source": "Ballari",           "destination": "Davangere",          "distance_km": 100,"point": "14.9000,76.2000"},
    # Davangere
    {"route_id": "KA025", "source": "Davangere",         "destination": "Shivamogga",         "distance_km": 75, "point": "14.4644,75.9218"},
    # Shivamogga (Shimoga)
    {"route_id": "KA026", "source": "Shivamogga",        "destination": "Sagara",             "distance_km": 100,"point": "14.1995,75.5681"},
    {"route_id": "KA027", "source": "Shivamogga",        "destination": "Chikkamagaluru",     "distance_km": 85, "point": "13.9299,75.5681"},
    # Tumakuru (Tumkur)
    {"route_id": "KA028", "source": "Tumakuru",          "destination": "Bangalore",          "distance_km": 70, "point": "13.3379,77.1173"},
    # Hassan
    {"route_id": "KA029", "source": "Hassan",            "destination": "Belur",              "distance_km": 38, "point": "13.0033,76.0998"},
    {"route_id": "KA030", "source": "Hassan",            "destination": "Mysuru",             "distance_km": 120,"point": "12.7000,76.3000"},
    # Udupi
    {"route_id": "KA031", "source": "Udupi",             "destination": "Kundapur",           "distance_km": 50, "point": "13.3409,74.7421"},
    # Chikkamagaluru
    {"route_id": "KA032", "source": "Chikkamagaluru",    "destination": "Mudigere",           "distance_km": 35, "point": "13.3153,75.7754"},
    # Raichur
    {"route_id": "KA033", "source": "Raichur",           "destination": "Sindhanur",          "distance_km": 55, "point": "16.2120,77.3439"},
    # Bidar
    {"route_id": "KA034", "source": "Bidar",             "destination": "Basavakalyan",       "distance_km": 60, "point": "17.9104,76.9240"},
    # Vijayapura (Bijapur)
    {"route_id": "KA035", "source": "Vijayapura",        "destination": "Bagalkot",           "distance_km": 90, "point": "16.8302,75.7100"},
    # Bagalkot
    {"route_id": "KA036", "source": "Bagalkot",          "destination": "Badami",             "distance_km": 35, "point": "16.1691,75.6966"},
    # Koppal
    {"route_id": "KA037", "source": "Koppal",            "destination": "Gangavathi",         "distance_km": 40, "point": "15.3508,76.1549"},
    # Chitradurga
    {"route_id": "KA038", "source": "Chitradurga",       "destination": "Hiriyur",            "distance_km": 45, "point": "14.2251,76.3980"},
    # Mandya
    {"route_id": "KA039", "source": "Mandya",            "destination": "Mysuru",             "distance_km": 45, "point": "12.5218,76.8951"},
    # Chamarajanagar
    {"route_id": "KA040", "source": "Chamarajanagar",    "destination": "Mysuru",             "distance_km": 60, "point": "11.9261,76.9437"},
    # ============ MAHARASHTRA ============
    # Mumbai
    {"route_id": "MH001", "source": "Mumbai CST",        "destination": "Mumbai Airport",     "distance_km": 22, "point": "19.0760,72.8777"},
    {"route_id": "MH002", "source": "Mumbai CST",        "destination": "Mumbai Airport",     "distance_km": 28, "point": "19.0896,72.8656"},
    {"route_id": "MH003", "source": "Bandra",            "destination": "Andheri",            "distance_km": 8,  "point": "19.0544,72.8402"},
    {"route_id": "MH004", "source": "Bandra",            "destination": "Andheri",            "distance_km": 11, "point": "19.0728,72.8826"},
    {"route_id": "MH005", "source": "Borivali",          "destination": "Churchgate",         "distance_km": 35, "point": "19.2307,72.8567"},
    {"route_id": "MH006", "source": "Thane",             "destination": "Mumbai CST",         "distance_km": 30, "point": "19.2183,72.9781"},
    {"route_id": "MH007", "source": "Navi Mumbai",       "destination": "Mumbai Airport",     "distance_km": 25, "point": "19.0330,73.0297"},
    {"route_id": "MH008", "source": "Worli",             "destination": "Nariman Point",      "distance_km": 8,  "point": "19.0176,72.8162"},
    {"route_id": "MH009", "source": "Powai",             "destination": "BKC",                "distance_km": 12, "point": "19.1176,72.9060"},
    {"route_id": "MH010", "source": "Mulund",            "destination": "Ghatkopar",          "distance_km": 10, "point": "19.1726,72.9566"},
    # Pune
    {"route_id": "MH011", "source": "Pune Station",      "destination": "Pune Airport",       "distance_km": 10, "point": "18.5204,73.8567"},
    {"route_id": "MH012", "source": "Pune Station",      "destination": "Pune Airport",       "distance_km": 14, "point": "18.5822,73.9197"},
    {"route_id": "MH013", "source": "Hinjewadi",         "destination": "Kothrud",            "distance_km": 16, "point": "18.5912,73.7380"},
    {"route_id": "MH014", "source": "Hinjewadi",         "destination": "Kothrud",            "distance_km": 20, "point": "18.5074,73.8077"},
    {"route_id": "MH015", "source": "Shivajinagar",      "destination": "Hadapsar",           "distance_km": 12, "point": "18.5308,73.8474"},
    {"route_id": "MH016", "source": "Wakad",             "destination": "Viman Nagar",        "distance_km": 18, "point": "18.5975,73.7898"},
    {"route_id": "MH017", "source": "Pimpri",            "destination": "Swargate",           "distance_km": 20, "point": "18.6298,73.7997"},
    # Nagpur
    {"route_id": "MH018", "source": "Nagpur City",       "destination": "Nagpur Airport",     "distance_km": 8,  "point": "21.1458,79.0882"},
    {"route_id": "MH019", "source": "Nagpur City",       "destination": "Wardha",             "distance_km": 75, "point": "20.7453,78.6022"},
    {"route_id": "MH020", "source": "Sitabuldi",         "destination": "Hingna",             "distance_km": 15, "point": "21.1458,79.0882"},
    # Nashik
    {"route_id": "MH021", "source": "Nashik City",       "destination": "Nashik Road",        "distance_km": 10, "point": "19.9975,73.7898"},
    {"route_id": "MH022", "source": "Nashik City",       "destination": "Shirdi",             "distance_km": 85, "point": "19.7515,74.4145"},
    {"route_id": "MH023", "source": "Nashik City",       "destination": "Mumbai",             "distance_km": 165,"point": "19.5000,73.3000"},
    # Aurangabad (Chhatrapati Sambhajinagar)
    {"route_id": "MH024", "source": "Aurangabad",        "destination": "Aurangabad Airport", "distance_km": 12, "point": "19.8762,75.3433"},
    {"route_id": "MH025", "source": "Aurangabad",        "destination": "Ajanta Caves",       "distance_km": 100,"point": "20.5519,75.7033"},
    {"route_id": "MH026", "source": "Aurangabad",        "destination": "Pune",               "distance_km": 235,"point": "19.2000,75.0000"},
    # Solapur
    {"route_id": "MH027", "source": "Solapur",           "destination": "Pune",               "distance_km": 250,"point": "17.9307,75.5600"},
    {"route_id": "MH028", "source": "Solapur",           "destination": "Osmanabad",          "distance_km": 110,"point": "17.8000,76.0000"},
    # Kolhapur
    {"route_id": "MH029", "source": "Kolhapur",          "destination": "Sangli",             "distance_km": 55, "point": "16.7050,74.2433"},
    {"route_id": "MH030", "source": "Kolhapur",          "destination": "Pune",               "distance_km": 230,"point": "17.2000,74.0000"},
    # Sangli
    {"route_id": "MH031", "source": "Sangli",            "destination": "Miraj",              "distance_km": 10, "point": "16.8524,74.5815"},
    # Satara
    {"route_id": "MH032", "source": "Satara",            "destination": "Karad",              "distance_km": 30, "point": "17.6805,74.0183"},
    # Amravati
    {"route_id": "MH033", "source": "Amravati",          "destination": "Nagpur",             "distance_km": 155,"point": "21.0000,78.0000"},
    {"route_id": "MH034", "source": "Amravati",          "destination": "Akola",              "distance_km": 100,"point": "20.9333,77.7500"},
    # Akola
    {"route_id": "MH035", "source": "Akola",             "destination": "Washim",             "distance_km": 60, "point": "20.7096,77.0021"},
    # Latur
    {"route_id": "MH036", "source": "Latur",             "destination": "Nanded",             "distance_km": 90, "point": "18.4088,76.5604"},
    # Nanded
    {"route_id": "MH037", "source": "Nanded",            "destination": "Hyderabad",          "distance_km": 270,"point": "18.0000,77.5000"},
    # Jalgaon
    {"route_id": "MH038", "source": "Jalgaon",           "destination": "Dhule",              "distance_km": 60, "point": "21.0077,75.5626"},
    {"route_id": "MH039", "source": "Jalgaon",           "destination": "Aurangabad",         "distance_km": 200,"point": "20.5000,75.5000"},
    # Dhule
    {"route_id": "MH040", "source": "Dhule",             "destination": "Nashik",             "distance_km": 120,"point": "20.9042,74.7749"},
    # Ahmednagar
    {"route_id": "MH041", "source": "Ahmednagar",        "destination": "Pune",               "distance_km": 120,"point": "19.0948,74.7480"},
    {"route_id": "MH042", "source": "Ahmednagar",        "destination": "Nashik",             "distance_km": 120,"point": "19.5000,74.5000"},
    # Raigad / Alibag
    {"route_id": "MH043", "source": "Alibag",            "destination": "Mumbai",             "distance_km": 95, "point": "18.6414,72.8722"},
    # Ratnagiri
    {"route_id": "MH044", "source": "Ratnagiri",         "destination": "Kolhapur",           "distance_km": 170,"point": "17.0000,73.8000"},
    # Sindhudurg
    {"route_id": "MH045", "source": "Sindhudurg",        "destination": "Goa",                "distance_km": 80, "point": "16.3500,73.7000"},
    # Palghar
    {"route_id": "MH046", "source": "Palghar",           "destination": "Mumbai",             "distance_km": 90, "point": "19.6967,72.7650"},
    # Vasai-Virar
    {"route_id": "MH047", "source": "Virar",             "destination": "Mumbai CST",         "distance_km": 60, "point": "19.4645,72.8147"},
    # Bhiwandi
    {"route_id": "MH048", "source": "Bhiwandi",          "destination": "Thane",              "distance_km": 20, "point": "19.2967,73.0631"},
    # Kalyan-Dombivli
    {"route_id": "MH049", "source": "Kalyan",            "destination": "Mumbai CST",         "distance_km": 55, "point": "19.2403,73.1305"},
    # Ulhasnagar
    {"route_id": "MH050", "source": "Ulhasnagar",        "destination": "Thane",              "distance_km": 25, "point": "19.2167,73.1667"},
    # Osmanabad (Dharashiv)
    {"route_id": "MH051", "source": "Osmanabad",         "destination": "Latur",              "distance_km": 80, "point": "18.1861,76.0414"},
    # Beed
    {"route_id": "MH052", "source": "Beed",              "destination": "Aurangabad",         "distance_km": 120,"point": "18.9890,75.7596"},
    # Hingoli
    {"route_id": "MH053", "source": "Hingoli",           "destination": "Nanded",             "distance_km": 100,"point": "19.7167,77.1500"},
    # Yavatmal
    {"route_id": "MH054", "source": "Yavatmal",          "destination": "Amravati",           "distance_km": 100,"point": "20.3888,78.1204"},
    # Buldhana
    {"route_id": "MH055", "source": "Buldhana",          "destination": "Akola",              "distance_km": 70, "point": "20.5292,76.1842"},
    # Wardha
    {"route_id": "MH056", "source": "Wardha",            "destination": "Nagpur",             "distance_km": 75, "point": "20.7453,78.6022"},
    # Chandrapur
    {"route_id": "MH057", "source": "Chandrapur",        "destination": "Nagpur",             "distance_km": 150,"point": "20.0000,79.3000"},
    # Gadchiroli
    {"route_id": "MH058", "source": "Gadchiroli",        "destination": "Chandrapur",         "distance_km": 90, "point": "20.1809,80.0000"},
    # Gondia
    {"route_id": "MH059", "source": "Gondia",            "destination": "Nagpur",             "distance_km": 145,"point": "21.4600,80.1900"},
    # Bhandara
    {"route_id": "MH060", "source": "Bhandara",          "destination": "Nagpur",             "distance_km": 70, "point": "21.1667,79.6500"},
]

def get_tomtom_traffic(point):
    """Fetch real traffic flow data from TomTom for a coordinate."""
    lat, lon = point.split(',')
    url = (
        f"https://api.tomtom.com/traffic/services/4/flowSegmentData/absolute/10/json"
        f"?point={lat},{lon}&unit=KMPH&key={TOMTOM_API_KEY}"
    )
    try:
        resp = requests.get(url, timeout=8)
        if resp.status_code == 200:
            data = resp.json().get('flowSegmentData', {})
            current_speed = data.get('currentSpeed', 0)
            free_flow_speed = data.get('freeFlowSpeed', 1)

            speed_ratio = current_speed / free_flow_speed if free_flow_speed > 0 else 1
            if speed_ratio >= 0.85:
                volume = int(1200 + (1 - speed_ratio) * 5000)
                level = "Low"
            elif speed_ratio >= 0.6:
                volume = int(2500 + (0.85 - speed_ratio) * 8000)
                level = "Moderate"
            elif speed_ratio >= 0.35:
                volume = int(4000 + (0.6 - speed_ratio) * 10000)
                level = "High"
            else:
                volume = int(5500 + (0.35 - speed_ratio) * 5000)
                level = "Severe"

            return {
                "current_speed": current_speed,
                "free_flow_speed": free_flow_speed,
                "traffic_volume": min(volume, 7000),
                "congestion_level": level,
            }
    except Exception as e:
        print(f"[Producer] TomTom API error for {point}: {e}")
    return None


def build_message(route, traffic):
    speed = traffic['current_speed'] if traffic else 30
    volume = traffic['traffic_volume'] if traffic else 2000
    level = traffic['congestion_level'] if traffic else "Moderate"
    eta = round((route['distance_km'] / speed) * 60) if speed > 0 else None
    return {
        "route_id": route["route_id"],
        "source": route["source"],
        "destination": route["destination"],
        "distance_km": route["distance_km"],
        "traffic_volume": volume,
        "speed_kmh": speed,
        "free_flow_speed": traffic['free_flow_speed'] if traffic else 60,
        "congestion_level": level,
        "eta_minutes": eta,
        "weather": "N/A",
        "temp": 0.0,
        "rain_1h": 0.0,
        "timestamp": datetime.now().isoformat(),
    }


def main():
    if not TOMTOM_API_KEY or TOMTOM_API_KEY == 'your_tomtom_api_key_here':
        print("[ERROR] TOMTOM_API_KEY not set in .env file!")
        return

    producer = Producer({'bootstrap.servers': KAFKA_BROKER})

    total = len(ROUTES)
    print(f"[Producer] Started. {total} routes across Karnataka & Maharashtra.")
    print(f"[Producer] Fetching live data from TomTom. Refreshing every {REFRESH_INTERVAL//60} minutes.\n")

    while True:
        for i, route in enumerate(ROUTES, 1):
            traffic = get_tomtom_traffic(route['point'])
            msg = build_message(route, traffic)
            producer.produce(KAFKA_TOPIC, value=json.dumps(msg).encode('utf-8'))
            producer.poll(0)
            source_tag = "TomTom Live" if traffic else "fallback"
            print(f"[{i}/{total}] {route['route_id']} | {route['source']} -> {route['destination']} | "
                  f"{msg['speed_kmh']} km/h | {msg['congestion_level']} | {source_tag}")
            time.sleep(0.5)

        producer.flush()
        print(f"\n[Producer] All {total} routes updated at {datetime.now().strftime('%H:%M:%S')}. "
              f"Next refresh in {REFRESH_INTERVAL//60} min...\n")
        time.sleep(REFRESH_INTERVAL)


if __name__ == '__main__':
    main()
