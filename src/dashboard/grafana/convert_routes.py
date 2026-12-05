
import json
from pathlib import Path

# Lokasi file proyek
BASE_DIR = Path(__file__).resolve().parents[2]

INPUT_FILE = BASE_DIR / "data" / "routes" / "route_paths.json"
OUTPUT_FILE = Path(__file__).parent / "data" / "route_paths.geojson"

# Baca data rute
with INPUT_FILE.open("r", encoding="utf-8") as file:
    source = json.load(file)

features = []

# Konversi 4 koridor x 2 arah menjadi GeoJSON Feature
for route in source["route_paths"]:
    route_id = route["route_id"]
    route_name = route["route_name"]

    for direction in ["outbound", "return"]:
        path = route[direction]
        coordinates = path["geometry"]["coordinates"]

        feature = {
            "type": "Feature",
            "properties": {
                "route_id": route_id,
                "route_name": route_name,
                "direction": direction,
                "from_terminal": path["from_terminal_name"],
                "to_terminal": path["to_terminal_name"],
                "distance_km": round(
                    path["distance_m"] / 1000, 2
                ),
                "stroke": "#2563eb" if direction == "outbound" else "#f59e0b",
                "stroke-width": 4,
                "stroke-opacity": 0.85
            },
            "geometry": {
                "type": "LineString",
                "coordinates": coordinates
            }
        }

        features.append(feature)

# Bentuk GeoJSON FeatureCollection
geojson = {
    "type": "FeatureCollection",
    "name": "PID-C05 Bus Corridors",
    "features": features
}

# Simpan hasil
OUTPUT_FILE.parent.mkdir(parents=True, exist_ok=True)

with OUTPUT_FILE.open("w", encoding="utf-8") as file:
    json.dump(geojson, file, ensure_ascii=False)

print("Konversi berhasil!")
print(f"Jumlah koridor: {len(source['route_paths'])}")
print(f"Jumlah jalur: {len(features)}")
print(f"Output: {OUTPUT_FILE}")
