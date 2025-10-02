from flask import Flask
from flask_cors import CORS
from pymongo import MongoClient
from bson.json_util import dumps
# --- App Setup ---
app = Flask(__name__)
CORS(app) # Enable Cross-Origin Resource Sharing

# --- Database Connection ---
try:
    client = MongoClient('mongodb://127.0.0.1:27017/')
    db = client['covid_db']
    print("MongoDB connected successfully.")
except Exception as e:
    print(f"Error connecting to MongoDB: {e}")
    db = None

# --- API Endpoints ---
@app.route('/api/global_summary', methods=['GET'])
def get_global_summary():
    if db is None: return dumps({"error": "Database not connected"}), 500
    data = list(db.global_daily_summary.find({}, {'_id': 0}).sort("date", 1))
    return dumps(data)

@app.route('/api/countries', methods=['GET'])
def get_countries():
    if db is None: return dumps({"error": "Database not connected"}), 500
    data = list(db.latest_country_metrics.find({}, {'_id': 0, 'location': 1, 'iso_code': 1}).sort("location", 1))
    return dumps(data)

@app.route('/api/country/<iso_code>', methods=['GET'])
def get_country_data(iso_code):
    if db is None: return dumps({"error": "Database not connected"}), 500
    query = {'iso_code': iso_code.upper()}
    data = list(db.country_timeseries.find(query, {'_id': 0}).sort("date", 1))
    return dumps(data)

if __name__ == '__main__':
    app.run(host='0.0.0.0', port=5000, debug=True)
