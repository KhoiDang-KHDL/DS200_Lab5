from flask import Flask, request, jsonify
import json
import os

app = Flask(__name__)

# Tạo thư mục lưu kết quả nếu chưa có
os.makedirs("json_output", exist_ok=True)

@app.route('/save_detection', methods=['POST'])
def save_detection():
    try:
        data = request.json
        timestamp = data.get("timestamp")
        
        # Lưu kết quả xuống file JSON
        output_filename = f"json_output/{timestamp}.json"
        with open(output_filename, "w", encoding='utf-8') as f:
            json.dump(data, f, ensure_ascii=False, indent=4)
            
        print(f"[Storage Server] Saved frame: {timestamp}")
        return jsonify({"status": "success", "message": "Data saved"}), 200
    except Exception as e:
        return jsonify({"status": "error", "message": str(e)}), 500

if __name__ == '__main__':
    app.run(host='0.0.0.0', port=5000)