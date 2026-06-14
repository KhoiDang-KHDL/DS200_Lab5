import numpy as np
import json
import base64
import cv2 as cv
import os
import requests
from pyspark.sql import SparkSession
from pyspark.streaming import StreamingContext
from detect_object import detect_person

class config:
    stream_host = "172.22.48.1"  
    port = 6100

os.makedirs("json_output", exist_ok=True)

def process_image(item: dict):
    try:
        image_bytes = base64.b64decode(item["image_data"])
        nparr = np.frombuffer(image_bytes, np.uint8)
        frame = cv.imdecode(nparr, cv.IMREAD_COLOR)
        
        if frame is not None:
            timestamp = item["timestamp"]
            bboxes = detect_person(frame)
            
            # Vẽ bounding box 
            for box in bboxes:
                x, y = box["x"], box["y"]
                w, h = box["width"], box["height"]
                cv.rectangle(frame, (x, y), (x + w, y + h), color=(0, 255, 0), thickness=2)

            cv.imshow("Ket qua", frame)
            cv.waitKey(1)

            # Gói dữ liệu và gửi sang Storage Server
            payload = {
                "timestamp": timestamp,
                "person_count": len(bboxes),
                "bboxes": bboxes
            }
            try:

                res = requests.post("http://localhost:5000/save_detection", json=payload)
                if res.status_code == 200:
                    print(f"[Spark] Processed frame {timestamp} - Detected {len(bboxes)} people sent to Storage")
            except Exception as req_e:
                print(f"[Spark] Error when sending data to Storage Server: {req_e}")

    except Exception as e:
        print(f"[Spark] Error when processing frame: {e}")


spark = SparkSession.builder.appName("Person Counting Video Streaming").getOrCreate()
sc = spark.sparkContext
sc.setLogLevel("ERROR") 
ssc = StreamingContext(sc, 1)

print(f"[Spark] Connecting to Window {config.stream_host}:{config.port}")
stream = ssc.socketTextStream(config.stream_host, config.port)
json_stream = stream.map(lambda payload: json.loads(payload))


def process_on_driver(time, rdd):
    records = rdd.collect()
    for item in records:
        process_image(item)
json_stream.foreachRDD(process_on_driver)

ssc.start()
ssc.awaitTermination()