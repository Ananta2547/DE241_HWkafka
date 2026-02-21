from kafka import KafkaConsumer
import csv
import json

# รอรับข้อมูลจาก Topic ปลายทาง 'customer-transform'
consumer = KafkaConsumer('customer-transform',
                         group_id='lab-group',
                         bootstrap_servers=['localhost:9092'],
                         auto_offset_reset='earliest')

# สร้างและเปิดไฟล์ CSV สำหรับเขียน
with open('database_output.csv', 'w', newline='', encoding='utf-8') as f:
    writer = csv.writer(f)
    # เขียน Header ของตาราง
    writer.writerow(["customer_id", "customer_name", "last_update"])
    
    print("Waiting for processed data...")
    
    # วนลูปเพื่อรอรับข้อความ
    for message in consumer:
        decoded_string = message.value.decode("utf-8")
        print("Saving to CSV: " + decoded_string)
        
        try:
            # แปลง JSON กลับเป็น Dictionary เพื่อดึงข้อมูลมาใส่ทีละคอลัมน์
            data = json.loads(decoded_string)
            
            writer.writerow([
                data.get("customer_id", ""),
                data.get("customer_name", ""),
                data.get("last_update", "")
            ])
            f.flush() # บังคับให้เขียนข้อมูลลงไฟล์ทันที
            
        except json.JSONDecodeError:
            print("Error: Message is not a valid JSON")