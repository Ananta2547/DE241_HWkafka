from kafka import KafkaProducer

producer = KafkaProducer(bootstrap_servers=['localhost:9092'])

# ส่งข้อมูล JSON ไปยัง Topic 'customer-landing'
producer.send('customer-landing', value=b'{"customer_id":1,"customer_name":"cus_a"}')
producer.flush()
print("Data sent successfully!")