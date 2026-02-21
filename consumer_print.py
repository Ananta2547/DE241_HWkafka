from kafka import KafkaConsumer

# กำหนดค่าให้ไปอ่านข้อมูลจาก Topic 'swu-lab'
consumer = KafkaConsumer('swu-lab',
                         group_id='lab-group',
                         bootstrap_servers=['localhost:9092'])

# วนลูปเพื่อรอรับข้อความที่ส่งเข้ามา
for message in consumer:
    print("%s:%d:%d: key=%s value=%s" % (message.topic, message.partition,
                                         message.offset, message.key,
                                         message.value))