import faust
import json
from datetime import datetime
import asyncio
import sys

# --- เพิ่มโค้ดส่วนนี้เพื่อแก้ปัญหา asyncio บน Windows และ Python 3.14+ ---
if sys.platform == 'win32':
    asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())

try:
    asyncio.get_event_loop()
except RuntimeError:
    asyncio.set_event_loop(asyncio.new_event_loop())
# ------------------------------------------------------------------

# โค้ดส่วนที่เหลือเหมือนเดิมทุกประการครับ
app = faust.App(
    'faust_lab1',
    broker='kafka://localhost:9092',
    value_serializer='raw',
)

customer_landing_topic = app.topic('customer-landing')
customer_transform_topic = app.topic('customer-transform')

@app.agent(customer_landing_topic)
async def greet(customers):
    async for customer in customers:
        print(f"Received from Producer: {customer}")
        
        customer_dict = json.loads(customer)
        customer_dict['last_update'] = str(datetime.now())
        
        await customer_transform_topic.send(value=json.dumps(customer_dict).encode('utf-8'))