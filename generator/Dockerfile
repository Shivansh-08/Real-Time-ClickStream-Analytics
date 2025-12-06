FROM python:3.9-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY click_generator.py .

CMD ["python", "click_generator.py", "--bootstrap-servers", "kafka:9093", "--topic", "clicks", "--rate", "10"]


