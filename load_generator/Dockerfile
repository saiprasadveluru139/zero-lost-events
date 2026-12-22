FROM python:3.12-slim
WORKDIR /app
COPY load_generator/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt
COPY load_generator/generate_load.py /app/generate_load.py
ENTRYPOINT ["python", "/app/generate_load.py"]
