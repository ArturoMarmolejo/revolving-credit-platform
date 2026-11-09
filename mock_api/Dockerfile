FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY seed.py main.py ./
EXPOSE 8000
# Generate the synthetic source data on first start, then serve it.
CMD ["sh", "-c", "[ -f /data/credit.db ] || python seed.py; uvicorn main:app --host 0.0.0.0 --port 8000"]
