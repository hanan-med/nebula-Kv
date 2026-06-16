FROM python:3.11-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install -r requirements.txt
COPY node.py .
CMD ["uvicorn", "node:app", "--host", "0.0.0.0", "--port", "8000"]