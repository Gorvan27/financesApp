FROM python:3.12-slim
# тайский шрифт для выписки (Loma)
RUN apt-get update && apt-get install -y --no-install-recommends fonts-tlwg-loma-otf && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY main.py statement.py ./
CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8080"]
