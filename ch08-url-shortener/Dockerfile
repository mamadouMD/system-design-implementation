FROM python:3.12-slim

WORKDIR /app

COPY requirements-docker.txt ./
RUN pip install --no-cache-dir -r requirements-docker.txt

COPY shortener ./shortener
COPY web ./web
COPY cli_demo.py ./

EXPOSE 8080

CMD ["python3", "-m", "web.server", "--host", "0.0.0.0", "--port", "8080"]
