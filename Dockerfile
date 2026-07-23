FROM python:3.11-slim

WORKDIR /app

COPY server/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY server/server.py .

# La plupart des hébergeurs cloud injectent la variable $PORT automatiquement
ENV PORT=8765
EXPOSE 8765

CMD ["python", "server.py"]
