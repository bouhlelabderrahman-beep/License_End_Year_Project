FROM python:3.11-slim

WORKDIR /app

# Install Python dependencies
COPY requirements.txt .
RUN pip install --no-cache-dir --timeout 1000 \
    -i https://pypi.org/simple \
    -r requirements.txt

# Copy Flask application code
COPY . .

# Create data directory for SQLite database
RUN mkdir -p /app/data

EXPOSE 5000

CMD ["python", "app.py"]