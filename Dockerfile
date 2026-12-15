FROM python:3.12-slim

# Set working directory
WORKDIR /app

# Install dependencies
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy application code
COPY . .

# Expose the port the app runs on
EXPOSE 8000

# Create non-root user for security
RUN useradd --create-home --shell /bin/bash wanzar && chown -R wanzar:wanzar /app
USER wanzar

# Start the application
CMD uvicorn main:app --host 0.0.0.0 --port ${PORT:-8000}