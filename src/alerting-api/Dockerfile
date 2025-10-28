# Use an official Python runtime as a parent image
FROM python:3.9-slim

WORKDIR /app

# Install dependencies
# We need fastapi for the web server, uvicorn for the ASGI server,
# and redis (async) for the client.
RUN pip install fastapi uvicorn "redis[async]"

# Copy the local script into the container
COPY main.py .

# Expose the port the app runs on
EXPOSE 8000

# Command to run the Uvicorn server
CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8000"]
