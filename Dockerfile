FROM python:3.11-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY . .
# Start the app and the background archiver. 
# We'll use a small startup script or run them via supervisor or simply start both.
# Since it's a small app, we can use a bash script.
RUN echo "#!/bin/bash\npython app/archiver.py &\nuvicorn app.main:app --host 0.0.0.0 --port 8080\n" > /app/start.sh
RUN chmod +x /app/start.sh
CMD ["/app/start.sh"]
