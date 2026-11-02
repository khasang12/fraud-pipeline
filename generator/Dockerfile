FROM python:3.11.14-slim-bookworm
RUN useradd --system --uid 10001 app
WORKDIR /app
COPY generator/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY contracts/contracts /app/contracts
COPY generator/replay.py /app/replay.py
USER app
ENTRYPOINT ["python", "-u", "replay.py"]
