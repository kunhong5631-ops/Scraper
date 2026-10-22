# Official Playwright image: Chromium + all its system libraries are preinstalled.
# Keep this tag in sync with the playwright version in requirements.txt.
FROM mcr.microsoft.com/playwright/python:v1.49.1-noble

ENV PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    TZ=America/New_York

WORKDIR /app

# Dependencies first so code edits don't re-run pip
COPY requirements.txt .
RUN pip install --break-system-packages -r requirements.txt

COPY brtiBitcoin.py .

# Don't run the browser as root
USER pwuser

# Overridden in docker-compose; these defaults only work with host networking
ENV SPRING_WS_ENDPOINTS="ws://127.0.0.1:8081/ws/btc-price,ws://127.0.0.1:8085/ws/btc-price"

CMD ["python", "brtiBitcoin.py"]