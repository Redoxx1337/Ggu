FROM python:3.12-slim

WORKDIR /app

COPY requirements.txt bot.py ./

RUN pip install --no-cache-dir -r requirements.txt

ENV PYTHONUNBUFFERED=1
ENV PORT=8080
ENV DB_PATH=/app/data/offers.db
ENV ADMIN_ID=8821629412

EXPOSE 8080

VOLUME ["/app/data"]

CMD ["python", "-u", "bot.py"]
