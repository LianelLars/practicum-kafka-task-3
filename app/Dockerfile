FROM python:3.11-slim

# Совместимые версии
RUN pip install --no-cache-dir \
    faust-streaming==0.10.18 \
    mode-streaming==0.3.4 \
    kafka-python==2.0.2 \
    uvloop==0.19.0

WORKDIR /app
COPY app /app
ENV PYTHONUNBUFFERED=1

# Запуск воркера
CMD ["python","-m","faust","-A","app.app","worker","-l","info","--web-port=6066","--web-bind=0.0.0.0"]
