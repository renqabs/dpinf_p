FROM python:3.10-slim

WORKDIR /app

RUN pip install flask requests

COPY main.py .

EXPOSE 7860

CMD ["python", "main.py"]