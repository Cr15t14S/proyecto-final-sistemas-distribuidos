FROM python:3.11-slim

WORKDIR /app

COPY agent/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY contracts/system.proto ./
RUN python -m grpc_tools.protoc -I. --python_out=. --grpc_python_out=. system.proto

COPY agent/ .

EXPOSE 50052

CMD ["python", "-u", "app.py"]