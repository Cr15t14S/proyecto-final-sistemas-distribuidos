FROM python:3.11-slim

WORKDIR /app

COPY coordinator/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY contracts/system.proto ./
RUN python -m grpc_tools.protoc -I. --python_out=. --grpc_python_out=. system.proto

COPY coordinator/ .

EXPOSE 50051

CMD ["python", "-u", "app.py"]