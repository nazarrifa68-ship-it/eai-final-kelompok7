FROM python:3.11-slim

WORKDIR /app

COPY app-b/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY contracts/eligibility.proto .
RUN python -m grpc_tools.protoc -I. --python_out=. --grpc_python_out=. eligibility.proto

COPY app-b/ .

EXPOSE 8002 50051

CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8002"]